#!/usr/bin/env bash
# Tune the frisky worker configuration on Colab in ONE session (no repeated runtime creation): profile an idle runtime, then run a fixed
# read-only workload under each configuration "procs:threads:inflight" and record messages/s and CPU. Writes nothing; needs no credentials.
#   KEY=... VENV=<venv with frisky, icechunk, zarr, xarray, gribberish, dask> SOURCE=sc:... DATE=2025-06-03 \
#   CONFIGS="2:2:3 2:4:4 2:6:6" ./tune_colab.sh
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
KEY="${KEY:?set KEY}"; VENV="${VENV:?set VENV}"; SOURCE="${SOURCE:?set SOURCE}"; DATE="${DATE:?set DATE}"
PFX="${PFX:-ct}"; REUSE="${REUSE:-0}"; NVM="${NVM:-5}"; CONFIGS="${CONFIGS:-2:2:3}"; CHANNELS="${CHANNELS:-t2m,u925,tp,w850,q700,gh500}"; STEPS="${STEPS:-20}"; TOTAL_MEM_GB="${TOTAL_MEM_GB:-10}"
OUT="${OUT:-$HERE/tuning_results.jsonl}"; PROFILE="${PROFILE:-1}"
C="colab --auth oauth2"; COLAB="$(command -v colab)"; ST="$HERE/state_tune"; mkdir -p "$ST"; rm -f "$ST"/ok*
SOCK="$(mktemp -d /tmp/crt.XXXXXX)"; SPORT=8796; SCHED_PID=""
PKGS="frisky==0.7.2 icechunk==2.1.1 zarr==3.2.1 xarray==2026.7.0 gribberish==1.6.0"

cleanup() {
  echo "[tune] cleanup"
  for i in $(seq 1 "$NVM"); do ssh -F "$ST/${PFX}$i.cfg" -S "$SOCK/${PFX}$i.sock" -O exit "${PFX}$i" 2>/dev/null; done
  [ -n "$SCHED_PID" ] && kill "$SCHED_PID" 2>/dev/null
  for i in $(seq 1 "$NVM"); do $C stop -s "${PFX}$i" </dev/null >/dev/null 2>&1; done
  rm -rf "$SOCK"; sleep 2; $C sessions </dev/null 2>&1 | tail -1; $C usage </dev/null 2>&1 | tail -3
}
trap cleanup EXIT

write_cfg() { cat >"$ST/${PFX}$1.cfg" <<CFG
Host ${PFX}$1
  ProxyCommand $COLAB --auth oauth2 ssh --proxy-mode -s ${PFX}$1 -i $KEY
  User root
  IdentityFile $KEY
  IdentitiesOnly yes
  StrictHostKeyChecking no
  UserKnownHostsFile /dev/null
  LogLevel ERROR
  ServerAliveInterval 30
  ServerAliveCountMax 6
CFG
}
prep_vm() {
  local i=$1 a j p fw=""
  for j in 1 2 3 4; do p=$((9000 + i*10 + j)); fw="$fw -L $p:127.0.0.1:$p"; done
  for a in 1 2 3; do
    if [ "$REUSE" != 1 ]; then   # REUSE=1: the runtime already exists with frisky installed (PFX names it); only modules and tunnel are redone
      $C stop -s "${PFX}$i" </dev/null >/dev/null 2>&1
      $C new -s "${PFX}$i" </dev/null >"$ST/new$i.log" 2>&1; grep -q READY "$ST/new$i.log" || { echo "  ${PFX}$i: create failed ($a)"; continue; }
      $C install -s "${PFX}$i" $PKGS </dev/null >"$ST/inst$i.log" 2>&1; grep -q "Installation Complete" "$ST/inst$i.log" || { echo "  ${PFX}$i: install failed ($a)"; continue; }
    fi
    $C upload -s "${PFX}$i" "$HERE/realize_global.py" /content/realize_global.py </dev/null >"$ST/up$i.log" 2>&1 \
      && $C upload -s "${PFX}$i" "$HERE/frisky_dag_global.py" /content/frisky_dag_global.py </dev/null >>"$ST/up$i.log" 2>&1 \
      && $C upload -s "${PFX}$i" "$HERE/vm_profile.py" /content/vm_profile.py </dev/null >>"$ST/up$i.log" 2>&1 || { echo "  ${PFX}$i: upload failed ($a)"; continue; }
    write_cfg "$i"
    # shellcheck disable=SC2086
    if ssh -F "$ST/${PFX}$i.cfg" -fNM -S "$SOCK/${PFX}$i.sock" -R $SPORT:127.0.0.1:$SPORT $fw -o ExitOnForwardFailure=yes "${PFX}$i" </dev/null >/dev/null 2>&1; then touch "$ST/ok$i"; return 0; fi
    echo "  ${PFX}$i: tunnel failed ($a)"
  done; return 1
}
start_scheduler() { [ -n "$SCHED_PID" ] && kill "$SCHED_PID" 2>/dev/null; sleep 1
  "$VENV/bin/frisky" scheduler --address 127.0.0.1:$SPORT --dashboard-address 127.0.0.1:18797 >"$ST/sched.log" 2>&1 </dev/null & SCHED_PID=$!; sleep 3; }

start_scheduler
echo "[tune] preparing $NVM runtimes"
PIDS=(); for i in $(seq 1 "$NVM"); do prep_vm "$i" & PIDS+=($!); done; for p in "${PIDS[@]}"; do wait "$p"; done
VMS=$(for i in $(seq 1 "$NVM"); do [ -f "$ST/ok$i" ] && echo "$i"; done | tr '\n' ' '); NOK=$(echo $VMS | wc -w)
echo "[tune] healthy runtimes: $NOK of $NVM ($VMS)"; [ "$NOK" -ge 1 ] || exit 1
FIRST=${VMS%% *}

if [ "$PROFILE" = 1 ]; then
  echo "[tune] === stage-by-stage profile of ONE idle runtime (${PFX}$FIRST) ==="
  ssh -F "$ST/${PFX}$FIRST.cfg" -S "$SOCK/${PFX}$FIRST.sock" "${PFX}$FIRST" "cd /content && python3 vm_profile.py 2>&1 | tr -d '\n' | sed 's/  */ /g'" </dev/null | tee -a "$HERE/tuning_profile.txt"; echo
fi

for cfg in $CONFIGS; do
  NP=${cfg%%:*}; r=${cfg#*:}; NT=${r%%:*}; INF=${r#*:}; MEM=$(( TOTAL_MEM_GB / NP ))GB
  echo "[tune] === config: $NP procs x $NT threads per runtime, $INF groups in flight per worker process ==="
  for i in $VMS; do ssh -F "$ST/${PFX}$i.cfg" -S "$SOCK/${PFX}$i.sock" "${PFX}$i" 'pkill -f "frisky wor[k]er"; true' </dev/null 2>/dev/null; done
  start_scheduler
  WORKERS=""
  for i in $VMS; do for j in $(seq 1 "$NP"); do p=$((9000 + i*10 + j)); WORKERS="$WORKERS${WORKERS:+,}127.0.0.1:$p"
    ssh -F "$ST/${PFX}$i.cfg" -S "$SOCK/${PFX}$i.sock" "${PFX}$i" "env PYTHONPATH=/content nohup frisky worker 127.0.0.1:$SPORT --nthreads $NT --memory-limit $MEM --listen-address 127.0.0.1:$p --contact-address 127.0.0.1:$p >/tmp/fw$j.log 2>&1 </dev/null &" </dev/null
  done; done
  sleep 8
  "$VENV/bin/python" -u "$HERE/bench_frisky.py" --source "$SOURCE" --date "$DATE" --scheduler 127.0.0.1:$SPORT --workers "$WORKERS" \
      --inflight "$INF" --channels "$CHANNELS" --steps "$STEPS" --label "${NP}proc x ${NT}thr, inflight ${INF}" --out "$OUT" 2>&1 | grep -v "WARN\|lib.rs" | tail -3
done
