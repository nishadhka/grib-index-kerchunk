#!/usr/bin/env bash
# One day on Colab with FRISKY (the EWC DAG shape): NVM standard runtimes x NPROC frisky worker processes, a local frisky scheduler,
# ssh tunnels. Same cycle and checks as run_colab_day.sh (Dask); only the executor differs.
#   KEY=<dedicated ed25519 private key> VENV=<venv with frisky, icechunk, zarr, xarray, gribberish, dask> ./run_colab_frisky.sh run
# Credentials are NOT fetched here: start it from a shell where they are loaded (see 05_SOURCE_COOP_CLI.md), e.g.
#   eval "$(source-coop creds --format env)" && KEY=... VENV=... DATE=2025-06-03 SOURCE=sc:... SINK=sc:... ./run_colab_frisky.sh run
# A small PROBE (2 channels x 4 steps, full members) runs first on the real sink; the full day follows only if the probe succeeds.
# Frisky quirks: worker/scheduler addresses are plain host:port (a tcp:// prefix makes the worker fail to start); the worker must be started
# as ONE backgrounded command with all its redirections (a `cd X && nohup ... &` group kept the ssh channel open and hung the script, 2026-11-04).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; MODE="${1:-run}"
KEY="${KEY:?set KEY}"; VENV="${VENV:?set VENV}"
NVM="${NVM:-5}"; NPROC="${NPROC:-2}"; NTHREADS="${NTHREADS:-6}"; MEMLIM="${MEMLIM:-5GB}"; INFLIGHT="${INFLIGHT:-6}"   # 2 procs x 6 threads, 6 groups in flight: the best of the read-only grid (07_FRISKY_AND_TUNING.md)
NEWFLAGS="${NEWFLAGS:-}"; EXTRA="${EXTRA:-}"; PROBE="${PROBE:-1}"   # NEWFLAGS=--high-mem for 8-vCPU runtimes; EXTRA=--resume; PROBE=0 skips the probe
SOURCE="${SOURCE:?set SOURCE}"; SINK="${SINK:?set SINK}"; DATE="${DATE:?set DATE}"
C="colab --auth oauth2"; COLAB="$(command -v colab)"
ST="$HERE/state_frisky"; mkdir -p "$ST"; rm -f "$ST"/ok*; SCHED_PID=""
SOCK="$(mktemp -d /tmp/crf.XXXXXX)"        # ssh control sockets need a SHORT path
PKGS="frisky==0.7.2 icechunk==2.1.1 zarr==3.2.1 xarray==2026.7.0 gribberish==1.6.0"
SPORT=8796

[ -n "${AWS_SESSION_TOKEN:-}" ] || { echo "no source.coop credentials in the environment (source-coop login --duration 12h; eval \"\$(source-coop creds --format env)\")"; exit 1; }

cleanup() {
  echo "[frisky-day] cleanup"
  for i in $(seq 1 "$NVM"); do ssh -F "$ST/cf$i.cfg" -S "$SOCK/cf$i.sock" -O exit "cf$i" 2>/dev/null; done
  [ -n "$SCHED_PID" ] && kill "$SCHED_PID" 2>/dev/null
  for i in $(seq 1 "$NVM"); do $C stop -s "cf$i" </dev/null >/dev/null 2>&1; done
  rm -rf "$SOCK"; sleep 2; $C sessions </dev/null 2>&1 | tail -1; $C usage </dev/null 2>&1 | tail -3
}
trap cleanup EXIT

write_cfg() { cat >"$ST/cf$1.cfg" <<CFG
Host cf$1
  ProxyCommand $COLAB --auth oauth2 ssh --proxy-mode -s cf$1 -i $KEY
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
  local i=$1 a j p fw
  fw=""; for j in $(seq 1 "$NPROC"); do p=$((9000 + i*10 + j)); fw="$fw -L $p:127.0.0.1:$p"; done
  for a in 1 2 3; do
    $C stop -s "cf$i" </dev/null >/dev/null 2>&1
    $C new -s "cf$i" $NEWFLAGS </dev/null >"$ST/new$i.log" 2>&1
    grep -q READY "$ST/new$i.log" || { echo "  cf$i: create failed (attempt $a)"; continue; }
    $C install -s "cf$i" $PKGS </dev/null >"$ST/inst$i.log" 2>&1
    grep -q "Installation Complete" "$ST/inst$i.log" || { echo "  cf$i: install failed (attempt $a): $(tail -1 "$ST/inst$i.log" | cut -c1-90)"; continue; }
    # the task modules must be importable by name on the workers (frisky pickles functions by reference)
    $C upload -s "cf$i" "$HERE/realize_global.py" /content/realize_global.py </dev/null >"$ST/up$i.log" 2>&1 \
      && $C upload -s "cf$i" "$HERE/frisky_dag_global.py" /content/frisky_dag_global.py </dev/null >>"$ST/up$i.log" 2>&1 \
      || { echo "  cf$i: module upload failed (attempt $a)"; continue; }
    write_cfg "$i"
    # shellcheck disable=SC2086
    if ssh -F "$ST/cf$i.cfg" -fNM -S "$SOCK/cf$i.sock" -R $SPORT:127.0.0.1:$SPORT $fw -o ExitOnForwardFailure=yes "cf$i" </dev/null >/dev/null 2>&1; then
      touch "$ST/ok$i"; return 0
    fi
    echo "  cf$i: tunnel failed (attempt $a)"
  done
  return 1
}

"$VENV/bin/frisky" scheduler --address 127.0.0.1:$SPORT --dashboard-address 127.0.0.1:18797 >"$ST/sched.log" 2>&1 </dev/null &
SCHED_PID=$!; sleep 4

echo "[frisky-day] preparing $NVM runtimes (create, install frisky, upload modules, tunnel; up to 3 attempts each)"
PREP_PIDS=(); for i in $(seq 1 "$NVM"); do prep_vm "$i" & PREP_PIDS+=($!); done
for p in "${PREP_PIDS[@]}"; do wait "$p"; done        # NOT a bare `wait`: it would also wait for the scheduler
VMS=$(for i in $(seq 1 "$NVM"); do [ -f "$ST/ok$i" ] && echo "$i"; done | tr '\n' ' ')
NOK=$(echo $VMS | wc -w)
echo "[frisky-day] healthy runtimes: $NOK of $NVM  ($VMS)"
[ "$NOK" -ge 1 ] || { echo "no healthy runtime; stopping"; exit 1; }
[ "$NOK" -lt "$NVM" ] && echo "[frisky-day] WARNING: running with $NOK runtimes, not $NVM (slower, not different)"

WORKERS=""
for i in $VMS; do for j in $(seq 1 "$NPROC"); do p=$((9000 + i*10 + j)); WORKERS="$WORKERS${WORKERS:+,}127.0.0.1:$p"
  ssh -F "$ST/cf$i.cfg" -S "$SOCK/cf$i.sock" "cf$i" "env PYTHONPATH=/content nohup frisky worker 127.0.0.1:$SPORT --nthreads $NTHREADS --memory-limit $MEMLIM --listen-address 127.0.0.1:$p --contact-address 127.0.0.1:$p >/tmp/fw$j.log 2>&1 </dev/null &" </dev/null
done; done
echo "[frisky-day] $((NOK*NPROC)) frisky worker processes started: $WORKERS"
sleep 10
ssh -F "$ST/cf${VMS%% *}.cfg" -S "$SOCK/cf${VMS%% *}.sock" "cf${VMS%% *}" "pgrep -af 'frisky worker' | head -2 | cut -c1-90; tail -2 /tmp/fw1.log | cut -c1-120" </dev/null

common=(--source "$SOURCE" --sink "$SINK" --date "$DATE" --scheduler 127.0.0.1:$SPORT --workers "$WORKERS" --inflight "$INFLIGHT")
if [ "$PROBE" = 1 ] && [ -z "$EXTRA" ]; then
  echo "[frisky-day] PROBE: 2 channels x 4 steps x 51 members"
  "$VENV/bin/python" -u "$HERE/realize_frisky.py" "${common[@]}" --limit-channels t2m,u925 --limit-steps 4 --log "$HERE/realize_frisky_probe.jsonl" \
    || { echo "[frisky-day] probe FAILED; not starting the full day"; exit 2; }
  echo "[frisky-day] probe ok"
fi
echo "[frisky-day] FULL DAY"
# shellcheck disable=SC2086
"$VENV/bin/python" -u "$HERE/realize_frisky.py" "${common[@]}" --log "$HERE/realize_frisky_log.jsonl" $EXTRA
