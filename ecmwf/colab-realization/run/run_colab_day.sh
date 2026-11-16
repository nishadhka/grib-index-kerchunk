#!/usr/bin/env bash
# One day on Colab: NVM standard runtimes x NPROC worker processes, local Dask scheduler, ssh tunnels.
#   KEY=<dedicated ed25519 private key> VENV=<venv with distributed==2026.8.0, icechunk, zarr, xarray, gribberish> \
#   ./run_colab_day.sh smoke|run
# smoke: read-only, writes nothing, needs no credentials. With SMOKE_TAR=<tar of a local virtual store> and
#        SOURCE=local:/content/<dir>, every runtime gets its own copy (use before the store is on source.coop).
# run:   writes to source.coop. This script NEVER calls `source-coop creds` itself: start it from a shell where YOU have
#        loaded the credentials (see 05_SOURCE_COOP_CLI.md), e.g.
#          eval "$(source-coop creds --format env)" && KEY=... VENV=... ./run_colab_day.sh run
#        They then live only in the client process's environment (inside the pickled ForkSession they travel to the
#        workers' memory): not in a file, not in `colab exec` code, not in the workers' environment.
# A runtime that fails to come up (Colab connections do drop) is retried up to 3 times, then skipped: the run continues
# with the healthy ones and says so. Everything (tunnels, scheduler, runtimes) is torn down on exit.
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; MODE="${1:-smoke}"
KEY="${KEY:?set KEY}"; VENV="${VENV:?set VENV}"
NVM="${NVM:-5}"; NPROC="${NPROC:-2}"; NTHREADS="${NTHREADS:-2}"; MEMLIM="${MEMLIM:-5GB}"
SOURCE="${SOURCE:-sc:forecasts/ecmwf_ifs_ens_gcs_icechunk_vd}"
# No default: stores live in ONE folder, one store per period (forecasts/ecmwf-ifs-0p25-earth-realized/<store>), so a
# run must name its store; the folder path itself is not a store.
SINK="${SINK:-}"
DATE="${DATE:-2025-06-02}"; EXTRA="${EXTRA:-}"; NEWFLAGS="${NEWFLAGS:-}"   # NEWFLAGS=--high-mem for 8-vCPU runtimes
C="colab --auth oauth2"; COLAB="$(command -v colab)"
ST="$HERE/state"; mkdir -p "$ST"; rm -f "$ST"/ok*; SCHED_PID=""; RECON_PID=""
SOCK="$(mktemp -d /tmp/crs.XXXXXX)"   # ssh control sockets need a SHORT path (Unix limit ~108 chars); $ST is too deep
PKGS="icechunk==2.1.1 zarr==3.2.1 xarray==2026.7.0 gribberish==1.6.0"
# Our own scheduler port. NOT the Dask default 8786: a host may already run a shared Dask cluster there (the headless
# server did, on 0.0.0.0:8786, 2026-11-05); our scheduler then failed to bind and client + workers silently joined THAT one.
SPORT="${SPORT:-18786}"
busy=""; for p in "$SPORT" $((SPORT + 1)) $(for i in $(seq 1 "$NVM"); do for j in $(seq 1 "$NPROC"); do echo $((9000 + i*10 + j)); done; done); do
  ss -Hltn "sport = :$p" 2>/dev/null | grep -q . && busy="$busy $p"; done
[ -z "$busy" ] || { echo "[colab-day] local port(s) already in use:$busy (set SPORT=<free port>); not starting"; exit 1; }

if [ "$MODE" = run ] && [ -z "$SINK" ]; then echo "set SINK=sc:forecasts/ecmwf-ifs-0p25-earth-realized/<store>"; exit 1; fi
if [ "$MODE" = run ] && [ -z "${AWS_SESSION_TOKEN:-}" ]; then
  echo "no source.coop credentials in the environment. Run:  source-coop login --duration 12h   then   eval \"\$(source-coop creds --format env)\""; exit 1
fi

cleanup() {
  echo "[colab-day] cleanup"
  [ -n "$RECON_PID" ] && kill "$RECON_PID" 2>/dev/null   # first: it must not reopen the tunnels closed next
  for i in $(seq 1 "$NVM"); do ssh -F "$ST/cr$i.cfg" -S "$SOCK/cr$i.sock" -O exit "cr$i" 2>/dev/null; done
  [ -n "$SCHED_PID" ] && kill "$SCHED_PID" 2>/dev/null
  for i in $(seq 1 "$NVM"); do $C stop -s "cr$i" </dev/null >/dev/null 2>&1; done
  rm -rf "$SOCK"
  sleep 2; $C sessions </dev/null 2>&1 | tail -1; $C usage </dev/null 2>&1 | tail -3
}
trap cleanup EXIT

write_cfg() { cat >"$ST/cr$1.cfg" <<CFG
Host cr$1
  ProxyCommand $COLAB --auth oauth2 ssh --proxy-mode -s cr$1 -i $KEY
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

# create + install (+ optional store copy) + tunnel for one runtime, retrying; writes $ST/ok<i> on success
prep_vm() {
  local i=$1 a j p fw
  fw=""; for j in $(seq 1 "$NPROC"); do p=$((9000 + i*10 + j)); fw="$fw -L $p:127.0.0.1:$p"; done
  for a in 1 2 3; do
    $C stop -s "cr$i" </dev/null >/dev/null 2>&1
    $C new -s "cr$i" $NEWFLAGS </dev/null >"$ST/new$i.log" 2>&1
    grep -q READY "$ST/new$i.log" || { echo "  cr$i: create failed (attempt $a)"; continue; }
    $C install -s "cr$i" $PKGS </dev/null >"$ST/inst$i.log" 2>&1
    grep -q "Installation Complete" "$ST/inst$i.log" || { echo "  cr$i: install failed (attempt $a): $(tail -1 "$ST/inst$i.log" | cut -c1-80)"; continue; }
    if [ -n "${SMOKE_TAR:-}" ]; then
      $C upload -s "cr$i" "$SMOKE_TAR" /content/vd.tar </dev/null >"$ST/up$i.log" 2>&1
      echo 'import tarfile; tarfile.open("/content/vd.tar").extractall("/content", filter="data"); print("store copied")' | $C exec -s "cr$i" >>"$ST/up$i.log" 2>&1
      grep -q "store copied" "$ST/up$i.log" || { echo "  cr$i: store copy failed (attempt $a)"; continue; }
    fi
    write_cfg "$i"
    # shellcheck disable=SC2086
    if ssh -F "$ST/cr$i.cfg" -fNM -S "$SOCK/cr$i.sock" -R $SPORT:127.0.0.1:$SPORT $fw -o ExitOnForwardFailure=yes "cr$i" </dev/null >/dev/null 2>&1; then
      touch "$ST/ok$i"; return 0
    fi
    echo "  cr$i: tunnel failed (attempt $a)"
  done
  return 1
}

# the scheduler first, so the reverse tunnels have something to point at
"$VENV/bin/dask" scheduler --host 127.0.0.1 --port "$SPORT" --dashboard-address "127.0.0.1:$((SPORT + 1))" >"$ST/sched.log" 2>&1 </dev/null &
SCHED_PID=$!; sleep 4
kill -0 "$SCHED_PID" 2>/dev/null || { echo "[colab-day] our scheduler did not start:"; tail -3 "$ST/sched.log"; SCHED_PID=""; exit 1; }

echo "[colab-day] preparing $NVM runtimes (create, install, tunnel; up to 3 attempts each)"
PREP_PIDS=(); for i in $(seq 1 "$NVM"); do prep_vm "$i" & PREP_PIDS+=($!); done
for p in "${PREP_PIDS[@]}"; do wait "$p"; done   # NOT a bare `wait`: that would also wait for the scheduler, which never exits
VMS=$(for i in $(seq 1 "$NVM"); do [ -f "$ST/ok$i" ] && echo "$i"; done | tr '\n' ' ')
NOK=$(echo $VMS | wc -w)
echo "[colab-day] healthy runtimes: $NOK of $NVM  ($VMS)"
[ "$NOK" -ge 1 ] || { echo "no healthy runtime; stopping"; exit 1; }
if [ "$MODE" = run ] && [ "$NOK" -lt "$NVM" ]; then echo "[colab-day] WARNING: running with $NOK runtimes, not $NVM (slower, not different)"; fi

for i in $VMS; do for j in $(seq 1 "$NPROC"); do p=$((9000 + i*10 + j))
  ssh -F "$ST/cr$i.cfg" -S "$SOCK/cr$i.sock" "cr$i" "nohup dask worker tcp://127.0.0.1:$SPORT --listen-address tcp://127.0.0.1:$p --contact-address tcp://127.0.0.1:$p --nthreads $NTHREADS --nworkers 1 --memory-limit $MEMLIM --name cr${i}w${j} --no-dashboard >/tmp/w$j.log 2>&1 </dev/null & disown" </dev/null
done; done
echo "[colab-day] $((NOK*NPROC)) worker processes started"
# Tunnels drop every 1-2 h per runtime (6 drops in the 18.6 h run of 2026-11-06); re-open them and restart the workers.
if [ "$MODE" = run ] && [ "${RECONNECT:-1}" = 1 ]; then
  SPORT=$SPORT NPROC=$NPROC NTHREADS=$NTHREADS MEMLIM=$MEMLIM "$HERE/reconnect_workers.sh" >"$ST/reconnect.log" 2>&1 &
  RECON_PID=$!
fi

if [ "$MODE" = smoke ]; then
  "$VENV/bin/python" "$HERE/colab_smoke.py" --source "$SOURCE" --date "$DATE" --scheduler 127.0.0.1:$SPORT --expect $((NOK*NPROC))
else
  # shellcheck disable=SC2086
  "$VENV/bin/python" -u "$HERE/realize_global.py" --source "$SOURCE" --sink "$SINK" --date "$DATE" \
      --scheduler 127.0.0.1:$SPORT --log "$HERE/realize_log.jsonl" $EXTRA
fi
