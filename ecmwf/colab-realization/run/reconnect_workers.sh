#!/usr/bin/env bash
# Keep a running run_colab_day.sh's workers connected: every INTERVAL s, for each runtime the launcher brought up
# (state/ok<i>), check its ssh master connection; if it is gone while the run is still going, open it again (same
# config, same control socket, so the launcher's cleanup still closes it) and restart that runtime's dask workers.
#
# Why: on 2026-11-06 the tunnels of cr5 (05:59) and cr4 (07:07) dropped 1-2.5 h into an 89-date run. Their workers
# exited, the runtimes stayed allocated and billed, and the run went on at 12 of 20 workers until reconnected by hand.
#
# run_colab_day.sh starts it after the workers (RECONNECT=1, the default) and stops it first in its cleanup. By hand:
#   SPORT=18786 NPROC=4 NTHREADS=4 MEMLIM=10GB ./reconnect_workers.sh &      # next to a running launch
#
# It exits by itself once the run is over (our scheduler no longer listening, or no realize_global.py client).
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"; ST="$HERE/state"
SPORT="${SPORT:-18786}"; NPROC="${NPROC:-4}"; NTHREADS="${NTHREADS:-4}"; MEMLIM="${MEMLIM:-10GB}"; INTERVAL="${INTERVAL:-120}"

run_alive() {
  ss -Hltn "sport = :$SPORT" 2>/dev/null | grep -q . && pgrep -f "[r]ealize_global.py" >/dev/null
}
sock_dir() {     # the launcher's control-socket directory, from its running ssh masters (mktemp -d /tmp/crs.XXXXXX)
  ps -eo cmd | grep -o -- "-S /tmp/crs\.[A-Za-z0-9]*/" | head -1 | cut -c4- | sed 's:/$::'
}

# The runtime id behind each name, as the launcher created it. `colab ssh --proxy-mode -s <name>` CREATES a new runtime
# when the named one is gone: after Colab ended all five at 24 h (2026-11-09 12:34) the old watcher "reconnected" them
# onto fresh, unprepared standard runtimes. So only reconnect while `colab sessions` still shows the SAME runtime.
rt_id() { colab --auth oauth2 sessions </dev/null 2>/dev/null | grep -o "^\[cr$1\] [^ |]*" | awk '{print $2}'; }
declare -A RID; GONE=""
for ok in "$ST"/ok*; do [ -e "$ok" ] || continue; i="${ok##*/ok}"; RID[$i]="$(rt_id "$i")"; done
echo "[reconnect] watching runtimes every ${INTERVAL}s (scheduler :$SPORT): $(for i in "${!RID[@]}"; do printf 'cr%s=%s ' "$i" "${RID[$i]:-?}"; done)"
SOCK="$(sock_dir)"; [ -n "$SOCK" ] || { echo "[reconnect] no launcher ssh masters found; nothing to watch"; exit 1; }
while run_alive; do
  for ok in "$ST"/ok*; do
    [ -e "$ok" ] || continue
    i="${ok##*/ok}"; cfg="$ST/cr$i.cfg"
    ssh -F "$cfg" -S "$SOCK/cr$i.sock" -O check "cr$i" >/dev/null 2>&1 && continue
    run_alive || break 2                          # the launcher is cleaning up: do not reopen anything
    case " $GONE " in *" $i "*) continue ;; esac
    now="$(rt_id "$i")"; for k in 1 2; do [ -n "$now" ] && break; sleep 10; now="$(rt_id "$i")"; done   # not on one blip
    if [ -z "$now" ] || { [ -n "${RID[$i]}" ] && [ "$now" != "${RID[$i]}" ]; }; then
      echo "[reconnect] $(date -u +%T) cr$i: runtime ended (was ${RID[$i]:-?}, now ${now:-none}); NOT reconnecting: the run's watchdog and --resume pass take over"
      GONE="$GONE $i"; continue
    fi
    echo "[reconnect] $(date -u +%T) cr$i: tunnel gone; reconnecting"
    fw=""; for j in $(seq 1 "$NPROC"); do p=$((9000 + i*10 + j)); fw="$fw -L $p:127.0.0.1:$p"; done
    # shellcheck disable=SC2086
    if ssh -F "$cfg" -fNM -S "$SOCK/cr$i.sock" -R "$SPORT:127.0.0.1:$SPORT" $fw -o ExitOnForwardFailure=yes "cr$i" </dev/null >/dev/null 2>&1; then
      ssh -F "$cfg" -S "$SOCK/cr$i.sock" "cr$i" "pkill -f '[d]ask worker' 2>/dev/null; true" </dev/null
      for j in $(seq 1 "$NPROC"); do p=$((9000 + i*10 + j))
        ssh -F "$cfg" -S "$SOCK/cr$i.sock" "cr$i" "nohup dask worker tcp://127.0.0.1:$SPORT --listen-address tcp://127.0.0.1:$p --contact-address tcp://127.0.0.1:$p --nthreads $NTHREADS --nworkers 1 --memory-limit $MEMLIM --name cr${i}w${j} --no-dashboard >/tmp/w$j.log 2>&1 </dev/null & disown" </dev/null
      done
      echo "[reconnect] $(date -u +%T) cr$i: tunnel and $NPROC workers restarted"
    else
      echo "[reconnect] $(date -u +%T) cr$i: reconnect failed (runtime gone?); will retry"
    fi
  done
  sleep "$INTERVAL"
done
echo "[reconnect] $(date -u +%T) run over; exiting"
