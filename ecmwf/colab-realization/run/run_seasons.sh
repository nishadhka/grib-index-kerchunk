#!/usr/bin/env bash
# Realize several season stores one after another into forecasts/ecmwf-ifs-0p25-earth-realized/<era>-<season>, and
# check (with retries) + publish each in the background while the next one realizes.
#
#   ./run_seasons.sh 49r1-jf2025 49r1-mam2025 49r1-jja2025 49r1-sond2025
#
# Per season <s>: dates from dates_<s>.txt; local virtual store ~/stores/vd-<s> (built beforehand; the queue waits until
# it holds every date); virtual store on source.coop forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_<s>; realized store
# forecasts/ecmwf-ifs-0p25-earth-realized/<s>. run_multiday.sh runs with ROTATE=1 (credential rotation), CHECKS=0, and
# a long RUN_TIMEOUT; its reconnect watcher, watchdog and --resume pass are on as always. Then:
#   - the season must end with "incomplete: none", or the queue STOPS (fix it with RESUME=1, then restart the queue
#     with the remaining seasons);
#   - check_dates.sh runs in the background (PAR 3, 3 tries; EWC=1 for JJA 2025) and publishes main only if every
#     date passes.
# Only one launch at a time: Colab allows 5 runtimes and each launch uses all 5.
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"; cd "$HERE" || exit 1
VENV="${VENV:-$HOME/venvs/realvenv}"; KEY="${KEY:-$HOME/.ssh/colab_only}"
log() { echo "[seasons] $(date -u +%T) $*"; }
local_dates() {   # dates in the virtual store over its era groups (49r1/00z, 50r1/00z): the local copy if it is here,
                  # else the one already on source.coop (uploaded and verified, local copy removed); 0 if neither yet
  "$VENV/bin/python" -c "
import os, sys, icechunk as ic, zarr
n = 0
try:
    if os.path.isdir(sys.argv[1]):
        r = ic.Repository.open(ic.local_filesystem_storage(sys.argv[1]))
    else:
        name = os.path.basename(sys.argv[1].rstrip('/'))[3:]          # vd-<season> -> <season>
        r = ic.Repository.open(ic.s3_storage(bucket='e4drr-project', prefix='forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_' + name,
                               endpoint_url='https://data.source.coop', region='us-east-1', force_path_style=True,
                               anonymous=True, from_env=False))
    g = zarr.open_group(r.readonly_session(branch='main').store, mode='r')
    for era in ('49r1', '50r1'):
        try:
            n += g[era + '/00z']['time'].shape[0]
        except KeyError:
            pass
except Exception:
    n = 0
print(n)" "$1" 2>/dev/null | tail -1
}
for s in "$@"; do
  DF="dates_$s.txt"; [ -f "$DF" ] || { log "$DF missing; stopping"; exit 1; }
  N=$(grep -vc '^#' "$DF"); VDL="$HOME/stores/vd-$s"
  log "$s: $N dates; waiting for the local virtual store ($VDL)"
  until [ "$(local_dates "$VDL")" = "$N" ]; do sleep 120; done
  log "$s: virtual store has all $N dates; waiting for Colab and :18786 to be free"
  until [ "$(colab --auth oauth2 usage </dev/null 2>&1 | grep -o 'Active assignments: [0-9]*' | grep -o '[0-9]*$')" = 0 ] \
        && ! ss -Hltn "sport = :18786" 2>/dev/null | grep -q . && ! pgrep -f "[r]un_multiday.sh" >/dev/null; do sleep 120; done
  before=$(ls -d multiday_2*/ 2>/dev/null | sort | tail -1)
  log "$s: launching"
  ROTATE=1 CHECKS=0 RUN_TIMEOUT="${RUN_TIMEOUT:-100000}" KEY="$KEY" VENV="$VENV" VD_LOCAL="$VDL" \
    VD="forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_$s" OUT="forecasts/ecmwf-ifs-0p25-earth-realized/$s" \
    DATES="$(grep -v '^#' "$DF" | paste -sd,)" ./run_multiday.sh > "multiday_$s.out" 2>&1
  rd=$(ls -d multiday_2*/ 2>/dev/null | sort | tail -1)
  [ "$rd" != "$before" ] || { log "$s: no new run folder (launch failed before realizing; see multiday_$s.out); stopping"; exit 1; }
  last=$(ls -t "$rd"run_resume.log "$rd"run.log 2>/dev/null | head -1)
  summary=$(sed 's/\x1b\[[0-9;]*[a-zA-Z]//g' "$last" | grep "committed this run" | tail -1)
  if ! echo "$summary" | grep -q "incomplete: none"; then
    log "$s: NOT complete ($(echo "$summary" | grep -o 'incomplete: .*' | cut -c1-120)); stopping the queue"; exit 1
  fi
  log "$s: realized, incomplete: none ($(echo "$summary" | grep -o 'work [0-9.]* min'))"
  ewc=""; [ "$s" = 49r1-jja2025 ] && ewc=1
  SINK="forecasts/ecmwf-ifs-0p25-earth-realized/$s" VD="forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_$s" DATES_FILE="$DF" \
    LOG="${rd%/}" PAR=3 TRIES=3 PUBLISH=1 EWC="$ewc" nohup ./check_dates.sh > "check_$s.out" 2>&1 &
  log "$s: checks + publish started in the background (run/check_$s.out)"
done
log "all seasons realized: $*"
