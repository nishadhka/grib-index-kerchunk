#!/usr/bin/env bash
# Several consecutive dates in ONE Colab run (the 3-date test of 2026-11-05, 09_EXPERIMENT_RESULTS.md):
#   1. upload a local multi-date virtual store to source.coop and read it back anonymously
#   2. realize all dates on NVM high-mem runtimes (run_colab_day.sh with EXTRA="--days N"); one automatic --resume pass
#   3. verify every date: random windows vs the virtual store (check_global.py) and the EA-SWIO box vs the EWC store
#
# Build the virtual store first, one date at a time into the same directory (the builder grows the time axis):
#   for d in 20250604 20250605 20250606; do ../../gcs-source/index_to_icechunk.py --date $d --run 00 --soil-layers --verify 12 --store $VD_LOCAL; done
#
#   KEY=<ed25519 key> VENV=<realvenv> VD_LOCAL=<local vd dir> VD=forecasts/<vd name> OUT=forecasts/<realized name> \
#   DATE=2025-06-04 DAYS=3 ./run_multiday.sh
# or, for dates with gaps (and across eras: ERA_GROUP=auto, the default with DATES, picks 49r1/50r1 per date):
#   ... DATES=2024-03-05,2025-06-06,2026-10-31 ./run_multiday.sh
# Credentials: run after `source-coop login --duration 12h`; they are loaded here into this process only, never printed.
# RUN_TIMEOUT=<s> per pass (default 39600 = 11 h; Colab ends a runtime after ~12 h, and the run then stops by itself:
# realize_global.py's watchdog exits 2 after 10 min without workers, and the --resume pass starts new runtimes).
# RESUME=1 continues a store whose staging schema already holds these dates (skips committed (date, channel)s).
# OUT must be a NEW store, or one whose staging schema holds these dates: realize_global.py refuses to overwrite a schema
# without --recreate. The host must not sleep while it runs (a suspend drops every ssh tunnel; recover with the --resume pass).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
KEY="${KEY:?}"; VENV="${VENV:?}"; VD_LOCAL="${VD_LOCAL:?}"; VD="${VD:?}"; OUT="${OUT:?}"; DATES="${DATES:-}"; DAYS="${DAYS:-3}"; ERA_GROUP="${ERA_GROUP:-$([ -n "$DATES" ] && echo auto || echo 49r1/00z)}"
if [ -n "$DATES" ]; then DATE="${DATES%%,*}"; DLIST="${DATES//,/ }"; NDATES=$(echo $DLIST | wc -w); SEL="--dates $DATES"
else DATE="${DATE:?set DATE or DATES}"; DLIST=$(for k in $(seq 0 $((DAYS - 1))); do date -d "$DATE + $k day" +%F; done); NDATES=$DAYS; SEL="--days $DAYS"; fi
M="${M:-$HERE/../../0p1/realize-0p1/mirror_local_to_source_coop.py}"
EWC="${EWC:-forecasts/ecmwf-ifs-ea-swio-realized-v3/49r1-jja2025}"
LOG="${LOG:-$HERE/multiday_$(date +%Y%m%d_%H%M)}"; mkdir -p "$LOG"
cd "$HERE" || exit 1

eval "$(source-coop creds --format env 2>/dev/null)"; [ -n "${AWS_SESSION_TOKEN:-}" ] || { echo "no credentials (source-coop login)"; exit 1; }
# `creds` refreshes only EXPIRED credentials, so it can hand out ones with little time left: on 2026-11-05 a launch got
# 9-hour-old ones, they expired 3 h in, and every write failed from then on. The launch keeps the ones it starts with,
# so refuse unless they outlast the run (~15 min per date + 1 h; NEED_H overrides).
# ROTATE=1: credential rotation (realize_global.py, RG_ROTATE_CREDS): the client renews them as they expire and the
# workers fetch the new set from our scheduler, so the run is no longer capped by them and the check below is skipped.
if [ "${ROTATE:-}" = 1 ]; then export RG_ROTATE_CREDS=1; NEED_H=0; fi
NEED_H="${NEED_H:-$(( (NDATES + 3) / 4 + 1 ))}"
LEFT_S=$(source-coop creds --format credential-process 2>/dev/null | "$VENV/bin/python" -c "
import json, sys, datetime as d
e = d.datetime.fromisoformat(json.load(sys.stdin)['Expiration'].replace('Z', '+00:00'))
print(int((e - d.datetime.now(d.timezone.utc)).total_seconds()))")
echo "credentials valid for $((LEFT_S / 3600)) h $(( (LEFT_S % 3600) / 60 )) min; this run needs ~${NEED_H} h"
if [ "${LEFT_S:-0}" -lt $((NEED_H * 3600)) ]; then
  echo "credentials expire before the run would end: wait until they expire (creds then refreshes them to 12 h),"
  echo "or log in again (source-coop login --duration 12h), or set NEED_H if fewer dates remain"; exit 1
fi

if [ ! -d "$VD_LOCAL" ]; then
  echo "== no local virtual store at $VD_LOCAL: using the copy already on source.coop ($VD)"
else
echo "== upload virtual store $(date +%T)"
( export AWS_ENDPOINT_URL=https://data.source.coop AWS_DEFAULT_REGION=us-east-1
  timeout 3600 "$VENV/bin/python" "$M" --src "$VD_LOCAL" --dest "$VD" 2>&1 | grep -vE "WARN|^\s*$" | tail -3 )
fi
echo "== read back $(date +%T)"
RG_ASYNC_CONC=8 timeout 600 "$VENV/bin/python" -c "
import realize_global as RG
for g in sorted(set(RG.era_groups('$DLIST'.split(), '$ERA_GROUP').values())):
    ds = RG.open_source('sc:$VD', g); print('remote source dates', g, [str(t)[:10] for t in ds.time.values])" 2>&1 \
  | grep remote || { echo "read-back failed"; exit 1; }

COMMON="NEWFLAGS=--high-mem NVM=${NVM:-5} NPROC=${NPROC:-4} NTHREADS=${NTHREADS:-4} MEMLIM=${MEMLIM:-10GB} RG_CODEC=${RG_CODEC:-zstd1} KEY=$KEY VENV=$VENV DATE=$DATE SOURCE=sc:$VD SINK=sc:$OUT"
echo "== realize $NDATES date(s) from $DATE, start $(date +%T)"
# shellcheck disable=SC2086
env $COMMON EXTRA="$SEL --era-group $ERA_GROUP${RESUME:+ --resume}" timeout "${RUN_TIMEOUT:-39600}" ./run_colab_day.sh run > "$LOG/run.log" 2>&1; RC=$?
cp state/reconnect.log "$LOG/reconnect.log" 2>/dev/null   # run_colab_day.sh overwrites it at every launch
echo "run exit $RC at $(date +%T)"
if [ $RC -ne 0 ] && { [ -n "${RESUME:-}" ] || grep -q "schema committed" "$LOG/run.log"; }; then
  echo "== one --resume pass"
  # shellcheck disable=SC2086
  env $COMMON EXTRA="$SEL --era-group $ERA_GROUP --resume" timeout "${RUN_TIMEOUT:-39600}" ./run_colab_day.sh run > "$LOG/run_resume.log" 2>&1; echo "resume exit $? at $(date +%T)"
  cp state/reconnect.log "$LOG/reconnect_resume.log" 2>/dev/null
fi
cp realize_log.jsonl "$LOG/tasks.jsonl" 2>/dev/null; cp realize_log.jsonl.summary.json "$LOG/summary.json" 2>/dev/null
for f in "$LOG"/run*.log; do echo "== $f"; sed 's/\x1b\[[0-9;]*[a-zA-Z]//g' "$f" | grep -E "healthy|resume:|tasks \(|date 20|repair round|committed this run|!!|Error" | tail -10; done
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

# verification is anonymous; a transient GCS 500 stops check_global.py (it does not retry): rerun that date's check.
# ~8 min per date; CHECK_PAR=<n> checks n dates at once (results are printed in date order at the end of each batch).
check_date() {
  local d=$1
  { echo "== $d vs the virtual store"
    RG_ASYNC_CONC=8 timeout 1800 "$VENV/bin/python" check_global.py --sink "sc:$OUT" --source "sc:$VD" --date "$d" --era-group "$ERA_GROUP" --samples 40 > "$LOG/check_vs_virtual_$d.log" 2>&1
    grep -E "^result|checking|DIFFERENT" "$LOG/check_vs_virtual_$d.log" | head -4
    case "$d" in 2025-0[678]-*)                          # the EWC store covers JJA 2025 only
      echo "== $d vs the EWC store"
      RG_ASYNC_CONC=8 timeout 2400 "$VENV/bin/python" compare_with_frisky.py --date "$d" --ours "sc:$OUT" --branch staging --frisky "$EWC" \
          --steps-per-channel 3 > "$LOG/compare_vs_ewc_$d.log" 2>&1
      grep -E "pairs|channels compared|RESULT|DIFF" "$LOG/compare_vs_ewc_$d.log" | head -4 ;;
    esac; } > "$LOG/summary_$d.txt"
}
# CHECKS=0 skips these (no retries here); run check_dates.sh instead, which retries and can publish (run_seasons.sh does)
[ "${CHECKS:-1}" = 0 ] && DLIST=""
batch=()
for d in $DLIST; do
  check_date "$d" & batch+=("$d")
  if [ ${#batch[@]} -ge "${CHECK_PAR:-1}" ]; then wait; for x in "${batch[@]}"; do cat "$LOG/summary_$x.txt"; done; batch=(); fi
done
wait; for x in "${batch[@]}"; do cat "$LOG/summary_$x.txt"; done
colab --auth oauth2 usage </dev/null 2>&1 | grep -E "balance|Active"
echo "logs in $LOG"
