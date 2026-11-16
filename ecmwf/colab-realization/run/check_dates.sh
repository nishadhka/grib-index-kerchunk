#!/usr/bin/env bash
# Per-date checks of a realized store, re-runnable, with retries; publish only if EVERY date passes.
#
#   SINK=forecasts/ecmwf-ifs-0p25-earth-realized/<store> VD=forecasts/<virtual store> DATES_FILE=dates_<...>.txt \
#   LOG=<dir> [PAR=3] [TRIES=3] [PUBLISH=1] ./check_dates.sh
#
# A date whose check log in $LOG already has a PASS result is skipped, so a re-run only does what is left. A check that
# ends with no result line (a read stalled: "minimum throughput ... 0 B/s", or the 30 min timeout) is retried up to
# TRIES times; a check that ends with PROBLEM(S) is a real finding and is not retried. With PUBLISH=1, `main` is moved
# to the checked staging snapshot only when all dates have a PASS result.
# Why: on 2026-11-09 source.coop reads slowed and stalled; run_multiday.sh's checks have no retry and 19 of the first 36
# SOND 2024 dates ended without a result.
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"; cd "$HERE" || exit 1
SINK="${SINK:?}"; VD="${VD:?}"; DATES_FILE="${DATES_FILE:?}"; LOG="${LOG:?}"; PAR="${PAR:-3}"; TRIES="${TRIES:-3}"
VENV="${VENV:-$HOME/venvs/realvenv}"; mkdir -p "$LOG"
DATES=$(grep -v '^#' "$DATES_FILE")
passed() { grep -q "^result: [0-9]*/[0-9]* fields equal; PASS" "$LOG/check_vs_virtual_$1.log" 2>/dev/null; }
problem() { grep -q "^result: .*PROBLEM" "$LOG/check_vs_virtual_$1.log" 2>/dev/null; }
check() {
  RG_ASYNC_CONC=8 timeout 1800 "$VENV/bin/python" check_global.py --sink "sc:$SINK" --source "sc:$VD" --date "$1" \
    --era-group auto --samples 40 > "$LOG/check_vs_virtual_$1.log" 2>&1
}
for try in $(seq 1 "$TRIES"); do
  todo=$(for d in $DATES; do passed "$d" || problem "$d" || echo "$d"; done)
  [ -z "$todo" ] && break
  echo "[check] $(date -u +%T) round $try: $(echo $todo | wc -w) date(s) to check, $PAR at a time"
  for d in $todo; do
    while [ "$(jobs -rp | wc -l)" -ge "$PAR" ]; do sleep 5; done
    check "$d" &
  done
  wait
done
# EWC=1: also compare the dates the EWC store covers (JJA 2025) with it, bit for bit. Informational: it does not gate
# publishing (a stalled read there must not block a store whose own checks all pass).
if [ "${EWC:-}" = 1 ]; then
  for d in $DATES; do
    case "$d" in 2025-0[678]-*) ;; *) continue ;; esac
    grep -q "^RESULT: PASS" "$LOG/compare_vs_ewc_$d.log" 2>/dev/null && continue
    while [ "$(jobs -rp | wc -l)" -ge "$PAR" ]; do sleep 5; done
    RG_ASYNC_CONC=8 timeout 2400 "$VENV/bin/python" compare_with_frisky.py --date "$d" --ours "sc:$SINK" --branch staging \
      --frisky forecasts/ecmwf-ifs-ea-swio-realized-v3/49r1-jja2025 --steps-per-channel 3 > "$LOG/compare_vs_ewc_$d.log" 2>&1 &
  done
  wait
  e_n=$(ls "$LOG"/compare_vs_ewc_*.log 2>/dev/null | wc -l); e_p=$(grep -l "^RESULT: PASS" "$LOG"/compare_vs_ewc_*.log 2>/dev/null | wc -l)
  echo "[check] EWC comparison (informational): $e_p of $e_n dates bit-for-bit PASS"
fi
n=$(echo $DATES | wc -w); p=0; bad=""; none=""
for d in $DATES; do
  if passed "$d"; then p=$((p + 1)); elif problem "$d"; then bad="$bad $d"; else none="$none $d"; fi
done
echo "[check] $(date -u +%T) $p of $n dates PASS"
[ -n "$bad" ] && echo "[check] PROBLEM(S) on:$bad"
[ -n "$none" ] && echo "[check] still no result after $TRIES tries:$none"
grep -h "^result" "$LOG"/check_vs_virtual_*.log 2>/dev/null | sed -E 's/\(open-data gaps, empty in the source too: ([^)]*)\)/[gaps: \1]/' \
  | sort | uniq -c | sort -rn | sed 's/^/[check]   /'
if [ "${PUBLISH:-}" = 1 ]; then
  if [ "$p" = "$n" ]; then
    first=$(echo $DATES | cut -d' ' -f1)
    eval "$(source-coop creds --format env 2>/dev/null)"
    RG_ASYNC_CONC=8 timeout 1800 "$VENV/bin/python" check_global.py --sink "sc:$SINK" --source "sc:$VD" --date "$first" \
      --era-group auto --samples 40 --publish > "$LOG/publish.log" 2>&1
    rc=$?; unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
    if [ $rc = 0 ] && grep -q "main now points" "$LOG/publish.log"; then
      echo "[check] PUBLISHED: $(grep 'main now points' "$LOG/publish.log")"
    else
      echo "[check] publish FAILED (exit $rc); main not moved; see $LOG/publish.log"
    fi
  else
    echo "[check] NOT publishing: $p of $n dates PASS (all must)"
  fi
fi
