#!/bin/bash
# Build the d2m (2 m dew point) companion stores, one per 0.25 deg season.
#
#   tmux new-session -d -s d2m ./run_d2m_seasons.sh
#   tail -f run_d2m_seasons.log
#
# WHY A COMPANION STORE, not an append. The realized seasons live only on
# source.coop now, and the write happens on the workers inside the Frisky DAG.
# Workers hold long-lived Ceph AK/SK; they do NOT hold source.coop STS, which is
# 12 h and would expire mid-run. So: build the new channel into a fresh Ceph
# store, mirror it, and let consumers combine on read:
#
#     xr.merge([season, season_d2m])       # 38 + 1 -> 39 channels
#
# Validated on 50r1-mam2026-tail: all five coordinates identical to the parent,
# merge yields 39 vars, and d2m <= t2m everywhere -- which is physics, so it
# confirms decode, georeferencing and date/step alignment in one check.
#
# 0p4 IS ABSENT from this list. `2d` is not among its 19 variables, so the four
# 0.4 deg seasons can never carry it -- has_dewpoint() returns False for them
# and build_corpus would refuse.
#
# mam2024 starts 2024-03-06, not 03-01: `2d` appears with the 83 -> 102 field
# change, the same boundary that limits w700/cape to 87/92 in that season.
set -u
cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization
LOG=run_d2m_seasons.log
P=${P:-.venv/bin/python}   # override: P=/path/to/venv/bin/python
say(){ echo "$(date -u '+%Y-%m-%d %H:%M:%S UTC')  $*" | tee -a "$LOG"; }

# sink suffix                     start        days  era     (parent season)
SEASONS=(
  "49r1-mam2024|2024-03-06|87|49r1"
  "49r1-mam2025|2025-03-01|92|49r1"
  "49r1-mam2026|2026-03-01|73|49r1"
  "49r1-jja2024|2024-06-01|92|49r1"
  "49r1-jja2025|2025-06-01|92|49r1"
  "50r1-jja2026|2026-06-01|33|50r1"
  "50r1-jja2026-tail|2026-07-04|51|50r1"
  "49r1-sond2024|2024-09-01|122|49r1"
  "49r1-sond2025|2025-09-01|122|49r1"
  "49r1-jf2025|2025-01-01|59|49r1"
  "49r1-jf2026|2026-01-01|59|49r1"
)

say "=== d2m companion stores: ${#SEASONS[@]} seasons, 882 dates, ~360 GB ==="
for entry in "${SEASONS[@]}"; do
    IFS='|' read -r SUB START DAYS ERA <<< "$entry"
    SINK="ea-swio/v3-${SUB}-d2m"
    SLOG="d2m_${SUB}.log"
    if [ -f "$SLOG" ] && grep -q "available dates in" "$SLOG"; then
        say "SKIP  $SINK -- already built"; continue
    fi
    say "START $SINK  $START +${DAYS}d  era=$ERA"
    "$P" -u build_corpus.py --sink "$SINK" --era "$ERA" --start "$START" \
        --days "$DAYS" --vars d2m --members 51 --steps 65 --env .env \
        > "$SLOG" 2>&1
    rc=$?
    n=$(grep -cE '^\[.*msg/s' "$SLOG")
    say "DONE  $SINK  rc=$rc  $n dates written"
done
say "=== d2m build complete ==="
