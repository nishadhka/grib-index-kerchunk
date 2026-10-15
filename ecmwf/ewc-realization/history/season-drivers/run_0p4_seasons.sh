#!/bin/bash
# Realize the 2023 seasons from the `0p4` era, newest first.
#
#   tmux new-session -d -s p04 ./run_0p4_seasons.sh
#   tail -f run_0p4_seasons.log
#
# THIS BUILDS A DIFFERENT DATASET FROM THE 0.25 DEG SEASONS. It is not another
# slice of the same corpus and it will not concatenate with one:
#
#   grid       0.4 deg, 201 x 164   (the others are 0.25 deg, 321 x 261)
#   channels   36                   (the others are 38)
#   west edge  14.8E                (the others are 15.0E)
#
# Each of those has a reason, and none is a choice:
#
#   `0p4` is ECMWF's 0.4 deg stream, 451x900 global, running 2023-01-18 to
#   2024-02-28. It carries 19 variables and has neither `w` nor CAPE, so the
#   convective channels cannot exist here -- 36, not 38. is_convective_era()
#   returns False for it and build_corpus refuses --channels 38 outright.
#
#   15.0E is NOT a point on a 0.4 deg grid: the axis runs -180 + 0.4k, and
#   15.0 needs k = 487.5. Asking for slice(15.0, 80.0) silently returns the
#   15.2 edge and a 163-wide box. 14.8 is on the grid; so are 40.0, -40.0 and
#   80.0. frisky_daily_dag.grid_for() holds this per era so no caller has to
#   remember it.
#
# Consumers read these separately from the 0.25 deg stores and regrid if they
# need one array. Do not try to concat them.
#
# Measured on a single-date test build (2023-09-01, 2026-09-02):
#   6.1 min/date at 331.9 msg/s -- about twice the 49r1 rate, because a 0p4
#   message is a quarter the size. 6.62 GB stored per date against 16.8.
set -u

cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization
LOG=run_0p4_seasons.log
MARKER="supervisor: build_corpus exited 0"

say() { echo "$(date -u '+%Y-%m-%d %H:%M:%S UTC')  $*" | tee -a "$LOG"; }

# sink                            start        days  era
SEASONS=(
  "ea-swio/v3-0p4-sond2023|2023-09-01|122|0p4"
  "ea-swio/v3-0p4-jja2023|2023-06-01|92|0p4"
  "ea-swio/v3-0p4-mam2023|2023-03-01|92|0p4"
  # JF 2024 belongs HERE, not in the 0.25 deg set. 2024-01-01..02-28 is 0p4
  # (49r1 starts 2024-02-29), so it cannot carry `w`/CAPE and cannot share the
  # 0.25 deg grid -- which is why run_jf_seasons.sh excludes it. It is fully
  # available in the 0p4 source (59/59 dates) and completes this track, which
  # then spans 2023-01-18 .. 2024-02-28 and ends exactly where 49r1 begins.
  "ea-swio/v3-0p4-jf2024|2024-01-01|59|0p4"
)

say "=== 0p4 at 36 channels, 201x164: ${#SEASONS[@]} seasons, 365 dates, ~2.4 TB ==="
say "    separate dataset from the 0.25 deg stores -- see header, do not concat"

for entry in "${SEASONS[@]}"; do
    IFS='|' read -r SINK START DAYS ERA <<< "$entry"
    SLOG="build_corpus_$(echo "$SINK" | tr '/' '_').log"

    if [ -f "$SLOG" ] && grep -q "$MARKER" "$SLOG"; then
        say "SKIP  $SINK -- already complete"
        continue
    fi

    say "START $SINK  $START +${DAYS}d  era=$ERA  36 channels"
    ./run_corpus_supervised.sh "$SINK" "$START" "$DAYS" "$ERA" 65 36
    rc=$?

    if [ $rc -ne 0 ] || ! grep -q "$MARKER" "$SLOG"; then
        say "ABORT $SINK exited $rc without a success marker."
        say "      Remaining seasons NOT started. Re-run this script to resume:"
        say "      it skips seasons carrying the marker, and --resume repairs"
        say "      any date committed with holes."
        exit 1
    fi
    say "DONE  $SINK"
done

say "=== 0p4 2023 seasons complete ==="
say "verify:  manifest scan (36 x dates x 65 chunks) + check_geolocation.py per store"
say "then mirror to source.coop, reconcile, and only then purge Ceph"
