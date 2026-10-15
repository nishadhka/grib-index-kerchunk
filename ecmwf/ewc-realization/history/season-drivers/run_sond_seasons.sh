#!/bin/bash
# Realize the September-December seasons at 38 channels, 40N-40S / 15E-80E,
# newest first: SOND 2025, then SOND 2024.
#
#   tmux new-session -d -s sond ./run_sond_seasons.sh
#   tmux attach -t sond                 # Ctrl-b d to detach
#   tail -f run_sond_seasons.log
#
# Both seasons are 122 dates and lie wholly inside `49r1` (2024-02-29 ..
# 2026-05-12), so neither needs a tail store and neither straddles an era.
#
# SOND 2024 DOES straddle the CAPE rename, and it is the first season built here
# that does. ECMWF switched `cape` -> `mucape` on 2024-11-13, so 2024-09-01..11-12
# read one name and 2024-11-13..12-31 the other. frisky_daily_dag._resolve_var
# handles it per date; both are stored under the single output name `cape`, so
# the season is one continuous channel.
#
# That constant said 2025-01-01 until 2026-08-27 and was wrong by seven weeks.
# Under the old value the last 49 dates of this season would have resolved to
# `cape`, found nothing, and written an all-NaN channel WITHOUT FAILING -- an
# unwritten chunk reads as NaN, it does not raise. Caught by decoding a boundary
# date before starting rather than by reading the code. Probe before a long run.
#
# Sizing: 244 dates x 16.93 GB = ~4.13 TB, against a 5 TB bucket that is empty
# at launch, so peak leaves ~870 GB. Tighter than the JJA run; if a third season
# is ever appended here, mirror and purge the first before starting it.
#
# Each season runs under run_corpus_supervised.sh, which retries with --resume
# up to 10 times. This driver refuses to start a season if the previous one did
# not leave its success marker.
set -u

cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization
LOG=run_sond_seasons.log
MARKER="supervisor: build_corpus exited 0"

say() { echo "$(date -u '+%Y-%m-%d %H:%M:%S UTC')  $*" | tee -a "$LOG"; }

# sink                             start        days  era
SEASONS=(
  "ea-swio/v3-49r1-sond2025|2025-09-01|122|49r1"
  "ea-swio/v3-49r1-sond2024|2024-09-01|122|49r1"
)

say "=== SOND at 38 channels: ${#SEASONS[@]} seasons, 244 dates, ~4.13 TB ==="
say "    SOND 2024 straddles the CAPE rename at 2024-11-13 (cape -> mucape)."

for entry in "${SEASONS[@]}"; do
    IFS='|' read -r SINK START DAYS ERA <<< "$entry"
    SLOG="build_corpus_$(echo "$SINK" | tr '/' '_').log"

    if [ -f "$SLOG" ] && grep -q "$MARKER" "$SLOG"; then
        say "SKIP  $SINK -- already complete"
        continue
    fi

    say "START $SINK  $START +${DAYS}d  era=$ERA  38 channels"
    ./run_corpus_supervised.sh "$SINK" "$START" "$DAYS" "$ERA" 65 38
    rc=$?

    if [ $rc -ne 0 ] || ! grep -q "$MARKER" "$SLOG"; then
        say "ABORT $SINK exited $rc without a success marker."
        say "      Remaining seasons NOT started. Fix, then re-run this script:"
        say "      it skips seasons that already carry the marker and resumes"
        say "      the one that failed from its commit log."
        exit 1
    fi
    say "DONE  $SINK"
done

say "=== SOND seasons complete ==="
say "verify:  manifest scan (chunk_coordinates) + check_geolocation.py per store"
say "then mirror to source.coop, reconcile, and only then purge Ceph"
