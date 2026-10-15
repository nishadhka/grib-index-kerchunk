#!/bin/bash
# Realize the June-July-August seasons at 38 channels, 40N-40S / 15E-80E,
# newest first: 2026, then 2025, then 2024.
#
#   tmux new-session -d -s jja ./run_jja_seasons.sh
#   tmux attach -t jja                  # Ctrl-b d to detach
#   tail -f run_jja_seasons.log
#
# JJA 2026 IS ONLY 33 DAYS, and that is an upstream limit, not a choice. The
# virtual source store `ecmwf_ifs_ens_aws_s3_icechunk_vd` ends at 2026-07-03
# (checked 2026-08-23; it is the only IFS ensemble virtual store published).
# So of the 92 days in JJA 2026 the source holds 2026-06-01..2026-07-03 and
# nothing after. 2026-07-04..2026-08-31 is 59 days that do not exist to read.
#
# The store is therefore sized to 33 days, NOT to 92. This matters: a realized
# store preallocates its `time` axis at creation, so a 92-day axis with 33 days
# written does not read back as absent -- `.sel(time=...)` finds the date and
# returns all-NaN with nothing to signal why. That is the exact failure
# CEPH_DELETION_AND_JF_PLAN.md documents. Sizing to what exists keeps the store
# honest about its own extent.
#
# When the upstream store is extended past 2026-07-03, realize the remainder as
# a SECOND store and concat on read, the same split already used for
# mam2026 / mam2026-tail:
#
#   ./run_corpus_supervised.sh ea-swio/v3-50r1-jja2026-tail 2026-07-04 <n> 50r1 65 38
#   xr.concat([a, b], dim="time")
#
# An earlier note here claimed 50r1 reads ~4x slower than 49r1 (41.7 vs 163
# msg/s). This run contradicts it: 2026-06-01 built at 176.5 msg/s, 713s, which
# is full 49r1-class speed. That 41.7 was measured on a cluster that had been up
# for days and was also returning 67 msg/s on 49r1 -- it was degradation, not an
# era property. Restart before measuring anything; see CLUSTER_RESTART_ROUTINE.md.
#
# Each season runs under run_corpus_supervised.sh, which retries with --resume
# up to 10 times. This driver refuses to start a season if the previous one did
# not leave its success marker, so a failure stops the line instead of quietly
# building the rest on a broken foundation.
set -u

cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization
LOG=run_jja_seasons.log
MARKER="supervisor: build_corpus exited 0"

say() { echo "$(date -u '+%Y-%m-%d %H:%M:%S UTC')  $*" | tee -a "$LOG"; }

# sink                            start        days  era
SEASONS=(
  "ea-swio/v3-50r1-jja2026|2026-06-01|33|50r1"
  "ea-swio/v3-49r1-jja2025|2025-06-01|92|49r1"
  "ea-swio/v3-49r1-jja2024|2024-06-01|92|49r1"
)

say "=== JJA at 38 channels: ${#SEASONS[@]} seasons, 217 dates, ~3.4 TB ==="
say "    JJA 2026 is 33 days, not 92 -- the source store ends 2026-07-03."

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

say "=== JJA seasons complete ==="
say "verify:  for p in v3-50r1-jja2026 v3-49r1-jja2025 v3-49r1-jja2024; do"
say "           \$P check_chunks.py      --prefix ea-swio/\$p --env .env"
say "           \$P check_geolocation.py --prefix ea-swio/\$p --env .env"
say "         done"
