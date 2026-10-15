#!/bin/bash
# Realize the January-February seasons at 38 channels, 40N-40S / 15E-80E.
#
#   tmux new-session -d -s jf ./run_jf_seasons.sh
#   tmux attach -t jf                   # Ctrl-b d to detach
#   tail -f run_jf_seasons.log
#
# 38 channels, not 36. As of 2026-08-22 frisky_daily_dag.py carries `w700` and
# `cape` in CHANNELS, so a season is built complete in one pass instead of 36
# plus an append_channels.py run afterwards. CAPE is stored under one name
# across the ECMWF rename -- `cape` before 2025-01-01, `mucape` from it -- which
# _resolve_var() handles per date, so neither JF season here needs special care.
#
# JF 2024 IS NOT IN THIS LIST, and cannot be, at this grid. The 49r1 era begins
# 2024-02-29, so 2024-01-01..02-28 lives in `0p4`: a 0.4 deg grid of 451x900
# with no `w` and no CAPE at all. Two independent blockers --
#
#   grid      slice(40,-40) x slice(15,80) on 0.4 deg yields 201x163, not the
#             321x261 the store schema fixes. 15.0E is not even a 0p4 grid
#             point (they fall on 15.2). The DAG selects by label and does not
#             interpolate, deliberately -- see frisky_daily_dag.py:92.
#   channels  0p4 has neither `w` nor `cape`/`mucape`, so 36 is its ceiling.
#
# So JF 2024 is a separate decision, not a fourth line here: either skip it,
# or build it as its own 0p4-native 201x163 36-channel store and regrid
# downstream. Do not "fix" it by loosening the slice -- that silently returns
# the wrong box, which is exactly the failure that cost 3.3 TB in August.
#
# Each season runs under run_corpus_supervised.sh, which retries with --resume
# up to 10 times. This driver refuses to start a season if the previous one did
# not leave its success marker, so a failure stops the line instead of quietly
# building the rest on a broken foundation.
set -u

cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization
LOG=run_jf_seasons.log
MARKER="supervisor: build_corpus exited 0"

say() { echo "$(date -u '+%Y-%m-%d %H:%M:%S UTC')  $*" | tee -a "$LOG"; }

# sink                        start        days  era
# 59 days = Jan 31 + Feb 28. Neither 2025 nor 2026 is a leap year.
SEASONS=(
  "ea-swio/v3-49r1-jf2026|2026-01-01|59|49r1"
  "ea-swio/v3-49r1-jf2025|2025-01-01|59|49r1"
)

say "=== JF at 38 channels: ${#SEASONS[@]} seasons, 118 dates ==="
say "    JF 2024 excluded -- 0p4 era, 0.4 deg grid, no w/CAPE. See header."

# Ceph headroom. The four v3 MAM stores were 4,898 GB against a 5 TB limit and
# had to go before this could start; ~16 GB/date x 118 is another ~1.9 TB.
say "    free space check:"
/var/lib/nishadhka/grib-index-kerchunk/icechunk-dask-frisky/.venv/bin/python - <<'PY' 2>&1 | tee -a "$LOG"
import boto3
from botocore.config import Config
ce = dict(l.strip().split("=", 1) for l in open("../.env")
          if "=" in l and not l.strip().startswith("#"))
c = boto3.client("s3", endpoint_url="https://object-store.os-api.cci1.ecmwf.int",
                 aws_access_key_id=ce["AK"], aws_secret_access_key=ce["SK"],
                 region_name="RegionOne", config=Config(max_pool_connections=8))
n = sz = 0
for pg in c.get_paginator("list_objects_v2").paginate(Bucket="must-icechunk"):
    for o in pg.get("Contents", []):
        n += 1; sz += o["Size"]
print(f"      must-icechunk holds {n:,} objects, {sz/1e12:.2f} TB of 5 TB")
if sz / 1e12 > 3.0:
    raise SystemExit("      ABORT: under 2 TB free; JF needs ~1.9 TB")
PY
[ ${PIPESTATUS[0]:-0} -eq 0 ] || { say "ABORT: not enough free space on Ceph"; exit 1; }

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

say "=== JF complete ==="
say "verify:  for p in v3-49r1-jf2026 v3-49r1-jf2025; do"
say "           \$P check_chunks.py      --prefix ea-swio/\$p --env .env"
say "           \$P check_geolocation.py --prefix ea-swio/\$p --env .env"
say "         done"
say "then mirror to source.coop with mirror_delta.sh before deleting anything."
