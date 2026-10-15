#!/bin/bash
# Mirror the JJA stores to source.coop. Same shape as mirror_delta.sh, which
# handled the four MAM stores; kept separate so a JJA re-run does not re-walk
# objects from other seasons.
#
# jja2026 is 33 dates, not 92 -- the source store ends 2026-07-03. See the
# header of run_jja_seasons.sh. When the upstream store is extended, the
# remainder becomes a jja2026-tail store and gets its own line here.
set -u
cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization
set -a; . ./.env; set +a          # source.coop STS -- 12 h, re-issue if expired
P=${P:-.venv/bin/python}   # override: P=/path/to/venv/bin/python
L=mirror_jja.log; R=forecasts/ecmwf-ifs-ea-swio-realized-v3
say(){ echo "$(date -u '+%H:%M:%S')  $*" | tee -a "$L"; }
# Only stores that still exist on Ceph AND are not yet published belong here.
#   50r1-jja2026      published 2026-08-26, Ceph copy deleted -- no source left
#   49r1-jja2025      published 2026-08-26, reconciled MATCH
#   49r1-jja2024      published 2026-08-26, reconciled MATCH
# Listing a published store again is not harmful (the uploader resumes by size
# and would find everything in sync) but it costs a full listing of both sides
# for nothing, so they are removed as they land rather than left to accumulate.
for e in "ea-swio/v3-50r1-jja2026-tail|50r1-jja2026-tail"; do
  IFS='|' read -r S D <<< "$e"
  for try in 1 2 3; do
    say "START $S (attempt $try)"
    "$P" -u mirror_ceph_to_source_coop.py --via-dask tcp://127.0.0.1:8786 --threads 48 \
      --src-prefix "$S" --dest "$R/$D" --env .env >> "$L" 2>&1 \
      && { say "DONE $S"; break; }
    say "attempt $try left errors; retrying"
    [ $try -eq 3 ] && { say "ABORT $S"; exit 1; }
  done
done
say "=== JJA mirror complete ==="
