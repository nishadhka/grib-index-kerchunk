#!/bin/bash
set -u
cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization
set -a; . ./.env; set +a          # source.coop STS
P=${P:-.venv/bin/python}   # override: P=/path/to/venv/bin/python
L=mirror_delta.log; R=forecasts/ecmwf-ifs-ea-swio-realized-v3
say(){ echo "$(date -u '+%H:%M:%S')  $*" | tee -a "$L"; }
for e in "ea-swio/v3-49r1-mam2024|49r1-mam2024" \
         "ea-swio/v3-49r1-mam2026|49r1-mam2026" \
         "ea-swio/v3-49r1-mam2025|49r1-mam2025" \
         "ea-swio/v3-50r1-mam2026-tail|50r1-mam2026-tail"; do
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
say "=== delta mirror complete ==="
