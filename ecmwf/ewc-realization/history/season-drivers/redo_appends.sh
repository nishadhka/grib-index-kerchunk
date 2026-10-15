#!/bin/bash
set -u
cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization
P=${P:-.venv/bin/python}   # override: P=/path/to/venv/bin/python
L=append_redo.log
say(){ echo "$(date -u '+%H:%M:%S')  $*" | tee -a "$L"; }
for e in "ea-swio/v3-49r1-mam2024|2024-03-01|92" "ea-swio/v3-49r1-mam2026|2026-03-01|73"; do
  IFS='|' read -r S ST D <<< "$e"
  say "START $S"
  "$P" -u append_channels.py --sink "$S" --era 49r1 --start "$ST" --days "$D" \
       --env .env --pause 15 >> "$L" 2>&1 && say "DONE $S" || { say "ABORT $S"; exit 1; }
done
say "=== redo complete ==="
