#!/bin/bash
# Append w700 + cape to the remaining stores. --resume throughout, so an
# interrupted store restarts instead of being blocked by the clash guard.
# --pause 15: an append writes 130 blocks/date against the build's 2,340, so a
# 45 s retry pause dominates the date rather than amortising across it.
set -u
cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization
P=${P:-.venv/bin/python}   # override: P=/path/to/venv/bin/python
LOG=append_all.log
say(){ echo "$(date -u '+%Y-%m-%d %H:%M:%S UTC')  $*" | tee -a "$LOG"; }
for e in "ea-swio/v3-49r1-mam2024|49r1|2024-03-01|92" \
         "ea-swio/v3-49r1-mam2025|49r1|2025-03-01|92"; do
  IFS='|' read -r S ERA ST D <<< "$e"
  for try in 1 2 3; do
    say "START $S (attempt $try)"
    "$P" -u append_channels.py --sink "$S" --era "$ERA" --start "$ST" --days "$D" \
         --env .env --resume --pause 15 >> "$LOG" 2>&1 && { say "DONE $S"; break; }
    say "attempt $try failed; retrying with --resume"
    [ $try -eq 3 ] && { say "ABORT $S"; exit 1; }
    sleep 60
  done
done
say "=== all appends complete ==="
