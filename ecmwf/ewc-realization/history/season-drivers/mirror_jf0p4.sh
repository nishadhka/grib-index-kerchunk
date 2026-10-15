#!/bin/bash
# Mirror the SOND stores to source.coop.
#
#   tmux new-session -d -s mirrorsond ./mirror_sond.sh
#   tail -f mirror_jf0p4.log
#
# CREDENTIALS -- two different services, two different files, do not merge them:
#   ./.env.sourcecoop   source.coop STS  (AWS_*)      sourced here, 12 h lifetime
#   ../.env             Ceph AK/SK                    passed via --env
#
# `./.env` is NOT used: it holds Ceph keys under AWS_* names, and sourcing it
# would export AWS_ENDPOINT_URL=data.source.coop into a process that also reads
# Ceph -- the exact confusion that cost a day on 2026-08-28.
#
# ~4.1 TB at the measured ~430 GB/h is about 9.5 h, inside a 12 h credential but
# not by much. If a token expires mid-run, re-issue and re-run: the uploader
# resumes by size, so nothing already transferred moves twice.
set -u
cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization
set -a; . ./.env.sourcecoop; set +a
P=${P:-.venv/bin/python}   # override: P=/path/to/venv/bin/python

# _dask_shard shells out to the FRISKY venv (/tmp/frisky-ea/.venv), not to the
# dask env -- deliberately, so the pinned dask environment is never polluted.
# That venv is on /tmp, which the VM reboot of 2026-08-29 wiped, and
# deploy_workers.py rebuilt it from PACKAGES, which did not list boto3. Result:
# every shard died with ModuleNotFoundError before a single byte moved.
# boto3 is now in PACKAGES; this checks the venv that is actually used, and
# refuses to start a terabyte transfer if it is missing.
"$P" - <<'EOF' || { echo "frisky-venv boto3 check FAILED -- not starting"; exit 1; }
from dask.distributed import Client
import sys
c = Client("tcp://127.0.0.1:8786", timeout=60)
def check():
    import subprocess, socket, os
    py = "/tmp/frisky-ea/.venv/bin/python"
    if not os.path.exists(py):
        return socket.gethostname(), "NO VENV"
    r = subprocess.run([py, "-c", "import boto3;print(boto3.__version__)"],
                       capture_output=True, text=True)
    return socket.gethostname(), (r.stdout.strip() or "MISSING")
r = c.run(check)
bad = [h for h, v in r.values() if v in ("MISSING", "NO VENV")]
print(f"  frisky-venv boto3 on {len(r)} VMs: {sorted({v[1] for v in r.values()})}")
sys.exit(1 if bad else 0)
EOF

L=mirror_jf0p4.log; R=forecasts/ecmwf-ifs-ea-swio-realized-v3
say(){ echo "$(date -u '+%H:%M:%S')  $*" | tee -a "$L"; }
for e in "ea-swio/v3-49r1-jf2026|49r1-jf2026" \
         "ea-swio/v3-49r1-jf2025|49r1-jf2025" \
         "ea-swio/v3-0p4-sond2023|0p4-sond2023" \
         "ea-swio/v3-0p4-jja2023|0p4-jja2023"; do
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
say "=== JF + 0p4 mirror complete ==="
