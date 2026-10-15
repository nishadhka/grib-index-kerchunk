#!/usr/bin/env bash
# Publish the 12 single-channel `-d2m` sub-stores to source.coop.
#
# They were built on Ceph on 2026-09-09 as standalone stores rather than appended
# into their seasons, because the seasons themselves had already been deleted from
# Ceph after mirroring (the 5 TB policy) and `append_channels.py` opens its sink
# with create=False. So they are the shape they are; publishing them is what makes
# `d2m` readable for the 12 older seasons at all.
#
# Sequential on purpose: the mirror already runs 4 procs x 48 threads, and two at
# once would contend for the same upload bandwidth without finishing sooner.
#
# Destination name drops the `v3-` prefix, matching every published season.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."   # run from ecmwf/ewc-realization
export PATH="$HOME/.local/bin:$PATH"
export AWS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt
set -a; . ./.env; set +a          # source.coop STS
DEST_ROOT=forecasts/ecmwf-ifs-ea-swio-realized-v3
LOG=sync_d2m_fragments.log

say () { echo "$(date -u '+%H:%M:%S') $*" | tee -a "$LOG"; }

mapfile -t SUBS < <(.venv/bin/python - <<'PY'
import os, boto3
from botocore.config import Config
ak=sk=None
for line in open("../.env"):
    if line.startswith("AK="): ak=line.split("=",1)[1].strip()
    if line.startswith("SK="): sk=line.split("=",1)[1].strip()
s3=boto3.client("s3", endpoint_url="https://object-store.os-api.cci1.ecmwf.int",
    aws_access_key_id=ak, aws_secret_access_key=sk, region_name="us-east-1",
    config=Config(s3={"addressing_style":"path"}))
r=s3.list_objects_v2(Bucket="must-icechunk", Prefix="ea-swio/", Delimiter="/")
for p in sorted(r.get("CommonPrefixes", []), key=lambda x: x["Prefix"]):
    name=p["Prefix"].rstrip("/").split("/")[-1]
    if name.endswith("-d2m"):
        print(name)
PY
)

say "=== ${#SUBS[@]} -d2m sub-stores to publish ==="
ok=0; bad=()
for s in "${SUBS[@]}"; do
  dest="$DEST_ROOT/${s#v3-}"
  say "--> $s  ->  $dest"
  .venv/bin/python -u mirror_ceph_to_source_coop.py \
      --src-prefix "ea-swio/$s" --dest "$dest" --env .env >> "$LOG" 2>&1
  rc=$?
  # Never trust the exit code alone: confirm the published store opens and
  # carries d2m. The `repo` pointer is uploaded last, so a store that opens is a
  # store whose objects all arrived.
  if .venv/bin/python - "$dest" <<'PY' >> "$LOG" 2>&1
import sys, os
for k in list(os.environ):
    if k.startswith("AWS_"): os.environ.pop(k)
import icechunk, xarray as xr, numpy as np
st = icechunk.s3_storage(bucket="e4drr-project", prefix=sys.argv[1],
        endpoint_url="https://data.source.coop", region="us-east-1",
        anonymous=True, from_env=False, force_path_style=True)
ds = xr.open_zarr(icechunk.Repository.open(st).readonly_session("main").store,
                  consolidated=False, zarr_format=3, chunks=None)
assert "d2m" in ds.data_vars, f"d2m absent: {list(ds.data_vars)}"
a = np.asarray(ds["d2m"].isel(time=0, step=0, number=0).values)
f = float(np.isfinite(a).mean())
assert f > 0.99, f"d2m not finite at t0s0: {f}"
print(f"    verified {len(ds.time)} dates, d2m finite={f:.3f}")
PY
  then
    say "    OK   $s  (mirror rc=$rc, published store verified)"
    ok=$((ok+1))
  else
    say "    FAIL $s  (mirror rc=$rc, verification failed -- see $LOG)"
    bad+=("$s")
  fi
done

say "=== $ok/${#SUBS[@]} published ==="
[[ ${#bad[@]} -gt 0 ]] && { say "failed: ${bad[*]}"; exit 1; }
exit 0
