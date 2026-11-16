"""Move (copy, check, then delete) an Icechunk store from one prefix to another inside e4drr-project on source.coop.

S3 has no rename. This copies every object server side (CopyObject; ~1 s each, so many threads), the top-level
`repo` pointer LAST so the destination becomes a valid store only when everything else is there; then checks that
every key and size matches and that the copy opens and lists its branches; and only with --delete removes the
source, `repo` FIRST (so the old path stops being a store before its pieces go).

  eval "$(source-coop creds --format env)"
  python move_store.py --src forecasts/<old> --dest forecasts/<new> [--threads 64] [--delete]

Credentials: by default boto3 runs `source-coop creds --format credential-process` itself (a profile in a small
config file holding only that command, no secret) and renews them as they expire, so a move longer than the 12 h
credential lifetime keeps going; around the expiry `creds` still returns the old set, so copies retry for up to
~15 min. --env-creds uses AWS_* from the environment instead. Never printed.
"""
import argparse
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import os
import tempfile

import boto3
from botocore.config import Config

B = "e4drr-project"


def listing(s3, prefix):
    out = {}
    for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=prefix):
        for o in pg.get("Contents", []):
            out[o["Key"][len(prefix):]] = o["Size"]
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", required=True)
    ap.add_argument("--dest", required=True)
    ap.add_argument("--threads", type=int, default=64)
    ap.add_argument("--delete", action="store_true", help="after a clean check, delete the source")
    ap.add_argument("--env-creds", action="store_true", help="use AWS_* from the environment (no renewal)")
    ap.add_argument("--purge-only", action="store_true",
                    help="finish deleting a source whose `repo` is already gone, if the destination is a store")
    a = ap.parse_args()
    src, dest = a.src.rstrip("/") + "/", a.dest.rstrip("/") + "/"
    cfg = Config(max_pool_connections=a.threads + 8, retries={"max_attempts": 10, "mode": "adaptive"})
    if a.env_creds:
        s3 = boto3.client("s3", endpoint_url="https://data.source.coop", region_name="us-east-1", config=cfg)
    else:
        conf = os.path.join(tempfile.mkdtemp(prefix="sc-aws-"), "config")
        with open(conf, "w") as f:                     # only the command; boto3 refreshes when the set nears expiry
            f.write("[profile source-coop]\ncredential_process = source-coop creds --format credential-process\n")
        os.environ["AWS_CONFIG_FILE"] = conf
        for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE"):
            os.environ.pop(k, None)
        s3 = boto3.Session(profile_name="source-coop").client("s3", endpoint_url="https://data.source.coop",
                                                              region_name="us-east-1", config=cfg)
    have_dest = listing(s3, dest)
    if a.purge_only:
        if "repo" not in have_dest:
            sys.exit(f"--purge-only: {dest} is not a store; refusing to delete {src}")
        objs = listing(s3, src)
        if "repo" in objs:
            sys.exit(f"--purge-only: {src} is still a store ('repo' present); use --delete after a check")
        purge(s3, src, list(objs), a.threads)
        return
    if "repo" in have_dest and not a.delete:
        print(f"destination {dest} is already a store ('repo' present)"); sys.exit(1)
    objs = listing(s3, src)
    if "repo" not in objs:
        sys.exit(f"{src} has no 'repo': not an Icechunk store (or already moved)")
    todo = [k for k, n in objs.items() if k != "repo" and have_dest.get(k) != n]
    print(f"{src}: {len(objs)} objects, {sum(objs.values())/1e9:.1f} GB; to copy: {len(todo)} (+ repo last)", flush=True)

    def cp(k):
        for attempt in range(40):                      # up to ~17 min: rides out the credential handover
            try:
                s3.copy_object(Bucket=B, Key=dest + k, CopySource={"Bucket": B, "Key": src + k})
                return
            except Exception:
                if attempt == 39:
                    raise
                time.sleep(min(2 * (attempt + 1), 30))
    t0, done = time.time(), 0
    with ThreadPoolExecutor(a.threads) as ex:
        for _ in ex.map(cp, todo):
            done += 1
            if done % 5000 == 0:
                el = time.time() - t0
                print(f"  {done}/{len(todo)} copied, {done/el:.0f} objects/s, ETA {(len(todo)-done)/(done/el)/60:.0f} min", flush=True)
    cp("repo")
    print(f"copied {len(todo) + 1} objects in {(time.time()-t0)/60:.1f} min", flush=True)

    got = listing(s3, dest)
    bad = [k for k, n in objs.items() if got.get(k) != n]
    if bad:
        sys.exit(f"CHECK FAILED: {len(bad)} keys missing or different at {dest}, e.g. {bad[:3]}; source kept")
    import icechunk as ic
    st = ic.s3_storage(bucket=B, prefix=dest.rstrip("/"), endpoint_url="https://data.source.coop", region="us-east-1",
                       force_path_style=True, anonymous=True, from_env=False)
    repo = ic.Repository.open(st)
    br = sorted(repo.list_branches())
    print(f"check OK: all {len(objs)} keys and sizes match; {dest} opens as a store, branches {br}", flush=True)

    if not a.delete:
        print("source kept (pass --delete to remove it)"); return
    s3.delete_object(Bucket=B, Key=src + "repo")                  # the old path stops being a store first
    purge(s3, src, [k for k in objs if k != "repo"], a.threads)


def purge(s3, src, keys, threads):
    """Delete src+key for every key, one request each, in parallel: the source.coop proxy has no DeleteObjects
    (it answers NoSuchBucket, 2026-11-07); single deletes take ~0.24 s."""
    def rm(k):
        for attempt in range(40):
            try:
                s3.delete_object(Bucket=B, Key=src + k)
                return
            except Exception:
                if attempt == 39:
                    raise
                time.sleep(min(2 * (attempt + 1), 30))
    t0, done = time.time(), 0
    with ThreadPoolExecutor(threads) as ex:
        for _ in ex.map(rm, keys):
            done += 1
            if done % 50000 == 0:
                el = time.time() - t0
                print(f"  {done}/{len(keys)} deleted, {done/el:.0f} objects/s, ETA {(len(keys)-done)/(done/el)/60:.0f} min", flush=True)
    left = listing(s3, src)
    print(f"source deleted: {len(keys)} delete requests in {(time.time()-t0)/60:.1f} min; {len(left)} objects left", flush=True)


if __name__ == "__main__":
    main()
