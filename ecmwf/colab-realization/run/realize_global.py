"""Realize one or more consecutive dates of IFS ENS (00z) to a GLOBAL 0.25 degree Icechunk store, workers writing directly.

    virtual Icechunk store (gs:// refs)  --workers: read 51 members x N steps, decode-->  realized store
                                                                         <--client: merge forks, commit

Why this differs from ewc-realization/build_corpus.py: that client gathers each channel's array and writes it
itself. A global channel is 51 x 65 x 721 x 1440 float32 = 13.8 GB (the day is ~650 GB raw), so here each task
writes its own chunks through an icechunk ForkSession and returns only the (small) fork; the client merges
them and commits each (date, channel) in the background (icechunk docs: fork -> write remotely -> merge -> commit).
Several dates (--days) follow build_corpus.py's layout: the `time` axis is preallocated in the schema and every
write is a region write at its date's index; nothing appends.

Specs:  local:/path                       a local Icechunk directory (tests)
        sc:forecasts/<name>               source.coop, bucket e4drr-project, https://data.source.coop
Source is read anonymously; the sink needs AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN in the
CLIENT environment only (from `source-coop creds --format env`). They never go in a file or in `colab exec` code.

Usage (client):  python realize_global.py --source sc:forecasts/ecmwf_ifs_ens_gcs_icechunk_vd \
                   --sink sc:forecasts/ecmwf-ifs-0p25-earth-realized/<store> --date 2025-06-02 [--days 3] --scheduler 127.0.0.1:8786
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

import numpy as np

# ---- the 47 channels: (source variable in the virtual store, pressure level or None, output name) ----------
CHANNELS = (
    [("tp", None, "tp"), ("tcwv", None, "tcwv"), ("msl", None, "msl"), ("sp", None, "sp"), ("ro", None, "ro"),
     ("t2m", None, "t2m"), ("skt", None, "skt"), ("u10", None, "u10"), ("v10", None, "v10"), ("lsm", None, "lsm")]
    + [(v, l, f"{v}{l}") for l in (925, 850, 700, 500, 200) for v in ("u", "v")]
    + [("q", l, f"q{l}") for l in (925, 850, 700, 500)]
    + [("r", l, f"r{l}") for l in (850, 700)]
    + [("t", l, f"t{l}") for l in (850, 700, 500, 300, 200)]
    + [("gh", 500, "gh500")]
    + [("vo", l, f"vo{l}") for l in (850, 700, 500)]
    + [("d", l, f"d{l}") for l in (850, 700, 200)]
    + [("w", l, f"w{l}") for l in (700, 925, 850, 500)]
    + [("mucape", None, "cape"), ("2d", None, "d2m")]          # cape is `mucape` from 2024-11-13 (source_var); `2d` is d2m
    + [("ttr", None, "ttr"), ("ssr", None, "ssr"), ("tcw", None, "tcw")]
)
assert len(CHANNELS) == 47 and len({c[2] for c in CHANNELS}) == 47

MAX_STEP_H = 240                      # 65 steps: 0-144 h every 3 h, 150-240 h every 6 h
SC_BUCKET = os.environ.get("RG_SC_BUCKET", "e4drr-project")                  # the RG_* overrides exist for tests against a fake S3
SC_ENDPOINT = os.environ.get("RG_SC_ENDPOINT", "https://data.source.coop")
SC_REGION = "us-east-1"
GCS_PREFIX, S3_PREFIX = "gs://ecmwf-open-data/", "s3://ecmwf-forecasts/"
CHUNKS = (1, 1, 51, 181, 360)         # 13.3 MB per chunk uncompressed, like the EWC store (13.9 MB); Blosc zstd + byte-shuffle: 0.33 of raw (measured, lossless)
STAGING = "staging"
ATTRS = {
    "title": "ECMWF IFS ENS 00z, global 0.25 deg, realized from GRIB",
    "attribution": "Based on data and products of the European Centre for Medium-Range Weather Forecasts (ECMWF). "
                   "Copyright (c) ECMWF. Published under CC BY 4.0.",
    "changes": "Decoded from GRIB, 47 selected channels, 51 members, 0-240 h, stored as float32 Zarr/Icechunk; "
               "values unchanged otherwise. Source: gs://ecmwf-open-data via a virtual Icechunk store.",
}


# =============================================================================================================
# storage
# =============================================================================================================
def _storage(spec: str, *, anonymous: bool):
    import icechunk as ic
    kind, _, val = spec.partition(":")
    if kind == "local":
        return ic.local_filesystem_storage(val)
    if kind != "sc":
        raise SystemExit(f"bad spec {spec!r}: use local:<dir> or sc:<prefix>")
    kw = dict(bucket=SC_BUCKET, prefix=val, endpoint_url=SC_ENDPOINT, region=SC_REGION, force_path_style=True)
    if anonymous:
        return ic.s3_storage(anonymous=True, from_env=False, **kw)
    if os.environ.get("RG_ROTATE_CREDS") == "1":
        # refreshable: icechunk calls the callable again when the credentials expire, on the client AND on the workers
        # (it travels inside every pickled fork). Imported by module name so workers can unpickle it (this file runs
        # as __main__ on the client).
        import realize_global as _RG
        return ic.s3_storage(get_credentials=_RG.SourceCoopCredentials(), scatter_initial_credentials=True,
                             from_env=False, **kw)
    try:
        return ic.s3_storage(access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
                             secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
                             session_token=os.environ["AWS_SESSION_TOKEN"], from_env=False, **kw)
    except KeyError as e:
        raise SystemExit(f"missing {e.args[0]} in the environment (source-coop creds --format env)")


# ---- credential rotation (RG_ROTATE_CREDS=1) -----------------------------------------------------------------
# The S3 credentials last at most 12 h and `source-coop creds` renews them only once they have EXPIRED. Without
# rotation a launch is therefore capped at the lifetime its credentials have left when it starts. With rotation:
#   client:  a thread runs `source-coop creds` every CRED_POLL_S and publishes the result to a Dask Variable on OUR
#            scheduler (memory only; it reaches the workers over the ssh tunnel, as the forks already do);
#   workers: icechunk calls SourceCoopCredentials() when the credentials it holds expire; on a worker that reads the
#            Variable, waiting (up to CRED_WAIT_S) until it holds a set that is not about to expire.
# Nothing goes in a file, the workers' environment or `colab exec` code.
CRED_VAR = "rg-source-coop-credentials"
CRED_POLL_S, CRED_WAIT_S, CRED_MARGIN_S, CRED_EARLY_S = 30, 900, 90, 600


def _cli_credentials():
    import json
    import subprocess
    out = subprocess.run(["source-coop", "creds", "--format", "credential-process"], capture_output=True, text=True,
                         timeout=120, check=True).stdout
    d = json.loads(out)
    return {k: d[k] for k in ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")}


def _expiry(d):
    import datetime as dt
    return dt.datetime.fromisoformat(d["Expiration"].replace("Z", "+00:00"))


def _left(d):
    import datetime as dt
    return (_expiry(d) - dt.datetime.now(dt.timezone.utc)).total_seconds()


def _this_worker():
    try:
        from distributed import get_worker
        return get_worker()
    except Exception:
        pass
    try:                                    # icechunk may call back from one of its own threads, not a task thread
        from distributed.worker import Worker
        ws = [w for w in list(Worker._instances) if w.status.name == "running"]
        return ws[0] if ws else None
    except Exception:
        return None


class SourceCoopCredentials:
    """icechunk `get_credentials` callable: `source-coop creds` on the client, the published Variable on a worker."""

    def __call__(self):
        import datetime as dt
        import icechunk as ic
        w = _this_worker()
        fetch = _cli_credentials if w is None else (lambda: self._from_scheduler(w))
        d = fetch()
        # Near expiry both sources keep returning the OLD set until it has expired (`source-coop creds` renews only
        # then), and icechunk keeps asking: rate-limit, and once under CRED_MARGIN_S wait for the renewed set.
        t_end = time.time() + CRED_WAIT_S
        while _left(d) < CRED_EARLY_S and time.time() < t_end:
            time.sleep(15)
            d = fetch()
            if _left(d) >= CRED_MARGIN_S:
                break
        exp = _expiry(d)
        if os.environ.get("RG_CRED_LOG"):                 # tests: WHERE and WHEN, never the credentials themselves
            with open(os.environ["RG_CRED_LOG"], "a") as f:
                f.write(f"{time.strftime('%H:%M:%S')} {'worker ' + str(w.name) if w else 'client'} pid={os.getpid()} "
                        f"expiry={d['Expiration']}\n")
        ttl = os.environ.get("RG_CRED_TTL_S")           # tests only: claim a short lifetime to force early re-calls
        if ttl:
            exp = min(exp, dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=int(ttl)))
        return ic.S3StaticCredentials(access_key_id=d["AccessKeyId"], secret_access_key=d["SecretAccessKey"],
                                      session_token=d["SessionToken"], expires_after=exp)

    @staticmethod
    def _from_scheduler(w):
        from distributed import Variable
        return Variable(CRED_VAR, client=w.client).get(timeout=60)


def publish_credentials(client, stop):
    """Client thread: keep the Variable on the scheduler holding the newest `source-coop creds` result."""
    from distributed import Variable
    var, last = Variable(CRED_VAR, client=client), None
    while not stop.is_set():
        try:
            d = _cli_credentials()
            if d["Expiration"] != last:
                var.set(d)
                if last is not None:
                    print(f"  credentials renewed; now valid until {d['Expiration']}", flush=True)
                last = d["Expiration"]
        except Exception as e:
            print(f"  !! credential refresh failed: {str(e).splitlines()[-1][:120] if str(e) else type(e).__name__}", flush=True)
        stop.wait(CRED_POLL_S)


def _auth():
    import icechunk as ic
    return ic.containers_credentials({GCS_PREFIX: ic.GcsCredentials.Anonymous(),
                                      S3_PREFIX: ic.s3_anonymous_credentials()})


_SRC: dict = {}      # per worker PROCESS


def open_source(spec: str, era_group: str):
    """The virtual store as numpy-backed xarray (chunks=None): `.values` on a selection is a direct read."""
    key = (spec, era_group)
    if key in _SRC:
        return _SRC[key]
    import icechunk as ic
    import xarray as xr
    import gribberish.zarr  # noqa: F401  registers the Zarr v3 codec
    import zarr
    zarr.config.set({"async.concurrency": int(os.environ.get("RG_ASYNC_CONC", "48"))})
    cfg = ic.RepositoryConfig.default()
    cfg.manifest = ic.ManifestConfig(preload=ic.ManifestPreloadConfig(max_total_refs=0, max_arrays_to_scan=0))
    repo = ic.Repository.open(_storage(spec, anonymous=True), config=cfg, authorize_virtual_chunk_access=_auth())
    sess = repo.readonly_session("main")
    ds = xr.open_zarr(sess.store, group=era_group, consolidated=False, zarr_format=3, decode_timedelta=True, chunks=None)
    _SRC[key] = ds
    return ds


# =============================================================================================================
# worker task
# =============================================================================================================
def write_with_retry(arr, sel, blk, tries=6):
    """arr[sel] = blk, retried with backoff: source.coop returned transient 'service error's at ~500 MB/s (2026-11-04)."""
    import random
    delay = 2.0
    for attempt in range(tries):
        try:
            arr[sel] = blk
            return
        except Exception:
            if attempt == tries - 1:
                raise
            time.sleep(delay + random.random() * delay)
            delay = min(delay * 2, 60)


MUCAPE_FROM = "2024-11-13"            # before it the open data has `cape` (and no `mucape`); checked on the 2024 sample dates


def source_var(channel, date):
    """The virtual-store variable for (channel, YYYY-MM-DD): output `cape` reads `cape` before MUCAPE_FROM, `mucape` after."""
    if channel[2] == "cape" and date < MUCAPE_FROM:
        return "cape"
    return channel[0]


def era_groups(dates, era_group):
    """{date: source group}. 'auto' maps each YYYY-MM-DD (00z) to '<era>/00z' with ecmwf/grids.py (49r1 to 2026-05-12, then 50r1)."""
    if era_group != "auto":
        return {d: era_group for d in dates}
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))   # ecmwf/grids.py
    from grids import era_for
    return {d: f"{era_for(d.replace('-', ''), 0)}/00z" for d in dates}


def realize_block(fork, source, era_group, date, src, level, out, s0, s1, n_members=51, ti=0):
    """Steps [s0, s1) of one channel, all members -> chunks written into `fork` at time index `ti`. Returns (fork, stats)."""
    import random
    import zarr
    t0 = time.time()
    ds = open_source(source, era_group)
    da = ds[src].isel(number=slice(0, n_members))
    if level is not None:
        da = da.sel(isobaricInhPa=float(level))
    steps = ds.step.values[s0:s1]
    blk = np.empty((s1 - s0, da.sizes["number"], da.sizes["latitude"], da.sizes["longitude"]), dtype=np.float32)
    # ONE STEP AT A TIME with a scalar label. Selecting the steps with an array (step=[a, b]) made xarray's lazy
    # indexing cost ~10x the memory (measured: +750 MB for 16 messages against ~100 MB), which drove a worker to
    # 7-12 GB on a single 102-message task. Memory here is bounded by the task shape: block + one step in flight.
    for k, step in enumerate(steps):
        delay = 0.5
        for attempt in range(7):
            try:
                blk[k] = da.sel(time=np.datetime64(date), step=step).values
                break
            except Exception:                            # throttling / transient object-store errors
                if attempt == 6:
                    raise
                time.sleep(delay + random.random() * delay)
                delay = min(delay * 2, 30)
    t1 = time.time()
    g = zarr.open_group(fork.store, mode="r+")
    write_with_retry(g[out], (ti, slice(s0, s1)), blk)
    t2 = time.time()
    return fork, {"date": date, "out": out, "s0": s0, "s1": s1, "msgs": int(blk.shape[0] * blk.shape[1]),
                  "nan_frac": float(np.isnan(blk).mean()), "read_s": round(t1 - t0, 2), "write_s": round(t2 - t1, 2),
                  "host": os.uname().nodename}


# =============================================================================================================
# client
# =============================================================================================================
def _codec():
    """RG_CODEC selects the chunk compression (measured on a Colab runtime, per message: zstd3 36.6 ms 0.248 of raw; zstd1 13.8 ms 0.269; lz4 5.8 ms 0.329)."""
    import zarr
    c = os.environ.get("RG_CODEC", "zstd3")
    return {"zstd3": zarr.codecs.BloscCodec(cname="zstd", clevel=3, shuffle="shuffle"),
            "zstd1": zarr.codecs.BloscCodec(cname="zstd", clevel=1, shuffle="shuffle"),
            "lz4": zarr.codecs.BloscCodec(cname="lz4", clevel=5, shuffle="shuffle")}[c]


def staging_schema(repo):
    """(array names, time axis as datetime64[ns] list) of the schema on staging; (set(), []) if there is none."""
    import xarray as xr
    try:
        ds = xr.open_zarr(repo.readonly_session(branch=STAGING).store, consolidated=False, zarr_format=3, chunks=None)
    except Exception:
        return set(), []
    return set(ds.data_vars), (list(ds.time.values) if "time" in ds.coords else [])


def committed_channels(repo, date):
    """Channels already committed on staging for `date` since its latest schema commit (for --resume)."""
    tag, done = commit_tag(date), set()
    for sn in repo.ancestry(branch=STAGING):
        m = sn.message or ""
        if m.startswith(tag):
            done.update(m[len(tag):].split())
        if m.startswith("schema:"):
            break
    return done


def check_resume_schema(repo, names):
    """--resume keeps the schema, so every channel still to do must already be an array on staging."""
    import zarr
    have = set(zarr.open_group(repo.readonly_session(branch=STAGING).store, mode="r").array_keys())
    absent = sorted(set(names) - have)
    if absent:
        raise SystemExit(f"--resume: channels {absent} are not in the staging schema; rerun without --resume to rebuild it")


def commit_tag(date):
    return f"realized {date} 00z channel "


class ChannelCommitter:
    """Commits finished (date, channel)s in a background thread, so commits overlap the remaining work instead of trailing it.

    Every (date, channel) has its own writable session, all opened at the same snapshot. Those that become ready while a commit
    is running are merged into the next commit together (their forks share that base snapshot), one commit per date in the
    batch, so a slow link to the sink costs fewer, larger commits rather than a backlog. Commits are rebased with
    ConflictDetector: each (date, channel) writes its own chunks. (Measured 2026-11-04: committing in the client's result loop
    from the laptop took ~14 s per channel and trailed the workers by ~11 min; in the background, 0.8 min.)
    """

    def __init__(self, sessions, total, already=0):
        import queue
        import threading
        self.sessions, self.total, self.already = sessions, total, already
        self.q, self.committed, self.failed, self.n_commits = queue.Queue(), [], {}, 0
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()

    def submit(self, date, name, forks):
        self.q.put(((date, name), list(forks)))

    def close(self):
        """Wait until every submitted channel is committed (or has failed)."""
        self.q.put(None)
        self.thread.join()

    def _loop(self):
        import queue
        import icechunk as ic
        stop = False
        while not stop:
            item = self.q.get()
            if item is None:
                break
            batch = [item]
            while True:                                  # take everything else that is ready now
                try:
                    nxt = self.q.get_nowait()
                except queue.Empty:
                    break
                if nxt is None:
                    stop = True
                    break
                batch.append(nxt)
            by_date = {}
            for key, forks in batch:
                by_date.setdefault(key[0], []).append((key, forks))
            for date, items in by_date.items():          # one commit per date, so --resume can read the date off the message
                # ...and per base snapshot: sessions are opened while earlier channels commit, so one date's channels can
                # start from different snapshots, and forks are only merged into a session with the same base
                by_base = {}
                for key, forks in items:
                    by_base.setdefault(self.sessions[key].snapshot_id, []).append((key, forks))
                for group in by_base.values():
                    self._commit(ic, date, group)

    def _commit(self, ic, date, items):
        keys = [k for k, _ in items]
        names = [n for _, n in keys]
        sess, t0 = self.sessions[keys[0]], time.time()
        try:
            sess.merge(*[f for _, forks in items for f in forks])
            for attempt in range(8):                     # 4 were not always enough against source.coop 5xx (2026-11-05)
                try:
                    snap = sess.commit(commit_tag(date) + " ".join(names), rebase_with=ic.ConflictDetector())
                    break
                except Exception:
                    if attempt == 7:
                        raise
                    time.sleep(min(10 * (attempt + 1), 60))
        except Exception as e:
            for k in keys:
                self.failed[k] = repr(e)[:300]
            print(f"  !! commit of {date} {names} failed: {e!r:.200}", flush=True)
            return
        self.committed += keys
        self.n_commits += 1
        print(f"  committed {date} {len(names)} channel(s) {' '.join(names)} in {time.time() - t0:.0f} s ({snap}); "
              f"{len(self.committed) + self.already}/{self.total}", flush=True)


def build_schema(session, src_ds, dates, n_steps, channels, n_members=51, absent=()):
    """Empty arrays for every channel with the `time` axis PREALLOCATED to `dates` (as ewc-realization/build_corpus.py):
    every later write is a region write at a date's index, nothing appends, and dates are independent."""
    import dask.array as dsa
    import xarray as xr
    import zarr
    if isinstance(dates, str):
        dates = [dates]
    steps = src_ds.step.values[:n_steps]
    coords = {"time": np.array([np.datetime64(d, "ns") for d in dates]), "step": steps, "number": src_ds.number.values[:n_members],
              "latitude": src_ds.latitude.values, "longitude": src_ds.longitude.values}
    shape = (len(dates), n_steps, len(coords["number"]), len(coords["latitude"]), len(coords["longitude"]))
    chunks = (1, 1, n_members) + CHUNKS[3:]
    dims = ("time", "step", "number", "latitude", "longitude")
    out = xr.Dataset({c[2]: (dims, dsa.zeros(shape, dtype="float32", chunks=chunks)) for c in channels},
                     coords=coords, attrs=ATTRS)
    enc = {c[2]: {"chunks": chunks, "compressors": [_codec()], "_FillValue": np.float32("nan"),
                  "dtype": "float32"} for c in channels}
    out.to_zarr(session.store, mode="w", compute=False, zarr_format=3, consolidated=False, encoding=enc)
    for c in channels:                                    # provenance per channel
        g = zarr.open_group(session.store, mode="r+")
        g[c[2]].attrs.update({"source_variable": c[0] if c[2] != "cape" else f"cape before {MUCAPE_FROM}, mucape from it", "level_hPa": c[1] if c[1] else "surface"})
        gap = sorted(d for d, n in absent if n == c[2])
        if gap:                                           # left NaN: the source variable is not in the open data then
            g[c[2]].attrs["dates_absent_in_source"] = gap


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True)
    ap.add_argument("--sink", required=True)
    ap.add_argument("--date", default=None, help="YYYY-MM-DD, 00z: the first date")
    ap.add_argument("--days", type=int, default=1, help="consecutive dates from --date, realized in one run on the same workers")
    ap.add_argument("--dates", default=None, help="comma list of YYYY-MM-DD, any spacing; replaces --date/--days")
    ap.add_argument("--era-group", default="49r1/00z", help="source group, or 'auto': '<era>/00z' per date from ecmwf/grids.py")
    ap.add_argument("--scheduler", default=None, help="host:port; omit for a local test cluster")
    ap.add_argument("--block-steps", type=int, default=2)
    ap.add_argument("--limit-channels", default=None, help="comma list of output names (tests)")
    ap.add_argument("--limit-steps", type=int, default=None, help="use only the first N steps (tests)")
    ap.add_argument("--limit-members", type=int, default=51, help="use only the first N members (tests)")
    ap.add_argument("--log", default="realize_log.jsonl")
    ap.add_argument("--resume", action="store_true", help="keep the schema; skip (date, channel)s already committed")
    ap.add_argument("--recreate", action="store_true",
                    help="DESTRUCTIVE: write a fresh schema over an existing one on staging, making its committed dates unreachable from it")
    a = ap.parse_args()

    import datetime as _dt
    import icechunk as ic
    from distributed import Client, as_completed

    if a.dates:
        dates = sorted({_dt.date.fromisoformat(s.strip()).isoformat() for s in a.dates.split(",") if s.strip()})
    elif a.date:
        d0 = _dt.date.fromisoformat(a.date)
        dates = [(d0 + _dt.timedelta(days=k)).isoformat() for k in range(a.days)]
    else:
        raise SystemExit("give --date [--days N] or --dates")
    group_of = era_groups(dates, a.era_group)
    channels = [c for c in CHANNELS if not a.limit_channels or c[2] in a.limit_channels.split(",")]
    src_by_group = {g: open_source(a.source, g) for g in sorted(set(group_of.values()))}
    src_ds = src_by_group[group_of[dates[0]]]          # the schema's step/number/lat/lon axes; must agree across groups
    n_steps = min(a.limit_steps or 10**9, int((src_ds.step.values <= np.timedelta64(MAX_STEP_H, "h")).sum()))
    for g, ds_g in src_by_group.items():
        need = {source_var(c, d) for d in dates if group_of[d] == g for c in channels}
        missing = sorted(v for v in need if v not in ds_g)
        if missing:                                  # e.g. `tcw` before 2024-11: absent from the open data itself
            print(f"NOTE: not in the source group {g} (absent from the open data for its dates): {missing}; "
                  f"these channels stay empty (NaN) there and count as done", flush=True)
        for ax in ("number", "latitude", "longitude"):
            if not np.array_equal(ds_g[ax].values, src_ds[ax].values):
                raise SystemExit(f"source group {g} has a different {ax} axis from {group_of[dates[0]]}")
        if not np.array_equal(ds_g.step.values[:n_steps], src_ds.step.values[:n_steps]):
            raise SystemExit(f"source group {g} has different steps from {group_of[dates[0]]}")
        src_times = {str(t)[:10] for t in ds_g.time.values}
        absent = [d for d in dates if group_of[d] == g and d not in src_times]
        if absent:
            raise SystemExit(f"dates not in the source group {g}: {absent} (it has {sorted(src_times)})")
    # (date, channel)s whose source variable does not exist for that date's group: in the schema, never written
    absent = {(d, c[2]) for d in dates for c in channels if source_var(c, d) not in src_by_group[group_of[d]]}
    if len(src_by_group) > 1:
        print("source groups: " + ", ".join(f"{g}: {sum(1 for d in dates if group_of[d] == g)} date(s)" for g in src_by_group), flush=True)
    print(f"{len(channels)} channels x {n_steps} steps x {a.limit_members} members x {len(dates)} date(s): {dates[0]} .. {dates[-1]}", flush=True)

    # --- sink repo, schema on the staging branch --------------------------------------------------------
    sink = _storage(a.sink, anonymous=False)
    try:
        repo = ic.Repository.open(sink)
        print("sink repo exists; reusing", flush=True)
    except Exception:
        repo = ic.Repository.create(sink)
        print("sink repo created", flush=True)
    if STAGING not in repo.list_branches():
        repo.create_branch(STAGING, repo.lookup_branch("main"))
    # --- schema: the time axis is preallocated to the date range, as in ewc-realization/build_corpus.py ------------
    # An existing schema is never overwritten without --recreate: build_corpus.py once lost 30 committed dates to a run
    # that rewrote the schema because it was not told to resume (2026-08-07).
    have, taxis = staging_schema(repo)
    if a.resume:
        if not have:
            raise SystemExit("--resume: no schema on staging; run without --resume first")
    elif have and not a.recreate:
        raise SystemExit(f"staging already has a schema ({len(have)} arrays, {len(taxis)} dates); use --resume to continue it "
                         f"or --recreate to replace it")
    else:
        sess = repo.writable_session(STAGING)
        build_schema(sess, src_ds, dates, n_steps, channels, a.limit_members, absent=absent)
        print("schema committed", sess.commit(f"schema: {len(channels)} channels x {len(dates)} dates ({dates[0]} .. {dates[-1]}) 00z"), flush=True)
        have, taxis = staging_schema(repo)
    tindex = {str(t)[:10]: i for i, t in enumerate(taxis)}
    off_axis = [d for d in dates if d not in tindex]
    if off_axis:
        raise SystemExit(f"dates {off_axis} are not on the staging time axis ({len(taxis)} dates); --recreate with the full range")
    done = {d: (committed_channels(repo, d) if a.resume else set()) for d in dates}
    if a.resume:
        print("resume: already committed " + ", ".join(f"{d}: {len(done[d])}" for d in dates), flush=True)
    todo = [(d, c) for d in dates for c in channels if c[2] not in done[d] and (d, c[2]) not in absent]
    if a.resume:
        check_resume_schema(repo, sorted({c[2] for _, c in todo}))

    # --- one session (and fork) per (date, channel), all from the same snapshot -------------------------------
    # Each is handed to the committer as soon as its blocks are done (see ChannelCommitter). A failure therefore loses only
    # unfinished (date, channel)s, and --resume skips the committed ones. All dates are submitted at once, date-major, so the
    # workers move straight on to the next date while the previous one's last channels are being committed.
    def _writable(tries=8):
        # one session per (date, channel): 1504 for 32 dates, each a GET of `repo`; source.coop occasionally returns a
        # 5xx body icechunk cannot parse ("error parsing XML: no root element", 2026-11-05), so retry with backoff
        for k in range(tries):
            try:
                return repo.writable_session(STAGING)
            except Exception as e:
                if k == tries - 1:
                    raise
                print(f"  writable_session retry {k + 1}: {str(e).splitlines()[-1][:120]}", flush=True)
                time.sleep(2 * (k + 1))
    # Opened LAZILY, by a producer thread that submits each (date, channel)'s blocks as soon as its fork exists. Opened
    # up front, a session (~0.45 s) + fork (~1.9 s) each, serialized even across threads, cost ~1 h for the 1504
    # date-channels of 32 dates while every runtime sat idle (2026-11-05). The workers need ~17 s per date-channel, so
    # the producer stays ahead.
    import threading
    sess_of, fork_of = {}, {}
    blocks = [(s, min(s + a.block_steps, n_steps)) for s in range(0, n_steps, a.block_steps)]
    work = [(d, c, b) for d, c in todo for b in blocks]
    key2w = {f"{d}|{c[2]}|{b[0]}": (d, c, b) for d, c, b in work}
    pending = {(d, c[2]): len(blocks) for d, c in todo}
    forks_of = {k: [] for k in pending}
    total = len(dates) * len(channels)
    committer = ChannelCommitter(sess_of, total, already=total - len(todo))
    print(f"{len(work)} tasks ({len(blocks)} step blocks x {len(todo)} date-channels)", flush=True)
    client = Client(a.scheduler, timeout=120) if a.scheduler else Client(n_workers=2, threads_per_worker=2, processes=True)
    print("workers:", len(client.scheduler_info()["workers"]), "processes,",
          sum(w["nthreads"] for w in client.scheduler_info()["workers"].values()), "threads", flush=True)
    client.upload_file(os.path.abspath(__file__))            # workers import this module by name
    import realize_global as RG
    cred_stop = threading.Event()
    if os.environ.get("RG_ROTATE_CREDS") == "1":
        from distributed import Variable
        d0 = _cli_credentials()
        Variable(CRED_VAR, client=client).set(d0)            # before any task can need it
        print(f"credential rotation on: published a set valid until {d0['Expiration']}", flush=True)
        threading.Thread(target=RG.publish_credentials, args=(client, cred_stop), daemon=True).start()

    def submit(d, c, b, key):
        return client.submit(RG.realize_block, fork_of[(d, c[2])], a.source, group_of[d], d, source_var(c, d), c[1], c[2], b[0], b[1],
                             a.limit_members, tindex[d], pure=False, retries=2, key=key)

    t0 = time.time(); state = {"done": 0, "msgs": 0}; date_done_at = {}
    left_of_date = {d: sum(1 for k in pending if k[0] == d) * len(blocks) for d in dates}

    def produce(ac, stop):
        """Open session + fork per (date, channel), date-major, and add its blocks to `ac`; record what could not open."""
        try:
            for d, c in todo:
                if stop.is_set() or halt.is_set():
                    break
                k = (d, c[2])
                try:
                    s, f = _open_fork()
                except Exception as e:
                    msg = [x.strip(" |`->x") for x in str(e).splitlines() if x.strip(" |`->x")]
                    print(f"  !! could not open {d} {c[2]}: {' / '.join(msg[-3:])[:200]}", flush=True)
                    unopened.add(k); left_of_date[d] -= len(blocks)
                    continue
                sess_of[k], fork_of[k] = s, f
                for b in blocks:
                    ac.add(submit(d, c, b, f"{d}|{c[2]}|{b[0]}"))
        finally:
            produced.set()

    def _open_fork(tries=6):
        # fork() also talks to source.coop and failed once (2026-07-10 t850, 2026-11-05) after a good session
        for k in range(tries):
            sess = _writable()
            try:
                return sess, sess.fork()
            except Exception as e:
                if k == tries - 1:
                    raise
                print(f"  fork retry {k + 1}: {[x for x in str(e).splitlines() if x.strip(' |')][-1][:120]}", flush=True)
                time.sleep(2 * (k + 1))

    unopened, produced = set(), threading.Event()
    # Watchdog: when every worker has been gone for NO_WORKER_S (Colab ends its runtimes after a maximum lifetime, or
    # the host lost its tunnels), stop cleanly instead of waiting forever: cancel what is left, commit what is done, and
    # exit 2 so run_multiday.sh's --resume pass starts new runtimes.
    halt, cur_ac, NO_WORKER_S = threading.Event(), {"ac": None}, int(os.environ.get("RG_NO_WORKER_S", "600"))

    def watchdog(stop_w):
        gone_since = None
        while not stop_w.is_set():
            try:
                n = len(client.nthreads())
            except Exception:
                n = 0
            gone_since = (gone_since or time.time()) if n == 0 else None
            if gone_since and time.time() - gone_since > NO_WORKER_S:
                print(f"  !! no workers for {NO_WORKER_S / 60:.0f} min at {time.strftime('%H:%M:%S')} "
                      f"({(time.time() - t0) / 3600:.2f} h into the work): stopping; committing what is done, "
                      f"the rest is left for --resume", flush=True)
                halt.set()
                if cur_ac["ac"] is not None:
                    client.cancel(list(cur_ac["ac"].futures))
                return
            stop_w.wait(60)

    def run(futures, lf, producer=False):
        failed = []
        ac = as_completed(futures)
        cur_ac["ac"] = ac
        stop = threading.Event()
        if producer:
            th = threading.Thread(target=produce, args=(ac, stop), daemon=True); th.start()
        while True:
            if ac.is_empty():
                if not producer or produced.is_set():
                    if ac.is_empty():
                        break
                time.sleep(0.5)
                continue
            try:
                fut = next(ac)
            except StopIteration:
                continue
            base = fut.key.split("~")[0]                     # repair keys are "<key>~r<round>"
            d, c, b = key2w[base]; k = (d, c[2])
            try:
                f, st = fut.result()
            except Exception as e:
                failed.append(base); lf.write(json.dumps({"key": base, "error": repr(e)[:300]}) + "\n"); lf.flush()
                continue
            forks_of[k].append(f); pending[k] -= 1; state["done"] += 1; state["msgs"] += st["msgs"]
            lf.write(json.dumps(st) + "\n"); lf.flush()
            if pending[k] == 0:
                committer.submit(d, c[2], forks_of[k])
            left_of_date[d] -= 1
            if left_of_date[d] == 0:
                date_done_at[d] = round(time.time() - t0, 1)
                print(f"  date {d}: all blocks written at {date_done_at[d]/60:.1f} min", flush=True)
            if state["done"] % 50 == 0 or state["done"] == len(work):
                el = time.time() - t0
                print(f"  {state['done']}/{len(work)} tasks, {state['msgs']} msgs, {el/60:.1f} min, {state['msgs']/el:.0f} msg/s, "
                      f"ETA {(len(work)-state['done'])*el/max(state['done'],1)/60:.1f} min", flush=True)
        return failed

    watch_stop = threading.Event()
    threading.Thread(target=watchdog, args=(watch_stop,), daemon=True).start()
    with open(a.log, "w") as lf:
        failed = run([], lf, producer=True)
        for rnd in range(1, 4):                          # repair rounds: resubmit only the failed blocks
            if not failed or halt.is_set():
                break
            print(f"  repair round {rnd}: {len(failed)} failed task(s); retrying after a pause", flush=True)
            time.sleep(60)
            failed = run([submit(*key2w[k], f"{k}~r{rnd}") for k in failed], lf)
    work_s = time.time() - t0
    watch_stop.set()
    committer.close()
    cred_stop.set()

    el = time.time() - t0
    committed = set(committer.committed)
    incomplete = sorted(f"{d}:{n}" for d, n in pending if (d, n) not in committed)
    per_date = {d: len(done[d]) + sum(1 for k in committed if k[0] == d) + sum(1 for k in absent if k[0] == d)
                for d in dates}                          # absent channels count as done (empty by design)
    tip = repo.lookup_branch(STAGING)
    print(f"{len(committed)} date-channel(s) committed this run in {committer.n_commits} commit(s) on {STAGING} (tip {tip}); "
          f"{state['msgs']} msgs; work {work_s/60:.1f} min, total {el/60:.1f} min ({state['msgs']/max(el,1):.0f} msg/s); "
          f"per date: {per_date}; incomplete: {incomplete or 'none'}", flush=True)
    json.dump({"snapshot": tip, "branch": STAGING, "dates": dates, "msgs": state["msgs"], "wall_s": round(el, 1),
               "work_s": round(work_s, 1), "date_blocks_done_s": date_done_at, "tasks": len(work), "commits": committer.n_commits,
               "executor": "dask", "channels": len(channels), "channels_committed_per_date": per_date, "incomplete": incomplete,
               "steps": n_steps}, open(a.log + ".summary.json", "w"))
    if incomplete:
        print(f"!! {len(incomplete)} date-channel(s) incomplete: rerun with --resume to finish them", flush=True)
        sys.exit(2)
    print("NOTE: main is NOT moved by this script; run check + publish after verification.", flush=True)


if __name__ == "__main__":
    main()
