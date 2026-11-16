# /// script
# requires-python = ">=3.11"
# dependencies = ["icechunk>=2.1", "zarr>=3.2", "pandas", "numpy", "gribberish>=1.4"]
# ///
"""NOAA GEFS .idx files on AWS -> virtual Icechunk store. No template, no pars.

The GEFS counterpart of ecmwf/gcs-source/index_to_icechunk.py. Per (date, run):

    S3 LIST of the product directory          -> which files exist + their sizes
    one GET per GRIB file's wgrib2 .idx      -> (record, start byte, var, level)
    length = next record's start - start; last record: object size - start
    refs (s3://noaa-gefs-pds/..., offset, length), one GRIB message = one chunk
    -> group {grid}/{run}z, axes from products.py (mirror of gefs/grids.py)

No template store, no scan_grib, no GRIB bytes read to build. The old GEFS path
(gefs/build_gefs_icechunk.py) needs stage-1 template + stage-2/3 pars per
member; every ref in those pars came from the same .idx anyway.

Store schema (per group):
    sfc var  (time, number, step, latitude, longitude)
    pl var   (time, number, step, isobaricInhPa, latitude, longitude)
    chunks (1, 1, 1[, 1], ny, nx), gribberish Zarr v3 codec, NaN fill
    number 0 = control gec00, 1..N = gepNN   (the old v12 store omits the control)
    time   hours since 1970-01-01 (init), append dim, manifest split 1 per date
The step/member axes are always the product's full axes; --max-step and
--members only limit which refs are written (others stay NaN), so dates built
with different subsets still share one schema.

  python gefs_index_to_icechunk.py --date 20190315 --run 00 --store /path/store --verify 24
  python gefs_index_to_icechunk.py --date 20190315 --store /path/store \\
      --members gec00 gep01 --max-step 48
  python gefs_index_to_icechunk.py --date 20190316 --store /path/store   # grows time
"""
import argparse
import random
import re
import sys
import time as _time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import icechunk
import zarr
import gribberish
import gribberish.zarr  # noqa: F401 -- registers the "gribberish" codec
from gribberish.zarr.codec import GribberishCodec

sys.path.insert(0, str(Path(__file__).resolve().parent))
import products as P  # noqa: E402

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
COORDS = {"time", "number", "step", "isobaricInhPa", "latitude", "longitude"}
MANIFEST_SPLIT_TIME = 1


# ----------------------------------------------------------------------------- http
def get(url, rng=None, tries=6):
    h = {"Range": f"bytes={rng[0]}-{rng[0] + rng[1] - 1}"} if rng else {}
    err = None
    for i in range(tries):
        try:
            return urllib.request.urlopen(urllib.request.Request(url, headers=h),
                                          timeout=120).read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise
            err = e
        except Exception as e:
            err = e
        _time.sleep(min(2 ** i, 30))
    raise err


def list_objects(prefix):
    """{key: size} under prefix, from the anonymous S3 ListObjectsV2 API."""
    out, tok = {}, None
    while True:
        q = {"list-type": "2", "prefix": prefix}
        if tok:
            q["continuation-token"] = tok
        t = get(P.HTTP_PREFIX + "?" + urllib.parse.urlencode(q)).decode()
        for k, s in zip(re.findall(r"<Key>([^<]*)</Key>", t),
                        re.findall(r"<Size>(\d+)</Size>", t)):
            out[k] = int(s)
        m = re.search(r"<NextContinuationToken>([^<]*)</NextContinuationToken>", t)
        if not m:
            return out
        tok = m.group(1)


def http_of(url):
    return P.HTTP_PREFIX + url[len(P.S3_PREFIX):]


def time_value(date, run):
    return int((datetime.strptime(date, "%Y%m%d").replace(tzinfo=timezone.utc)
                - EPOCH).total_seconds() // 3600) + int(run)


# ----------------------------------------------------------------------------- idx
def parse_idx(text, size):
    """wgrib2 .idx text + object size -> list of dict(rec, offset, length, ...).

    `1:0:d=2019031500:HGT:10 mb:anl:ENS=+1` -> record 1 at byte 0. A message's
    length is the next record's start minus its start; the last one runs to the
    end of the object. Sub-records (`3.1:`, `3.2:`) share one message and are
    refused: one chunk must be one decodable field.
    """
    rows = []
    for line in text.splitlines():
        if not line.strip():
            continue
        f = line.split(":")
        if "." in f[0]:
            raise ValueError(f"sub-record in .idx (multi-field message): {line}")
        rows.append(dict(rec=int(f[0]), offset=int(f[1]), date=f[2][2:],
                         abbrev=f[3], level_text=f[4], ftime=f[5],
                         ens=":".join(f[6:])))
    for a, b in zip(rows, rows[1:] + [None]):
        a["length"] = (b["offset"] if b else size) - a["offset"]
        if a["length"] <= 0:
            raise ValueError(f"non-positive length at record {a['rec']}")
    return rows


def index_refs(product, date, run, members=None, max_step=None, threads=32):
    """Every ref of one (date, run) from the .idx files. Returns (refs, gaps, n_files)."""
    prod = P.PRODUCTS[product]
    members = list(members or prod["members"])
    bad = set(members) - set(prod["members"])
    if bad:
        raise SystemExit(f"members {sorted(bad)} not in {product}")
    steps = [s for s in prod["steps"] if max_step is None or s <= max_step]
    sizes = list_objects(prod["list_prefix"].format(date=date, run=run))
    jobs = [(m, s, prod["key"].format(date=date, run=run, member=m, step=s))
            for m in members for s in steps]
    gaps = [k for _, _, k in jobs if k not in sizes or k + ".idx" not in sizes]
    jobs = [j for j in jobs if j[2] not in gaps]

    def fetch(job):
        m, s, key = job
        return m, s, key, parse_idx(get(P.HTTP_PREFIX + key + ".idx").decode(), sizes[key])

    rows, unknown = [], set()
    with ThreadPoolExecutor(threads) as ex:
        for m, s, key, recs in ex.map(fetch, jobs):
            for r in recs:
                if r["date"] != f"{date}{run}":
                    raise SystemExit(f"{key}.idx record {r['rec']} is for {r['date']}")
                tol, level = P.parse_level(r["level_text"])
                name, known = P.array_name(r["abbrev"], tol, level)
                if not known:
                    unknown.add((r["abbrev"], r["level_text"], name))
                rows.append((m, P.member_number(m), s, name, r["abbrev"], tol,
                             level if tol == "isobaricInhPa" else np.nan,
                             r["level_text"], r["ftime"], P.S3_PREFIX + key,
                             r["offset"], r["length"], r["rec"]))
    refs = pd.DataFrame(rows, columns=["member", "number", "step_h", "name", "abbrev",
                                       "typeOfLevel", "level", "level_text", "ftime",
                                       "url", "offset", "length", "rec"])
    for u in sorted(unknown):
        print(f"  NOTE: field {u[0]} @ {u[1]!r} has no entry in products.NAMES -> {u[2]}")
    key = ["number", "step_h", "name", "level"]
    dup = refs[refs.duplicated(key, keep=False)]
    if len(dup):
        raise SystemExit(f"{len(dup)} records collide on {key}:\n{dup.head(10)}")
    # a name must stand for one (abbrev, typeOfLevel[, level text]) only
    per = refs[refs.typeOfLevel != "isobaricInhPa"].groupby("name").level_text.nunique()
    per_pl = refs[refs.typeOfLevel == "isobaricInhPa"].groupby("name").abbrev.nunique()
    if (per > 1).any() or (per_pl > 1).any():
        raise SystemExit(f"names covering >1 field: {per[per > 1].to_dict()} "
                         f"{per_pl[per_pl > 1].to_dict()}")
    both = set(refs.loc[refs.typeOfLevel == "isobaricInhPa", "name"]) & \
        set(refs.loc[refs.typeOfLevel != "isobaricInhPa", "name"])
    if both:
        raise SystemExit(f"names used both on and off pressure levels: {both}")
    return refs, gaps, len(jobs)


# ----------------------------------------------------------------------------- store
def anon_auth():
    return icechunk.containers_credentials({P.S3_PREFIX: icechunk.s3_anonymous_credentials()})


def storage_of(path):
    return icechunk.local_filesystem_storage(str(path))


def open_or_create(storage):
    if icechunk.Repository.exists(storage):
        return icechunk.Repository.open(storage, authorize_virtual_chunk_access=anon_auth())
    cfg = icechunk.RepositoryConfig.default()
    cfg.set_virtual_chunk_container(icechunk.VirtualChunkContainer(
        P.S3_PREFIX, icechunk.s3_store(region=P.REGION, anonymous=True)))
    cfg.manifest = icechunk.ManifestConfig(
        splitting=icechunk.ManifestSplittingConfig.from_dict({
            icechunk.ManifestSplitCondition.AnyArray(): {
                icechunk.ManifestSplitDimCondition.DimensionName("time"):
                    MANIFEST_SPLIT_TIME}}))
    return icechunk.Repository.create(storage, cfg, authorize_virtual_chunk_access=anon_auth())


def expected_coords(product):
    prod = P.PRODUCTS[product]
    c = {"number": np.array([P.member_number(m) for m in prod["members"]], dtype="int16"),
         "step": np.array(prod["steps"], dtype="int32"),
         "latitude": P.latitudes(prod["grid"]),
         "longitude": P.longitudes(prod["grid"])}
    if prod["levels"]:
        c["isobaricInhPa"] = np.array(prod["levels"], dtype="float64")
    return c


COORD_ATTRS = {
    "time": {"units": "hours since 1970-01-01", "calendar": "proleptic_gregorian",
             "standard_name": "time", "long_name": "initialization time"},
    "number": {"long_name": "ensemble member: 0 = control gec00, N = gepNN"},
    "step": {"units": "hours", "long_name": "forecast lead time"},
    "isobaricInhPa": {"units": "hPa", "long_name": "pressure level"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east", "convention": "0-360 (GEFS scan origin 0E)"},
}


def ensure_group(store, grp, product):
    try:
        zarr.open_group(store=store, path=grp, mode="r", zarr_format=3)
        return False
    except Exception:
        pass
    prod = P.PRODUCTS[product]
    zarr.create_group(store=store, path=grp, zarr_format=3,
                      attributes={"product": product, "era": prod["era"],
                                  "grid": prod["grid"],
                                  "source": P.S3_PREFIX + prod["key"],
                                  "built_by": "gefs/index-icechunk/gefs_index_to_icechunk.py"
                                              " (.idx only, no template)"})
    items = [("time", np.zeros(0, dtype="int64"))] + list(expected_coords(product).items())
    for name, data in items:
        shape = data.shape if data.size else (0,)
        arr = zarr.create_array(store, name=f"{grp}/{name}", shape=shape, dtype=data.dtype,
                                chunks=(max(1, shape[0]),), dimension_names=[name],
                                attributes=COORD_ATTRS[name])
        if data.size:
            arr[:] = data
    return True


def check_coords(g, product):
    for name, want in expected_coords(product).items():
        got = g[name][:]
        if got.shape != want.shape or not np.allclose(got, want):
            raise SystemExit(f"{name} in the store disagrees with products.py -- "
                             f"refusing to append (rebuild instead)")


def write_date(repo, product, date, run, refs):
    prod = P.PRODUCTS[product]
    grp = P.group_of(product, run)
    ny, nx = P.GRIDS[prod["grid"]]["ny"], P.GRIDS[prod["grid"]]["nx"]
    coords = expected_coords(product)
    n_mem, n_step = len(coords["number"]), len(coords["step"])
    mem_idx = {int(n): i for i, n in enumerate(coords["number"])}
    step_idx = {int(s): i for i, s in enumerate(coords["step"])}
    lev_idx = {float(v): i for i, v in enumerate(prod["levels"])}
    bad = set(refs.level.dropna()) - set(lev_idx)
    if bad:
        raise SystemExit(f"pressure levels {sorted(bad)} not in {product} levels")
    tval = time_value(date, run)

    session = repo.writable_session("main")
    store = session.store
    created = ensure_group(store, grp, product)
    g = zarr.open_group(store=store, path=grp, mode="r+", zarr_format=3)
    if not created:
        check_coords(g, product)
    tarr = g["time"]
    existing = tarr[:] if tarr.shape[0] else np.array([], dtype="int64")
    if tval in existing:
        raise SystemExit(f"{date} {run}z already in {grp}")
    if existing.size and tval < existing.max():
        print(f"  NOTE: {date} is earlier than the group tip -- time axis becomes "
              f"unsorted; readers should sortby('time')")
    ti = int(tarr.shape[0])
    n_time = ti + 1
    tarr.resize((n_time,))
    tarr[ti] = tval
    for name in list(g.array_keys()):
        if name not in COORDS and g[name].shape[0] != n_time:
            g[name].resize((n_time,) + g[name].shape[1:])

    n_set, new_arrays = 0, []
    for name, sub in refs.groupby("name", sort=True):
        is_pl = bool(sub.level.notna().all())
        if is_pl:
            full = (n_time, n_mem, n_step, len(lev_idx), ny, nx)
            chunks = (1, 1, 1, 1, ny, nx)
            dims = ["time", "number", "step", "isobaricInhPa", "latitude", "longitude"]
        else:
            full = (n_time, n_mem, n_step, ny, nx)
            chunks = (1, 1, 1, ny, nx)
            dims = ["time", "number", "step", "latitude", "longitude"]
        path = f"{grp}/{name}"
        if name in g:
            assert g[name].shape == full, f"{path}: shape {g[name].shape} != {full}"
        else:
            r0 = sub.iloc[0]
            attrs = {"grib_abbrev": r0.abbrev, "typeOfLevel": r0.typeOfLevel}
            if not is_pl:
                attrs["grib_level"] = r0.level_text
            zarr.create_array(store, name=path, shape=full, chunks=chunks, dtype="float32",
                              fill_value=float("nan"), serializer=GribberishCodec(var=name),
                              compressors=None, filters=None, dimension_names=dims,
                              attributes=attrs)
            new_arrays.append(name)
        specs = [icechunk.VirtualChunkSpec(
            index=[ti, mem_idx[int(r.number)], step_idx[int(r.step_h)]]
            + ([lev_idx[float(r.level)]] if is_pl else []) + [0, 0],
            location=r.url, offset=int(r.offset), length=int(r.length))
            for r in sub.itertuples()]
        rejected = store.set_virtual_refs(path, specs, validate_containers=True)
        assert not rejected, f"{path}: rejected refs {rejected[:3]}"
        n_set += len(specs)
    snap = session.commit(f"{grp} {date} {run}z: {refs.number.nunique()} members, "
                          f"{n_set} refs from .idx (time index {ti})")
    return dict(grp=grp, ti=ti, n_set=n_set, snap=snap, created=created,
                new_arrays=new_arrays)


# ----------------------------------------------------------------------------- verify
def open_group_ro(storage, grp):
    repo = icechunk.Repository.open(storage, authorize_virtual_chunk_access=anon_auth())
    return zarr.open_group(store=repo.readonly_session("main").store, path=grp,
                           mode="r", zarr_format=3)


def chunk_index(g, refs_row, ti, product):
    prod = P.PRODUCTS[product]
    mi = list(g["number"][:]).index(int(refs_row.number))
    si = list(g["step"][:]).index(int(refs_row.step_h))
    idx = (ti, mi, si)
    if not np.isnan(refs_row.level):
        idx += (list(prod["levels"]).index(refs_row.level),)
    return idx


def compare_chunk(g, r, ti, product):
    """(equal, detail): store read vs direct HTTPS range read + gribberish decode."""
    got = np.asarray(g[r["name"]][chunk_index(g, r, ti, product)])
    raw = get(http_of(r.url), (int(r.offset), int(r.length)))
    msg = gribberish.parse_grib_message(raw, 0)
    want = np.asarray(msg.data(), dtype="float32").reshape(got.shape)
    md = msg.metadata
    # gribberish names some NCEP fields 'missing' (e.g. ULWRF): compare when it knows
    meta_ok = (md.var_abbrev.upper() in (r.abbrev, "MISSING") and md.message_size == int(r.length))
    eq = np.array_equal(got, want, equal_nan=True)
    return eq and meta_ok, dict(equal=bool(eq), abbrev=md.var_abbrev,
                                size=md.message_size, finite=bool(np.isfinite(got).any()))


def pick_sample(refs, n, seed):
    """Forced picks (first/last step, control/last member, a pl field) + random."""
    rng = random.Random(seed)
    steps = sorted(refs.step_h.unique())
    nums = sorted(refs.number.unique())
    groups = [refs[(refs.step_h == s) & (refs.number == m) & (refs.level.notna() == pl)]
              for s in (steps[0], steps[-1]) for m in (nums[0], nums[-1]) for pl in (False, True)]
    forced = [c.iloc[[rng.randrange(len(c))]] for c in groups if len(c)]
    rest = refs.sample(max(0, n - len(forced)), random_state=seed)
    return pd.concat(forced + [rest]).head(max(n, len(forced)))


def verify(storage, product, date, run, refs, n, seed):
    grp = P.group_of(product, run)
    g = open_group_ro(storage, grp)
    ti = [int(t) for t in g["time"][:]].index(time_value(date, run))
    ok, bad = 0, []
    sample = pick_sample(refs, n, seed)
    for _, r in sample.iterrows():
        lev = f"@{r.level:g}hPa" if not np.isnan(r.level) else ""
        tag = f"{r['name']}{lev} m{int(r.number)} f{int(r.step_h):03d}"
        try:
            same, d = compare_chunk(g, r, ti, product)
        except Exception as e:
            same, d = False, {"error": str(e).splitlines()[0][:80]}
        ok += same
        if not same:
            bad.append(tag)
        print(f"      {tag:34s} {'equal' if same else 'DIFF ' + str(d)}")
    return ok, len(sample), bad


# ----------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--date", required=True, help="YYYYMMDD")
    ap.add_argument("--run", default="00", choices=["00", "06", "12", "18"])
    ap.add_argument("--product", default=None, choices=sorted(P.PRODUCTS),
                    help="default: by era (products.product_for)")
    ap.add_argument("--store", required=True, help="local directory")
    ap.add_argument("--members", nargs="+", default=None, help="e.g. gec00 gep01 (default all)")
    ap.add_argument("--max-step", type=int, default=None, help="last forecast hour to write")
    ap.add_argument("--verify", type=int, default=24, help="chunks to read back (0: skip)")
    ap.add_argument("--verify-only", action="store_true")
    ap.add_argument("--allow-gaps", action="store_true",
                    help="commit even if some GRIB/.idx files are missing")
    ap.add_argument("--threads", type=int, default=32)
    ap.add_argument("--seed", type=int, default=20190315)
    args = ap.parse_args()
    product = args.product or P.product_for(args.date, args.run)

    t0 = _time.time()
    refs, gaps, n_files = index_refs(product, args.date, args.run, args.members,
                                     args.max_step, args.threads)
    t_idx = _time.time() - t0
    n_pl = refs.loc[refs.level.notna(), "name"].nunique()
    print(f"{product} {args.date} {args.run}z: {len(refs)} refs from {n_files} .idx files "
          f"in {t_idx:.1f}s -- {refs.name.nunique() - n_pl} single-level + {n_pl} "
          f"pressure-level vars, {refs.number.nunique()} members, "
          f"{refs.step_h.nunique()} steps ({refs.step_h.min()}..{refs.step_h.max()} h)")
    if gaps:
        print(f"  GAPS: {len(gaps)} expected files missing on S3: {gaps[:5]}")
        if not args.allow_gaps and not args.verify_only:
            raise SystemExit("refusing to commit with gaps (--allow-gaps to override)")

    storage = storage_of(args.store)
    if not args.verify_only:
        t0 = _time.time()
        out = write_date(open_or_create(storage), product, args.date, args.run, refs)
        print(f"  committed {out['n_set']} refs at {out['grp']}[time={out['ti']}] -> "
              f"{out['snap']} ({_time.time() - t0:.1f}s)"
              + (" -- new group" if out["created"] else ""))
        if out["new_arrays"] and not out["created"]:
            print(f"  arrays first seen on this date: {out['new_arrays']}")
    if args.verify:
        t0 = _time.time()
        ok, n, bad = verify(storage, product, args.date, args.run, refs, args.verify, args.seed)
        print(f"  read-back: {ok}/{n} chunks equal their direct decode "
              f"({_time.time() - t0:.1f}s)" + (f" -- {bad[:3]}" if bad else ""))
        return 0 if ok == n else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
