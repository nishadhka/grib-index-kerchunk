"""Verify a realized global store against its source, and (only if asked) point `main` at the verified snapshot.

  python check_global.py --sink local:/path --source local:/path --date 2025-06-02 --branch staging --samples 24
  python check_global.py ... --publish        # needs write credentials; moves main to the checked snapshot

Checks:  1. dims, coordinates and attributes (incl. the attribution text);
         2. every channel: the share of initialised chunks and of finite values on a probe slice;
         3. N random (channel, step, member) fields re-read from the SOURCE virtual store and compared bit for bit
            with the realized store (catches member/step/level mix-ups and write errors);
         4. physical sanity: ranges of a few well-known fields.
Reads are anonymous when the spec is sc: and --publish is not given.
"""
from __future__ import annotations

import argparse
import random
import sys

import numpy as np

import realize_global as R


def open_sink_ds(spec, branch, anonymous):
    import icechunk as ic
    import xarray as xr
    repo = ic.Repository.open(R._storage(spec, anonymous=anonymous))
    sess = repo.readonly_session(branch=branch)
    ds = xr.open_zarr(sess.store, consolidated=False, zarr_format=3, decode_timedelta=True, chunks=None)
    return repo, sess, ds


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sink", required=True)
    ap.add_argument("--source", required=True)
    ap.add_argument("--date", required=True)
    ap.add_argument("--era-group", default="49r1/00z", help="or 'auto': from ecmwf/grids.py by --date")
    ap.add_argument("--branch", default=R.STAGING)
    ap.add_argument("--samples", type=int, default=24)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--publish", action="store_true")
    a = ap.parse_args()

    repo, sess, ds = open_sink_ds(a.sink, a.branch, anonymous=not a.publish)
    src = R.open_source(a.source, R.era_groups([a.date], a.era_group)[a.date])
    bad = []
    print(f"snapshot {sess.snapshot_id} on {a.branch}")
    print("dims:", dict(ds.sizes))
    print("time:", ds.time.values, "| steps h:", int(ds.step.values[0] / np.timedelta64(1, 'h')), "->",
          int(ds.step.values[-1] / np.timedelta64(1, 'h')), "| members:", ds.sizes["number"])
    for k in ("attribution", "changes"):
        if k not in ds.attrs:
            bad.append(f"missing attribute {k}")
    print("attribution:", ds.attrs.get("attribution", "MISSING")[:90])
    names = sorted(ds.data_vars)
    times = [str(t)[:10] for t in ds.time.values]
    if a.date not in times:
        print(f"result: date {a.date} is not on the store's time axis {times}"); sys.exit(2)
    ti = times.index(a.date)                              # a multi-date store holds several dates; check the requested one
    print(f"checking {a.date} (time index {ti} of {len(times)})")
    chans = {c[2]: c for c in R.CHANNELS}
    unknown = [n for n in names if n not in chans]
    if unknown:
        bad.append(f"unexpected variables {unknown}")

    # 2. coverage: a 40x40 window (one chunk) of member 0 at two steps, per channel
    WIN = dict(latitude=slice(300, 340), longitude=slice(600, 640))
    print("\ncoverage (member 0, 40x40 window, steps 24 h and last): finite fraction")
    probe = sorted({8, ds.sizes["step"] - 1} & set(range(ds.sizes["step"])))
    gaps = []                                             # empty here AND in the source: a gap in the open data itself

    def src_da(c):
        v = R.source_var(c, a.date)
        if v not in src:
            return None
        da = src[v]
        return da.sel(isobaricInhPa=float(c[1])) if c[1] is not None else da
    for n in names:
        fr = [float(np.isfinite(ds[n].isel(time=ti, number=0, step=i, **WIN).values).mean()) for i in probe]
        flag = "" if min(fr) > 0.5 else "  <-- partly empty (expected for lsm)"
        if max(fr) == 0.0 and n in chans:
            sd = src_da(chans[n])
            if sd is None:
                flag, why = "  <-- absent from the source (open-data gap)", "absent from the source"
            else:
                sf = [float(np.isfinite(sd.sel(time=np.datetime64(a.date), number=0, step=src.step.values[i]).isel(**WIN).values).mean())
                      for i in probe]
                why = "empty in the source too" if max(sf) == 0.0 else None
                flag = f"  <-- {why} (open-data gap)" if why else f"  <-- EMPTY, but the source has data {sf}"
            if why:
                gaps.append(f"{n}: {why}")
            else:
                bad.append(f"{n}: no finite data at the probe steps, the source has some")
        elif max(fr) == 0.0:
            bad.append(f"{n}: no finite data at the probe steps")
        print(f"  {n:8s} {['%.2f' % f for f in fr]}{flag}")

    # 3. bit-for-bit against the source, on random 120x120 windows
    rng = random.Random(a.seed)
    ok = 0
    print(f"\n{a.samples} random windows vs the source virtual store:")
    gap_names = {g.split(":")[0] for g in gaps}
    eligible = [n for n in names if n in chans and n not in gap_names] or names
    for _ in range(a.samples):
        n = rng.choice(eligible)
        c = chans[n]
        i = rng.randrange(ds.sizes["step"])
        m = rng.randrange(ds.sizes["number"])
        la, lo = rng.randrange(0, 721 - 120), rng.randrange(0, 1440 - 120)
        w = dict(latitude=slice(la, la + 120), longitude=slice(lo, lo + 120))
        da = src[R.source_var(c, a.date)]
        if c[1] is not None:
            da = da.sel(isobaricInhPa=float(c[1]))
        want = da.sel(time=np.datetime64(a.date), number=m, step=src.step.values[i]).isel(**w).values
        got = ds[n].isel(time=ti, step=i, number=m, **w).values
        same = np.array_equal(want, got, equal_nan=True)
        ok += same
        print(f"  {n:7s} step {i:2d} member {m:2d} window ({la},{lo})  {'equal' if same else 'DIFFERENT'}"
              f"  (finite {float(np.isfinite(got).mean()):.2f})")
        if not same:
            bad.append(f"{n} step {i} member {m} differs from the source")

    # 4. sanity
    sane = {"t2m": (180, 340), "msl": (85000, 110000), "sp": (40000, 110000), "tcwv": (0, 120)}
    print("\nranges at step 0, member 0 (a 400x720 window):")
    for n, (lo, hi) in sane.items():
        if n in ds:
            v = ds[n].isel(time=ti, step=0, number=0, latitude=slice(100, 500), longitude=slice(0, 720)).values
            mn, mx = float(np.nanmin(v)), float(np.nanmax(v))
            print(f"  {n:5s} {mn:10.2f} .. {mx:10.2f}")
            if mn < lo or mx > hi:
                bad.append(f"{n} outside {lo}..{hi}")

    note = f" (open-data gaps, empty in the source too: {', '.join(g.split(':')[0] for g in gaps)})" if gaps else ""
    print(f"\nresult: {ok}/{a.samples} fields equal;", (("PASS" + note) if not bad else f"{len(bad)} PROBLEM(S): {bad[:5]}"))
    if bad:
        sys.exit(2)
    if a.publish:
        repo.reset_branch("main", sess.snapshot_id)
        print(f"main now points at {sess.snapshot_id}")
    else:
        print("main not moved (use --publish after reviewing this output)")


if __name__ == "__main__":
    main()
