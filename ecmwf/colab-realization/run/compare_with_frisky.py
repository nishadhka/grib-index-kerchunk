"""Compare the Colab/Dask global store with the frisky-built EWC store, value for value.

The frisky pipeline (ewc-realization) decoded the same ECMWF messages (from the AWS copy, byte-identical to the GCS copy) and stored the East Africa
box. Our global store, cut to that box, must therefore match it exactly wherever both have the channel.

  python compare_with_frisky.py --date 2025-06-02 --ours sc:forecasts/ecmwf-ifs-0p25-earth-realized/<store> --branch staging \
      --frisky forecasts/ecmwf-ifs-ea-swio-realized-v3/49r1-jja2025 --full-fields 6 --samples 200

Reads anonymously. Reports: coordinate agreement, per-channel exact-equality on random (step, member) fields, a full-field comparison for a few, and any difference.
"""
from __future__ import annotations

import argparse
import random
import sys

import numpy as np

import realize_global as R


def open_frisky(prefix):
    import icechunk as ic
    import xarray as xr
    st = ic.s3_storage(bucket=R.SC_BUCKET, prefix=prefix, endpoint_url=R.SC_ENDPOINT, region=R.SC_REGION,
                       anonymous=True, from_env=False, force_path_style=True)
    repo = ic.Repository.open(st)
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False, zarr_format=3, decode_timedelta=True, chunks=None)


def open_ours(spec, branch):
    import icechunk as ic
    import xarray as xr
    repo = ic.Repository.open(R._storage(spec, anonymous=True))
    return xr.open_zarr(repo.readonly_session(branch=branch).store, consolidated=False, zarr_format=3, decode_timedelta=True, chunks=None)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    ap.add_argument("--ours", required=True)
    ap.add_argument("--branch", default="staging")
    ap.add_argument("--frisky", required=True, help="prefix of the frisky-built store under e4drr-project")
    ap.add_argument("--steps-per-channel", type=int, default=3, help="steps compared per channel (first, last and random ones)")
    ap.add_argument("--full-fields", type=int, default=0, help="channels compared at ALL steps (slow)")
    ap.add_argument("--seed", type=int, default=11)
    a = ap.parse_args()

    fr, ours = open_frisky(a.frisky), open_ours(a.ours, a.branch)
    t = np.datetime64(a.date)
    common = sorted(set(fr.data_vars) & set(ours.data_vars))
    print(f"frisky channels {len(fr.data_vars)}, ours {len(ours.data_vars)}, common {len(common)}; only frisky: {sorted(set(fr.data_vars)-set(ours.data_vars))}")
    print(f"only ours ({len(set(ours.data_vars)-set(fr.data_vars))}): {sorted(set(ours.data_vars)-set(fr.data_vars))}")

    # --- 1. coordinates: our global grid cut to the frisky box must be the frisky coordinates
    box = ours.sel(latitude=slice(float(fr.latitude[0]), float(fr.latitude[-1])), longitude=slice(float(fr.longitude[0]), float(fr.longitude[-1])))
    bad = []
    for k in ("latitude", "longitude", "number"):
        same = box[k].shape == fr[k].shape and bool(np.allclose(box[k].values, fr[k].values))
        print(f"  coordinate {k:9s}: {'identical' if same else 'DIFFERENT'} ({box[k].size} vs {fr[k].size})")
        if not same:
            bad.append(k)
    if not np.array_equal(box.step.values, fr.step.values):
        print("  steps differ"); bad.append("step")
    else:
        print(f"  coordinate step     : identical ({fr.step.size})")
    if bad:
        print("RESULT: FAIL (coordinates)"); sys.exit(2)

    # --- 2. (channel, step) pairs, ALL members at once (a chunk holds all 51 members, so this costs one chunk read)
    rng = random.Random(a.seed)
    per = {n: [0, 0] for n in common}                    # equal, total
    worst = []
    last = fr.sizes["step"] - 1
    for n in common:
        for i in sorted({0, last, *rng.sample(range(1, last), a.steps_per_channel - 2)}):
            x = fr[n].sel(time=t).isel(step=i).values
            y = box[n].sel(time=t).isel(step=i).values
            same = np.array_equal(x, y, equal_nan=True)
            per[n][1] += 1; per[n][0] += same
            if not same:
                both = np.isfinite(x) & np.isfinite(y)
                worst.append((n, i, float(np.nanmax(np.abs(x[both] - y[both]))) if both.any() else float("nan"),
                              int((np.isnan(x) != np.isnan(y)).sum())))
    tot_eq = sum(v[0] for v in per.values()); tot = sum(v[1] for v in per.values())
    print(f"\n(channel, step) pairs, all {fr.sizes['number']} members, exact equality (bit for bit, NaNs in the same places): {tot_eq}/{tot}")
    print("  channels compared:", sum(1 for v in per.values() if v[1]), "of", len(common), "| channels with any difference:", sorted(n for n, v in per.items() if v[0] != v[1]) or "none")
    for w in worst[:8]:
        print("  DIFF (channel, step, max |difference|, NaN-position mismatches):", w)

    # --- 3. optionally, every step of a few channels
    full_bad = 0
    for n in rng.sample(common, min(a.full_fields, len(common))):
        x = fr[n].sel(time=t).values
        y = box[n].sel(time=t).values
        same = np.array_equal(x, y, equal_nan=True)
        full_bad += (not same)
        print(f"  full channel {n:7s} {x.shape}: {'identical' if same else 'DIFFERENT'}  (finite {float(np.isfinite(x).mean()):.3f})")

    ok = (tot_eq == tot) and full_bad == 0
    print("\nRESULT:", "PASS: our global store, cut to the box, equals the frisky-built store" if ok else "FAIL: see differences above")
    sys.exit(0 if ok else 2)


if __name__ == "__main__":
    main()
