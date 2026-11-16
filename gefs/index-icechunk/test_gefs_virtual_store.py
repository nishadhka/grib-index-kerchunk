# /// script
# requires-python = ">=3.11"
# dependencies = ["icechunk>=2.1", "zarr>=3.2", "pandas", "numpy", "gribberish>=1.4"]
# ///
"""Does a store built by gefs_index_to_icechunk.py return the right bytes?

  (a) structure  group + attrs; coordinates == products.py grid table, and the
                 grid table == Section 3 of real messages (first + last step);
                 variables, members, steps, levels present; EVERY chunk in the
                 store vs the .idx re-read now: same (var, member, step, level)
                 set (0 missing, 0 extra) and every chunk's stored length ==
                 its .idx-derived message length
  (b) bytes      N chunks (>= 1 per variable, first/last step, control and last
                 member, pressure-level fields) read through icechunk + zarr
                 (virtual container authorized anonymously) == a direct HTTPS
                 range read + gribberish decode, bit for bit; plus the decoded
                 message's own metadata agrees with the .idx line (abbrev,
                 init time, valid time, pl level, ensemble number, grid shape)
  (c) old store  the published template-built store (source.coop) is opened:
                 is this date in it? If not, says so and why. With
                 --compare-new-store/--compare-date, a v12 date built by the
                 new builder is compared field by field against the old store.

Exit 0 only if every check passes (a SKIP is not a failure).

  python test_gefs_virtual_store.py --store /path/store --date 20190315 --run 00 --n 60
  python test_gefs_virtual_store.py --store /path/store --date 20190315 \\
      --compare-new-store /path/v12store --compare-date 20240301
"""
import argparse
import asyncio
import random
import sys
import time as _time
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import icechunk
import zarr
import gribberish
import gribberish.zarr  # noqa: F401

sys.path.insert(0, str(Path(__file__).resolve().parent))
import products as P  # noqa: E402
import gefs_index_to_icechunk as B  # noqa: E402

RESULTS = []      # (section, name, status, detail)
OLD_STORE = dict(bucket="e4drr-project", prefix="forecasts/noaa_gefs_aws_s3_icechunk_vd",
                 endpoint_url="https://data.source.coop", group="0p25/00z")
# fields that must be in any GEFS primary-product group (names as in the old store)
CORE = {"v11-1p00": {"t2m", "r2", "u10", "v10", "tp", "tmax", "tmin", "sp", "prmsl", "pwat",
                     "tcc", "sdswrf", "sdlwrf", "gh", "t", "r", "u", "v"},
        "v12-0p25s": {"t2m", "r2", "u10", "v10", "tp", "tmax", "tmin", "sp", "prmsl", "pwat",
                      "tcc", "sdswrf", "sdlwrf", "cape", "gust", "vis"}}


def check(section, name, ok, detail="", skip=False):
    status = "SKIP" if skip else ("PASS" if ok else "FAIL")
    RESULTS.append((section, name, status, detail))
    print(f"  [{status}] {name}" + (f" -- {detail}" if detail else ""))
    return ok


# ----------------------------------------------------------------------------- (a)
def structure(storage, product, date, run, refs, gaps):
    print("== (a) structure ==")
    prod = P.PRODUCTS[product]
    grp = P.group_of(product, run)
    repo = icechunk.Repository.open(storage, authorize_virtual_chunk_access=B.anon_auth())
    check("a", "virtual chunk container registered",
          P.S3_PREFIX in (repo.config.virtual_chunk_containers or {}),
          str(sorted(repo.config.virtual_chunk_containers or {})))
    store = repo.readonly_session("main").store
    g = zarr.open_group(store=store, path=grp, mode="r", zarr_format=3)
    check("a", f"group {grp} is product {product}", g.attrs.get("product") == product,
          str(g.attrs.get("product")))
    times = [int(t) for t in g["time"][:]]
    tval = B.time_value(date, run)
    if not check("a", f"time axis holds {date} {run}z", tval in times,
                 f"{len(times)} time(s)"):
        return g, None
    ti = times.index(tval)
    check("a", "time axis unique", len(set(times)) == len(times))

    for name, want in B.expected_coords(product).items():
        got = g[name][:]
        check("a", f"coord {name} == table", got.shape == want.shape and np.allclose(got, want),
              f"n={got.size} [{got[0]:g} .. {got[-1]:g}]")
    # the table itself against the bytes: Section 3 of a first- and a last-step message
    for r in (refs.sort_values("step_h").iloc[0], refs.sort_values("step_h").iloc[-1]):
        hdr = P.grid_header(B.get(B.http_of(r.url), (int(r.offset), int(r.length))))
        bad = P.check_grid_header(hdr, prod["grid"])
        check("a", f"GRIB Section 3 == grid table ({r['name']} f{int(r.step_h):03d})", not bad,
              "; ".join(bad) or f"Ni={hdr['Ni']} Nj={hdr['Nj']} Lo1={hdr['Lo1']} La1={hdr['La1']}")

    data_vars = sorted(set(g.array_keys()) - B.COORDS)
    idx_vars = sorted(refs.name.unique())
    check("a", "variables in store == variables in .idx", data_vars == idx_vars,
          f"{len(data_vars)} vars; store-only {sorted(set(data_vars) - set(idx_vars))}, "
          f"idx-only {sorted(set(idx_vars) - set(data_vars))}")
    missing_core = CORE[product] - set(data_vars)
    check("a", "core variables present", not missing_core,
          f"missing {sorted(missing_core)}" if missing_core else f"{len(CORE[product])} core vars")
    pl_vars = sorted(refs.loc[refs.level.notna(), "name"].unique())
    for v in pl_vars:
        ok = "isobaricInhPa" in g[v].metadata.dimension_names
        if not ok:
            check("a", f"{v} has an isobaricInhPa axis", False)
    if pl_vars:
        levs = sorted(refs.level.dropna().unique())
        check("a", "pressure levels in .idx == level axis", levs == sorted(prod["levels"]),
              f"{[int(x) for x in levs]}")
    check("a", "all product members present", sorted(refs.member.unique()) == sorted(prod["members"]),
          f"{refs.number.nunique()} members ({refs.member.min()}..{refs.member.max()})")
    check("a", "all product steps present", sorted(refs.step_h.unique()) == list(prod["steps"]),
          f"{refs.step_h.nunique()} steps ({refs.step_h.min()}..{refs.step_h.max()} h)")
    check("a", "no GRIB/.idx file missing on S3", not gaps, f"{len(gaps)} gaps {gaps[:3]}")

    # members agree with each other at every step (same field set)
    sets = refs.groupby(["step_h", "number"]).apply(
        lambda d: frozenset(zip(d["name"], d.level.fillna(-1))), include_groups=False)
    uneven = [(s, sorted(int(m) for m in grp_.index.get_level_values("number")))
              for s, grp_ in sets.groupby(level="step_h") if grp_.nunique() > 1]
    check("a", "every member has the same fields at each step", not uneven,
          f"{len(uneven)} uneven steps {uneven[:2]}" if uneven else
          f"fields/step: {sorted(refs.groupby('step_h').size().div(refs.number.nunique()).astype(int).unique())}")

    # EVERY chunk the store holds for this date vs the .idx: key set + lengths
    t0 = _time.time()
    mem_idx = {int(n): i for i, n in enumerate(g["number"][:])}
    step_idx = {int(s): i for i, s in enumerate(g["step"][:])}
    lev_idx = {float(v): i for i, v in enumerate(prod["levels"])}
    want = {}
    for r in refs.itertuples():
        k = (r.name, ti, mem_idx[r.number], step_idx[r.step_h]) + \
            ((lev_idx[r.level],) if not np.isnan(r.level) else ())
        want[k] = int(r.length)

    async def listing():
        keys = [k async for k in store.list_prefix(f"{grp}/") if "/c/" in k]
        sel = []
        for k in keys:
            name, _, idx = k[len(grp) + 1:].partition("/c/")
            if name in B.COORDS:
                continue
            t = tuple(int(x) for x in idx.split("/"))
            if t[0] == ti:
                sel.append((k, (name,) + t[:-2]))
        sizes = []
        for i in range(0, len(sel), 5000):
            sizes += await asyncio.gather(*[store.getsize(k) for k, _ in sel[i:i + 5000]])
        return {key: s for (_, key), s in zip(sel, sizes)}

    have = asyncio.run(listing())
    miss = set(want) - set(have)
    extra = set(have) - set(want)
    wrong = [k for k in set(want) & set(have) if want[k] != have[k]]
    check("a", "every .idx record has a chunk in the store (no missing refs)", not miss,
          f"{len(have)} chunks in store for {date}, {len(want)} records in .idx, "
          f"{len(miss)} missing {sorted(miss)[:2]}")
    check("a", "no chunk without an .idx record", not extra, f"{len(extra)} extra")
    check("a", "every chunk length == .idx-derived message length", not wrong,
          f"{len(wrong)} differ ({_time.time() - t0:.1f}s)")
    return g, ti


# ----------------------------------------------------------------------------- (b)
def sample_refs(refs, n, seed):
    rng = random.Random(seed)
    steps, nums = sorted(refs.step_h.unique()), sorted(refs.number.unique())
    picks = []
    for name, d in refs.groupby("name"):            # >= 1 per variable
        picks.append(d.iloc[[rng.randrange(len(d))]])
    for s in (steps[0], steps[-1]):                 # first/last step x control/last member x pl/sfc
        for m in (nums[0], nums[-1]):
            for pl in (False, True):
                d = refs[(refs.step_h == s) & (refs.number == m) & (refs.level.notna() == pl)]
                if len(d):
                    picks.append(d.iloc[[rng.randrange(len(d))]])
    out = pd.concat(picks)
    if len(out) < n:
        out = pd.concat([out, refs.drop(out.index).sample(n - len(out), random_state=seed)])
    return out


def bytes_check(g, ti, product, date, run, refs, n, seed):
    print(f"== (b) chunks through the store vs direct range read + gribberish ==")
    prod = P.PRODUCTS[product]
    ny, nx = P.GRIDS[prod["grid"]]["ny"], P.GRIDS[prod["grid"]]["nx"]
    init = pd.Timestamp(f"{date}T{run}", tz="UTC").to_pydatetime()
    sample = sample_refs(refs, n, seed)
    ok, bad, meta_bad, n_finite = 0, [], [], 0
    for _, r in sample.iterrows():
        lev = f"@{r.level:g}" if not np.isnan(r.level) else ""
        tag = f"{r['name']}{lev} m{int(r.number)} f{int(r.step_h):03d}"
        try:
            got = np.asarray(g[r["name"]][B.chunk_index(g, r, ti, product)])
            raw = B.get(B.http_of(r.url), (int(r.offset), int(r.length)))
            msg = gribberish.parse_grib_message(raw, 0)
            want = np.asarray(msg.data(), dtype="float32").reshape(got.shape)
            same = bool(np.array_equal(got, want, equal_nan=True))
            md = msg.metadata
            probs = []
            if md.var_abbrev.upper() not in (r.abbrev, "MISSING"):
                probs.append(f"abbrev {md.var_abbrev}!={r.abbrev}")
            if md.reference_date != init:
                probs.append(f"init {md.reference_date}")
            if r.ftime.endswith("hour fcst") and "-" not in r.ftime and \
                    md.forecast_date != init + timedelta(hours=int(r.step_h)):
                probs.append(f"valid {md.forecast_date}")
            if not np.isnan(r.level) and abs(md.level_value - r.level * 100) > 1e-6:
                probs.append(f"level {md.level_value} Pa")
            if tuple(md.grid_shape) != (ny, nx):
                probs.append(f"grid {md.grid_shape}")
            if md.message_size != int(r.length):
                probs.append(f"size {md.message_size}!={r.length}")
            pn = md.perturbation_number
            if int(r.number) > 0 and pn != int(r.number):
                probs.append(f"ENS {pn}")
            n_finite += bool(np.isfinite(got).any())
        except Exception as e:
            same, probs = False, [f"error {str(e).splitlines()[0][:70]}"]
        ok += same
        if not same:
            bad.append(tag)
        if probs:
            meta_bad.append(f"{tag}: {probs}")
        print(f"      {tag:34s} {'equal' if same else 'DIFF'}"
              + (f"  META {probs}" if probs else ""))
    check("b", "chunks read through store == direct decode, bit for bit", ok == len(sample),
          f"{ok}/{len(sample)} equal over {sample['name'].nunique()} vars, "
          f"{sample.number.nunique()} members, {sample.step_h.nunique()} steps"
          + (f"; DIFF {bad[:4]}" if bad else ""))
    check("b", "decoded message metadata agrees with .idx line", not meta_bad,
          f"{len(meta_bad)} disagree {meta_bad[:3]}" if meta_bad else
          "abbrev, init, valid time, level, ENS number, grid shape, size")
    check("b", "sampled chunks decode to finite values", n_finite == len(sample),
          f"{n_finite}/{len(sample)}")


# ----------------------------------------------------------------------------- (c)
def open_old():
    st = icechunk.s3_storage(bucket=OLD_STORE["bucket"], prefix=OLD_STORE["prefix"],
                             endpoint_url=OLD_STORE["endpoint_url"], region="us-east-1",
                             anonymous=True, from_env=False, force_path_style=True)
    cfg = icechunk.RepositoryConfig.default()
    cfg.manifest = icechunk.ManifestConfig(
        preload=icechunk.ManifestPreloadConfig(max_total_refs=0, max_arrays_to_scan=0))
    repo = icechunk.Repository.open(st, config=cfg, authorize_virtual_chunk_access=B.anon_auth())
    return zarr.open_group(store=repo.readonly_session("main").store, path=OLD_STORE["group"],
                           mode="r", zarr_format=3)


def old_store(product, date, run, cmp_store, cmp_date, n_cmp, seed):
    print("== (c) old template-built store ==")
    where = f"s3://{OLD_STORE['bucket']}/{OLD_STORE['prefix']} group {OLD_STORE['group']}"
    t0 = _time.time()
    try:
        old = open_old()
        otimes = [int(t) for t in old["time"][:]]
    except Exception as e:
        check("c", "old store reachable", False, f"{where}: {str(e)[:100]}", skip=True)
        return
    print(f"  opened {where} in {_time.time() - t0:.0f}s: {len(otimes)} dates "
          f"{pd.to_datetime(min(otimes), unit='h'):%Y-%m-%d}..{pd.to_datetime(max(otimes), unit='h'):%Y-%m-%d}")
    tval = B.time_value(date, run)
    if tval in otimes and product == "v12-0p25s" and run == "00":
        print(f"  {date} is in the old store -- compared below if --compare-new-store is that store")
    else:
        why = (f"old store covers v12 pgrb2sp25 0.25 deg 00z from "
               f"{pd.to_datetime(min(otimes), unit='h'):%Y-%m-%d} only; {date} {run}z is "
               f"{P.era_for(date, run)} ({product}, {P.PRODUCTS[product]['grid']}), "
               f"{'in' if tval in otimes else 'not in'} its time axis")
        check("c", f"old store has {date} {run}z ({product})", False, why, skip=True)
    if not cmp_store:
        return
    # a v12 date built by the NEW builder vs the OLD store, same date
    newg = B.open_group_ro(B.storage_of(cmp_store), P.group_of("v12-0p25s", "00"))
    ct = B.time_value(cmp_date, "00")
    nt = [int(t) for t in newg["time"][:]]
    if ct not in otimes or ct not in nt:
        check("c", f"{cmp_date} in both stores", False, f"old {ct in otimes}, new {ct in nt}")
        return
    oti, nti = otimes.index(ct), nt.index(ct)
    old_vars = set(old.array_keys()) - B.COORDS
    new_vars = set(newg.array_keys()) - B.COORDS
    common = sorted(old_vars & new_vars)
    check("c", "every old-store variable exists under the same name in the new store",
          old_vars <= new_vars,
          f"{len(old_vars)} old, {len(new_vars)} new; old-only {sorted(old_vars - new_vars)}; "
          f"new-only {sorted(new_vars - old_vars)}")
    for name in ("latitude", "longitude", "step"):
        check("c", f"old/new {name} axes equal", np.array_equal(old[name][:], newg[name][:]))
    onum = [int(x) for x in old["number"][:]]
    nnum = [int(x) for x in newg["number"][:]]
    steps = [int(s) for s in newg["step"][:]]
    rng = random.Random(seed)
    picks = [(v, rng.choice(onum), rng.choice(steps[1:])) for v in common]  # one per var
    picks += [(rng.choice(common), rng.choice(onum), rng.choice(steps)) for _ in range(n_cmp)]
    picks += [("t2m", onum[0], 0), ("tp", onum[-1], steps[-1]), ("tp", onum[0], 0)]
    eq, diff = 0, []
    for v, m, s in picks:
        a = np.asarray(old[v][oti, onum.index(m), steps.index(s)])
        b = np.asarray(newg[v][nti, nnum.index(m), steps.index(s)])
        same = bool(np.array_equal(a, b, equal_nan=True))
        eq += same
        if not same:
            diff.append(f"{v} m{m} f{s:03d} (nan old {np.isnan(a).all()} new {np.isnan(b).all()})")
    check("c", f"old store == new store, field by field ({cmp_date})", eq == len(picks),
          f"{eq}/{len(picks)} fields bit-identical over {len(set(p[0] for p in picks))} vars"
          + (f"; DIFF {diff[:4]}" if diff else ""))


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--store", required=True)
    ap.add_argument("--date", required=True)
    ap.add_argument("--run", default="00")
    ap.add_argument("--product", default=None, choices=sorted(P.PRODUCTS))
    ap.add_argument("--n", type=int, default=60, help="chunks to compare in (b)")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--skip-old", action="store_true", help="skip (c)")
    ap.add_argument("--compare-new-store", default=None,
                    help="a store built by the new builder holding a v12 date of the old store")
    ap.add_argument("--compare-date", default="20240301")
    ap.add_argument("--compare-n", type=int, default=40)
    args = ap.parse_args()
    product = args.product or P.product_for(args.date, args.run)
    t0 = _time.time()

    print(f"re-reading the .idx files for {product} {args.date} {args.run}z ...")
    refs, gaps, n_files = B.index_refs(product, args.date, args.run)
    print(f"  {len(refs)} records from {n_files} .idx files")
    storage = B.storage_of(args.store)
    g, ti = structure(storage, product, args.date, args.run, refs, gaps)
    if ti is not None:
        bytes_check(g, ti, product, args.date, args.run, refs, args.n, args.seed)
    if not args.skip_old:
        old_store(product, args.date, args.run, args.compare_new_store, args.compare_date,
                  args.compare_n, args.seed)

    n = {s: sum(r[2] == s for r in RESULTS) for s in ("PASS", "FAIL", "SKIP")}
    print(f"\n== SUMMARY {product} {args.date} {args.run}z: {n['PASS']} PASS, {n['FAIL']} FAIL, "
          f"{n['SKIP']} SKIP ({_time.time() - t0:.0f}s) ==")
    for sec, name, st, _ in RESULTS:
        if st != "PASS":
            print(f"  ({sec}) {st}: {name}")
    print("RESULT:", "FAIL" if n["FAIL"] else "PASS")
    return 1 if n["FAIL"] else 0


if __name__ == "__main__":
    sys.exit(main())
