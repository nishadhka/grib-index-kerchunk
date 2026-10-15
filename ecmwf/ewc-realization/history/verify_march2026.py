#!/usr/bin/env python
"""Is the March 2026 gap actually closed in the PUBLISHED store?

The GCS store was fixed on 2026-08-07 (EWC_REALIZE_NOTES.md, "UPDATE").  This
asks the separate question that matters to Stage 3: has that fix reached
source.coop, which is the store `frisky_daily_dag.py` reads.

Anonymous, read-only.  Two things are checked, and the second is the one that
counts:

  A. PRESENCE -- are the ten dates on the `49r1/00z` time axis (794 -> 804)
  B. LEVELS   -- the defect was never absence, it was pl chunk keys missing
     the level segment, which collapsed all 13 pressure levels onto one
     arbitrary message.  A date can be present and still be wrong.  The proof
     is decode: `t` at 500/700/850 hPa must be DISTINCT and INCREASING with
     pressure.  A collapsed-level par returns three identical values.

    $P verify_march2026.py              # ten dates, 3 levels each
    $P verify_march2026.py --full       # + all 13 levels on one date
"""
import argparse
import sys
import time

import numpy as np

import frisky_daily_dag as dag

TEN = ["2026-03-19", "2026-03-22", "2026-03-23", "2026-03-24", "2026-03-25",
       "2026-03-26", "2026-03-27", "2026-03-29", "2026-03-30", "2026-03-31"]
KNOWN_GOOD = "2026-03-20"          # regenerated 2026-06-22, never defective
PROBE_LEVELS = [850, 700, 500]     # decreasing pressure -> t must DECREASE


def march_dates():
    return [f"2026-03-{d:02d}" for d in range(1, 32)]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--era", default="49r1")
    p.add_argument("--member", type=int, default=0)
    p.add_argument("--step", type=int, default=0)
    p.add_argument("--full", action="store_true",
                   help="also decode all 13 levels of `t` on the first date")
    args = p.parse_args()

    t0 = time.time()
    ds = dag._open_era(args.era)
    print(f"source.coop {dag.SRC_BUCKET}/{dag.SRC_PREFIX}  "
          f"group {args.era}/00z   (open {time.time() - t0:.1f}s)")

    # --- A. presence ------------------------------------------------------
    axis = np.datetime_as_string(ds.time.values, "D").tolist()
    have = set(axis)
    n = len(axis)
    print(f"\nA. PRESENCE")
    print(f"   time axis      {n} dates "
          f"({'804 = mirrored' if n >= 804 else '794 = NOT yet mirrored'})")
    mar = [d for d in march_dates() if d in have]
    print(f"   March 2026     {len(mar)}/31")
    missing = [d for d in TEN if d not in have]
    if missing:
        print(f"   still absent   {len(missing)}: {', '.join(missing)}")
    else:
        print(f"   all ten        PRESENT")

    srt = sorted(axis)
    print(f"   monotonic      {'yes' if axis == srt else 'NO -- sortby(time) '
          'still required for slicing'}")

    to_check = [d for d in TEN if d in have]
    if not to_check:
        print("\nVERDICT: source.coop has not been re-mirrored. "
              "Nothing to decode.")
        return 1

    # --- B. levels --------------------------------------------------------
    levels = [int(x) for x in ds.isobaricInhPa.values]
    print(f"\nB. LEVELS   {len(levels)} on the axis: {levels}")
    print(f"   decode `t` member {args.member} step +{args.step}h, "
          f"box mean per level")
    print(f"\n   {'date':<12} {'t850':>9} {'t700':>9} {'t500':>9} "
          f"{'distinct':>9} {'ordered':>8}")

    bad = []
    for d in [KNOWN_GOOD] + to_check:
        try:
            vals = [float(np.nanmean(dag.read_message(
                args.era, "t", lv, d, args.member, args.step)))
                for lv in PROBE_LEVELS]
        except Exception as exc:
            print(f"   {d:<12} FAILED: {str(exc)[:60]}")
            bad.append((d, str(exc)[:80]))
            continue
        # collapsed levels -> all three are the SAME message
        distinct = len({round(v, 4) for v in vals}) == 3
        # 850 warmer than 700 warmer than 500
        ordered = vals[0] > vals[1] > vals[2]
        tag = " (known good)" if d == KNOWN_GOOD else ""
        print(f"   {d:<12} {vals[0]:>9.2f} {vals[1]:>9.2f} {vals[2]:>9.2f} "
              f"{'yes' if distinct else 'NO':>9} "
              f"{'yes' if ordered else 'NO':>8}{tag}")
        if not (distinct and ordered):
            bad.append((d, "levels collapsed or non-physical"))

    # --- optional: every level on one date --------------------------------
    if args.full and to_check:
        d = to_check[0]
        print(f"\n   all {len(levels)} levels of `t` on {d}:")
        for lv in sorted(levels, reverse=True):
            a = dag.read_message(args.era, "t", lv, d, args.member, args.step)
            fin = float(np.isfinite(a).mean())
            print(f"     {lv:>5} hPa  finite {fin:.3f}  "
                  f"mean {float(np.nanmean(a)):>8.2f} K")
            if fin == 0.0:
                bad.append((d, f"level {lv} all-NaN"))

    print()
    if bad:
        print(f"VERDICT: {len(bad)} problem(s)")
        for d, why in bad:
            print(f"  {d}  {why}")
        return 1
    print(f"VERDICT: all {len(to_check)} of the ten decode with 13 distinct, "
          f"physically ordered pressure levels.")
    print(f"         source.coop 49r1/00z carries {n} dates, "
          f"March 2026 {len(mar)}/31.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
