"""Frisky futures DAG for ONE global IFS ENS date, in the shape of ewc-realization/frisky_daily_dag.py (v1):

    read_message x 51 members  ->  write_block(fork, channel, step, *fields)      (fan-in: stack the members, write the block)

Worker-side, module-level functions only (frisky pickles task functions BY REFERENCE, so this module and realize_global.py must be
importable on every worker, e.g. via PYTHONPATH). One message per task: no task holds more than one 4 MB slab at a time except the
fan-in, which holds the 51 slabs of its own group (212 MB).

Differences from the EWC DAG, forced by the Colab runtimes being unable to reach each other:
  * the global grid is kept (no box crop), and each group is PINNED to one worker, so nothing moves between machines;
  * the workers write straight to the sink through a ForkSession (the EWC client also gathered forks but wrote slabs of 0.33 MB).
"""
from __future__ import annotations

import os
import time

import numpy as np


def read_message(source, era_group, date, src, level, member, step_idx):
    """ONE GRIB message -> a (721, 1440) float32 field. The unit of work."""
    import random
    import realize_global as RG
    ds = RG.open_source(source, era_group)            # opened once per worker PROCESS, then cached
    da = ds[src]
    if level is not None:
        da = da.sel(isobaricInhPa=float(level))
    step = ds.step.values[step_idx]
    delay = 0.5
    for attempt in range(7):
        try:
            return np.ascontiguousarray(da.sel(time=np.datetime64(date), number=member, step=step).values, dtype=np.float32)
        except Exception:                               # throttling / transient object-store errors
            if attempt == 6:
                raise
            time.sleep(delay + random.random() * delay)
            delay = min(delay * 2, 30)


def write_block(fork, name, step_idx, *fields):
    """Fan-in: stack the members (in submission order 0..n-1) and write the block (members, lat, lon) into the fork."""
    import zarr
    import realize_global as RG
    t0 = time.time()
    block = np.stack(fields)                           # (members, lat, lon)
    g = zarr.open_group(fork.store, mode="r+")
    RG.write_with_retry(g[name], (0, step_idx, slice(0, block.shape[0])), block)
    return fork, {"out": name, "step": int(step_idx), "msgs": int(block.shape[0]), "write_s": round(time.time() - t0, 2),
                  "nan_frac": float(np.isnan(block).mean()), "host": os.uname().nodename}


def stack_only(*fields):
    """Benchmark fan-in: stack the members (same cost as write_block's stack) and write nothing."""
    block = np.stack(fields)
    return int(block.shape[0]), float(block[0, 300, 600])
