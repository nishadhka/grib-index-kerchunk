"""Read-only smoke test of the Colab workers: no sink, nothing is written anywhere.

Each worker opens the virtual store (anonymously, from source.coop) and reads 2 steps x 51 members of two
channels from gs://ecmwf-open-data, reporting time and a mean. Usage: python colab_smoke.py --source sc:... --date 2025-06-02
"""
import argparse, os, time
from distributed import Client


def probe(source, era_group, date, which):
    import numpy as np, psutil, realize_global as RG
    t0 = time.time(); ds = RG.open_source(source, era_group); t_open = time.time() - t0
    me = psutil.Process()
    out = {"host": os.uname().nodename, "open_s": round(t_open, 1), "rss_start_MB": round(me.memory_info().rss / 1e6)}
    for src, level in which:
        da = ds[src]
        if level is not None:
            da = da.sel(isobaricInhPa=float(level))
        t0 = time.time()
        blk = np.empty((2, da.sizes["number"], da.sizes["latitude"], da.sizes["longitude"]), dtype=np.float32)
        for k in range(2):                                   # one step at a time, as realize_block does
            blk[k] = da.sel(time=np.datetime64(date), step=ds.step.values[k]).values
        dt = time.time() - t0
        out[f"{src}{level or ''}"] = {"mean": round(float(np.nanmean(blk)), 3), "s": round(dt, 1),
                                       "msgs_per_s": round(blk.shape[0] * blk.shape[1] / dt, 1), "rss_MB": round(me.memory_info().rss / 1e6)}
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True); ap.add_argument("--date", required=True)
    ap.add_argument("--era-group", default="49r1/00z"); ap.add_argument("--scheduler", required=True)
    ap.add_argument("--expect", type=int, default=10)
    a = ap.parse_args()
    c = Client(a.scheduler, timeout=120); c.wait_for_workers(a.expect, timeout=300)
    c.upload_file(os.path.join(os.path.dirname(os.path.abspath(__file__)), "realize_global.py"))
    ws = sorted(c.scheduler_info()["workers"])
    futs = {w: c.submit(probe, a.source, a.era_group, a.date, [("t2m", None), ("u", 925)], workers=[w], pure=False) for w in ws}
    for w, f in futs.items():
        try:
            print(w, f.result(timeout=600), flush=True)
        except Exception as e:
            print(w, "FAILED", repr(e)[:300], flush=True)
