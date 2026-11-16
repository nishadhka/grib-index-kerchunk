"""Experiments A and B of the diagnosis plan (experiments A-F), on ONE idle runtime, no frisky, no tunnel, no credentials.

A: CPU topology (lscpu, thread siblings) and whether 2 PROCESSES of pure C work scale 2x (two cores) or ~1.25x (one hyperthreaded core).
B: read + decode the same kind of workload three ways, at 1/2/4/8/16 threads, recording wall, process CPU and machine CPU (/proc/stat):
   1 xarray   - da.sel(...).values through the virtual store (what read_message does today)
   2 icechunk - raw chunk bytes from the icechunk store, then gribberish directly (no xarray, no zarr codec pipeline)
   3 http     - .index offsets -> pooled urllib3 Range GET -> gribberish (no icechunk)
Each run reads 8 channels x 51 members at its OWN step (no warm-cache reuse between runs). Prints one JSON line per run; "DONE" at the end.
Usage on the runtime: python3 diag_ab.py SOURCE_SPEC DATE  (e.g. sc:forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_frisky_test 2025-06-03)
"""
import json, os, subprocess, sys, time, zlib
from concurrent.futures import ThreadPoolExecutor
from multiprocessing import Pool

import numpy as np

SRC, DATE = sys.argv[1], sys.argv[2]
THREADS = [int(x) for x in (sys.argv[3] if len(sys.argv) > 3 else "1,2,4,8,16").split(",")]
METHODS = (sys.argv[4] if len(sys.argv) > 4 else "xarray,icechunk,http").split(",")
DD = DATE.replace("-", "")
CH = [("t2m", None, "2t"), ("tp", None, "tp"), ("msl", None, "msl"), ("tcwv", None, "tcwv"),
      ("u", 925, "u"), ("q", 700, "q"), ("w", 850, "w"), ("gh", 500, "gh")]       # (store var, level, .index param)


def emit(d):
    print(json.dumps(d), flush=True)


def cpu_ticks():
    f = open("/proc/stat").readline().split()[1:]
    v = list(map(int, f)); return sum(v), v[3] + v[4], v[7] if len(v) > 7 else 0   # total, idle+iowait, steal


# ---------------- A ----------------
def burn(_):
    buf = os.urandom(1 << 20) * 20
    t = time.time(); n = 0
    while time.time() - t < 6:
        zlib.compress(buf, 1); n += 1
    return n


def exp_a():
    lscpu = subprocess.run(["lscpu"], capture_output=True, text=True).stdout
    keep = [l.strip() for l in lscpu.splitlines() if l.split(":")[0].strip() in ("Model name", "Thread(s) per core", "Core(s) per socket", "Socket(s)", "CPU(s)")]
    sib = open("/sys/devices/system/cpu/cpu0/topology/thread_siblings_list").read().strip()
    with Pool(1) as p: one = sum(p.map(burn, [0]))
    with Pool(2) as p: two = sum(p.map(burn, [0, 1]))
    n = os.cpu_count(); alln = sum(Pool(n).map(burn, range(n))) if n > 2 else two
    emit({"exp": "A-all", "procs": n, "zlib_all": alln, "scaling_all": round(alln / one, 2)})
    emit({"exp": "A", "lscpu": keep, "cpu0_thread_siblings": sib, "zlib_1proc": one, "zlib_2proc": two, "scaling_2proc": round(two / one, 2)})


# ---------------- B ----------------
def exp_b():
    sys.path.insert(0, "/content")
    import realize_global as RG
    import icechunk as ic, gribberish, urllib3
    from zarr.core.buffer import default_buffer_prototype
    from zarr.core.sync import sync

    ds = RG.open_source(SRC, "49r1/00z")
    levels = [float(x) for x in ds.isobaricInhPa.values]
    steps_h = (ds.step.values / np.timedelta64(1, "h")).astype(int)
    repo = ic.Repository.open(RG._storage(SRC, anonymous=True), authorize_virtual_chunk_access=RG._auth())
    store = repo.readonly_session("main").store
    proto = default_buffer_prototype()
    http = urllib3.PoolManager(maxsize=32, retries=urllib3.Retry(5, backoff_factor=0.5))
    base = f"https://storage.googleapis.com/ecmwf-open-data/{DD}/00z/ifs/0p25/enfo/{DD}000000-%dh-enfo-ef"
    idx_cache = {}

    def idx(si):
        if si not in idx_cache:
            r = http.request("GET", base % steps_h[si] + ".index")
            rows = [json.loads(l) for l in r.data.decode().splitlines() if l.strip()]
            d = {}
            for x in rows:
                mem = int(x.get("number", 0))
                d[(x["param"], str(x.get("levelist", "")), mem)] = (int(x["_offset"]), int(x["_length"]))
            idx_cache[si] = d
        return idx_cache[si]

    def m_xarray(job):
        (v, lev, _), m, si = job
        da = ds[v]
        if lev is not None:
            da = da.sel(isobaricInhPa=float(lev))
        return np.asarray(da.sel(time=np.datetime64(DATE), number=m, step=ds.step.values[si]).values, dtype=np.float32)

    def m_icechunk(job):
        (v, lev, _), m, si = job
        key = f"49r1/00z/{v}/c/0/{m}/{si}/" + (f"{levels.index(float(lev))}/" if lev is not None else "") + "0/0"
        buf = sync(store.get(key, prototype=proto)).to_bytes()
        return np.asarray(gribberish.parse_grib_array(buf, 0), dtype=np.float32).reshape(721, 1440)

    def m_http(job):
        (v, lev, p), m, si = job
        o, n = idx(si)[(p, str(lev) if lev is not None else "", m)]
        r = http.request("GET", base % steps_h[si] + ".grib2", headers={"Range": f"bytes={o}-{o+n-1}"})
        return np.asarray(gribberish.parse_grib_array(r.data, 0), dtype=np.float32).reshape(721, 1440)

    # correctness: the three ways must give identical fields
    j0 = (CH[4], 7, 3)
    a, b, c = m_xarray(j0), m_icechunk(j0), m_http(j0)
    emit({"exp": "B-check", "xarray==icechunk": bool(np.array_equal(a, b, equal_nan=True)), "xarray==http": bool(np.array_equal(a, c, equal_nan=True))})

    si = 10
    for name, fn in [(n, f) for n, f in (("xarray", m_xarray), ("icechunk", m_icechunk), ("http", m_http)) if n in METHODS]:
        for nt in THREADS:
            si += 1
            jobs = [(c, m, si) for c in CH for m in range(51)]
            if name == "http":
                idx(si)                                       # index fetch outside the timing, like a manifest
            t0, c0 = time.time(), time.process_time(); T0, I0, S0 = cpu_ticks()
            with ThreadPoolExecutor(nt) as ex:
                out = list(ex.map(fn, jobs))
            wall, cpu = time.time() - t0, time.process_time() - c0; T1, I1, S1 = cpu_ticks()
            emit({"exp": "B", "method": name, "threads": nt, "msgs": len(out), "step_index": si, "wall_s": round(wall, 1),
                  "msg_per_s": round(len(out) / wall, 1), "proc_cpu_ms_per_msg": round(cpu * 1000 / len(out), 1),
                  "machine_busy_pct": round(100 * (1 - (I1 - I0) / max(T1 - T0, 1)), 0), "steal_pct": round(100 * (S1 - S0) / max(T1 - T0, 1), 1)})


if __name__ == "__main__":
    exp_a()
    exp_b()
    print("DONE", flush=True)
