"""Multi-process read scaling on ONE runtime (follow-up to diag_ab.py B): P processes start together (barrier), each reads its own
steps (8 channels x 51 members per step) through the icechunk raw-bytes path + gribberish with T threads. Reports the aggregate
messages/s and machine CPU (/proc/stat). Usage: python3 diag_mp.py SOURCE DATE "1x48,2x32,4x32,4x48" [steps_per_proc]
"""
import json, sys, time
import multiprocessing as mp

CH = [("t2m", None), ("tp", None), ("msl", None), ("tcwv", None), ("u", 925), ("q", 700), ("w", 850), ("gh", 500)]


def cpu_ticks():
    v = list(map(int, open("/proc/stat").readline().split()[1:]))
    return sum(v), v[3] + v[4]


def reader(src, date, steps, nthreads, barrier, q):
    sys.path.insert(0, "/content")
    from concurrent.futures import ThreadPoolExecutor
    import numpy as np, gribberish, icechunk as ic
    import realize_global as RG
    from zarr.core.buffer import default_buffer_prototype
    from zarr.core.sync import sync
    ds = RG.open_source(src, "49r1/00z"); levels = [float(x) for x in ds.isobaricInhPa.values]
    store = ic.Repository.open(RG._storage(src, anonymous=True), authorize_virtual_chunk_access=RG._auth()).readonly_session("main").store
    proto = default_buffer_prototype()

    def one(job):
        (v, lev), m, si = job
        key = f"49r1/00z/{v}/c/0/{m}/{si}/" + (f"{levels.index(float(lev))}/" if lev is not None else "") + "0/0"
        buf = sync(store.get(key, prototype=proto)).to_bytes()
        return np.asarray(gribberish.parse_grib_array(buf, 0), dtype=np.float32).shape

    jobs = [(c, m, si) for si in steps for c in CH for m in range(51)]
    barrier.wait()
    t0 = time.time()
    with ThreadPoolExecutor(nthreads) as ex:
        n = len(list(ex.map(one, jobs)))
    q.put((n, time.time() - t0))


if __name__ == "__main__":
    mp.set_start_method("spawn")
    src, date, cfgs = sys.argv[1], sys.argv[2], sys.argv[3].split(",")
    spp = int(sys.argv[4]) if len(sys.argv) > 4 else 2
    next_step = 0
    for cfg in cfgs:
        P, T = map(int, cfg.split("x"))
        steps = [list(range(next_step + i * spp, next_step + (i + 1) * spp)) for i in range(P)]
        next_step += P * spp
        barrier, q = mp.Barrier(P + 1), mp.Queue()
        procs = [mp.Process(target=reader, args=(src, date, steps[i], T, barrier, q)) for i in range(P)]
        for p in procs: p.start()
        barrier.wait(); T0, I0 = cpu_ticks(); t0 = time.time()
        res = [q.get() for _ in procs]
        wall = time.time() - t0; T1, I1 = cpu_ticks()
        for p in procs: p.join()
        msgs = sum(r[0] for r in res)
        print(json.dumps({"config": cfg, "procs": P, "threads": T, "msgs": msgs, "wall_s": round(wall, 1), "msg_per_s": round(msgs / wall, 1),
                          "per_proc_msg_per_s": [round(r[0] / r[1], 1) for r in res], "machine_busy_pct": round(100 * (1 - (I1 - I0) / max(T1 - T0, 1)))}), flush=True)
    print("DONE", flush=True)
