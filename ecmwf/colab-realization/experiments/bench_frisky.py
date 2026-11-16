"""Throughput benchmark of one frisky worker configuration: a FIXED workload, timed, reporting messages/s and CPU use.

READ mode (default): the EWC DAG without the write (read_message x members -> stack_only). Isolates reading + decoding + stacking.
No sink and no credentials are involved; nothing is written anywhere.

  python bench_frisky.py --source sc:... --date 2025-06-03 --scheduler 127.0.0.1:8796 --workers 127.0.0.1:9011,... \
        --inflight 3 --label "2proc x 2thr" --channels t2m,u925,tp,w850,q700,gh500 --steps 20 --out tuning_results.jsonl
"""
from __future__ import annotations

import argparse
import collections
import json
import threading
import time
import urllib.request

import numpy as np

import realize_global as RG
import frisky_dag_global as D


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True)
    ap.add_argument("--date", required=True)
    ap.add_argument("--era-group", default="49r1/00z")
    ap.add_argument("--scheduler", required=True)
    ap.add_argument("--workers", required=True)
    ap.add_argument("--inflight", type=int, default=3)
    ap.add_argument("--channels", default="t2m,u925,tp,w850,q700,gh500")
    ap.add_argument("--steps", type=int, default=20)
    ap.add_argument("--members", type=int, default=51)
    ap.add_argument("--label", default="")
    ap.add_argument("--dashboard", default="http://127.0.0.1:18797")
    ap.add_argument("--out", default="tuning_results.jsonl")
    a = ap.parse_args()

    import frisky
    chans = [c for c in RG.CHANNELS if c[2] in a.channels.split(",")]
    workers = [w for w in a.workers.split(",") if w]
    client = frisky.Client(a.scheduler)

    # warm-up: every worker opens the source store once (5 s) before the clock starts
    # distinct arguments per worker: frisky may merge identical submissions, and each worker must open the store itself
    warm = [client.submit(D.read_message, a.source, a.era_group, a.date, chans[0][0], chans[0][1], k % a.members, 0, workers=[w]) for k, w in enumerate(workers)]
    client.gather(warm)

    cpu = []; stop = threading.Event()
    def sampler():
        while not stop.is_set():
            try:
                d = json.load(urllib.request.urlopen(a.dashboard + "/api/workers", timeout=5))["workers"]
                cpu.append(sum(w["cpu_percent"] for w in d))
            except Exception:
                pass
            stop.wait(2)
    th = threading.Thread(target=sampler, daemon=True); th.start()

    groups = collections.deque((c, i) for c in chans for i in range(a.steps))
    total = len(groups); active = {}; load = {w: 0 for w in workers}; done = 0
    def submit(w, g):
        c, i = g
        reads = [client.submit(D.read_message, a.source, a.era_group, a.date, c[0], c[1], m, i, workers=[w]) for m in range(a.members)]
        active[client.submit(D.stack_only, *reads, workers=[w])] = (w, g); load[w] += 1
    t0 = time.time()
    while groups or active:
        for w in workers:
            while load[w] < a.inflight and groups:
                submit(w, groups.popleft())
        progressed = False
        for f in list(active):
            d = f.done
            if d() if callable(d) else d:
                w, _ = active.pop(f); load[w] -= 1; f.result(); done += 1; progressed = True
        if not progressed:
            time.sleep(0.05)
    wall = time.time() - t0
    stop.set(); th.join(timeout=3)
    msgs = total * a.members
    res = {"label": a.label, "workers": len(workers), "inflight": a.inflight, "groups": total, "msgs": msgs, "wall_s": round(wall, 1),
           "msg_per_s": round(msgs / wall, 1), "cpu_total_pct": round(float(np.mean(cpu)), 0) if cpu else None,
           "cpu_note": "sum of worker cpu_percent (200 per runtime = both vCPU fully busy)"}
    print(json.dumps(res), flush=True)
    with open(a.out, "a") as f:
        f.write(json.dumps(res) + "\n")


if __name__ == "__main__":
    main()
