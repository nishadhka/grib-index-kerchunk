"""Realize ONE date of IFS ENS 00z to a GLOBAL 0.25 degree Icechunk store with FRISKY (the EWC DAG shape), workers writing directly.

Same inputs, outputs, schema, verification as realize_global.py (the Dask version); only the executor and the task shape differ:
  * tasks are single GRIB messages (frisky_dag_global.read_message), fanning in to one write per (channel, step);
  * every (channel, step) group is pinned to ONE worker process (`workers=[addr]`), so no data crosses between machines;
  * a dispatcher keeps `--inflight` groups per worker, so a worker that is writing already has the next group's reads queued
    (reading and writing overlap, which the coarse Dask tasks could not do);
  * like realize_global.py: write retries, up to 3 repair rounds, one commit per finished channel in a background thread
    (RG.ChannelCommitter), and --resume to skip channels already committed.

  python realize_frisky.py --source sc:... --sink sc:... --date 2025-06-03 --scheduler 127.0.0.1:8796 \
        --workers 127.0.0.1:9011,127.0.0.1:9012,...

Specs and credentials: as in realize_global.py (credentials only in the client's environment; they reach the workers inside the pickled fork).
"""
from __future__ import annotations

import argparse
import collections
import json
import os
import sys
import time

import numpy as np

import realize_global as RG
import frisky_dag_global as D


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True)
    ap.add_argument("--sink", required=True)
    ap.add_argument("--date", required=True)
    ap.add_argument("--era-group", default="49r1/00z")
    ap.add_argument("--scheduler", required=True, help="host:port of the frisky scheduler (plain, no tcp://)")
    ap.add_argument("--workers", required=True, help="comma list of worker contact addresses, host:port")
    ap.add_argument("--inflight", type=int, default=3, help="groups in flight per worker process")
    ap.add_argument("--limit-channels", default=None)
    ap.add_argument("--limit-steps", type=int, default=None)
    ap.add_argument("--limit-members", type=int, default=51)
    ap.add_argument("--log", default="realize_frisky_log.jsonl")
    ap.add_argument("--resume", action="store_true", help="keep the schema; skip channels already committed for this date")
    a = ap.parse_args()

    import frisky
    import icechunk as ic

    channels = [c for c in RG.CHANNELS if not a.limit_channels or c[2] in a.limit_channels.split(",")]
    src_ds = RG.open_source(a.source, a.era_group)
    n_steps = min(a.limit_steps or 10**9, int((src_ds.step.values <= np.timedelta64(RG.MAX_STEP_H, "h")).sum()))
    missing = [c for c in channels if c[0] not in src_ds]
    if missing:
        raise SystemExit(f"channels not in the source store: {missing}")
    nm = a.limit_members
    workers = [w for w in a.workers.split(",") if w]
    print(f"{len(channels)} channels x {n_steps} steps x {nm} members, date {a.date}; {len(workers)} frisky worker processes", flush=True)

    # --- sink repo, schema on the staging branch (identical to realize_global.py) -------------------------
    sink = RG._storage(a.sink, anonymous=False)
    try:
        repo = ic.Repository.open(sink); print("sink repo exists; reusing", flush=True)
    except Exception:
        repo = ic.Repository.create(sink); print("sink repo created", flush=True)
    if RG.STAGING not in repo.list_branches():
        repo.create_branch(RG.STAGING, repo.lookup_branch("main"))
    done_channels = set()
    if a.resume:
        done_channels = RG.committed_channels(repo, a.date)
        print(f"resume: {len(done_channels)} channel(s) already committed for {a.date}: {sorted(done_channels)}", flush=True)
    else:
        sess = repo.writable_session(RG.STAGING)
        RG.build_schema(sess, src_ds, a.date, n_steps, channels, nm)
        print("schema committed", sess.commit(f"schema: {len(channels)} channels, {a.date} 00z (frisky)"), flush=True)
    todo = [c for c in channels if c[2] not in done_channels]
    if a.resume:
        RG.check_resume_schema(repo, [c[2] for c in todo])

    # one session (and fork) per channel, committed in the background as each channel finishes (as in realize_global.py)
    chan_sess = {c[2]: repo.writable_session(RG.STAGING) for c in todo}
    chan_fork = {n: s.fork() for n, s in chan_sess.items()}
    pending = {c[2]: n_steps for c in todo}
    chan_forks = {c[2]: [] for c in todo}
    committer = RG.ChannelCommitter({(a.date, n): s for n, s in chan_sess.items()}, len(channels), already=len(done_channels))

    client = frisky.Client(a.scheduler)
    total = len(todo) * n_steps
    print(f"{total} groups = {total * (nm + 1)} frisky tasks ({nm} reads + 1 write each)", flush=True)

    t0 = time.time(); state = {"done": 0, "msgs": 0}

    def run(groups, lf):
        """Dispatch the groups (channel-major, then step: the EWC order), keeping --inflight groups pinned per worker."""
        groups = collections.deque(groups)
        active = {}                                            # write future -> (worker, group)
        load = {w: 0 for w in workers}
        failed = []

        def submit_group(w, group):
            c, i = group
            reads = [client.submit(D.read_message, a.source, a.era_group, a.date, c[0], c[1], m, i, workers=[w], retries=2) for m in range(nm)]
            f = client.submit(D.write_block, chan_fork[c[2]], c[2], i, *reads, workers=[w], retries=1)
            active[f] = (w, group); load[w] += 1

        def refill():
            for w in workers:
                while load[w] < a.inflight and groups:
                    submit_group(w, groups.popleft())

        refill()
        while active:
            progressed = False
            for f in list(active):
                d = f.done                                   # a property in frisky (a method in dask)
                if not (d() if callable(d) else d):
                    continue
                w, (c, i) = active.pop(f); load[w] -= 1; progressed = True
                try:
                    fk, st = f.result()
                except Exception as e:
                    failed.append((c, i)); lf.write(json.dumps({"out": c[2], "step": i, "error": repr(e)[:300]}) + "\n"); lf.flush()
                    continue
                name = c[2]
                chan_forks[name].append(fk); pending[name] -= 1; state["done"] += 1; state["msgs"] += st["msgs"]; st["worker"] = w
                lf.write(json.dumps(st) + "\n"); lf.flush()
                if pending[name] == 0:
                    committer.submit(a.date, name, chan_forks[name])
                if state["done"] % 100 == 0 or state["done"] == total:
                    el = time.time() - t0
                    print(f"  {state['done']}/{total} groups, {state['msgs']} msgs, {el/60:.1f} min, {state['msgs']/el:.0f} msg/s, "
                          f"ETA {(total-state['done'])*el/max(state['done'],1)/60:.1f} min", flush=True)
            refill()
            if not progressed:
                time.sleep(0.05)
        return failed

    with open(a.log, "w") as lf:
        failed = run([(c, i) for c in todo for i in range(n_steps)], lf)
        for rnd in range(1, 4):                              # repair rounds: resubmit only the failed groups
            if not failed:
                break
            print(f"  repair round {rnd}: {len(failed)} failed group(s); retrying after a pause", flush=True)
            time.sleep(60)
            failed = run(failed, lf)
    work_s = time.time() - t0
    committer.close()

    el = time.time() - t0
    committed = [n for _, n in committer.committed]
    incomplete = sorted(n for n in pending if n not in committed)
    tip = repo.lookup_branch(RG.STAGING)
    print(f"{len(committed)} channel(s) committed this run in {committer.n_commits} commit(s) on {RG.STAGING} (tip {tip}); "
          f"{state['msgs']} msgs; work {work_s/60:.1f} min, total {el/60:.1f} min ({state['msgs']/max(el,1):.0f} msg/s); "
          f"incomplete: {incomplete or 'none'}", flush=True)
    json.dump({"snapshot": tip, "branch": RG.STAGING, "msgs": state["msgs"], "wall_s": round(el, 1), "work_s": round(work_s, 1),
               "groups": total, "commits": committer.n_commits, "executor": "frisky", "channels": len(channels),
               "channels_committed_total": len(committed) + len(done_channels), "incomplete": incomplete, "steps": n_steps,
               "workers": len(workers), "inflight": a.inflight}, open(a.log + ".summary.json", "w"))
    if incomplete:
        print(f"!! {len(incomplete)} channel(s) incomplete: rerun with --resume to finish them", flush=True)
        sys.exit(2)


if __name__ == "__main__":
    main()
