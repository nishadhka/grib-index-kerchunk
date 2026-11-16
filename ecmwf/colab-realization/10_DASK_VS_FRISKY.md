# Dask vs frisky: why Dask won on Colab when EWC needed frisky — a note for Fable to check

Written 2026-11-05 by Opus 5.5 after the Colab tests in [`09_EXPERIMENT_RESULTS.md`](09_EXPERIMENT_RESULTS.md).
Every claim is tagged **[measured]** (with where), **[derived]** (arithmetic on measurements), **[EWC record]** (from
`grib-index-kerchunk/ecmwf/ewc-realization/`), or **[hypothesis]** (not tested — these are the ones to challenge).

## 1. The question

The EWC realization (`grib-index-kerchunk/ecmwf/ewc-realization/`) ran 1,260 dates on frisky, and its records say the Dask attempt before it
hung and was abandoned. The impression it left: long realizations are not possible without frisky. On Colab the
opposite happened: on the same 5 high-mem runtimes and the same day, the Dask job was **twice as fast** as the frisky
job, and it has now done three consecutive dates at ~13 min each. Both outputs are bit-identical to the source and to
the EWC store, so this is about speed and robustness, not correctness.

Is that a contradiction? My answer: **no.** What EWC fixed when it moved to frisky was mostly *how the work was
expressed* (a futures DAG with bounded tasks and fork/merge writes, instead of a Dask collection graph), plus some real
operational advantages of frisky. The Colab Dask job uses the futures pattern too, with coarse tasks. And the two
workloads sit in different regimes: EWC is **network-bound** (throttled S3, small output), Colab is **CPU-bound**
(unthrottled GCS, global output), and the one-message task shape that is free in the first regime is expensive in the
second.

## 2. The numbers side by side

| | EWC, frisky v1 | Colab, Dask job | Colab, frisky job |
|---|---|---|---|
| executor / API | frisky futures | Dask distributed futures (`client.submit`) | frisky futures |
| task shape | **one GRIB message** per leaf, fan-in of 51 → one write per (channel, step) | **one task = one channel × 2 steps × 51 members** (102 messages), reads and writes its own block | same as EWC: one message per leaf, fan-in 51 → write |
| tasks per date | 125,970 leaves + 2,470 fan-ins [EWC record] | **1,551** [measured] | 155,805 leaves + 3,055 fan-ins [measured] |
| source | `s3://ecmwf-forecasts`, AWS, **throttled** (503 SlowDown at 96–192 readers from one shared IP) [EWC record] | `gs://ecmwf-open-data`, not throttled at ~440 MB/s [measured] | same as Dask |
| output kept | EA-SWIO box, 321×261 (~8% of the globe) [EWC record] | **whole globe** 721×1440 | whole globe |
| sink | EWC Ceph, same site | source.coop, over the internet | source.coop |
| cluster | 6 VMs, 12 processes × 8 threads, 96 readers [EWC record] | 5 high-mem runtimes (4 cores each), 20 processes × 4 threads [measured] | 20 processes × 16 threads [measured] |
| throughput | 255 messages/s, 317.8 s per date (box) [EWC record, SCALING.md] | **221 messages/s** (~12.4 min of work per global day) [measured] | **~107 messages/s** (~25 min per day) [measured] |
| CPU | **6%**; `worker.exec.gil` 7.2 s of 3,632 s [EWC record] | 66–70% of 40 vCPU [measured] | ~0.9 core per process; 200 of 320 threads busy with ~500 tasks queued [measured, dashboard] |
| what limits it | S3 request rate and per-process icechunk connection cap [EWC record] | upload to source.coop (~450–520 MB/s) and CPU [measured] | per-task Python overhead in the worker (GIL) [derived, see §5] |

## 3. What actually failed in EWC's Dask attempt (2026-07-31 → 08-03)

From `grib-index-kerchunk/ecmwf/ewc-realization/DAG_VERSIONS.md` §0 and `05_BOTTLENECKS_AND_ISSUES.md` [EWC record]:

1. **Root cause: graph construction.** `xr.open_zarr(..., chunks={})` made every array a dask array, so the graph was
   built over **every chunk in the store** before `.sel()` narrowed it: `u` (14 levels) → ~9.3 M tasks for a 2-chunk read;
   the **client** hung building it while holding the GIL. Distributed and threaded schedulers failed identically, so
   this was not the cluster.
2. **Consequences of that eager pattern:** `.compute()` inside tasks (~7 GB RSS per array); Dask's `managed` memory read
   0.00 GB against 33.6 GB resident (memory is in Rust: icechunk/gribberish), so workers were over-subscribed; the nanny
   killed them and left 236 orphaned tasks that only a scheduler restart cleared (`client.restart()` asserted); the
   8 GiB JupyterHub client cgroup SIGKILLed client runs (137); the scheduler on the 8 GiB gateway was OOM-killed.
3. **The decision:** "the work is embarrassingly parallel per (date, channel), so v1 uses one session per process, a
   `ForkSession` pickled to the workers, and **futures instead of a collection graph**."
4. **Reasons given for frisky over Dask** (`DAG_VERSIONS.md` §1, `frisky_daily_dag.py` `run()` docstring):
   - task count: ~1 ms of Dask scheduler overhead per task × 125,970 = ~97 s per date (13% of a date); frisky ~3 µs;
   - frisky reads the **cgroup** memory limit (8 GiB) where psutil/Dask saw the host's 31.3 GiB;
   - `--threads 1` without a nanny; a standalone frisky scheduler starts clean and `client.restart()` works;
   - "a zarr `sync()` inside a worker thread, which a Dask collection graph invites, deadlocks against icechunk's async runtime";
   - "there is no Dask equivalent [of fork/merge] that does not serialise the writes".
5. And, importantly, the EWC docstring itself says: **"Frisky does NOT solve the root cause … The bounded-memory task
   shape above is what actually fixes the hang. Frisky just stops the scheduler from being a second problem."** And
   SCALING.md: "Neither Frisky nor Dask can see icechunk's Rust allocations … which is why the bounded task shape matters
   more than any memory manager."

## 4. Why the Colab Dask job did not hit any of that

Each EWC failure mapped to what the Colab job does [measured unless marked]:

| EWC failure | Colab Dask job | so |
|---|---|---|
| collection graph over every store chunk (millions of tasks, client hang) | **no collection graph**: `client.submit` futures; source opened with `chunks=None` (numpy-backed xarray), so `.sel(...).values` is a direct read; 1,551 tasks per date | the root cause is absent |
| `.compute()` inside tasks, unbounded memory | each task reads **one step at a time** with a scalar `.sel` into a preallocated block. An earlier array-step selection drove workers to 7–12 GB and KilledWorker; one-step reads peak at ~815 MB | the bounded-task lesson, learned again independently |
| Dask scheduler overhead per task | 1,551 tasks × ~1 ms ≈ **1.5 s per date** [derived] | task-count argument does not apply at this grain |
| managed memory invisible (Rust) | still invisible, but bounded tasks and `MEMLIM=10GB` per process on 50 GB runtimes leave headroom | not triggered |
| 8 GiB client / gateway cgroup | scheduler and client on the laptop (~31 GB), and the client holds only forks (small) | not triggered |
| writes serialised | **fork/merge works with Dask futures**: the `ForkSession` pickles into `client.submit` like any argument; every task writes its own chunks; the client merges per (date, channel) and commits in a background thread | EWC's "no Dask equivalent" is not borne out for the futures API [measured: 3 dates, 141 commits, bit-identical] |
| zarr `sync()` in a worker thread deadlocks with icechunk | every Dask task calls `.values` (zarr sync) inside a worker thread, ~4,650 times in the 3-date run, plus the write; **no deadlock seen** | the claim may be specific to the collection-graph path or an older version [hypothesis — check] |
| dead pinned worker's tasks never reschedule (`workers=[w], allow_other_workers=False`) | the Dask job does **not** pin: any worker takes any task, retries=2, plus repair rounds | not applicable (the Colab *frisky* job does pin, see §5) |

In short: the Colab Dask job is the futures + bounded-task + fork/merge design that EWC arrived at, run on Dask's
futures API instead of frisky's. The coarse task shape is the difference that matters for speed (§5).

## 5. Why frisky was slower on Colab

[measured, `09_EXPERIMENT_RESULTS.md` frisky section and `verify/frisky_highmem_fullday_20250603_dashboard.jsonl`]:
each frisky process read ~5.4 messages/s while using ~0.9 of a core, i.e. **~160 ms of CPU per message**, against
~40 ms for read + decode alone in a plain process (experiment B). Threads sat idle with tasks queued. The processes are
stuck near one core: the GIL.

Why the same DAG is fine on EWC and slow here [derived/hypothesis]:

1. **Regime.** On EWC a message waits ~seconds on throttled S3; ~120 ms of per-task Python overhead hides inside that
   wait (EWC CPU 6%, GIL 7.2 s of 3,632 s). On Colab, GCS is not throttled, so the wait is short and the overhead becomes
   the critical path. The one-message task is cheap when you are network-bound and expensive when you are CPU-bound.
2. **Where the overhead is** [hypothesis, not profiled]: per message, a task dispatch and result handling in a Python
   worker; an xarray `.sel` on the lazily-indexed variable (the Dask job does one per 51 messages); a 4 MB global field
   (vs 0.33 MB box slab on EWC) held as a separate task result in worker memory, then `np.stack` of 51 of them in the
   fan-in. Frisky's ~3 µs is **scheduler** time; the cost here is **worker-side** Python, which frisky's scheduler speed
   does not touch.
3. **The Dask task amortises it:** one `.sel(time, step).values` fetches all 51 members of a step; zarr issues the 51 chunk
   reads concurrently from Rust and decodes them in the codec pipeline, so Python runs once per 51 messages.
4. **Pinning.** Colab runtimes cannot reach each other, so the frisky job pins each group to one worker; groups per
   runtime ended 508…419. A smaller effect than (1)–(3) [derived], but it removes work stealing.
5. Global output also means ~13× more bytes per message to stack and write than on EWC.

**So the conclusion is about task shape, not executor** [hypothesis]: frisky running the Dask job's coarse task
(`realize_block` as a frisky task) should reach roughly the Dask job's speed on Colab; Dask running EWC's one-message
DAG would pay both the per-task worker overhead and ~1 ms × 128k of scheduler time.

## 6. What frisky still does better (from the EWC record), and whether it matters on Colab

| frisky advantage [EWC record] | matters on Colab? |
|---|---|
| ~3 µs/task scheduling | only for fine-grained DAGs; at 1,551 tasks/date Dask costs ~1.5 s |
| reads the cgroup memory limit | Colab runtimes are VMs (no tight cgroup seen); the laptop client is not cgrouped |
| clean scheduler restart, no orphaned tasks | the Colab Dask scheduler is started fresh per run by `run_colab_day.sh`, so state never accumulates |
| `--threads 1` without a nanny | not needed with bounded tasks |
| `frisky observe` (GIL, prefixes, stragglers) | a real advantage for diagnosis; Dask's dashboard covers less of the GIL story |

## 7. What I would like Fable to check

1. **Isolate executor from task shape.** Run `realize_block` (the Dask task) as a frisky task on 5 high-mem runtimes. If
   it reaches ~220 msg/s, the gap is task shape; if not, something in frisky's worker is slower.
2. **Profile a frisky worker** (py-spy on one process during the one-message DAG; experiment D of the diagnosis plan (not published))
   to split the ~120 ms/message between dispatch, xarray `.sel`, result storage and stacking.
3. **The `sync()`-in-worker deadlock claim.** Our Dask workers do zarr sync reads and writes in worker threads without
   deadlock (icechunk 2.1.1, zarr 3.2.1, distributed 2026.8.0). Was the EWC deadlock specific to the collection-graph path
   (dask-array tasks calling zarr inside the event loop), or to an older version?
4. **The "no Dask fork/merge" claim.** Confirm that pickling a `ForkSession` into `client.submit` is a supported pattern
   (it works here, bit-identical across 3 dates), so the EWC docs can be corrected or qualified.
5. **Would the coarse Dask futures job have worked on EWC?** It would hit the same S3 throttle and per-process icechunk
   connection cap, so I expect similar throughput to frisky there [hypothesis]; the open risks are the 8 GiB client
   cgroup (the client here holds only forks) and memory visibility (bounded by task shape).
6. **Does gribberish decode release the GIL?** If not, decode itself serialises per process and the per-process cap of
   ~26–30 msg/s (experiment B and the multi-process test) is the GIL, which would explain why processes, not threads,
   are the lever in both EWC (`--workers-per-vm 2`) and Colab.

## 8. Bottom line

- EWC did not prove "Dask cannot do this". It proved that **a Dask collection graph over a huge virtual store**
  cannot, and that **bounded futures with fork/merge** can. Frisky made that design operationally easier on a
  memory-capped gateway, and its scheduler is far cheaper per task.
- On Colab the same design ran on Dask futures with **coarse tasks**, which suit a CPU-bound, unthrottled, global-output
  workload; frisky was slower because it ran EWC's **one-message** task shape, which suits a network-bound one.
- Whichever executor is used, the decisive choices are: no collection graph, bounded task memory, fork/merge writes,
  per-(date, channel) commits, and a task grain matched to whether the run is network- or CPU-bound.
