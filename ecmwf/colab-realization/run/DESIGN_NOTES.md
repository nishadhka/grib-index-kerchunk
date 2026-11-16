# Design notes: why EWC used frisky, what carries over to Colab, and a memory bug found on 2026-11-04

## 1. Why the EWC realization moved from Dask to frisky (from the record)

Sources: `ewc-realization/DAG_VERSIONS.md` §0–1; commits of **2026-08-03** in `grib-index-kerchunk`
(`c3773ae`, `d54ef69`, `c0f9b63`, `6087429`, `2730779`, `62c5fe1`, `5333d6f`, `300305b`, `d30be05`);
`b246cf3` (2026-08-18) in `crma`, and the production runs in `crma` branches `realize39channel-upto-sep2026` and `crma-one-scale-one-trigger`.

**v0, the Dask attempt (2026-07-31 → 08-03): "Every previous attempt died on the Dask path with 0 bytes produced."**

| cause | detail |
|---|---|
| graph built over the whole store | `xr.open_zarr(chunks={})` made a Dask array over every store chunk before `.sel()`: `u` = 3,097,290 chunks → ~9.3 M tasks, **never finishes**. The hang is in the **client**, holding the GIL: empty dashboard, no traceback. Select-first still builds 3.76 M tasks, so graph size tracks the store, not the request |
| Dask cannot see this workload's memory | icechunk/gribberish allocate in Rust: `Managed 0.00 GB` against 33.6 GB resident. Dask over-subscribed `nthreads=4`, the nanny killed workers |
| orphaned tasks | 236 stale tasks (`processing 7, waiting 140, executing 0`); only restarting the scheduler cleared them, `client.restart()` asserted |
| cgroup blindness | the client cgroup was 8 GiB while psutil (and so Dask) reported the host's 31.3 GiB |
| antipatterns | `.compute()` inside a task (~7 GB RSS per array), pinned `allow_other_workers=False`, module caches lost under cloudpickle, `pure=True` on I/O tasks |

**v1, frisky (from 2026-08-03): 82,710 tasks in 2 s; one full date, 81,090 messages in 11m22s, zero errors.**
The structural reasons recorded in `DAG_VERSIONS.md` "Why Frisky and not Dask":
1. **Task count:** ~126 k leaf tasks per date. Dask's ~1 ms per task is ~97 s of bookkeeping per date; frisky's ~3 µs is ~0.25 s.
2. **No nested event loop:** no `.compute()` in a task. A zarr `sync()` inside a worker thread, which a Dask collection graph invites, deadlocks against icechunk's own async runtime.
3. **Fork/merge writes:** icechunk needs a session per writer and one merge; a `ForkSession` is pickled to the workers.

Also recorded: frisky sizes workers from the cgroup limit, runs without stale-task wreckage, and its workers are standalone processes that keep the
Dask workers' environment untouched. The commit that finished the job says "**The scheduler was never the fix; the task shape was**": one GRIB message per task,
a bounded ~372 MiB per worker. Later: a cluster left up ~24 h falls to a third of its throughput (31 of 34 GiB of freed-but-unreturned allocator arena),
hence the 16 h restart rule (`b246cf3`).

## 2. What the Colab run keeps, and what it cannot

| EWC v1 design point | Colab run |
|---|---|
| futures, never a Dask array graph | kept: `client.submit`, `chunks=None`, no dask arrays in a task |
| session opened inside the worker, cached per process | kept: `open_source()` |
| no `.compute()` inside a task | kept |
| `ForkSession` pickled to workers, one merge, one commit | kept |
| one GRIB message per task, fan-in elsewhere | **cannot**: the fan-in would move 4 MB slabs between workers, and Colab VMs cannot reach each other. A task must read, stack and write on one worker |
| frisky scheduler and workers | **not used**; Dask distributed, ~1,551 tasks (overhead irrelevant). Frisky 0.7.2 resolves on Python 3.13 (dry-run only); not installed or tested on Colab |

So the Colab tasks are coarse (51 members × 2 steps = 102 messages), which re-opens the one risk frisky removed by construction: **memory that the scheduler cannot see**.

## 3. The memory bug found while checking this (2026-11-04)

Symptom: the first local Dask test ended in `KilledWorker` (I first put it down to a slow link; that was wrong). One task (1 channel × 2 steps × 51 members, **424 MB** of output) drove a
worker to **7–12 GB** RSS.

Cause, measured in one process: selecting two steps with an **array** (`da.sel(step=[a, b])`) makes xarray's lazy indexing cost ~10× the memory
(+750 MB for 16 messages) against ~100 MB when each step is selected with a scalar label. It was not the in-task concurrency (capping it at 4 or 8 left the peak at ~11 GB), not the read path, not the write.

Fix (`realize_global.py`, `realize_block`): read one step at a time into a pre-allocated block. Same task, same machine: peak **815 MB**, completes, bytes identical (the verification compares against the source).

Consequences for the Colab run:
- Re-measured after the fix (smoke test, 5 runtimes, 10 processes): **6.8–9.9 messages/s per process, ~16 per runtime**, the same as the first probe (13–22). The fix is about memory, not speed; peak per process fell to ~690 MB.
- Per worker process the budget is now: one block (≤ 424 MB) + one step in flight + the pinned session (~330 MB). Two processes × two threads per 12.7 GB VM, with `--memory-limit 5GB` per process, is within bounds.
- Dask still reports `Managed 0 B` for this workload; protection comes from the task shape and the process-level memory limit, not from Dask's memory manager.

## 4. If Dask misbehaves on Colab

Fallback: run the same task function under frisky (workers started as standalone processes, as `deploy_workers.py` does), keeping the coarse task shape. Triggers: workers killed by the nanny,
tasks stuck in `processing` with nothing executing, or a scheduler holding stale tasks after a worker dies.

## 5. What this laptop holds during a run (measured 2026-11-04)

The heavy work is on the Colab VMs; the laptop runs only the Dask scheduler, the client, and the tunnels. Measured:

| | measured |
|---|---|
| Dask scheduler with 1,551 tasks, each carrying a fork | 61 MB idle → **101 MB** peak |
| client (submit, collect, merge 1,551 forks) | 92 MB → **114 MB** peak, merge in 0.0 s (imports of xarray/zarr/icechunk add roughly 150–250 MB) |
| 5 ssh tunnels + their `colab ssh` bridges, 5 runtimes up | **81–162 MB** |
| a pickled `ForkSession` | **694 bytes** |
| total machine memory during the 5-runtime setup | +0.6 to +1.0 GB over a 11.9 GB baseline (browsers etc.) |

So the scheduler, client and tunnels need well under **1 GB**; a 4 GB machine is enough. The earlier local crashes came from my *local test cluster*, whose two worker processes ran on this laptop
and reached 7–12 GB each before the step-by-step read fix (section 3). Real workers never run here.

## 6. How the credentials reach the workers (tested with fake values)

- They exist only in the **client's** environment (`eval "$(source-coop creds --format env)"` in the shell that starts the run).
- `ic.s3_storage(access_key_id=…, secret_access_key=…, session_token=…)` is given to the sink repository; the `ForkSession` the client creates **carries the storage settings, credentials included**:
  a pickle of a fork of an S3 repository (694 bytes) contained the access key id, secret, session token, endpoint and bucket (checked with fake values against a local fake S3).
- Dask sends that pickle to the workers over the tunnel; the worker uses it to write. The workers were started **without any `AWS_*` variable** and wrote 34 chunk objects.
- The scheduler also holds the pickled forks in memory (that is its copy of the credential). Nothing is written to a file, to `colab exec` code, or to the workers' environment.
- A bare `icechunk.Storage` object cannot be pickled; only the fork carries them.

## 7. Colab limits met during testing

- Creating/stopping about 15 runtimes within an hour led to `Service Unavailable` on `colab new` (a backoff of some kind; the FAQ says creation/deletion frequency is limited).
  The ~100 runtime creations over a multi-day run (≈11 a day) are a different pace, but a cool-down between attempts is sensible and failed creations should be retried with a pause.
- One runtime lost its connection during `colab install` ("Connection was lost"); `run_colab_day.sh` now retries each runtime up to 3 times and continues with the healthy ones.

## 8. Smoke test result (2026-11-04, `run_colab_day.sh smoke`, no credentials, nothing written)

- 5 of 5 standard runtimes created, `icechunk/zarr/xarray/gribberish` installed (seconds each), the 16 MB virtual store copied to each, 5 tunnels up, **10 Dask worker processes** connected to the local scheduler.
- Every worker read 2 channels × 2 steps × 51 members (204 messages) with identical values on all ten (`t2m` mean 280.687, `u925` mean 0.762).
- 6.8–9.9 messages/s per process, ~16 per runtime; worker memory 684–697 MB after the reads.
- This laptop: scheduler ≤ 60 MB, client ≤ 59 MB, tunnels and `colab ssh` bridges ≤ 395 MB; total machine use +0.6 GB.
- Bugs found and fixed on the way: the array step selection (memory, §3); a ssh control-socket path over the 108-character Unix limit (tunnels failed on every attempt); a bare `wait` that also waited for the scheduler (the script hung until its timeout);
  a runtime that lost its connection during install (now retried).
- Not covered by the smoke test: the sink (writing chunks to source.coop), the source read from source.coop, the commit, and the verification.

## 9. The full day, 2025-06-02 00z (2026-11-04): result

Cycle run end to end: virtual store built from the GCS `.index` files (680,595 refs) → uploaded to `forecasts/ecmwf_ifs_ens_gcs_icechunk_vd` (60 objects, 15.6 MB; read back anonymously, 6/6 fields equal)
→ 5 standard Colab runtimes, 10 Dask workers (20 threads) → written straight to `forecasts/ecmwf-ifs-0p25-earth-realized_first-test` on branch `staging` → verified → `main` moved to the verified snapshot **F97F2CJY97WX773ZDEDG**.

| | measured |
|---|---|
| content | 47 channels × 65 steps (0–240 h) × 51 members, **global 721×1440**, float32, Blosc zstd + byte-shuffle |
| work | 155,805 messages, 1,551 tasks, **0 failed**; no worker died |
| time | **75.0 min** (4,499 s) = **35 messages/s** for the five runtimes |
| compute units | **0.50** (599.21 → 598.71) |
| per task (102 messages, 2 steps × 51 members) | read **24.5 s** + write **25.3 s**, one after the other = ~50 s; read 4.2 msg/s per thread |
| network, five runtimes (60 s average, then peak 5 s sample) | download from GCS **49 MB/s** (peak 140); upload to source.coop **46 MB/s** (peak 139) |
| CPU, memory | the two worker processes of each runtime used 150–158% of their 2 cores (~77% busy); 2.9–3.5 GB resident per runtime |
| compression | 0.328 of raw float32 (measured on 7 fields, lossless; plain zstd 0.375) → ~210 GB stored for the day |
| this laptop | scheduler ≤ 60 MB, client ≤ 59 MB, tunnels ≤ 395 MB |

**Verification** (`verify/fullday_20250602_*.txt`):
- against our own virtual store: 40 of 40 random 120×120 windows equal bit for bit; all 47 channels finite at both probe steps; value ranges plausible;
- against the **frisky-built EWC store** (`ecmwf-ifs-ea-swio-realized-v3/49r1-jja2025`): coordinates identical on the East Africa box; **114 of 114** (channel, step) pairs with all 51 members equal bit for bit, NaNs in the same places, all 38 common channels. The 9 channels only we have: `d2m ssr t200 t300 tcw ttr w500 w850 w925`.

**Against frisky on EWC (same date, same messages):** EWC averaged ~809 s per date for 39 channels on 6 VMs (48 readers, ~158 msg/s, ~127 MB/s read), storing the box (~17 GB).
This run took 4,499 s for 47 channels storing the globe (~210 GB): about **5.6× longer per date**. Two causes, both measured: reading and decoding at ~84 messages/s is CPU-bound on the 2-vCPU runtimes
(about half the speed of EWC at the same channel count), and each task writes ~140 MB after reading, so the time adds (roughly half the 75 minutes is the extra ~190 GB of writing that storing the globe requires).

**Projection for the 977-date backfill at this measured speed** [est]: 977 × 75 min ≈ **1,220 h (51 days) and ≈ 490 units** (82% of the balance) if the globe is stored each time. A box-only store would remove most of the write time
(not measured here; the model gives ~36 min per date). Overlapping each task's read and write is the obvious lever (from ~50 s to ~25 s per task).

What the full day did **not** cover: a multi-date store (this is one date in one repository), the 12 h runtime cap, unattended operation, and the Colab terms for such a farm.

## 10. Frisky on Colab and the tuning grid (2026-11-04)

The frisky variant of this run (EWC DAG shape, groups pinned to one worker), a read-only tuning grid over worker configurations, a stage-by-stage profile of an idle runtime and the `frisky observe` workflow are in
[`../07_FRISKY_AND_TUNING.md`](../07_FRISKY_AND_TUNING.md). Short version: frisky matched Dask at 35 messages/s with 2 threads per process; 6 threads per process lifts the read-only rate to ~76 messages/s (34 min/day read-only),
and every arrangement plateaus at 64–76 messages/s with the CPU about half busy, so the cause of the ceiling is still open.
