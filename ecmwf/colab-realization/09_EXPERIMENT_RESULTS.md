# Experiment results for the diagnosis plan (experiments A-F) (A, B, F and the multi-process follow-up)

Run 2026-11-04 by Opus 5.5 on fresh Colab runtimes, source `sc:forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_frisky_test` (2025-06-03 00z), read + decode only (nothing written). Scripts: `run/diag_ab.py`, `run/diag_mp.py`. Raw output: `verify/diag_*`.

## A. CPU topology [measured]

| shape | lscpu | pure-C scaling |
|---|---|---|
| standard (2 vCPU) | 1 socket, **1 core, 2 threads per core** (siblings 0-1) | 2 processes = 1.75× one (small counts; decode alone scaled 1.27×) |
| high-mem (8 vCPU) | 1 socket, **4 cores, 2 threads per core** (siblings 0,4) | 8 processes = **5.3×** one |

The standard runtime is one hyperthreaded core, as the diagnosis predicted. The high-mem runtime really has 4 cores.

## B. One process, one standard runtime (US), 408 messages per run, three read paths [measured]

| threads | xarray (pipeline today) | icechunk raw bytes + gribberish | plain pooled HTTP + gribberish |
|---|---|---|---|
| 1 | 3.9 msg/s, 46 ms CPU/msg | 4.2, 37 | 4.5, 34 |
| 2 | 8.6, 41 | 8.5, 35 | 8.7, 33 |
| 4 | 13.7, 39 | 14.8, 36 | 16.5, 33 |
| 8 | 23.0, 41 | 26.1, 37 | 27.8, 35 |
| 16 | **26.2**, 40 (machine 67% busy) | **28.6**, 39 (72%) | **28.0**, 38 (70%) |

All three return identical fields; CPU steal 0.
- A single message costs ~250 ms of wall time on one thread but only 33–46 ms CPU: the rest is fetch latency, hidden by threads.
- **One standard runtime reaches ~28 messages/s** read + decode, near its one-core capacity, whatever the read path.
- **xarray costs only ~2–8 ms per message more** than raw icechunk; the diagnosis's "~25 ms overhead" is not the main loss.
- **The frisky and Dask pipelines got ~15 per standard runtime**, about half of what a plain process reaches. That gap is in the pipelines (two processes on one core, the 51-member fan-in, result handling) and remains unexplained (experiment D).

## F. High-mem shape [measured]

- **5 high-mem runtimes can run at once** (all READY together, 1.30 units/h in total).
- One process, europe-west4 runtime: 1 → 48 threads gives 2.1 → 40.7 msg/s (icechunk path), machine only 24% busy. One thread is 2× slower than in the US (the bucket is US multi-region): latency-bound.

## Multi-process on one high-mem runtime (asia-southeast1) [measured]

| processes × threads | messages/s (total) | per process | machine busy |
|---|---|---|---|
| 1 × 48 | 35.4 | 35.4 | 21% |
| 2 × 32 | 52.2 | 27.2, 26.1 | 33% |
| **4 × 32** | **103.7** | ~26 each | 65% |
| **4 × 48** | **117.1** | ~30 each | 73% |

- **Throughput scales almost linearly with processes; each process tops out near 26–30 messages/s** whatever its thread count. So the per-process limit (not the network, not the region) caps a single process; more processes per runtime is the lever.
- **One high-mem runtime, even in Singapore, reads + decodes 117 messages/s** at 73% CPU. Five would be ~585 messages/s: **~4.4 min per day for read + decode** of 155,805 messages [derived].

## What this means for the 200-hour goal (12.3 min/date) [derived]

- On **standard** runtimes it is out of reach: ~28 messages/s per runtime at best, 140 for five, ~18.5 min/day for reading alone.
- On **5 high-mem** runtimes read + decode is no longer the limit (~4–5 min/day). The limit moves to the **write**: the globe is ~210 GB/day (≈0.33 of raw with lz4/zstd-1), i.e. ~290 MB/s in aggregate to finish within 12 min. The best measured upload so far was a 139 MB/s peak (5 standard runtimes, 46 MB/s average). **Unmeasured on high-mem; this is now the deciding experiment.**
- Cost if a day takes ~15 min on 5 high-mem runtimes: ~0.33 units/day, **~320 units for 977 dates** (balance 598).
- If the box only were stored (~20 GB/day), the write would not limit and **~6–8 min/day** looks reachable [derived, untested].

## Operational lessons

- Colab assigns the region; three runtimes in this session were in europe-west4 and one in asia-southeast1, reading a US bucket. Record the region for every run.
- **Never reuse a runtime name while a previous runtime of that name may be alive**: reusing `hm1` orphaned the europe-west4 runtime (billing until released with `state.client.unassign('<endpoint>')`). Use unique names per experiment.

## Next experiments

1. **Write throughput from high-mem**: a full or half day on 5 high-mem runtimes with 4 worker processes × 32–48 threads each, lz4 or zstd-1, measuring upload MB/s to source.coop (needs credentials; the `_frisky_test` repo after `garbage_collect`).
2. **D**: profile a pipeline worker to explain why pipelines reach half of the plain-process rate.
3. Decide globe versus box (section 5 of 08): it changes the write requirement by 12×.

## Write test: full day on 5 high-mem runtimes, globe stored [measured, 2026-11-04 12:56–13:09]

Dask job (`run_colab_day.sh` with `NEWFLAGS=--high-mem NPROC=4 NTHREADS=4 MEMLIM=10GB RG_CODEC=zstd1`), 2025-06-03, 47 channels, sink `…_frisky_test` (`staging`).

| | result |
|---|---|
| progress | **1,549 of 1,551 tasks in ~11.5 min, 221 messages/s** (a full day ≈ **11.7 min**, under the 12.3 min of the 200-hour goal) |
| upload to source.coop | mean **476 MB/s**, peak 636 (64 active 10-s samples) |
| download from GCS | mean 441 MB/s, peak 995 |
| worker CPU | mean 66% of 40 vCPU |
| outcome | **2 tasks failed** with an object-store "service error" in `write_chunk` (transient write errors from source.coop at ~500 MB/s); by design **nothing was committed** |
| cost | ~0.25 units |

Fixes made after this run (untested at full scale): `realize_block` now retries the write 6× with backoff; the client resubmits failed blocks in up to 3 repair rounds (60 s apart) before refusing to commit.

**Orphaned chunks:** `garbage_collect` on the test repo finds **66,378 unreferenced chunks, 314 GB** (this run plus the stopped frisky run) but deletes **0** (it returns success with zero deletions). source.coop's proxy apparently does not honour icechunk's bulk delete. They remain in the public bucket until deleted another way.

## Full test, Dask-based setup, per-channel commits, 5 high-mem runtimes [measured, 2026-11-04 13:39–14:08]

Same settings as the write test (4 processes × 4 threads per runtime, zstd-1, 2025-06-03, 47 channels, sink `…_frisky_test` on `staging`), with the corrected job: write retries, repair rounds, one commit per channel.

| | result |
|---|---|
| completion | **1,551/1,551 tasks, 155,805 messages, 47/47 channels committed separately**; 0 failed, no repair round, no resume needed |
| verification vs the virtual store | **40/40** random windows equal bit for bit; all 47 channels populated |
| vs the frisky-built EWC store (box, 38 shared channels, 3 steps each, all 51 members) | **114/114 pairs bit-identical**, NaNs in the same places |
| client wall time | 23.1 min (112 messages/s) |
| **worker time** | **~12 min**: network and CPU busy only from minute 4 to 16 of the sampler (download 305–379 MB/s, upload 314–475 MB/s, CPU 55–70% of 40 vCPU), then **zero for ~11 min** |
| per task | read median 11.1 s; write median 18.4 s (p90 38.8 s) |
| tasks per runtime | 337, 327, 326, 289, 272 |
| setup | one runtime lost its connection during install and was recreated automatically |

**Why 23 min and not 12:** each channel commit runs **in the client's result loop on this laptop**, over its slow link to source.coop (merge, rebase onto the moved branch, write manifests and snapshot). At roughly 14 s each, the 47 commits fell behind the workers and finished ~11 min after them. The workers themselves did the day in ~12 min, as in the earlier write test.

**Fix (not yet made):** commit in a background thread so commits overlap the work (47 × ~14 s ≈ 11 min is less than the 12 min of work, so most of it would be hidden), commit channels in groups, or run the client on a host with a fast link to source.coop (a Colab runtime or the always-on host).

Evidence: `verify/dask_highmem_fullday_20250603_network.jsonl` (10-s samples), `verify/dask_highmem_fullday_20250603_tasks.jsonl` (per-task read/write seconds and host).

## Full test, frisky-based setup, per-channel background commits, 5 high-mem runtimes [measured, 2026-11-04 16:05–17:40]

Frisky job (`run_colab_frisky.sh` with `NEWFLAGS=--high-mem NPROC=4 NTHREADS=16 INFLIGHT=4 MEMLIM=10GB RG_CODEC=zstd1`), the EWC DAG shape (51 single-message reads → one write per channel-step, each group pinned to one worker process), 2025-06-03, 47 channels, sink `…_frisky_test` (`staging`). Both jobs now commit each finished channel in a background thread (`RG.ChannelCommitter`; channels ready together share one commit) and retry writes.

| | result |
|---|---|
| first pass | probe ok; full day ran at **~107 messages/s**, 853 of 3,055 groups and **12 channels committed** by 16:18, then **the laptop suspended**: the ssh tunnels dropped and all 20 workers left the scheduler |
| resume pass (`EXTRA=--resume`, fresh runtimes, no probe) | skipped the 12 committed channels; **35 channels, 2,275 groups, 116,025 messages in 19.5 min of work, 19.9 min total, ~97–108 messages/s**; 0 failed groups, no repair round |
| commits | 32 commits for 35 channels (3 commits took two channels), ~18 s each, **in the background**: they trailed the work by only 0.4 min (the Dask run's commits trailed by ~11 min) |
| verification vs the virtual store | **40/40** random windows equal bit for bit; all 47 channels populated |
| vs the frisky-built EWC store (38 shared channels, 3 steps each, all 51 members) | **114/114 pairs bit-identical** |
| per group | write median 6.4 s (p90 18.1 s); groups per runtime 508, 480, 442, 426, 419 |
| workers (dashboard, 112 busy 10-s samples) | CPU per process median 88% (p90 138%) of the 200% each has; 202 tasks executing of 320 thread slots with ~500 ready; max process memory 2.4 GB (p90 4.3) |
| cost | ~2.0 units for both passes, ~0.5 of it the stalled hour while the laptop slept |

**Frisky versus Dask, same 5 high-mem runtimes, same day:** frisky ~107 messages/s → **~25 min per day**; Dask workers 221 messages/s → **~12 min of work per day**. Both are bit-identical to the source and to the EWC store.

**Why frisky is half the speed (derived from the dashboard):** each process reads ~5.4 messages/s while using ~0.9 core, i.e. **~160 ms of CPU per message**, against ~40 ms for read + decode alone (experiment B). The extra ~120 ms is per-task overhead of one-message tasks in a Python worker (task dispatch, an xarray selection per message, holding and stacking 51 separate 4 MB results), and it keeps a process near one core while 200 of 320 thread slots sit idle with tasks queued: the worker is GIL-bound, not network-bound. The Dask job reads all 51 members of a step in one call, so its per-message overhead is small. **To make frisky competitive, the read task must cover a whole step (51 members), not one message**; that is the Dask task shape.

**Operational lesson:** the host running the scheduler and client must not sleep; a suspend drops every tunnel. With per-channel commits, recovery is `EXTRA=--resume` with fresh runtimes, and nothing committed is lost.

Evidence: `verify/frisky_highmem_fullday_20250603_dashboard.jsonl` (`/api/workers` every 10 s), `verify/frisky_highmem_fullday_20250603_groups_resume.jsonl` (per group, resume pass).

## Dask re-run with background commits, 5 high-mem runtimes [measured, 2026-11-04 18:52–19:12]

Same settings as the first Dask full test (4 processes × 4 threads per runtime, zstd-1, 2025-06-03, 47 channels), with `RG.ChannelCommitter`.

| | first Dask test (commits in the result loop) | **re-run (background commits)** |
|---|---|---|
| work (all tasks done) | ~12 min | **12.4 min** |
| total, schema to last commit | 23.1 min | **13.2 min** (commits trail the work by 0.8 min) |
| messages/s over the total | 112 | **196** |
| commits | 47 (one per channel, serial) | **29** (22 of one channel; 7 took 2–6 channels that finished together); ~17 s each |
| download / upload, mean over busy samples | ~350 / ~430 MB/s | 382 (peak 1,109) / 452 (peak 613) MB/s |
| CPU | 55–70% of 40 vCPU | 70% of 40 vCPU |
| failures | 0 | 0, no repair round, no resume |
| vs the virtual store | 40/40 | **40/40** |
| vs the EWC store (38 channels, 3 steps, all members) | 114/114 | **114/114** bit-identical |
| runtimes, script start to teardown | ~29 min | 20 min (≈6 min create/install/tunnel + 13.2 min day) |
| cost | ~0.6 units | ~0.3–0.4 units |

**Against the 200-hour goal (977 dates, 12.3 min/date):** the day itself is now **13.2 min**, about 7% over. Today every day also pays ~6 min of runtime set-up; keeping the runtimes up across consecutive dates removes that, and 977 × 13.2 min ≈ **215 h** ≈ **280 units** at 1.30 units/h on 5 high-mem runtimes (balance 595). The remaining gap is the write: upload averaged ~450 MB/s, and zstd-1 → lz4 would cut CPU per message further but store ~22% more bytes.

Evidence: `verify/dask_highmem_bgcommit_20250603_network.jsonl`, `verify/dask_highmem_bgcommit_20250603_tasks.jsonl`.

## Three consecutive dates in one run, Dask, 5 high-mem runtimes [measured, 2026-11-05 05:48–07:20]

Multi-date layout from ewc-realization/build_corpus.py: the schema preallocates the `time` axis to 2025-06-04 .. 06, every block is a region write at its date's index, one background commit per (date, channel). Same settings as before (4 processes × 4 threads per runtime, zstd-1, 47 channels, globe). Script: `run/run_multiday.sh`. Virtual store `forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_3day_test` (built locally, each date read back 16/16 chunks equal, uploaded in 79 s); realized store `forecasts/ecmwf-ifs-0p25-earth-realized_3day_test` (`staging`, tip `3KR2110XEST0KNE9NQSG`).

| | result |
|---|---|
| tasks | **4,653/4,653**, 467,415 messages, 0 failed, no repair round, no resume |
| commits | **141 date-channels in 86 commits**; 47/47 channels on each date |
| dates finished (all blocks written) | 2025-06-04 at **15.0 min**, 06-05 at **28.4** (+13.4), 06-06 at **40.8** (+12.4) |
| total | **41.9 min for 3 dates (14.0 min/date)**; commits trailed the work by 1.1 min |
| set-up | ~6 min, once for the 3 dates (two runtimes lost the connection during install and were recreated) |
| network, mean over busy samples | download 426 MB/s (peak 1,131), upload 518 MB/s (peak 661); CPU 66% of 40 vCPU |
| cost | ~1.1 units for the whole run (balance 595.10 → 593.96) |

Verification, per date (anonymous reads from the laptop):

| date | vs the virtual store (40 random windows, bit for bit) | vs the EWC store (38 channels × 3 steps, all 51 members) |
|---|---|---|
| 2025-06-04 | **40/40 PASS** | **114/114 PASS** |
| 2025-06-05 | **25/25 equal, then stopped**: GCS returned HTTP 500 "InternalError, please try again" reading a source GRIB, and `check_global.py` does not retry; not re-run | **114/114 PASS** |
| 2025-06-06 | **40/40 PASS** | **114/114 PASS** |

**Reading:** keeping the runtimes up across dates removes the per-date set-up, and the steady state is **12.4–13.4 min per date**. At ~13 min/date, 977 dates ≈ **210–220 h** and ~280 units on 5 high-mem runtimes. The first date is slower (15.0 min) while workers open the source and warm up.

Evidence: `verify/3day_20250604-06/` (`run.log`, `summary.json`, `tasks.jsonl`, `network.jsonl`, `check_vs_virtual_<date>.log`, `compare_vs_ewc_<date>.log`).
