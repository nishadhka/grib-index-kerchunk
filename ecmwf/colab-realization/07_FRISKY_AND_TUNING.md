# Frisky on Colab: the EWC DAG shape, a tuning grid, and how to observe it

Written 2026-11-04. Marks: **[measured]** this session; **[est]** estimate; **[untested]**.
Companion to [`run/DESIGN_NOTES.md`](run/DESIGN_NOTES.md) (the Dask run) and [`04_SCALE_TIME_COST.md`](04_SCALE_TIME_COST.md).

## 1. Summary

| | result |
|---|---|
| What was built | the Dask job's twin that runs the **EWC v1 DAG shape on frisky**: one task per GRIB message → one write per (channel, step), each group pinned to one worker so nothing moves between runtimes |
| Date used | **2025-06-03 00z** (the Dask day was 2025-06-02), 47 channels, global 0.25°, separate **test** paths `…_frisky_test` |
| Full day on frisky | **stopped at 800 of 3,055 groups (20 min)** to free the runtimes for tuning. Steady **34–35 messages/s, the same as Dask** (projected ~75 min). Not completed, nothing committed beyond the probe |
| Tuning (read-only) | best **2 processes × 6 threads** per runtime: **75.7 messages/s** (read-only day ≈ **34 min**), 66% faster than the 2×2 baseline. Every configuration plateaus at **64–76 messages/s** with the CPU only ~50% busy |
| Idle-runtime profile | decode **42 ms**, Blosc zstd-3 **37 ms**, stack 1.6 ms per message; decode saturates at ~38 messages/s per 2-vCPU runtime |
| Verdict on 13 min/day | **not reachable with this configuration.** The cores alone allow ~14–20 min at best; the measured plateau (34 min read-only) is set by something other than CPU that is **not yet identified** |

## 2. Scripts (all in [`run/`](run/))

| script | what it does |
|---|---|
| `frisky_dag_global.py` | worker-side tasks: `read_message` (one message → one 721×1440 float32 field), `write_block` (stack the members, write the block into the fork), `stack_only` (benchmark fan-in, no write) |
| `realize_frisky.py` | the client: sink + schema (same as the Dask version), then a **dispatcher** that keeps `--inflight` groups per worker process, each group pinned with `workers=[addr]`; merges the forks and commits to `staging` |
| `run_colab_frisky.sh` | 5 runtimes → install frisky → upload the two modules → tunnels → frisky scheduler and workers → a **probe** (2 channels × 4 steps) → the full day. Defaults: 2 processes × 6 threads, 6 groups in flight |
| `bench_frisky.py` | times a **fixed read-only workload** under one worker configuration: messages/s, CPU (sampled from the dashboard), appended to a jsonl |
| `tune_colab.sh` | one Colab session: profile an idle runtime, then run `bench_frisky.py` for each `procs:threads:inflight` in `CONFIGS`. `REUSE=1 PFX=cf` reuses existing runtimes |
| `vm_profile.py` | stage-by-stage timing on an idle runtime: fetch, decode, cast, stack, four compression settings, decode scaling over threads |
| `compare_with_frisky.py`, `check_global.py` | verification (unchanged from the Dask day) |

```bash
# the tuning grid (read-only, no credentials, writes nothing)
KEY=<ssh key> VENV=<frisky venv> SOURCE=sc:forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_frisky_test DATE=2025-06-03 \
CONFIGS="2:2:3 2:4:4 2:6:6 4:2:3 4:3:3 1:8:6" TOTAL_MEM_GB=11 ./tune_colab.sh       # PFX=cf REUSE=1 to reuse runtimes
# a full day (credentials loaded in the shell that starts it, as in 05_SOURCE_COOP_CLI.md)
eval "$(source-coop creds --format env)"; KEY=... VENV=... DATE=2025-06-03 SOURCE=sc:... SINK=sc:... ./run_colab_frisky.sh run
```

## 3. How the frisky DAG is placed

- A **group** = 51 `read_message` tasks + 1 `write_block` (158,860 tasks per day for 3,055 groups).
- Every group is **pinned to one worker process** (`submit(..., workers=[addr])`), so the 51 fields (212 MB) stay in that process. Measured on the cluster: **0 bytes sent or received between workers**.
- The dispatcher gives each of the 10 worker processes `--inflight` groups (3 by default) and tops up as groups finish, so a faster worker takes more. Over 820 groups the split was 65–100 groups per process, and per runtime (worker ports 901x/902x/… map to `cf1`…`cf5`) 193, 131, 162, 170, 164: **uneven by up to 1.5×**, and the runtime that did the least (`cf2`, 131 groups) is the one that Colab placed in `europe-west4`.
- Why the dashboard bar "cycles": with 10 workers × 3 groups × 52 tasks the dashboard sees only a **1,560-task window** (33% → 34% → drops when the next groups are added). The whole-day counter is the client's own line (`400/3055 groups, 35 msg/s`). EWC submitted a whole date at once (82,710 tasks in 2 s), so its bar rose once.

## 4. The partial full-day frisky run (2025-06-03) [measured]

| groups done | minutes | messages/s |
|---|---|---|
| 100 | 3.0 | 28 |
| 200 | 5.4 | 31 |
| 400 | 9.7 | 35 |
| 600 | 14.9 | 34 |
| 800 | 20.0 | 34 |

- Same steady rate as the Dask run (35 messages/s). Frisky's lower per-task overhead did not matter: the scheduler used a negligible share (see the "Components" bar of `observe overview`).
- Per task (`observe prefixes`): `read_message` **390 ms** average, `write_block` **8.2 s** average (6.2 s median inside the task, stack + write); per group ≈ 28 thread-seconds; 20 threads → 3,055 × 28 / 20 ≈ **71 min**, matching the run.
- Dashboard counters: `bytes_produced` **147 MB/s** = 35.5 messages/s × 4.15 MB (decoded arrays, **not** network); bytes sent/received between workers 0; worker CPU 28–164% each (mean 76% of one core), because a worker with 2 threads and two groups writing is blocked on upload while its reads wait.

## 5. Observing a live frisky cluster

The scheduler's dashboard (`--dashboard-address 127.0.0.1:18797`) is a web page **and** a REST API; the CLI reads it.

```bash
frisky observe overview  http://127.0.0.1:18797     # one screen: state, wall clock, memory, components over time
frisky observe prefixes  http://127.0.0.1:18797     # per task type: progress, average ms, data produced, remaining work
frisky observe progress  / workers / detail / stragglers / transfers / queued / blocked / erred / timeline / task KEY
frisky observe spans --limit 1000000000 > spans.json   # raw telemetry, explorable offline (other commands accept spans.json)
curl -s http://127.0.0.1:18797/api/workers          # JSON: per worker cpu_percent, memory_bytes, bytes_produced/received/sent, processing, ...
curl -s http://127.0.0.1:18797/metrics              # Prometheus text (dask_scheduler_* names): tasks by state, workers by state
```

What each command showed here: `overview` (10 workers, tasks by state, "Components" bar: compute dominates, scheduler ≈ 0); `prefixes` (390 ms vs 8.2 s per task, and the 1,560-task window);
`workers` (per-process CPU, memory against a 5 GiB limit, ready/processing queues: the load imbalance); `stragglers` (one worker unlike its peers in `store_data`, by 0 s, i.e. none material).
`client.get_scheduler_state()` returned empty lists even in a local test with workers running, so it is not a reliable view.

## 6. The profile of an idle runtime [measured] (`verify/colab_runtime_profile.txt`)

Intel Xeon @ 2.20 GHz, 2 vCPU, against this laptop (Core Ultra 9 285H):

| stage | Colab runtime | laptop |
|---|---|---|
| fetch one message, sequential | 92 ms | n/a (slow link) |
| fetch, 8 threads | 67 messages/s (48 MB/s) | n/a |
| decode (`gribberish.parse_grib_array`) | **42 ms** | 8 ms |
| decode + cast to float32 | 45 ms | 9 ms |
| decode throughput, 1 / 2 / 4 threads | 30 / 38 / 37 messages/s | 88 / 89 / 75 |
| stack 51 members | 81 ms per group | 43 ms |
| Blosc zstd-3 + shuffle (used so far) | **36.6 ms** per message, stored/raw 0.248 | 4.1 ms |
| Blosc zstd-1 + shuffle | **13.8 ms**, 0.269 | 2.2 ms |
| Blosc lz4 + shuffle | **5.8 ms**, 0.329 | 2.5 ms |
| zstd-1, no shuffle | 20.9 ms, 0.337 | 3.3 ms |

Read: decode does not scale past the 2 vCPU (≈38 messages/s per runtime) and on this laptop does not scale across threads at all; compression at zstd-3 costs nearly as much as decoding.

## 7. The tuning grid [measured] (`verify/frisky_tuning_results_20250603.jsonl`)

Fixed workload: 6 channels (`t2m u925 tp w850 q700 gh500`) × 20 steps × 51 members = 6,120 messages, **read + stack only, no write**, five runtimes (10 vCPU). `CPU` = sum of worker CPU against 1,000%.

| processes × threads per runtime | groups queued per process | messages/s | wall s | CPU | read-only day (155,805 messages) |
|---|---|---|---|---|---|
| 2 × 2 (baseline) | 3 | 45.5 | 134.6 | 297% | 57 min |
| 2 × 4 | 4 | 71.2 | 85.9 | 487% | 36.5 min |
| **2 × 6** | 6 | **75.7** | 80.8 | 535% | **34 min** |
| 4 × 2 | 3 | 64.3 | 95.2 | 483% | 40 min |
| 4 × 3 | 3 | 70.0 | 87.5 | 534% | 37 min |
| 1 × 8 | 6 | 68.5 | 89.3 | 406% | 38 min |

Findings:
1. **Threads help up to about 4–6 per process**: 2×2 → 2×4 gives +56%, 2×4 → 2×6 only +6%.
2. **Processes versus threads barely matters** (1×8, 2×6 and 4×3 are within about 10%): the decoder is not serialised by one Python process here.
3. **A ceiling near 70–76 messages/s** (≈ 14–15 per runtime) with the CPU ~50% busy, against a decode limit of ~38 per runtime and a plain-HTTP fetch limit of 67 per runtime. The cause is **not identified**. Candidates, none tested: icechunk's virtual-chunk read path, the scheduler↔worker control traffic through the ssh tunnel to this laptop, frisky's per-result handling of 4 MB arrays, shared network limits.
4. These numbers exclude the **write**: compress (37 ms per message at zstd-3) plus upload, which in the 2×2 full run held threads for 6–8 s per group.

## 8. Frisky quirks found

- Addresses are plain `host:port`; a `tcp://` prefix makes `frisky worker` die with "Failed to start worker".
- `Future.done` is a property, not a method; `submit` has no `pure=` option.
- Identical submissions may be merged (not verified); give warm-up tasks distinct arguments.
- Start workers as **one backgrounded command with redirections**; `cd X && nohup … &` hung the ssh call (fixed in `run_colab_frisky.sh`).
- Killing the orchestration script with a SIGKILL skips its cleanup and leaves runtimes and tunnels running: check `colab sessions` and kill `ssh -F …state_*` processes.

## 9. What would move the numbers (next experiments) [untested]

1. **In-process read scaling on one runtime** (no frisky, no tunnel): 1, 2, 4, 8, 16 threads through icechunk. Separates icechunk/network from frisky/tunnel as the cause of the plateau.
2. **Cheaper compression**: zstd-1 saves ~23 ms per message, lz4 ~31 ms, for 8–33% more stored data; at the profile's costs that is 27–37% of the CPU per message.
3. **The write path**: concurrency of the upload (icechunk storage settings), larger or fewer objects, and enough threads to overlap writes with reads.
4. **8-vCPU high-memory runtimes**: 4× the cores per runtime at 0.26 units/hr; whether five can run at once is untested.
5. A full day with the best settings, verified against the frisky-built EWC store, to replace the stopped run.

Bounds to keep in mind: with decode 45 ms + stack 2 ms + lz4 6 ms the 10 vCPU allow at best **~14 min/day**; with zstd-3 compression ~22 min/day (84 ms × 155,805 messages ÷ 10 vCPU). The measured read-only result is 34 min.

## 10. Evidence files (`verify/`)

`frisky_tuning_results_20250603.jsonl` (the grid), `colab_runtime_profile.txt` (the idle-runtime profile), `frisky_partial_fullday_20250603_groups.jsonl` (820 groups of the stopped run: write seconds, worker, host).
