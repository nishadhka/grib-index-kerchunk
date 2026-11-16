# The routine: .index on GCS → virtual store → Colab workers → source.coop

Same shape as [`grib-index-kerchunk/ecmwf/ewc-realization/`](https://github.com/nishadhka/grib-index-kerchunk/blob/fff429693419c4aa81367abb0331920d05ae9a36/ecmwf/ewc-realization/README.md), and as
[`grib-index-kerchunk/ecmwf/0p1/realize-0p1/`](https://github.com/nishadhka/grib-index-kerchunk/blob/fff429693419c4aa81367abb0331920d05ae9a36/ecmwf/0p1/realize-0p1/README.md) for stage ①–②.
Marks: **[measured]**, **[est]**, **[untested]**.

```
gs://ecmwf-open-data (US) ──① .index only──▶ virtual Icechunk (gs:// refs)   ── publish ──▶ source.coop (read-only copy)
                                                      │
                          stable host: frisky/Dask scheduler + client (commits once per date)
                                   │  reverse + forward ssh tunnels (colab ssh --proxy-mode)
                          ┌────────┴────────┬────────┬────────┬────────┐
                       Colab 1           Colab 2  …  Colab 5          (standard, 2 vCPU, ≤12 h each)
                          └─ read byte ranges from gs:// ── decode (gribberish) ── write blocks ──▶ source.coop Icechunk (S3)
```

## 1. Stage ①–②: references from `.index` only (no pars)

Use [`ecmwf/gcs-source/index_to_icechunk.py`](../gcs-source/index_to_icechunk.py):

```bash
uv run index_to_icechunk.py --date 20240306 --run 00 --store <local-or-gs path> --verify 12
```

- 170 `.index` GETs per 00z date, ~12–19 s to build [measured, per the gcs-source README].
- Refs point at `gs://ecmwf-open-data/…`. Only the URI prefix differs from the AWS refs; offsets and lengths carry over.
- 977 dates serially ≈ 4–5 h [est]. They are independent, so run a few at a time on the stable host.
- **Gap to fix:** on **20250212**, GCS lacks `216h-enfo-ef.grib2` (and parts of 312 h and 324 h). Step 216 is inside 0–240 h. The builder must check each `.grib2` exists on GCS and otherwise write an `s3://ecmwf-forecasts/…` ref for that step. Both containers are already registered in the store config.
- Start at **2024-03-06**: `d2m`, `ssr` and `ttr` exist only from then (absent on 2024-03-05), so the first five dates (2024-03-01 → 05) lack channels. `tcw` exists only from 2024-10-25 and is NaN before.

The "quick par" route of the `0p1` folder (`lat-band-par/index_to_par.py`) is not needed: the Icechunk builder
only uses the `step_*` refs, and they come from the `.index` (gcs-source README §1, parity proven on 20261019 00z).

## 2. Stage ③: realization on Colab

Reuse `grib-index-kerchunk/ecmwf/0p1/realize-0p1/` (`frisky_daily_dag.py`, `build_corpus.py`, `deploy_workers.py`, `check_chunks.py`). Changes needed:

| change | why |
|---|---|
| `sink_icechunk.py`: add `CRMA_SINK=source_coop` → `icechunk.s3_storage(bucket="e4drr-project", prefix=…, endpoint_url="https://data.source.coop", region="us-east-1", force_path_style=True, access_key_id/secret/session_token from the STS env)` | write straight to source.coop. Today only `ceph` and `gcs` exist **[untested]** |
| `deploy_workers.py`: start workers with `colab new/exec/ssh` instead of OpenStack | the VMs are Colab runtimes |
| `build_corpus.py`: commit a labelled `PARTIAL` snapshot every ~500 blocks, not once per date | a lost client then costs minutes, not a date (ewc-realization `06_…` §2) |

### The cluster
- **Scheduler and client** on a stable host. Colab runtimes accept no inbound connections, so they cannot host it.
  The client holds each date's forks in memory until its commit, and a lost client loses that date.
- **Workers** are Colab runtimes. Each is joined by two ssh tunnels over the `colab ssh --proxy-mode` bridge [measured in the trial]:
  - reverse `-R 8786:127.0.0.1:8786`, so the worker reaches the scheduler;
  - forward `-L 910x:127.0.0.1:910x`, with `--listen-address/--contact-address` set to that address, so the scheduler can reach the worker to gather results.
- Workers read GCS and write source.coop **directly**. Only task control crosses the tunnel.
- 5 runtimes at once is the measured limit; the 6th is refused.

### Limits that shape the plan [measured / documented]
- A paid runtime lasts at most **~12 h** (Colab FAQ, from the EWC doc). The 12-hour source.coop STS credential
  ([`grib-index-kerchunk/ecmwf/ewc-realization/SOURCE_COOP_CREDENTIALS.md`](https://github.com/nishadhka/grib-index-kerchunk/blob/fff429693419c4aa81367abb0331920d05ae9a36/ecmwf/ewc-realization/SOURCE_COOP_CREDENTIALS.md): `source-coop login --duration 12h`)
  expires on the same scale, so a **supervisor** must replace a worker and push fresh credentials about twice a day.
- Stagger the 5 runtimes' start times so they do not all expire together.
- Headless login: the Colab CLI keeps its OAuth token in the OS keyring. A server needs a file-based keyring backend.
- Do not use several Google accounts to get around limits (forbidden by the Colab FAQ).

## 3. Writing directly to source.coop

- Credentials: `source-coop login --duration 12h`, then `eval "$(source-coop creds --format env)"` on the stable host.
  The STS values are short-lived. Pass them to the workers by environment at start, never write them into a file in this repo.
- Reading a public repository needs **no** credentials (anonymous); only writing does.
- **Risk:** every commit is public at once, including a `PARTIAL` snapshot. Options:
  write the season to a staging branch and fast-forward `main` only after `check_chunks.py` passes **[untested in this setup]**,
  or accept the risk and say so in the store description.
- **One writer at a time**; a second writer's commit conflicts and wastes its work.

## 4. Verification

1. `verify_gcs_source.py` before the run, and again for the new dates before each season (cheap: LIST only).
2. `index_to_icechunk.py --verify N` for each date's references.
3. `check_chunks.py` against `47 × 65` for each date (`tcw` before 2024-10-25 is expected to be empty).
4. Read the published store anonymously and compare a few messages with Herbie, as the 0p1 run did.

## 5. Size, time, cost [est]

See the table in the [`README.md`](README.md). Two inputs to measure first on a real date, not assumed:
the decode CPU per message on a 2 vCPU runtime, and the write speed to source.coop from a US runtime.

## 6. The trial (two workers, idle kernel, local scheduler)

Code and logs of that trial stayed on the original machine (not in this repository).

- Smoke run (4 min): both workers connected and returned results through the tunnels. [measured]
- Soak, 10:03 → 13:10 EAT (186 min), **completed** [measured]:
  - 36 five-minute checks: **both workers present and both tunnels up every time**, no task errors. VM uptime reached 192–193 min.
  - Worker `tw1` was started over ssh; `tw2` once through `colab exec`. Neither was touched afterwards: **no idle culling in 3 h**.
    There was tunnel and heartbeat traffic throughout, so this is "idle kernel, live connection", not a fully silent VM.
  - Load average 0.15–1.7 on 2 vCPU (the test tasks and 4-thread probes only).
  - Reads, 16 ranged GETs per VM at 0, 60, 123 and 184 min (8 samples per source):

    | source | median MB/s per VM | range | retries |
    |---|---|---|---|
    | `gs://ecmwf-open-data` (US) | **82.7** | 43.5 – 109.1 | **0 of 8** |
    | `s3://ecmwf-forecasts` (Frankfurt) | 2.2 | 0.5 – 8.1 | **305 across 8** (HTTP 503) |

  - Teardown ran by itself: 0 assignments, 0.00/hr. Cost of the soak ≈ 0.5 compute units.
- It does **not** test the 12 h cap, writes to source.coop, or decode load. Samples are small (~130 MB each).

## 7. Open items

1. `source_coop` sink backend and an end-to-end write of one date. [untested]
2. GCS builder with the `s3://` fallback for missing objects.
3. The supervisor: replace a worker, refresh credentials, staggered starts.
4. Decode CPU and write speed on a 2 vCPU runtime. A single date is the first real test (~100 GB of reads).
5. Colab terms for an unattended multi-day worker farm: the FAQ bars "connecting to remote proxies" on all runtimes and prioritizes interactive use; check the current terms before a multi-day run.
