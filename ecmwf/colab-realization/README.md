# colab-realization: ECMWF IFS ENS at 0.25°, realized from GRIB on Google Colab

Turns ECMWF's open-data IFS ensemble forecasts (00z, 51 members, 47 channels, 0–240 h, global 0.25°) into
analysis-ready Icechunk/Zarr stores, using **virtual Icechunk stores** (byte-range references into
`gs://ecmwf-open-data`, ~16 MB per forecast day) and **five Google Colab high-mem runtimes** as Dask workers.
One global day takes **~12 min and ~$0.025** of Colab compute inside a multi-day launch and is checked bit for bit
against the source GRIB. One realized day is ~0.28 TB (zstd1, lossless).

Season stores realized this way (2024-03 … 2025-05, plus a 32-date sample to 2026-10) are published on Source
Cooperative under `s3://e4drr-project/forecasts/ecmwf-ifs-0p25-earth-realized/<era>-<season>/`.

## Start here

| | |
|---|---|
| [`QUICK_START.md`](QUICK_START.md) | from an empty machine to a running season: Colab CLI and source-coop CLI logins, environments, launch, checks, publish, troubleshooting |
| [`RUNBOOK_VIRTUAL_STORES.md`](RUNBOOK_VIRTUAL_STORES.md) | how the virtual stores are built, uploaded and verified |
| [`RUNBOOK_32M_SAMPLE.md`](RUNBOOK_32M_SAMPLE.md) | the first full run (32 dates), every command in order, five launches, performance |
| [`RUNBOOK_49R1_SOND2024.md`](RUNBOOK_49R1_SOND2024.md) | a 122-date season; slow-check fix; Colab's 24 h runtime limit |
| [`RUNBOOK_49R1_JF_MAM2025.md`](RUNBOOK_49R1_JF_MAM2025.md) | two seasons via the queue; a GCS gap bridged from the AWS mirror |

## Layout

| path | what |
|---|---|
| [`run/realize_global.py`](run/realize_global.py) | the realization: schema, per-(date, channel) forks opened while workers run, GRIB decode → chunks, committer, credential rotation, no-worker watchdog |
| [`run/run_colab_day.sh`](run/run_colab_day.sh) | Colab runtimes (`colab new --high-mem`), installs, ssh tunnels, our own Dask scheduler, workers, cleanup |
| [`run/run_multiday.sh`](run/run_multiday.sh) | one launch: credentials, virtual-store upload/read-back, realize, one `--resume` pass |
| [`run/run_seasons.sh`](run/run_seasons.sh) | season queue: one store after another, then checks + publish in the background |
| [`run/reconnect_workers.sh`](run/reconnect_workers.sh) | re-opens dropped runtime tunnels (never resurrects a runtime Colab has ended) |
| [`run/check_global.py`](run/check_global.py), [`run/check_dates.sh`](run/check_dates.sh) | per-date checks (coverage, 40 random windows bit for bit, open-data gaps), retries, publish only if every date passes |
| [`run/compare_with_frisky.py`](run/compare_with_frisky.py) | comparison with an independently built regional store |
| [`run/move_store.py`](run/move_store.py) | server-side move of a store on source.coop: copy, check, delete |
| `run/dates_*.txt` | the date list of every store |
| [`experiments/`](experiments/) | the Dask-vs-frisky, throughput and scaling experiments behind [`09_EXPERIMENT_RESULTS.md`](09_EXPERIMENT_RESULTS.md) and [`10_DASK_VS_FRISKY.md`](10_DASK_VS_FRISKY.md) |
| [`verify/`](verify/) | measured evidence: task logs, check outputs, runtime profiles |
| `01_` … `10_` | design notes: routine, scale/time/cost, source.coop CLI, variables, frisky tuning, experiment results |

Shared with the rest of this repository: the virtual-store builder
[`../gcs-source/index_to_icechunk.py`](../gcs-source/index_to_icechunk.py) (falls back to the AWS mirror for a step
missing on GCS), [`../icechunk-par/build_ecmwf_icechunk.py`](../icechunk-par/build_ecmwf_icechunk.py),
[`../grids.py`](../grids.py) (era table), and the uploader
[`../0p1/realize-0p1/mirror_local_to_source_coop.py`](../0p1/realize-0p1/mirror_local_to_source_coop.py).

## Note on commit hashes in the runbooks

The runs were made from a private working repository; the commit hashes cited in the runbooks (`65d113a`,
`be2696a`, `03d8934`, …) refer to it. The code in this folder is that code, with paths adjusted to this repository.
