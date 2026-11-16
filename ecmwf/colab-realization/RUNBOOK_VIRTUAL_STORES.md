# Runbook: the virtual Icechunk stores (2026-11-05 … 11-10)

How the **virtual stores** were made: one Icechunk store per season that holds no forecast data, only byte-range
references into ECMWF's GRIB files on Google Cloud (`gs://ecmwf-open-data`). They are built on this host (free, no
Colab), uploaded to source.coop, verified, and then the local copies are removed. The Colab realization reads them
from source.coop (anonymously) and fetches the GRIB bytes they point at. Realization itself is in
[`RUNBOOK_32M_SAMPLE.md`](RUNBOOK_32M_SAMPLE.md) and [`RUNBOOK_49R1_SOND2024.md`](RUNBOOK_49R1_SOND2024.md).

```
 gs://ecmwf-open-data/<date>/00z/ifs/0p25/enfo/<date>000000-<step>h-enfo-ef.{index,grib2}   (85 steps 0..360 h)
        │ .index (JSON lines: param, level, member, _offset, _length) — small, read over HTTPS
        ▼
 ../gcs-source/index_to_icechunk.py ──▶ ~/stores/vd-<season>/   (local Icechunk store; group 49r1/00z or 50r1/00z;
        │                                                 one manifest shard per date; no GRIB data copied)
        ▼ ../0p1/realize-0p1/mirror_local_to_source_coop.py (credentials from `source-coop creds`)
 s3://e4drr-project/forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_<season>/        (read anonymously by everyone)
        ▼ verify: every file (except overwritten/) same name + size; opens anonymously with every date
 rm -rf ~/stores/vd-<season>
```

## 1. Scripts and their versions

All four live in this repository. The runs used copies of them taken at `fff4296`; the commits cited below
(`65d113a`, `be2696a`) are those of the private working repository where the runs were made. The one change, the
AWS fallback of `be2696a`, is in `ecmwf/gcs-source/index_to_icechunk.py` here.

| script | role | versions used |
|---|---|---|
| [`ecmwf/gcs-source/index_to_icechunk.py`](../gcs-source/index_to_icechunk.py) | per date: read every step's `.index` from GCS, write the references (`url`, `offset`, `length`) into the era group, then `--verify N`: read N random chunks back through the store and compare with a direct GRIB decode | **`65d113a`** until 2026-11-09 19:24 UTC; **`be2696a`** after (adds the AWS fallback, §4) |
| [`ecmwf/icechunk-par/build_ecmwf_icechunk.py`](../icechunk-par/build_ecmwf_icechunk.py) | the store layout it writes (axes, chunking, 1 date per manifest shard, append in date order) | `65d113a` (unchanged) |
| [`ecmwf/grids.py`](../grids.py) | era table: `49r1` to 2026-05-12 00z, `50r1` from 2026-05-12 06z; grid axes | `65d113a` (unchanged) |
| [`ecmwf/0p1/realize-0p1/mirror_local_to_source_coop.py`](../0p1/realize-0p1/mirror_local_to_source_coop.py) | upload: skips objects already there with the same size, skips `overwritten/`, writes the `repo` pointer last | `65d113a` (unchanged) |

Date lists: `run/dates_<season>.txt` (each committed with its season). Python env: `~/venvs/realvenv`
(icechunk 2.1.1, zarr 3.2.1, xarray 2026.7.0, gribberish 1.6.0).

## 2. Commands

```bash
cd ../gcs-source
# build (one call per date; the same --store grows its time axis, dates inserted in order)
for d in $(grep -v '^#' ../run/dates_<season>.txt | tr -d '-'); do
  ~/venvs/realvenv/bin/python index_to_icechunk.py --date $d --run 00 --soil-layers --verify 12 --store ~/stores/vd-<season>
done                                     # check: every date prints "read-back: 16/16 chunks equal their direct decode"

# upload
eval "$(source-coop creds --format env)"
AWS_ENDPOINT_URL=https://data.source.coop AWS_DEFAULT_REGION=us-east-1 ~/venvs/realvenv/bin/python \
  ../0p1/realize-0p1/mirror_local_to_source_coop.py --src ~/stores/vd-<season> --dest forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_<season>
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
```

Verify before removing the local copy (the check used on 2026-11-10): list the remote prefix anonymously, compare
every local file **except `overwritten/`** (old `repo` pointers Icechunk keeps; the mirror skips them on purpose) by
name and size; open the remote store anonymously and count the dates in `49r1/00z` + `50r1/00z` against the date
list. Only then `rm -rf ~/stores/vd-<season>`. `run_multiday.sh` and `run_seasons.sh` work without the local copy
(since 2026-11-10: they use the source.coop copy when `~/stores/vd-<season>` is absent).

Build and upload are free; a build is ~30–45 s per date (two builds can run side by side); an upload is ~1 GB/min.

## 3. The stores

All under `s3://e4drr-project/forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_<name>`. "Builder" is the commit of
`index_to_icechunk.py` the dates were built with (§1).

| name | dates | era group | built (UTC) | builder | uploaded | objects / MB | verified, local removed |
|---|---|---|---|---|---|---|---|
| `32m-sample` | 32 (1/month 2024-03 … 2026-10) | 49r1 + 50r1 | 11-05 12:06–12:23 | `65d113a` | 11-05 12:30 (37.6 s) | 1569 / 456.5 | 32 dates; removed 11-09 |
| `2024-03_05_89d` | 89 (MAM 2024 − 3 sample dates) | 49r1 | 11-06 04:17–~04:55 | `65d113a` | 11-06 04:56 (64.5 s) | 3407 / 893.1 | 89; removed 11-09 |
| `49r1-jja2024` | 92 | 49r1 | 11-07 ~16:40–17:27 | `65d113a` | 11-07 17:27 (78.5 s) | 3690 / 928.7 | 92; removed 11-09 |
| `49r1-sond2024` | 122 | 49r1 | 11-08 05:20–06:30 | `65d113a` | 11-08 12:30 (101 s) | 5351 / 1313.6 | 122; removed 11-09 |
| `49r1-jf2025` | 59 | 49r1 | 11-09 17:08–17:50, **2025-02-12 at ~19:30** | `65d113a`; 2025-02-12 `be2696a` | 11-10 07:54 (62.0 s) | 2902 / 863.8 | 59; removed 11-10 |
| `49r1-mam2025` | 92 | 49r1 | 11-09 17:52–18:58 | `65d113a` | 11-09 19:14 (104.5 s) | 4519 / 1450.0 | 92; removed 11-10 |
| `49r1-jja2025` | 92 | 49r1 | 11-09 18:59–20:08 | `65d113a` to 2025-07-05; `be2696a` from 07-06 | 11-10 07:51 (94.0 s) | 4519 / 1440.6 | 92; kept until its launch |
| `49r1-sond2025` | 122 | 49r1 | 11-09 20:09–21:44 | `be2696a` | 11-10 07:52 (122.6 s) | 6112 / 1927.5 | 122; kept until its launch |
| `49r1-jf2026` | 59 | 49r1 | 11-09 19:56–20:41 | `be2696a` | 11-10 07:56 (64.7 s) | 3096 / 943.2 | 59; removed 11-10 |
| `49r1-mam2026` | 73 (03-01 … 05-12) | 49r1 | 11-09 20:42–21:39 | `be2696a` | 11-10 07:57 (77.8 s) | 3880 / 1173.9 | 73; removed 11-10 |
| `50r1-mam2026-tail` | 19 (05-13 … 05-31) | 50r1 | 11-09 21:40–21:56 | `be2696a` | 11-10 07:58 (21.8 s) | 1094 / 322.4 | 19; removed 11-10 |
| `50r1-jja2026` | 92 | 50r1 | 11-09 21:56–23:17 | `be2696a` | 11-10 07:58 (100.2 s) | 5255 / 1567.7 | 92; removed 11-10 |
| `50r1-sond2026` | 70 (09-01 … 11-09; season still running) | 50r1 | 11-09 23:17 – 11-10 00:18 | `be2696a` | 11-10 08:00 (82.3 s) | 4141 / 1197.5 | 70; removed 11-10 |

`65d113a` and `be2696a` write identical references whenever a date is complete on GCS; they differ only for a date
GCS lacks files for. Of the 678 dates of 2025–2026, **677 are complete on GCS** (87 `.grib2` + 87 `.index`); the
only exception is 2025-02-12 (§4). The 2026 builds logged 0 AWS-fallback steps.

Older virtual stores from before this branch (`ecmwf_ifs_ens_gcs_icechunk_vd`, `…_3day_test`, `…_frisky_test`,
`ecmwf_ifs_ens_aws_s3_icechunk_vd`) are not covered here.

## 4. Issues met

| issue | detail | resolution |
|---|---|---|
| **A date incomplete on GCS** | 2025-02-12 00z: GCS has 85 files, not 87 — no `216h .grib2` (its `.index` is there), no `312h .index`. The old builder stopped with `HTTP Error 404` (the store had 58/59 dates, so the season queue would have waited forever) | `be2696a`: per step, HEAD the GCS `.index` and `.grib2`; if either is missing, read that step's `.index` from the AWS mirror (`https://ecmwf-forecasts.s3.eu-central-1.amazonaws.com/`, byte-identical) and reference `s3://ecmwf-forecasts/…`. Both containers are registered in every store and authorized by the readers (`_auth()` in `realize_global.py`). 2025-02-12 now has 59/59; steps 216, 312, 324 h point at AWS. Tested: `t2m` at 216 h read through the store equals a direct decode from AWS |
| AWS mirror throttles | `SlowDown: Please reduce your request rate` on the first read after the build | it passed on retry after a pause; keep AWS for such gaps only (the realization's retries + repair rounds cover the ~47 tasks of that one step) |
| `overwritten/` looked missing on source.coop | 92 files under `overwritten/` in the local MAM 2025 store, none remotely | by design: Icechunk's old `repo` pointers; the mirror skips them; the store opens and reads correctly without them |
| Disk | 76 GB disk; local virtual stores reached 11 GB (≈ 0.3–1.9 GB each) | upload + verify + remove as soon as a store is no longer needed locally; a low-disk alert during builds |
| `50r1` stores invisible to the queue | `run_seasons.sh` counted dates in `49r1/00z` only | it now sums `49r1/00z` + `50r1/00z` (`d17697d`) |
| Editing a running script | `run_seasons.sh`/`run_multiday.sh` were running when they needed changes | write a new file and rename it over the old one (`os.replace`): the running bash keeps reading its old copy |
