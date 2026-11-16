# Runbook: JF 2025 and MAM 2025 (`49r1-jf2025`, `49r1-mam2025`), 2026-11-09 … 11-11

Two season stores in the folder `forecasts/ecmwf-ifs-0p25-earth-realized/`, together a continuous **2025-01-01 …
2025-05-31** (151 dates): IFS ENS 51 members, 47 channels, 0–240 h, global 0.25°, realized on five Colab high-mem
runtimes by the season queue, checked date by date, and published only if every date passed. MAM ran first (19:14,
11-09); JF ran after it (15:52, 11-10), once a GCS gap on 2025-02-12 had been bridged. How the virtual stores were
made is in [`RUNBOOK_VIRTUAL_STORES.md`](RUNBOOK_VIRTUAL_STORES.md); the launch machinery is explained in detail in
[`RUNBOOK_49R1_SOND2024.md`](RUNBOOK_49R1_SOND2024.md).

| | MAM 2025 | JF 2025 |
|---|---|---|
| dates | 92 (2025-03-01 … 05-31), [`run/dates_49r1-mam2025.txt`](run/dates_49r1-mam2025.txt) | 59 (2025-01-01 … 02-28), [`run/dates_49r1-jf2025.txt`](run/dates_49r1-jf2025.txt) |
| virtual store | `forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_49r1-mam2025` | `forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_49r1-jf2025` (2025-02-12: steps 216/312/324 h → AWS mirror) |
| realized store | `forecasts/ecmwf-ifs-0p25-earth-realized/49r1-mam2025` | `forecasts/ecmwf-ifs-0p25-earth-realized/49r1-jf2025` |
| result | 4324/4324 date-channels, `incomplete: none` | 2773/2773 date-channels, `incomplete: none` (after one resume pass) |
| checks | **92/92 PASS**, 40/40 fields equal, no open-data gaps | **59/59 PASS**, 40/40 fields equal, no open-data gaps (2025-02-12 included) |
| published | **yes**, 2026-11-10 17:27 UTC: `main` = `R383ZGVATVYPSTKQYY8G` | **yes**, 2026-11-11 ~06:23 UTC: `main` = `XBFVF49HGZPTN4M6GVMG` |

## 1. Scripts and the commits they ran at

| step | script | commit at run time | role |
|---|---|---|---|
| dates | `run/dates_49r1-{jf,mam}2025.txt` | `7382512` | the date lists |
| virtual store | [`ecmwf/gcs-source/index_to_icechunk.py`](../gcs-source/index_to_icechunk.py) | `65d113a` (MAM; JF except 2025-02-12); `be2696a` (2025-02-12, AWS fallback) | references into `gs://ecmwf-open-data` |
| upload | [`ecmwf/0p1/realize-0p1/mirror_local_to_source_coop.py`](../0p1/realize-0p1/mirror_local_to_source_coop.py) | `65d113a` | MAM at launch (19:14, 104.5 s); JF on 11-10 07:54, so its launch used the source.coop copy |
| queue | [`run/run_seasons.sh`](run/run_seasons.sh) | MAM: `7382512` copy; JF: `d17697d`/`bee766b` copy | one season after another; stops unless `incomplete: none`; then checks + publish |
| launch | [`run/run_multiday.sh`](run/run_multiday.sh) | MAM: `7382512`; JF: `bee766b` (no local virtual store needed) | credentials, upload/read-back, realize pass, one `--resume` pass |
| runtimes | [`run/run_colab_day.sh`](run/run_colab_day.sh) | `45e877f` | scheduler on :18786, 5 × `colab new --high-mem`, installs, tunnels, 20 workers, cleanup |
| tunnels | [`run/reconnect_workers.sh`](run/reconnect_workers.sh) | `03d8934` | re-opens dropped tunnels; never reconnects a runtime Colab has ended |
| realize | [`run/realize_global.py`](run/realize_global.py) | `28ac888` (functionally = `268b53a`) | producer of forks, workers decode GRIB → chunks, committer, credential rotation, watchdog |
| checks + publish | [`run/check_dates.sh`](run/check_dates.sh) → [`run/check_global.py`](run/check_global.py) | `7382512` / `28ac888` | per date: coverage + 40 random windows bit for bit; retries; `PUBLISH=1` |

The command that ran both (the queue was later re-ordered and finally narrowed to JF; §5):

```bash
cd run
./run_seasons.sh 49r1-mam2025 49r1-jja2025 49r1-sond2025          # MAM ran from this queue (JJA was stopped later)
./run_seasons.sh 49r1-jf2025                                      # JF, started by a waiter once the first queue ended
```

which for each season runs, in effect:

```bash
ROTATE=1 CHECKS=0 RUN_TIMEOUT=100000 KEY=~/.ssh/colab_only VENV=~/venvs/realvenv VD_LOCAL=~/stores/vd-<s> \
VD=forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_<s> OUT=forecasts/ecmwf-ifs-0p25-earth-realized/<s> \
DATES="$(grep -v '^#' dates_<s>.txt | paste -sd,)" ./run_multiday.sh > multiday_<s>.out
SINK=forecasts/ecmwf-ifs-0p25-earth-realized/<s> VD=forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_<s> DATES_FILE=dates_<s>.txt \
LOG=<run folder> PAR=3 TRIES=3 PUBLISH=1 ./check_dates.sh > check_<s>.out
```

## 2. Timeline (UTC)

| | MAM 2025 | JF 2025 |
|---|---|---|
| launch | 2026-11-09 19:14:00 (upload 104.5 s, read-back) | 2026-11-10 15:52:36 (no upload: source.coop copy) |
| realize start | 19:16:00 | 15:52:47 |
| runtimes | 5 high-mem, 20 workers / 80 threads | same |
| credential renewal on Colab | 11-10 05:35 (valid to 17:35) | 11-10 17:35 (valid to 11-11 05:35) |
| last task / pass end | 11-10 13:24 / `run exit 0` 13:43:48 | first pass `run exit 2` 11-11 03:53:39; resume `exit 0` 04:01:52 |
| checks | 13:43:58 … 17:21:45 (round 2: 2 dates retried) | 04:01:52 … 06:22:24 (round 2: 1 date retried) |
| publish | 17:27 | ~06:23 (11-11) |

## 3. Performance

| measure | MAM 2025 | JF 2025 (first pass + resume) |
|---|---|---|
| tasks | 142,692 (92 × 47 × 33) | 91,509 + 825 |
| GRIB messages decoded | 14,334,060 | 9,189,945 + 82,875 |
| task work time | **1088.5 min (18.1 h)** | **695.3 min (11.6 h)** + 6.0 min |
| wall time of the realization | 1101.7 min (18.4 h) | 716.4 min + 6.7 min (~12 h) |
| **per date** | **11.8 min** | **11.8 min** |
| throughput | 217 messages/s | 214 messages/s (resume 205) |
| per task (102 messages) | read median 12.1 s (p90 18.8), write median 16.1 s (p90 40.7, max 438) | resume pass: read 12.8 s (p90 23.2), write 14.9 s (p90 34.2) |
| commits | 887 | 676 + 22 |
| failed tasks after Dask retries | 3 (all fixed in repair round 1) | 49 → 40 → 26 over 3 repair rounds; 25 date-channels left → resume pass |
| fork retries (source.coop 5xx) | 2 | 9 |
| Colab units (≈ $0.10 each) | ≈ 24 (≈ 0.26/date) | ≈ 15.5 incl. resume (≈ 0.26/date) |

The pace is set by source.coop writes (write median above read median), as in every season so far.

## 4. JF 2025: the 2025-02-12 gap, end to end

1. **Virtual store.** GCS has 85 of 87 files for 2025-02-12 00z (no `216h .grib2`, no `312h .index`); the builder at
   `65d113a` stopped with HTTP 404, leaving 58/59 dates, and the queue waited. The builder at `be2696a` takes such a
   step from the byte-identical AWS mirror (`s3://ecmwf-forecasts`), so 2025-02-12 references AWS for 216, 312, 324 h.
2. **Realization.** The AWS mirror throttles (`SlowDown`). In the first pass the block holding step 216 h (block 60)
   failed for **45 channels** at once (+4 unrelated source.coop errors). The three repair rounds, 60 s apart, brought
   it down 49 → 40 → 26; the pass ended with **25 date-channels incomplete**, all 2025-02-12.
3. **Resume.** `run_multiday.sh`'s `--resume` pass re-did only those 25 channels (825 tasks) on fresh runtimes: the
   AWS reads were now spread over the run instead of simultaneous, and all 25 committed in **6.0 min**, 0 errors.
4. **Check.** `check_global.py` reads the same references, AWS steps included.

Lesson: a step served from AWS should not be hit by dozens of tasks at once; the resume pass (or fewer concurrent
readers for that one date) is enough.

## 5. Queue changes during these runs

- **Re-ordered** (11-09 19:13): JF waited on its virtual store (58/59), so the queue was restarted as MAM → JJA →
  SOND, with JF queued to run after it.
- **Paused after MAM** (11-10 15:48, on request): JJA 2025 had started at 13:45 and was stopped at 455/4324
  date-channels (9 dates complete; kept in `49r1-jja2025` for a later `RESUME=1` launch); SOND 2025 dequeued. The
  interrupted cleanup left 4 runtimes allocated; they were stopped by hand (`colab stop`).
- **JF** then started from its waiter at 15:52 and is the last season queued.

## 6. Checks and publishing

`check_dates.sh` checks each date with `check_global.py` (coverage of all 47 channels; 40 random 120 × 120 windows,
random channel/step/member, compared bit for bit with a direct read of the virtual store; value ranges), 3 dates at
a time, retrying a check that ended with no result up to 3 times, and with `PUBLISH=1` moves `main` to the checked
`staging` snapshot only when every date passes.

- **MAM 2025:** 92/92 PASS, every date `40/40 fields equal` and **no open-data gaps at all** (by March 2025 the open
  data has all 47 fields, `tcw` included). 2 dates needed round 2 (stalled reads). Published `R383ZGVATVYPSTKQYY8G`.
- **JF 2025:** 59/59 PASS, every date `40/40 fields equal`, no open-data gaps; **2025-02-12 passes too**, its 216 h
  step read through the AWS references. 1 date needed round 2. Published `XBFVF49HGZPTN4M6GVMG`.

## 7. Files

| what | where |
|---|---|
| launch output | `run/multiday_49r1-mam2025.out`, `run/multiday_49r1-jf2025.out` |
| run folders | MAM `run/multiday_20261109_1914/`; JF `run/multiday_20261110_1552/` (`run.log`, `run_resume.log`, `summary.json`, `tasks.jsonl` = the last pass, check logs, `publish.log`) |
| queue logs | `run/run_seasons_2025.out`, `run/run_seasons_2025_jf.out` |
| checks | `run/check_49r1-mam2025.out`, `run/check_49r1-jf2025.out` |
| reconnect logs | not kept for these two runs (`state/reconnect.log` is overwritten at every launch); `run_multiday.sh` now copies it into the run folder after each pass |
