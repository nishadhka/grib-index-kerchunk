# Runbook: SOND 2024 (`49r1-sond2024`), 2026-11-08 … 11-09

The fourth season store in the single folder `forecasts/ecmwf-ifs-0p25-earth-realized/`: every 00z date
2024-09-01 … 12-31 (122 dates), IFS ENS 51 members, 47 channels, 0–240 h, global 0.25°, realized on five Colab
high-mem runtimes in one 24 h pass, then checked and published. It ran straight after JJA 2024 through a chained
launcher. This file lists every script and command in order, the run's performance, and the two things that went
wrong (slow checks, and what the reconnect watcher did when Colab ended the runtimes at 24 h). Install details are in
[`QUICK_START.md`](QUICK_START.md); the earlier sample run is in [`RUNBOOK_32M_SAMPLE.md`](RUNBOOK_32M_SAMPLE.md).

| | |
|---|---|
| host | headless Ubuntu 22.04 server (UTC); a shared Dask cluster also lives on its port 8786, so ours uses 18786 |
| dates | [`run/dates_49r1-sond2024.txt`](run/dates_49r1-sond2024.txt), all era `49r1` |
| virtual store | `s3://e4drr-project/forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_49r1-sond2024` (1.3 GB of references to `gs://ecmwf-open-data`) |
| realized store | `s3://e4drr-project/forecasts/ecmwf-ifs-0p25-earth-realized/49r1-sond2024` |
| result | 5734/5734 (date, channel)s committed, `incomplete: none`, 0 task errors; 122/122 dates PASS; **published**, `main` = `M2TENGPJ01WM1PEJW1C0` |
| cost | ≈ 31 Colab compute units (5 high-mem runtimes × ~24.2 h × 1.30 units/h for the five) |
| code | this folder; the commits cited are those of the private working repository where the runs were made (`03d8934` = this code) |

```
 this host                                   Colab (5 high-mem runtimes)                 source.coop (e4drr-project)
 1. index_to_icechunk.py ── .index files of gs://ecmwf-open-data ──▶ local virtual store (references only)
 2. chain_sond.sh waits for JJA ──▶ run_multiday.sh
      ├ mirror_local_to_source_coop.py ──────────────────────────────────────────────▶ virtual store
      └ run_colab_day.sh: scheduler :18786 ◀── ssh -R ── 4 dask workers × 5 runtimes
          ├ reconnect_workers.sh (re-opens dropped tunnels)
          └ realize_global.py: producer opens a fork per (date, channel) ─▶ tasks ─▶ workers read GRIB from GCS,
              decode, write chunks ─────────────────────────────────────────────────▶ realized store (staging)
            committer merges + commits; credential thread renews S3 credentials on expiry
 3. check_dates.sh (anonymous reads, retries) ── all 122 PASS ──▶ check_global.py --publish (main = staging)
```

## 1. Dates and virtual store (local, free) — 2026-11-08 05:20 … 06:30

```bash
cd run
python -c "…"                                    # every date 2024-09-01..12-31 -> dates_49r1-sond2024.txt (122)
for d in $(grep -v '^#' dates_49r1-sond2024.txt | tr -d '-'); do
  ~/venvs/realvenv/bin/python ../../gcs-source/index_to_icechunk.py --date $d --run 00 --soil-layers --verify 12 \
      --store ~/stores/vd-49r1-sond2024
done
```

| script | role |
|---|---|
| [`ecmwf/gcs-source/index_to_icechunk.py`](../gcs-source/index_to_icechunk.py) | per date: reads the `.index` files, writes byte-range references into group `49r1/00z`, reads back 12 chunks and compares them with a direct GRIB decode |
| [`ecmwf/icechunk-par/build_ecmwf_icechunk.py`](../icechunk-par/build_ecmwf_icechunk.py), [`ecmwf/grids.py`](../grids.py) | store layout; era table (`49r1` until 2026-05-12 00z) |

122/122 dates `read-back: 16/16 chunks equal their direct decode`, ~35 s per date, 1.3 GB on disk.

Inside this season: output `cape` reads `cape` before 2024-11-13 and `mucape` from then (`source_var` in
`realize_global.py`); `tcw` is in the open data only from November 2024, so September–October dates leave it empty
(the checks report it as an open-data gap).

## 2. Chained start after JJA 2024 — 12:30:49

JJA 2024 used all five runtimes until 12:24. [`chain_sond.sh`](#9-files) (a session script, not in the repo) started
SOND only when: the virtual store had 122/122 dates; JJA's checks had begun (so its realization and any resume pass
were over); JJA's own run log said `incomplete: none`; `colab usage` showed `Active assignments: 0`; port 18786 was
free. Its launch command, the one to use by hand:

```bash
cd run
ROTATE=1 RUN_TIMEOUT=100000 CHECK_PAR=4 KEY=~/.ssh/colab_only VENV=~/venvs/realvenv \
VD_LOCAL=~/stores/vd-49r1-sond2024 VD=forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_49r1-sond2024 \
OUT=forecasts/ecmwf-ifs-0p25-earth-realized/49r1-sond2024 \
DATES="$(grep -v '^#' dates_49r1-sond2024.txt | paste -sd,)" nohup ./run_multiday.sh > multiday_sond2024.out 2>&1 &
```

Today the season queue does all of this: `./run_seasons.sh 49r1-jf2025 49r1-mam2025 …` (§8).

## 3. The launch

| script | what it did in this run |
|---|---|
| [`run/run_multiday.sh`](run/run_multiday.sh) | loaded the S3 credentials (`source-coop creds`; 1 h 21 min left, fine with `ROTATE=1`); uploaded the virtual store (5351 objects, 1313.6 MB in 101 s; two transient `520` errors retried) and read it back anonymously; ran `run_colab_day.sh run` with `--dates … --era-group auto`; would have run one `--resume` pass if needed (it was not); then its checks (§5) |
| [`run/run_colab_day.sh`](run/run_colab_day.sh) | our scheduler on 127.0.0.1:18786 (refuses busy ports); `colab new --high-mem` for `cr1…cr5` (created 12:32:52–54), `colab install` of icechunk 2.1.1, zarr 3.2.1, xarray 2026.7.0, gribberish 1.6.0; ssh master per runtime with reverse tunnel; 4 `dask worker` × 4 threads each = 20 processes / 80 threads (12:40); started the reconnect watcher; on exit stopped every runtime |
| [`run/reconnect_workers.sh`](run/reconnect_workers.sh) | every 2 min: re-opened a dropped tunnel and restarted that runtime's 4 workers. 11 restarts in this run (§6) |
| [`run/realize_global.py`](run/realize_global.py) | schema on `staging` (47 arrays, time axis = the 122 dates); a producer thread opened one session + fork per (date, channel) and submitted its 33 step-block tasks while the workers ran; each task read 51 members × 2 steps of one channel (GRIB bytes from GCS), decoded and wrote its chunks to source.coop; a committer merged and committed per (date, channel); a credential thread renewed the S3 credentials as they expired and published them to the scheduler, from where the workers' forks fetch them; a watchdog would have stopped cleanly after 10 min without workers |

Credentials never left memory: renewed at **13:52** (valid to 01:51) and **01:50** (valid to 13:50) with no task error.

## 4. Performance

| measure | value |
|---|---|
| tasks | 189,222 (122 dates × 47 channels × 33 blocks), **0 failed**, no repair round |
| messages | 19,008,210 GRIB fields (each 51 members × 721 × 1440 float32 → one chunked step) |
| work / total | 1381.3 min (23.0 h) of task work; 1442.7 min (24.0 h) including the final commits |
| throughput | **~230 messages/s** (220 over the whole wall time) |
| per task (102 messages) | read median 11.9 s (p90 20.6), write median 18.1 s (p90 38.4, max 776 s) |
| commits | 986 (channels of a date batched when they share a base snapshot) |
| first / last date written | 2024-09-01 at 11.8 min; 2024-12-31 at 1381.3 min (~11.3 min per date) |
| exit | `run exit 0` at 12:42:50 on 2026-11-09; all runtimes stopped by the launcher |

The pace is set by source.coop writes, not by Colab CPU or GCS reads.

## 5. Checks and publishing — what went wrong and the fix

**Plan:** `run_multiday.sh` checks every date (anonymous `check_global.py`, 40 random 120×120 windows compared bit
for bit with a direct read of the virtual store, plus coverage and value ranges), 4 at a time; a waiting job publishes
(`check_global.py --publish`: `main` → checked `staging` snapshot) only if **all 122 dates PASS**.

**What happened (12:43 … 16:35):** source.coop reads had slowed (~6 s per field) and some stalled outright:
`minimum throughput was specified at 1 B/s, but throughput of 0 B/s was observed`, or the 30 min `timeout` ended the
check with no output. `run_multiday.sh`'s checks have no retry, so after ~4 h only 36 dates were done and **19 of
them had no result**. The 17 that finished all passed (40/40, gap `tcw` only). The all-must-pass publish would have
refused. The data was not at fault: the same reads succeeded when tried again by hand (6 s from source.coop, 0.9 s
from GCS).

**Fix:** stop those checks and the waiting publish job; run [`run/check_dates.sh`](run/check_dates.sh) instead:

```bash
cd run
SINK=forecasts/ecmwf-ifs-0p25-earth-realized/49r1-sond2024 VD=forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_49r1-sond2024 \
DATES_FILE=dates_49r1-sond2024.txt LOG=multiday_20261108_1230 PAR=3 TRIES=3 PUBLISH=1 \
nohup ./check_dates.sh > check_sond2024.out 2>&1 &
```

It skips dates that already PASS, checks the rest 3 at a time (less load), retries a check that ended with **no
result** up to 3 times (a `PROBLEM` result is a real finding and is not retried), prints a summary, and with
`PUBLISH=1` moves `main` **only when every date passes**. Seasons now run with `CHECKS=0` in `run_multiday.sh` and
this script afterwards (§8).

Side note from that afternoon: editing `check_dates.sh` while a copy of it was running is unsafe (bash reads a script
as it goes); the runner was restarted on the new file, losing only the checks in flight.

**Outcome:** round 1 (16:37–22:21 UTC, restarted once at 17:07) left 16 dates without a result; round 2 checked
them all. **122/122 dates PASS, 40/40 fields equal**: 68 outright, 54 with the open-data gap `tcw` only (September to
mid-November 2024). **Published 2026-11-09 23:04 UTC: `main` = `staging` = `M2TENGPJ01WM1PEJW1C0`.** About 6.5 h
of checking for 122 dates against ~3 h for JJA 2024 the day before: the slowness was source.coop's, not the data's.

## 6. Colab ends high-mem runtimes at 24 h, and what the watcher did

Reconnects in this run (time, runtime): 13:15 cr3, 13:15 cr4, 16:13 cr3, 16:13 cr5, 18:17 cr3, 20:21 cr3 — ordinary
tunnel drops, each back in 2–10 s. Then:

| time (11-09) | event |
|---|---|
| 11:34 | last task done (23.0 h after the runtimes were created); the client is only committing now |
| **12:34:00–06** | **all five tunnels gone at once, 24 h 1 min after creation**; the first reconnects fail ("runtime gone?") — Colab ended the runtimes |
| 12:36:06–41 | the watcher "reconnects" all five — because `colab ssh --proxy-mode -s crN` **creates a new runtime** when the named one is gone; it attached workers to five fresh, unprepared standard runtimes |
| 12:42:50 | run done; cleanup `colab stop`s cr1…cr5 (those new ones); `Active assignments: 0` |

No harm here (work was done; ~6 min of standard runtimes), but in a run still working at 24 h the new workers would
fail tasks and the watchdog would never fire. **Fixed in `03d8934`:** the watcher records each runtime's id when it
starts and reconnects only while `colab sessions` shows the same runtime under that name (asked 3 times before
deciding); an ended runtime is left to the watchdog (10 min) and `run_multiday.sh`'s `--resume` pass, which starts
new, prepared runtimes.

So: **plan a launch for ≤ ~23 h of work**; beyond that, expect the 24 h end and an automatic resume.

## 7. Monitoring used during the run

- A background wait on the run log, the reconnect log and the check output that ends on: credential renewal,
  `!!` lines, repair rounds, `committed this run`, cleanup, `run exit`, `[check]`/`[seasons]` lines, and a runtime
  failing 3 reconnects in a row. Routine reconnects and per-date check lines are not reported.
- Lesson: choose the run folder by name (newest launch), not by modification time — a previous run's folder keeps
  changing while its checks write.

## 8. Next: the 2025 seasons

```bash
cd run
nohup ./run_seasons.sh 49r1-jf2025 49r1-mam2025 49r1-jja2025 49r1-sond2025 > run_seasons_2025.out 2>&1 &
```

[`run/run_seasons.sh`](run/run_seasons.sh) waits for each local virtual store (`~/stores/vd-<season>`, built
beforehand) to hold every date and for Colab and :18786 to be free; runs `run_multiday.sh` with `ROTATE=1 CHECKS=0`;
stops the queue unless the season ends `incomplete: none`; then runs `check_dates.sh` (retries; `EWC=1` for JJA 2025,
comparing with the independent EWC store) and publishes only if every date passes, while the next season realizes.

## 9. Files

| what | where |
|---|---|
| launch output | `run/multiday_sond2024.out` |
| run folder | `run/multiday_20261108_1230/`: `run.log`, `tasks.jsonl` (per task: read_s, write_s, host), `summary.json`, `reconnect.log`, `check_vs_virtual_<date>.log`, `publish.log` |
| checks | `run/check_sond2024.out` |
| local virtual store | `~/stores/vd-49r1-sond2024` |
| session-only helpers | `chain_sond.sh` (chained start), the event-wait script — in the session's scratch directory, not in the repo; `run_seasons.sh` now covers the chained start |
