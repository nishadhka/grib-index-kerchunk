# Runbook: the 32-month sample (2026-11-05), from scratch to verified store

One random 00z date per month, 2024-03 … 2026-10 (32 dates), IFS ENS 51 members, 47 channels, 0–240 h, realized
from the GRIB on Google Cloud (`gs://ecmwf-open-data`) into one global 0.25° Icechunk store on source.coop, on five
Colab high-mem runtimes. This file lists every command and script in the order they ran, then the run's measured
performance and what went wrong. Install details are in [`QUICK_START.md`](QUICK_START.md); this is the record of
one run.

| | |
|---|---|
| host | headless Ubuntu 22.04 server, x86-64, 8 cores, 31 GB; all times below are its clock (UTC) |
| dates | [`run/dates_32m_sample.txt`](run/dates_32m_sample.txt): 27 in era `49r1` (to 2026-05-06), 5 in `50r1` (2026-06-01 …) |
| virtual store | `s3://e4drr-project/forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_32m-sample` (457 MB of references) |
| realized store | `s3://e4drr-project/forecasts/ecmwf-ifs-0p25-earth-realized_32m-sample`, branch `staging` |
| result | all 1504 (date, channel)s committed; 40/40 sampled fields equal the source on every date; EWC 3/3 bit-for-bit |
| cost | 9.1 Colab compute units for the whole day (593.96 → 584.82), five launches including the failed ones |
| code | as run: commits `eeed9fa` (and fixes during the day); current: `28ac888` and later |

```
 this host                                   Colab (5 high-mem runtimes)                 source.coop (e4drr-project)
 ─────────                                   ───────────────────────────                 ───────────────────────────
 0. colab + source-coop logins
 1. index_to_icechunk.py  ── reads .index files of gs://ecmwf-open-data ─▶ local virtual store (refs only)
 2. mirror_local_to_source_coop.py ─────────────────────────────────────────────────────────▶ virtual store
 3. run_multiday.sh
     └ run_colab_day.sh: dask scheduler :18786 ◀── ssh -R tunnel ── 4 dask workers per runtime
         └ realize_global.py (client): schema, forks ─▶ tasks ─▶ workers read GRIB bytes from GCS,
                                                                  decode, write chunks ─────────▶ realized store
                                       merge forks + commit per (date, channel) ◀───────────────  (staging)
 4. check_global.py / compare_with_frisky.py (anonymous reads) ◀─────────────────────────────────
```

## 0. Logins (once per machine; then rarely)

| step | command | notes |
|---|---|---|
| Colab CLI | `uv tool install google-colab-cli==0.7.5` | `colab version` → 0.7.5 |
| Colab login | `colab --auth oauth2 usage` | prints a Google URL; open it anywhere, sign in with the dedicated account, paste the code shown. Token: `~/.config/colab-cli/token.json` (`chmod 600`); refreshes by itself |
| SSH key for runtimes | `ssh-keygen -t ed25519 -N "" -C colab-only -f ~/.ssh/colab_only` | the launcher installs the public half on each runtime it creates |
| source-coop CLI | 0.3.0 from the releases page | `source-coop --version` must say 0.3.0 |
| source.coop login | `source-coop login --duration 12h` | headless: tunnel the callback port (QUICK_START §5). Cached in `~/.cache/source-coop/credentials/` |
| check, no units | `source-coop creds --format env >/dev/null; echo $?` → 0; `colab --auth oauth2 usage` → `Active assignments: 0` | |
| Python env | `uv venv --python 3.13 ~/venvs/realvenv` + `uv pip install icechunk==2.1.1 zarr==3.2.1 xarray==2026.7.0 gribberish==1.6.0 dask==2026.8.0 distributed==2026.8.0 numpy pandas boto3 psutil urllib3` | the runtimes install the same four pins |

On the day, source.coop was already logged in; the Colab CLI, the key and the environment were set up first.

## 1. Pick the dates

```bash
~/venvs/realvenv/bin/python -c "
import random, calendar, sys; sys.path.insert(0, '..'); from grids import era_for
random.seed(20261105)
for y in (2024, 2025, 2026):
  for m in range(1, 13):
    if (y, m) < (2024, 3) or (y, m) > (2026, 10): continue
    d = random.randint(1, calendar.monthrange(y, m)[1]); s = f'{y}{m:02d}{d:02d}'; print(s, era_for(s, 0))"
```

Result: [`run/dates_32m_sample.txt`](run/dates_32m_sample.txt).

## 2. Build the virtual store (local, free) — 12:06 … 12:23

| script | role |
|---|---|
| [`ecmwf/gcs-source/index_to_icechunk.py`](../gcs-source/index_to_icechunk.py) | per date: reads the `.index` files of `gs://ecmwf-open-data/<date>/00z/ifs/0p25/enfo/`, writes byte-range references (no data) into the Icechunk group of that date's era, reads back `--verify` chunks and compares them with a direct decode |
| [`ecmwf/icechunk-par/build_ecmwf_icechunk.py`](../icechunk-par/build_ecmwf_icechunk.py) | the store layout it uses (time axis grows by one date per call) |
| [`ecmwf/grids.py`](../grids.py) | era table: which group (`49r1/00z`, `50r1/00z`) a date belongs to, and its grid |

```bash
for d in $(grep -v '^#' run/dates_32m_sample.txt | cut -c1-8); do
  ~/venvs/realvenv/bin/python ../gcs-source/index_to_icechunk.py --date $d --run 00 --soil-layers --verify 12 --store ~/stores/vd-32m
done
```

32/32 dates: `read-back: 8/8` (2024) or `16/16 chunks equal their direct decode`; ~30 s per date; 439 MB on disk.

**Coverage check** (which channels have data on which dates; one 24 h field of member 0 per channel and date):
gaps found in the open data itself — `tcw` absent before 2024-11; on 2024-03-05 also `cape`, `w` (4 levels), `d2m`,
`ttr`, `ssr`; the old `cape` variable has data until 2024-10 and `mucape` from 2024-11-14, so output `cape` reads
`cape` before 2024-11-13 and `mucape` after (`source_var` in `realize_global.py`).

## 3. Upload the virtual store — 12:30, 38 s

```bash
eval "$(source-coop creds --format env)"
AWS_ENDPOINT_URL=https://data.source.coop AWS_DEFAULT_REGION=us-east-1 ~/venvs/realvenv/bin/python \
  ../0p1/realize-0p1/mirror_local_to_source_coop.py --src ~/stores/vd-32m --dest forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_32m-sample
```

[`ecmwf/0p1/realize-0p1/mirror_local_to_source_coop.py`](../0p1/realize-0p1/mirror_local_to_source_coop.py): 1569 objects, 456.5 MB in 37.6 s;
skips objects already there with the same size, uploads the `repo` pointer last. `run_multiday.sh` repeats this at
every launch (then it only re-sends `repo`, ~1 s) and reads the store back anonymously before going on.

## 4. Realize on Colab

One command per launch; it calls everything else:

```bash
cd run
RESUME=1 \                                   # from the 2nd launch on: continue the existing store
KEY=~/.ssh/colab_only VENV=~/venvs/realvenv VD_LOCAL=~/stores/vd-32m \
VD=forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_32m-sample \
OUT=forecasts/ecmwf-ifs-0p25-earth-realized_32m-sample \
DATES=$(grep -v '^#' dates_32m_sample.txt | cut -c1-8 | sed -E 's/(....)(..)(..)/\1-\2-\3/' | paste -sd,) \
nohup ./run_multiday.sh > multiday.out 2>&1 &
```

| script | what it does in this run |
|---|---|
| [`run/run_multiday.sh`](run/run_multiday.sh) | loads the source.coop credentials into its own process (`source-coop creds --format env`) and checks they outlive the run; uploads + reads back the virtual store; runs `run_colab_day.sh run` with `--dates … --era-group auto`; one automatic `--resume` pass if the first ends early; unsets the credentials; runs the checks of step 5 |
| [`run/run_colab_day.sh`](run/run_colab_day.sh) | starts OUR Dask scheduler on 127.0.0.1:`SPORT` (18786; refuses busy ports); creates `cr1…cr5` with `colab new --high-mem`, `colab install` of the four pins, opens one ssh connection per runtime (`colab ssh --proxy-mode`, key `~/.ssh/colab_only`) with a reverse tunnel to the scheduler and forwards for the worker ports; starts 4 `dask worker` processes × 4 threads per runtime; runs the client; on exit stops every runtime (`colab stop`) |
| [`run/realize_global.py`](run/realize_global.py) | the client: preallocates the schema on `staging` (47 arrays, time axis = the 32 dates); a producer thread opens one session + fork per (date, channel) and submits its 33 step-block tasks; each worker task reads 51 members × 2 steps of one channel from the virtual store (GRIB bytes from GCS, gribberish decode) and writes chunks into its fork on source.coop; a committer thread merges each finished (date, channel)'s forks and commits it |
| [`run/check_global.py`](run/check_global.py), [`run/compare_with_frisky.py`](run/compare_with_frisky.py) | step 5 |

Settings (the measured best): 5 high-mem runtimes (8 vCPU, ~50 GB), 4 worker processes × 4 threads each = 20
processes, 80 threads; 10 GB memory limit per process; chunks `(1, 1, 51, 181, 360)`, `zstd1`; block of 2 steps.

**Credentials never leave this host's memory except inside the pickled forks**: not in a file, the workers'
environment, or `colab exec` code.

### The five launches of the day

| # | start | what happened | outcome |
|---|---|---|---|
| 1 | 12:43 | schema committed; one of 1504 `writable_session` calls got an unparseable 5xx from source.coop | aborted in 4 min, no work done |
| 2 | 12:49 | 50 min creating 1504 forks one at a time (2.3 s each, serialized); then only 13 of 20 workers: port 8786 belonged to a shared Dask cluster on this host, our scheduler had not started, and the run had joined that cluster | stopped by hand; 35 blocks done, nothing committed |
| 3 | 13:50 | own port 18786; forks opened while the workers ran; 20 workers; until ~16:36, when the credentials it had started with (minted 04:36) expired and every write failed | 628 date-channels committed; 21,572 tasks, 2.17 M messages |
| 4 | 16:48 | anonymous read-back of the virtual store hit a transient error | stopped before creating runtimes |
| 5 | 16:52 | `RESUME=1`, fresh 12 h credentials; the 876 remaining date-channels | **all committed, `incomplete: none`, exit 0 at 20:33** |

Fixes made during the day (all in the code now): retries on session open, fork and commit (8 attempts); the
producer thread (no idle start); the scheduler port check; the credential-lifetime check (later: rotation);
channels absent from the open data are left empty instead of stopping the run.

## 5. Verify — 20:33 … 00:24

`run_multiday.sh` runs, per date (anonymous reads, no credentials, no units):

```bash
check_global.py --sink sc:$OUT --source sc:$VD --date $d --era-group auto --samples 40
compare_with_frisky.py --date $d --ours sc:$OUT --branch staging \
    --frisky forecasts/ecmwf-ifs-ea-swio-realized-v3/49r1-jja2025 --steps-per-channel 3      # JJA 2025 dates only
```

| check | what | result |
|---|---|---|
| `check_global.py` | coverage of every channel; 40 random 120×120 windows (random channel, step, member) compared bit for bit with a direct read of the virtual store; value ranges | **40/40 equal on all 32 dates**; 24 PASS outright; 8 dates of 2024 flagged only the open-data gaps (`tcw` on 7; 9 channels on 2024-03-05). With the gap-aware check of commit `28ac888`, 2024-03-05 reads `PASS (open-data gaps, empty in the source too: cape, d2m, ssr, tcw, ttr, w500, w700, w850, w925)` |
| `compare_with_frisky.py` | our global store cut to the East Africa/SWIO box vs the independently built EWC store (frisky), 3 steps per channel, all 51 members | 2025-06-06, 2025-07-31, 2025-08-22: **114/114 (channel, step) pairs bit-for-bit, 38/38 channels** |

Checks ran one date at a time, ~7.3 min each (3 h 50 min in all); `CHECK_PAR=4` now runs four at once.

### Publish (not done yet)

```bash
eval "$(source-coop creds --format env)"
~/venvs/realvenv/bin/python run/check_global.py --sink sc:$OUT --source sc:$VD --date <a date> --era-group auto --samples 40 --publish
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
```

`--publish` moves `main` to the checked `staging` snapshot (the whole store).

## 6. Performance

| measure | launch 3 (628 date-channels) | launch 5 (876 date-channels) |
|---|---|---|
| workers | 20 processes, 80 threads | 20 processes, 80 threads |
| tasks / messages | 21,572 ok (375 failed after the credentials expired) / 2.17 M | 28,908 ok (3 failed, repaired in round 1) / 2.90 M |
| throughput | 205–236 messages/s | **221 messages/s** over 219 min (232–237 at its best) |
| per task (102 messages) | read median 9.9 s (p90 17.2), write 15.1 s (p90 42.0) | read 7.3 s (p90 13.1), write 13.9 s (p90 43.2) |
| time per date | ~12–13 min on average (dates overlap in the pipeline) | same |
| commits | 1 per (date, channel), or up to 13 batched when they share a base snapshot; 6–85 s each | 328 commits for 876 date-channels |

- One date is 47 channels × 65 steps × 51 members = 155,805 GRIB messages; the 32 dates are 4.99 M messages.
- Store size, measured (anonymous listing, 2026-11-06): **8.84 TB in 1,786,965 objects**. About 2% of it is chunks
  written by the stopped launches and never committed (launch 3 wrote ~0.09 M messages beyond what it committed);
  the rest is 4.99 M messages × 4.15 MB raw × **~0.42**, i.e. the real data compresses less than the 0.27 that
  `zstd1` reached on the single-field sample of `09_EXPERIMENT_RESULTS.md`. (An estimate from that 0.27 had said
  5.6 TB.) Empty chunks (the open-data gaps) are not written at all. The virtual store is 0.5 GB (1569 objects).
- The pace is set by source.coop writes (p90 30–70 s per task), not by Colab CPU or GCS reads.
- Runtime set-up: ~1–6 min per launch (create, install, tunnels); `install failed (attempt 1): Connection was lost`
  is a Colab blip, retried automatically.

## 7. Files from the run (git-ignored, on this host)

| what | where |
|---|---|
| launcher output | `run/multiday_32m*.out` (`_e` is launch 5 + the checks) |
| per launch | `run/multiday_20261105_HHMM/`: `run.log` (client), `tasks.jsonl` (one line per task: read_s, write_s, host), `summary.json`, `check_vs_virtual_<date>.log`, `compare_vs_ewc_<date>.log` |
| local virtual store | `~/stores/vd-32m` |
| runtime state | `run/state/` (ssh configs, scheduler log; removed with each launch) |
