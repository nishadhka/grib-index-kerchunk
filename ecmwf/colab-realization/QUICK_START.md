# Quick start: from a new (or crashed) machine to a daily Colab realization

Everything needed to go from an empty machine (a laptop, or a headless server that never sleeps) to realizing IFS ENS
00z dates on Colab and writing them to source.coop. Written 2026-11-05 from what ran on the laptop
(Debian 12, x86-64), then checked the same day on a headless Ubuntu 22.04 server (x86-64, 8 cores, 31 GB): Colab login,
a 32-date virtual store and a 32-date realization. Steps marked **[untested]** have still not been run there.

```
this machine (client + Dask scheduler, ~1 GB RAM)          5 Colab high-mem runtimes (workers)             source.coop
  colab CLI ── creates runtimes, ssh tunnels ───────────▶   read GRIB from gs://ecmwf-open-data (GCS)
  source-coop CLI ── 12 h S3 credentials ─▶ client ──────▶  write chunks straight to source.coop ────────▶  e4drr-project/forecasts/...
  realize_global.py ── merges + commits per (date, channel) ─────────────────────────────────────────────▶  (staging branch)
```

## 0. What you need before starting

| item | why |
|---|---|
| a **dedicated Google account** with Colab compute units (Pay As You Go or Pro) | runtimes are billed in units: 5 high-mem ≈ **1.30 units/h**, ~0.3–0.4 units per realized day. Keep it separate from personal accounts: the CLI's token can create runtimes and run code |
| a **source.coop account** with write access to `e4drr-project/forecasts/` | the realized stores and the virtual stores live there |
| a host that **does not sleep** for the length of a run | a suspend drops every ssh tunnel and all workers (it happened on 2026-11-04); a laptop works if kept awake |
| x86-64 Linux, Python ≥ 3.11, outbound HTTPS and SSH | |

## 1. System packages and uv

```bash
sudo apt-get update && sudo apt-get install -y git curl xz-utils openssh-client ca-certificates python3
curl -LsSf https://astral.sh/uv/install.sh | sh          # installs uv into ~/.local/bin
exec $SHELL -l                                             # pick up ~/.local/bin on PATH
```

## 2. The code

```bash
cd ~                                                             # or any parent directory
git clone https://github.com/nishadhka/grib-index-kerchunk.git && cd grib-index-kerchunk
export GCR=$PWD/ecmwf/colab-realization                          # used below
```

Everything else this folder uses is in the same repository: the virtual-store builder
[`../gcs-source/index_to_icechunk.py`](../gcs-source/index_to_icechunk.py) (with
[`../icechunk-par/build_ecmwf_icechunk.py`](../icechunk-par/build_ecmwf_icechunk.py) and [`../grids.py`](../grids.py))
and the upload script [`../0p1/realize-0p1/mirror_local_to_source_coop.py`](../0p1/realize-0p1/mirror_local_to_source_coop.py).

## 3. Python environments

Two environments on this machine. The Colab runtimes get their own packages from the launch scripts.

```bash
mkdir -p ~/venvs
# client + Dask scheduler + verification + virtual-store builder + upload
uv venv --python 3.13 ~/venvs/realvenv
uv pip install --python ~/venvs/realvenv/bin/python \
    icechunk==2.1.1 zarr==3.2.1 xarray==2026.7.0 gribberish==1.6.0 \
    dask==2026.8.0 distributed==2026.8.0 numpy pandas boto3 psutil urllib3
# only for the frisky variant (run_colab_frisky.sh)
uv venv --python 3.13 ~/venvs/frvenv
uv pip install --python ~/venvs/frvenv/bin/python \
    frisky==0.7.2 icechunk==2.1.1 zarr==3.2.1 xarray==2026.7.0 gribberish==1.6.0 dask==2026.8.0 numpy pandas
```

These are the versions every measured run used. Keep `icechunk`, `zarr`, `xarray` and `gribberish` identical to the
`PKGS=` line in `run/run_colab_day.sh` (what the runtimes install). The runtimes use Colab's preinstalled `distributed`;
if the client warns about a version mismatch, pin the client to the runtime's version.

## 4. Colab CLI

```bash
uv tool install google-colab-cli==0.7.5        # puts `colab` in ~/.local/bin (uv fetches its own Python 3.12)
colab version                                  # "Version: 0.7.5" (there is no --version flag)
```

**Log in (desktop or headless, the same flow).** 0.7.5 does not open a browser and does not use a localhost redirect
or a keyring (read from `colab_cli/auth.py`). It prints a Google sign-in URL, you open it in **any** browser and sign in
with the dedicated account, Google shows an authorization code, and you paste it back at the prompt:

```bash
colab --auth oauth2 usage          # prints the URL, then waits at "Enter the authorization code:"
chmod 600 ~/.config/colab-cli/token.json
```

The token (with a refresh token) is saved to **`~/.config/colab-cli/token.json`** with your default umask, hence the
`chmod`. Later commands refresh it silently, so a daily job needs no browser. That file is the reason for using a
dedicated account. The prompt needs a terminal: run the login by hand, not inside a script or `nohup`.

**SSH key for the runtimes** (ed25519 or ecdsa only; RSA is refused):

```bash
ssh-keygen -t ed25519 -N "" -C colab-only -f ~/.ssh/colab_only
export KEY=~/.ssh/colab_only
```

Use this key for nothing else. The launch scripts install its public half on each runtime they create.

## 5. source-coop CLI 0.3.0, and the 127.0.0.1 login

Install the official release (a cargo-dist installer; it puts the binary in `~/.cargo/bin`):

```bash
curl --proto '=https' --tlsv1.2 -LsSf \
  https://github.com/source-cooperative/source-coop-cli/releases/latest/download/source-coop-cli-installer.sh | sh
```

If that URL ever changes, take the installer or the `x86_64-unknown-linux-gnu` archive from the
[releases page](https://github.com/source-cooperative/source-coop-cli/releases).

**Check that the right CLI runs.** An older 0.2.0 may sit in `~/.local/bin`, which usually comes first on `PATH`.
On the laptop on 2026-11-05, `source-coop` still ran 0.2.0 while 0.3.0 was in `~/.cargo/bin`. (On the headless server,
0.3.0 itself is in `~/.local/bin`; what matters is the version.)

```bash
type -a source-coop; source-coop --version            # must say 0.3.0
# if not: remove the old one (rm ~/.local/bin/source-coop) or put ~/.cargo/bin first on PATH
```

**What 0.3.0 changes.** `login` now requests the `offline_access` scope by default, and `creds` **refreshes expired
credentials without another browser login**. The S3 credentials themselves still last up to ~12 h each (STS caps them).
The refresh token is what lasts much longer: up to 30 days, according to the 0.3.0 release (not measured here). So you
log in in a browser about once a month.

**But `creds` refreshes only credentials that have EXPIRED.** Until then it hands out the cached ones, however little
time they have left. On 2026-11-05 a launch got credentials minted 9 h earlier; they expired 3 h into the run and every
write failed from then on (341 task errors, 3 failed commits). `run_multiday.sh` therefore checks the remaining
lifetime and refuses to start unless it covers the run (~15 min per date + 1 h; override with `NEED_H`). There is no
force-refresh flag: if the check refuses, wait until they expire (the next `creds` mints a fresh 12 h set) or log in
again. To see the expiry: `source-coop creds | python3 -c "import json,sys; print(json.load(sys.stdin)['Expiration'])"`.

**Or turn on rotation: `ROTATE=1` (use it for anything longer than a few hours).** The client renews the credentials as
they expire (`source-coop creds` every 30 s) and publishes them to OUR scheduler; on the workers icechunk asks for them
again through a callable inside each fork. Memory only: nothing in files, the workers' environment or `colab exec`
code. The lifetime check is then skipped. Proven on 2026-11-06: renewed at 16:40 UTC, 11.6 h into an 89-date run on
Colab, with no task error and writes stalling at most ~2 min around the handover.

**Log in (desktop):**

```bash
source-coop login --duration 12h
```

The CLI hands the sign-in URL to `xdg-open`, the browser opens, and after sign-in the browser is redirected to
`http://127.0.0.1:<port>/callback?code=…&state=…`. The CLI is listening on that port, receives the code, and caches the
tokens. Nothing to paste.

**Log in (headless server) [untested]: fix the port and tunnel it.** With no browser to open, 0.3.0 prints
`Could not open browser automatically. Please open this URL:` and the URL, like the Colab CLI. Unlike Colab, the
sign-in still ends in a redirect to `127.0.0.1:<port>` on the machine running the CLI, so fix the port and tunnel it:

```bash
# on your desktop: forward the callback port to the server
ssh -L 53682:127.0.0.1:53682 you@server
# on the server, in that ssh session
source-coop login --duration 12h --port 53682    # open the printed URL in the DESKTOP browser and sign in
```

The redirect to `127.0.0.1:53682` on the desktop goes through the tunnel to the waiting CLI on the server. If you cannot
tunnel, copy the full `http://127.0.0.1:53682/callback?code=…&state=…` address from the desktop browser's address bar and,
within a minute or two, run `curl "<that address>"` on the server. The code is single-use, and the listener closes after
a few minutes.

**Where the tokens live.** Never in this repository. On the headless Ubuntu 22.04 server (no D-Bus Secret Service),
0.3.0 caches them in files under **`~/.cache/source-coop/credentials/`** (mode 600), and `creds` works from there with no
keyring set-up (checked 2026-11-05). On a desktop with a Secret Service they may go to the OS keyring instead. If caching
fails, `source-coop creds` exits non-zero and the launch scripts refuse to start.

**Check without printing anything:**

```bash
source-coop creds --format env >/dev/null; echo $?      # 0 = valid (or refreshed) credentials
```

**Rules** (see [`05_SOURCE_COOP_CLI.md`](05_SOURCE_COOP_CLI.md)):
- Never print, paste, log or commit the key, secret, token or a callback code.
- Load credentials only into the shell that starts a run: `eval "$(source-coop creds --format env)"`. The client passes
  them to the workers inside the pickled icechunk fork (in memory). They never go into a file, the workers'
  environment, or `colab exec` code (the Colab CLI records exec code in `~/.config/colab-cli/history/`).
- Unset them after the run (`unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN`). Verification reads are
  anonymous.

## 6. First checks (no units spent, nothing written)

```bash
colab --auth oauth2 usage                      # balance, and "Active assignments: 0"
colab --auth oauth2 sessions                   # runtimes alive now (should be none)
cd $GCR/run && RG_ASYNC_CONC=8 ~/venvs/realvenv/bin/python -c "
import realize_global as RG; ds = RG.open_source('sc:forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_3day_test', '49r1/00z')
print('virtual store readable; dates', [str(t)[:10] for t in ds.time.values])"
```

Then a smoke test on real runtimes (read-only, no credentials, ~0.1 units):

```bash
KEY=$KEY VENV=~/venvs/realvenv NEWFLAGS=--high-mem NVM=5 NPROC=4 NTHREADS=4 MEMLIM=10GB \
  SOURCE=sc:forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_3day_test DATE=2025-06-04 ./run_colab_day.sh smoke
```

## 7. Organizing the Colab workers

`run/run_colab_day.sh` (Dask) and `run/run_colab_frisky.sh` (frisky) create the runtimes, install packages, upload the
task modules, open the ssh tunnels, start the workers, run the job, and **stop every runtime on exit**.

| setting | measured best | meaning |
|---|---|---|
| `NEWFLAGS=--high-mem` | yes | 8 vCPU (4 real cores), ~50 GB. A standard runtime is ONE hyperthreaded core and caps at ~28 messages/s |
| `NVM=5` | 5 | runtimes in parallel; 5 is Colab's concurrent limit (5 high-mem at once works) |
| `NPROC=4` | 4 | worker **processes** per runtime. One process tops out at ~26–30 messages/s whatever its threads; processes are the lever |
| `NTHREADS=4` | 4 | threads per Dask worker; each task reads 51 members at once already |
| `MEMLIM=10GB` | 10GB | per process; tasks peak well under 1 GB |
| `RG_CODEC=zstd1` | zstd1 | chunk compression: `zstd3` (smaller, 2.7× the CPU), `zstd1`, `lz4` (fastest, ~22% more bytes) |
| `SPORT=18786` | 18786 | port of OUR Dask scheduler (dashboard on `SPORT+1`). Not Dask's default 8786: see below |
| `ROTATE=1` | on for long runs | credential rotation (§5); without it a launch is capped by its starting credentials |
| `RECONNECT=1` | 1 (default) | `reconnect_workers.sh` runs beside the job: every 2 min it re-opens a dropped runtime tunnel and restarts that runtime's workers. Tunnels dropped 6 times in the 18.6 h run (cr5, cr4, cr2, cr5, cr1, cr3); the last 4 were back in 2–10 s each, the first 2 (before the watcher) after up to 1.5 h by hand |
| `RUN_TIMEOUT` | 39600 | seconds per pass (`run_multiday.sh`) |
| `CHECK_PAR=4` | 4 | dates checked at once after the run (~8 min each) |
| `CHECKS=0` | with `check_dates.sh` | skip `run_multiday.sh`'s checks (no retries) and run [`run/check_dates.sh`](run/check_dates.sh): skips dates already PASS, retries a check that ended with no result, `PUBLISH=1` publishes only if every date passes. [`run/run_seasons.sh`](run/run_seasons.sh) runs season stores back to back this way |

**Never share a scheduler port with another Dask cluster.** The headless server runs a shared Dask cluster on
`0.0.0.0:8786` (LAN workers `dask-worker-01…06`). When the launcher used 8786, its own scheduler failed to bind, the
script went on, and the client and Colab workers joined THAT cluster: our tasks went to someone else's workers
(2026-11-05). `run_colab_day.sh` now refuses to start if `SPORT`, `SPORT+1` or any tunnel port (`9011…9054`) is in use,
and stops if its scheduler is not running. Check a host first with `ss -ltn | grep -E ':(8786|18786)\b'`.

Result with these settings: **~12.4–13.4 min per date** of work, ~6 min of set-up per launch
([`09_EXPERIMENT_RESULTS.md`](09_EXPERIMENT_RESULTS.md)). The frisky variant is half as fast on Colab; why is in
[`10_DASK_VS_FRISKY.md`](10_DASK_VS_FRISKY.md). Use Dask.

Runtime names are `cr1..cr5` (Dask) and `cf1..cf5` (frisky). **Do not start a second launch while one is running**, and
do not reuse a name while a runtime of that name may be alive: that orphans the old runtime, which keeps billing. Check
with `colab --auth oauth2 sessions` and `usage` after every launch (`Active assignments: 0`).

## 8. A realization run

### 8a. Build and upload the virtual store for the dates

```bash
VD_LOCAL=~/stores/vd-2025-06-04_3d
for d in 20250604 20250605 20250606; do      # one call per date; the same --store grows its time axis
  ~/venvs/realvenv/bin/python $GCR/../gcs-source/index_to_icechunk.py --date $d --run 00 --soil-layers --verify 12 --store $VD_LOCAL
done                                          # each date ~2.5 min; "read-back: 16/16 chunks equal" is the check
```

### 8b. Realize and verify

One command uploads the virtual store, realizes the dates on 5 high-mem runtimes, runs one automatic `--resume` pass
if anything is left, and verifies every date:

```bash
cd $GCR/run
KEY=$KEY VENV=~/venvs/realvenv VD_LOCAL=$VD_LOCAL \
  VD=forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_2025-06-04_3d \
  OUT=forecasts/ecmwf-ifs-0p25-earth-realized_2025-06 \
  DATE=2025-06-04 DAYS=3 nohup ./run_multiday.sh > multiday.out 2>&1 &
tail -f multiday.out
```

`run_multiday.sh` loads the credentials itself (it runs `source-coop creds`, which 0.3.0 refreshes), so no `eval` is
needed in your shell. Logs go to `run/multiday_<timestamp>/` (git-ignored). To run a single date without the upload or
verification steps: `eval "$(source-coop creds --format env)"; KEY=… VENV=… NEWFLAGS=--high-mem NVM=5 NPROC=4
NTHREADS=4 MEMLIM=10GB RG_CODEC=zstd1 DATE=… SOURCE=sc:… SINK=sc:… EXTRA="--days 1" ./run_colab_day.sh run`.

**Each store covers one fixed date range.** The schema reserves the `time` axis for exactly `DATE .. DATE+DAYS-1` when
the store is created, like the EWC season stores. An existing schema is never overwritten: a second launch on the same
store must pass `EXTRA="--days N --resume"` (it skips (date, channel)s already committed), or `--recreate` to wipe it
deliberately. For a long campaign use **one store per month** (`--date 2024-03-01 --days 31`, …).

**Launch length.** Without rotation the S3 credentials a launch starts with cap it (≤ 12 h; `run_multiday.sh`
checks). With `ROTATE=1` they do not. Colab itself did NOT end the five high-mem runtimes at 12 h: on 2026-11-06 they
ran **18.6 h** (05:06 → 23:43 UTC) for 89 dates in one pass, and were stopped by the launcher, not by Colab. **Colab
ends them at 24 h:** in the SOND 2024 launch all five went at 24 h 1 min (2026-11-09 12:34 UTC), after the work had
finished ([`RUNBOOK_49R1_SOND2024.md`](RUNBOOK_49R1_SOND2024.md) §6). So plan **≤ ~23 h of work per launch** (~120
dates at ~11.5 min per date). Set `RUN_TIMEOUT` (default 39600 s = 11 h per pass) above the expected length: when Colab
ends the runtimes, `realize_global.py`'s watchdog stops cleanly after 10 min without workers (commits what is done,
exits 2) and the `--resume` pass starts new runtimes. The reconnect watcher must not reconnect an ended runtime
(`colab ssh --proxy-mode -s <name>` would CREATE a new, unprepared one); since `03d8934` it checks the runtime id first.

### 8b′. A sample of dates with gaps, across eras (the 32-month sample of 2026-11-05)

The full record of that run (every command and script in order, the five launches, checks and performance) is
[`RUNBOOK_32M_SAMPLE.md`](RUNBOOK_32M_SAMPLE.md).

One random 00z date per month, 2024-03 … 2026-10, seed 20261105: [`run/dates_32m_sample.txt`](run/dates_32m_sample.txt), with each date's era. The builder takes the
dates in any order and spacing; dates from 2026-05-12 06z on go to the `50r1/00z` group, earlier ones to `49r1/00z`
(`ecmwf/grids.py`). One local store holds both groups (~30 s per date to build, 457 MB for 32 dates).

```bash
for d in $(grep -v "^#" $GCR/run/dates_32m_sample.txt | cut -c1-8); do
  ~/venvs/realvenv/bin/python $GCR/../gcs-source/index_to_icechunk.py --date $d --run 00 --soil-layers --verify 12 --store ~/stores/vd-32m
done
cd $GCR/run
KEY=$KEY VENV=~/venvs/realvenv VD_LOCAL=~/stores/vd-32m \
  VD=forecasts/ecmwf_ifs_ens_gcs_icechunk_vd_32m-sample OUT=forecasts/ecmwf-ifs-0p25-earth-realized_32m-sample \
  DATES=$(grep -v "^#" dates_32m_sample.txt | cut -c1-8 | sed -E "s/(....)(..)(..)/\1-\2-\3/" | paste -sd,) nohup ./run_multiday.sh > multiday.out 2>&1 &
```

- `DATES=` (comma list) replaces `DATE`/`DAYS`; it passes `--dates … --era-group auto` to `realize_global.py`, which
  reads each date from its own era group into ONE realized store (the schema's time axis is exactly these dates).
- `RESUME=1` continues a store whose schema already exists (skips committed (date, channel)s); use it for every
  relaunch on the same store.
- The upload is incremental: an object already on source.coop with the same size is skipped, so a relaunch re-sends
  only the `repo` pointer.
- **Gaps in the open data itself** (not fixable): `tcw` is absent before 2024-11 (so empty for 2024-03 … 2024-10);
  2024-03-05 also lacks `w` (4 levels), `d2m`, `ttr`, `ssr`. Output `cape` reads `cape` before 2024-11-13 and `mucape`
  from then (`source_var` in `realize_global.py`). Expect the 40/40 check to flag the empty channels on those dates.
- The EWC comparison runs only for dates in 2025-06 … 2025-08, the span of the EWC store.
- 32 dates are 1504 (date, channel)s. Sessions and forks are now opened by a producer thread while the workers run:
  opened up front they cost ~2.3 s each, serialized even across threads, i.e. ~1 h with every runtime idle.
- Measured on this run: ~205–235 messages/s, a date every ~12–13 min on average; source.coop write latency (p90 30–70 s)
  sets the pace. Occasional source.coop 5xx are retried (session open, fork, commit with 8 attempts); a (date, channel)
  that still fails is left for `--resume`.

### 8b″. The 89 dates of MAM 2024 (2026-11-06)

[`run/dates_2024-03_05_89d.txt`](run/dates_2024-03_05_89d.txt): every date 2024-03-01 … 05-31 except the 3 sample dates.
`ROTATE=1 RUN_TIMEOUT=100000 CHECK_PAR=4 … ./run_multiday.sh` into
`forecasts/ecmwf-ifs-0p25-earth-realized_2024-03_05_89d` (still at its own path; to move into the folder):

- one pass, 18.2 h of work (18.6 h with set-up and final commits), 13.57 M messages, ~204 msg/s overall, 931 commits;
  4094/4094 date-channels, `incomplete: none`; 20 tasks failed on source.coop read errors and repair round 1 redid them;
- ~23.2 compute units (584.82 → 561.60);
- checks: **89/89 PASS, 40/40 fields equal**; open-data gaps only: `tcw` everywhere (absent before 2024-11, left empty
  by design and listed in the array's `dates_absent_in_source`), and on 2024-03-01 … 03-04 (and 03-05) also `cape`,
  `d2m`, `ssr`, `ttr`, `w` — ECMWF publishes those from **2024-03-06**;
- before the reconnect watcher existed, two dropped tunnels left the run at 12 of 20 workers for up to 1.5 h.

### 8c. Publish

The job writes to the `staging` branch only. After the checks pass for every date, move `main`:

```bash
eval "$(source-coop creds --format env)"
~/venvs/realvenv/bin/python $GCR/run/check_global.py --sink sc:$OUT --source sc:$VD --date <last date> --samples 40 --publish
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
```

## 9. Daily or monthly routine

1. `source-coop creds --format env >/dev/null; echo $?`: if not 0, log in again (§5). About monthly with 0.3.0.
2. `colab --auth oauth2 usage`: balance enough for the batch (~0.4 units per date), no active assignments.
3. Build the virtual store for the batch's dates (§8a).
4. Launch `run_multiday.sh` for the batch (§8b), ≤ ~45 dates.
5. Read the per-date results at the end of `multiday.out`: `result: 40/40 … PASS` and `114/114` (the latter only for
   dates inside the EWC JJA/… seasons that exist).
6. Publish (§8c). `colab --auth oauth2 usage` again: `Active assignments: 0`.

A small always-on host can drive this; the client and scheduler use well under 1 GB of RAM.

## 10. Where everything lives

| what | where |
|---|---|
| code, docs, measured evidence | this folder (`grib-index-kerchunk/ecmwf/colab-realization`), evidence in `verify/` |
| run logs, runtime state | `run/state*/`, `run/*.log`, `run/multiday_*/` (git-ignored) |
| Colab CLI token | `~/.config/colab-cli/token.json` (keep it mode 600) |
| Colab session list | `~/.config/colab-cli/sessions.json`; exec history in `~/.config/colab-cli/history/` |
| source.coop tokens | `~/.cache/source-coop/credentials/` on the headless server (OS keyring on a desktop that has one); S3 credentials only in the launching process's environment |
| SSH key for runtimes | `~/.ssh/colab_only` (+ `.pub`) |
| virtual stores | `s3://e4drr-project/forecasts/ecmwf_ifs_ens_gcs_icechunk_vd*` (source.coop, read anonymously) |
| realized stores | new stores go in ONE folder, one store per period as in `forecasts/ecmwf-ifs-ea-swio-realized-v3/`: `s3://e4drr-project/forecasts/ecmwf-ifs-0p25-earth-realized/<store>/` (`staging` until published to `main`). Older ones still beside it: `…-earth-realized_32m-sample`, `…_2024-03_05_89d` (to move in), tests `…_3day_test`, `…_frisky_test`, and the first one-date store `…_first-test` (moved out of the folder path 2026-11-06). Move a store with `run/move_store.py` (server-side copy, ~124 objects/s at 64 threads, check, then `--delete`) |
| EWC comparison store | `forecasts/ecmwf-ifs-ea-swio-realized-v3/49r1-jja2025` (read anonymously) |

## 11. When something goes wrong

| symptom | cause | fix |
|---|---|---|
| `no credentials` / `creds exit 1` | expired, or the old 0.2.0 CLI on `PATH` | `source-coop --version`; log in again (§5) |
| run stalls, workers vanish from the scheduler | the host slept, or the network dropped | stop the client process; the launcher cleans up; relaunch with `EXTRA="--days N --resume"` (run_multiday.sh does one resume pass by itself) |
| `staging already has a schema` | relaunching on an existing store | add `--resume` (continue) or `--recreate` (wipe, deliberate) |
| `install failed (attempt 1): Connection was lost` | Colab connection blip | nothing: retried up to 3 times automatically |
| a runtime still billing after a run | a launch was killed with SIGKILL, or a name was reused | `colab --auth oauth2 stop -s <name>`; an orphan not in `sessions` can be released with the CLI's `unassign(<endpoint>)` (see `09_EXPERIMENT_RESULTS.md`) |
| `check_global.py` stops with GCS `500 InternalError` | transient Google error while reading the source GRIB | re-run that date's check |
| `!! … incomplete: rerun with --resume` | some (date, channel)s failed after retries | `EXTRA="--days N --resume"`, or `RESUME=1 ./run_multiday.sh` |
| `local port(s) already in use: 8786 …` / `our scheduler did not start` | another Dask cluster (or an old run) holds the port | `SPORT=<free port>`; never point a run at a scheduler you did not start |
| `workers: 13 processes` where 20 were started; worker names you do not recognise | the run joined a foreign scheduler | stop the run at once (§7, `SPORT`) |
| from some hour on, every task fails with `object store error service error` | the source.coop credentials expired mid-run | stop the run; get credentials with ≥ the run's length left (§5); relaunch with `RESUME=1` |
| `credentials expire before the run would end` | cached credentials too old (creds refreshes only expired ones) | wait for expiry, or `source-coop login --duration 12h` |
| `read-back failed` right after the upload | transient source.coop error | relaunch; the upload skips what is there |
| a long silence after `resume: already committed …` | (old code) opening 1504 sessions + forks up front, ~1 h | current code opens them while the workers run |
| workers drop to 16 or 12 of 20; a runtime still allocated and billing | its ssh tunnel dropped (every 1–2 h per runtime) | `reconnect_workers.sh` (started by the launcher; `RECONNECT=1`) re-opens it; by hand: same `ssh -F state/cr<i>.cfg -fNM -S <sock> -R …` and restart its workers |
| checks end with no `result` line; logs end in `minimum throughput was specified at 1 B/s, but throughput of 0 B/s was observed` | source.coop reads stalling (2026-11-09: 19 of 36 SOND 2024 checks) | `check_dates.sh` (retries, PAR 3); the data is not at fault |
| all runtimes drop at once ~24 h after creation | Colab ended them | nothing: watchdog + `--resume`; the watcher logs `runtime ended … NOT reconnecting` |
| `set SINK=sc:forecasts/ecmwf-ifs-0p25-earth-realized/<store>` | no `SINK`: the folder path is not a store | name the store |
| `pkill -f <pattern>` / `pgrep -f` also matches your own shell | the pattern is in your command line | kill by PID (`ps -eo pid,cmd \| grep '[r]un_colab_day'`) |
