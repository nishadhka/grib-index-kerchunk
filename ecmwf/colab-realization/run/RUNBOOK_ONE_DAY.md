# One full day: 2025-06-02 00z, 47 channels, global 0.25°, 5 Colab VMs

**Done on 2026-11-04**: 75 min, snapshot `F97F2CJY97WX773ZDEDG`, published. Result and measurements: `DESIGN_NOTES.md` §9. The steps below are how it was run.

Cycle: **① virtual store from the GCS `.index` files → ② upload it to source.coop → ③ five Colab VMs realize the day, writing straight to source.coop → ④ verify → ⑤ publish.**

Targets (both were empty on 2026-11-04):
- virtual: `https://source.coop/e4drr-project/forecasts/ecmwf_ifs_ens_gcs_icechunk_vd`
- realized: `https://source.coop/e4drr-project/forecasts/ecmwf-ifs-0p25-earth-realized_first-test`

source.coop credentials are only ever loaded into the environment of the process that needs them (`eval "$(source-coop creds --format env)"` in the shell that runs the step); they are never printed, stored in a file, or put in `colab exec` code. Steps marked **YOU** are run from a shell where you have loaded them.

```bash
S=<scratch directory holding stores/, the dedicated ssh key colab_tmp, and the python venv realvenv>
R=$GCR/run
M=$GCR/../0p1/realize-0p1/mirror_local_to_source_coop.py
```

| step | who | command |
|---|---|---|
| ① build the virtual store (done, 680,595 refs, read-back 16/16 equal) | agent | `index_to_icechunk.py --date 20250602 --run 00 --soil-layers --verify 12` → `$S/stores/vd-20250602` |
| login (12 h) | **YOU** | `source-coop login --duration 12h` (browser; on a headless host use the callback step in `05_SOURCE_COOP_CLI.md` §3) |
| ② upload the virtual store | **YOU** | `eval "$(source-coop creds --format env)"; export AWS_ENDPOINT_URL=https://data.source.coop AWS_DEFAULT_REGION=us-east-1; $S/realvenv/bin/python $M --src $S/stores/vd-20250602 --dest forecasts/ecmwf_ifs_ens_gcs_icechunk_vd` |
| check the upload (anonymous) | agent | read the store back from source.coop |
| smoke test on the 5 VMs (read-only, no credentials) | agent | `KEY=$S/colab_tmp VENV=$S/realvenv $R/run_colab_day.sh smoke` |
| ③ realize the day | **YOU** | `eval "$(source-coop creds --format env)"; KEY=$S/colab_tmp VENV=$S/realvenv nohup $R/run_colab_day.sh run > $R/run.log 2>&1 &` then `tail -f $R/run.log` |
| ④ verify (anonymous, staging branch) | agent | `check_global.py --sink sc:forecasts/ecmwf-ifs-0p25-earth-realized_first-test --source sc:forecasts/ecmwf_ifs_ens_gcs_icechunk_vd --date 2025-06-02` |
| ⑤ publish: point `main` at the verified snapshot | **YOU** | `eval "$(source-coop creds --format env)"; $S/realvenv/bin/python $R/check_global.py ... --publish` |

## Why `staging`
The workers commit to a branch named `staging`. `main` stays empty until ④ passes and ⑤ moves it, so a failed or partial run never appears as the store's default view.
Chunk objects written by a failed run stay in the bucket as unreferenced files (small relative to a full run) until garbage-collected.

## What the run does
- The scheduler runs here; the five VMs reach it through `colab ssh` reverse tunnels, and the scheduler reaches each worker through a forwarded port (the design tested in the 3-hour soak).
- 10 worker processes (2 per VM) × 2 threads. Task = one channel × 2 steps × 51 members: read 102 messages from the virtual store (anonymous), decode, write 32 chunks straight to source.coop through an Icechunk fork.
- 47 channels × 33 step blocks = 1,551 tasks. The client merges the forks and commits once to `staging`.
- Everything is torn down when the script ends (tunnels, scheduler, the five runtimes). Check `colab usage`: 0 assignments.

## If it stops
Nothing is committed until the end, so a stop loses the run's progress but corrupts nothing. Rerun the same command; it reuses the repo and rewrites the schema on `staging`.
Credentials last about 12 h; this run should take well under that.
