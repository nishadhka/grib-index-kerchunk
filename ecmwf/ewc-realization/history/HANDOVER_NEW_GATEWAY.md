# Handover: driving the realization cluster from a different gateway

For someone standing up a gateway that is **not** the JupyterHub box, to use the
same six worker VMs. Written 2026-09-26, after the 2026-08-24 → 09-24 run.

Companion docs: [`RUNBOOK_REALIZE.md`](../RUNBOOK_REALIZE.md) is how to run a season
(its opening section is the cluster prerequisite);
[`../../../grib-index-kerchunk/ecmwf/icechunk-par/REALIZED_EA_SWIO_STORE.md`](../../icechunk-par/REALIZED_EA_SWIO_STORE.md)
is the published inventory and how to read it.

---

## The one thing to get straight first

**There are two schedulers and they live in different places.**

| | runs on | reachable as | used for |
|---|---|---|---|
| **frisky** | worker VM `192.168.1.164` | `192.168.1.164:8796`, dashboard `:8791` | the actual builds |
| **Dask** | **the JupyterHub gateway, `192.168.1.129`** | `192.168.1.129:8786` | *only* as a remote-exec channel to manage workers |

The frisky scheduler is on a VM, so **builds work from any host on
`192.168.1.0/24`**. Nothing about running a season depends on the old gateway.

Worker *management* is the exception. `deploy_workers.py` uses Dask's
`client.run()` to reach all six VMs — there is no SSH key on the gateway — and
that scheduler is a process on the old box (`/opt/mamba/envs/dask/bin/dask
scheduler`, bound `0.0.0.0:8786`). So from anywhere else:

```bash
deploy_workers.py --dask tcp://192.168.1.129:8786 --status
```

Its default is `tcp://127.0.0.1:8786`, correct **only** on the old box.

> **If the JupyterHub gateway is ever retired, that channel goes with it.** The
> VMs' Dask workers are dialled to `192.168.1.129`. Re-point them — or stand up a
> Dask scheduler elsewhere and restart them against it — *before* decommissioning,
> or you lose the ability to restart frisky workers, which is the one recovery
> action stage ③ genuinely needs (see "stale cache" below).

---

## What the new gateway needs

- **An address on `192.168.1.0/24`.** Routing to `:8796` and `:8786` is the whole
  dependency. Check with `ip -4 addr`.
- **`distributed`**, for `deploy_workers.py`. `/opt/mamba/envs/dask` is on the old
  box's **local disk** (`/dev/sda1`), not a shared mount — do not expect that path
  to exist.
- **A client venv** for stage ③:
  ```bash
  python3 -m venv .venv
  .venv/bin/pip install "frisky>=0.3.0" icechunk==2.1.1 zarr==3.2.1 \
      xarray==2026.7.0 gribberish==1.6.0 numpy==2.5.1 dask==2026.7.1 boto3
  ```
  A **real** venv. Do not install into a shared conda env: the workers' own
  `.venv` is a symlink to one, and installing there changes what they run.
- **`uv`** for stages ①–②: `pip install --user uv`, then
  `export PATH="$HOME/.local/bin:$PATH"`. **No gcloud SDK is needed anywhere** —
  everything reaches GCS through the service-account key.
- **Three credential sets, not one:**

  | what | where | notes |
  |---|---|---|
  | EWC Ceph `AK`/`SK` | `medium-range-forecast/.env` | build sink; does not expire |
  | source.coop STS | `3-realize-frisky/.env` | mirror destination; **12 h**, needs a browser callback |
  | GCP service account | `1-pars-lithops/service_account/…deployer-key.json` | pars + virtual store |

  All three are in `crma-refill.zip`. Extract with `unzip` (not
  `python -m zipfile`) so file modes are restored, then
  `chmod 600 medium-range-forecast/.env` — it was 644 at the source.

- **`export AWS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt`** for any direct Ceph
  call. boto3 validates against certifi, which does not carry the ECMWF CA. `curl`
  succeeds without it, so the failure presents as a credentials problem when it is
  a trust-store problem.

---

## Sanity checks, in this order

```bash
1. ip -4 addr                                                  # on 192.168.1.0/24?
2. curl -s http://192.168.1.164:8791/api/workers | head -c 200  # frisky up, worker count
3. timeout 4 bash -c "</dev/tcp/192.168.1.129/8786"             # Dask channel
4. deploy_workers.py --dask tcp://192.168.1.129:8786 --status   # per-VM last log line
5. .venv/bin/python frisky_daily_dag.py --scheduler 192.168.1.164:8796 \
       --date <newest date you need> --era 50r1 --vars d2m tp --members 4 --steps 2
```

Step 5 is the one that matters: two channels, four members, two steps, **through
the remote scheduler**. Finite data means the workers can see the date.

---

## Four traps, each of which cost real time

**The documented IPs are stale.** Every VM address changed under a rebuild on
2026-09-25 while the docs still said `192.168.1.74`. Probing the documented
address and concluding "the cluster is down" is wrong. Ask the network:

```bash
for i in $(seq 1 254); do (ping -c1 -W1 192.168.1.$i >/dev/null 2>&1 && echo 192.168.1.$i) & done; wait
ip neigh | grep -i reachable      # the VMs have fa:16:3e:* MACs
```

Also: frisky ≥ 0.7 wants a bare `host:port`. The `tcp://…` in
`frisky_daily_dag.py`'s docstring raises `ConnectionError: failed to lookup
address information`.

**A local smoke test proves nothing about the cluster.** `frisky_daily_dag.py`
*without* `--scheduler` spins a LOCAL cluster in fresh processes. It reads a newly
published date happily while every remote worker fails, because `_open_era` caches
the opened store **per worker process** — workers started before a re-mirror raise
`KeyError: "not all values found in index 'time'"` on all 2,535 blocks of a date
while the client reports `retried 0`. **Restart the workers after any re-mirror:**

```bash
deploy_workers.py --dask tcp://192.168.1.129:8786 \
    --scheduler-on 192.168.1.164 --start \
    --workers-per-vm 2 --nthreads 8 --memory-limit 6GB
```

**One client on the frisky scheduler at a time.** It is a single process on one VM.
Starting a second `build_corpus.py` while one ran killed the first with
`ConnectionError: Connection to scheduler closed … (scheduler recv ended: early
eof)`. Different sinks and the 96-reader AWS ceiling are not the constraint — the
scheduler is. Serial costs nothing: the worker pool is the bottleneck either way.

**Publish the virtual store before realizing.** Stage ③ reads `SRC_PREFIX` on
source.coop, not GCS. A date present in GCS but unmirrored is invisible, and the
symptom is the *same* `KeyError` as a stale worker cache — easy to misdiagnose as
the other.

---

## State at handover (2026-09-26)

Cluster idle: 12 frisky workers (2/VM × 8 threads) across six VMs, scheduler on
`192.168.1.164`. Ceph `must-icechunk` ~0.93 TB of a **5 TB hard limit**.

Published and verified through **2026-09-24**:

| stage | state |
|---|---|
| ① pars | `20260924` 00z/06z, `20260923` 12z/18z |
| ② virtual store | 5,356 dates, GCS and source.coop in sync |
| ③ realized | `50r1-jja2026-tail-aug` (8 dates) and `50r1-sond2026` (24 of a 122-date axis), both **39 channels incl. `d2m`**, 65 steps, 51 members |

Open items:

- **12 `-d2m` fragments** on Ceph (`ea-swio/v3-*-d2m`, 0.365 TB) unpublished, so the
  older seasons lack `d2m` publicly. Upstream records the same gap.
- **`sond2026` publishes 98 NaN dates** by design — the preallocated axis runs to
  2026-12-31. Unlike every other published season. Say so wherever it is advertised.
- **`0p4-mam2023`** holds 85 of 92 dates (upstream §4).
- **`2024-02-29`** never realized — leap day on the `0p4`→`49r1` boundary.
- **Nothing has been deleted from Ceph.** The lifecycle ends build → verify →
  mirror → verify → delete, and the delete is a human decision.
