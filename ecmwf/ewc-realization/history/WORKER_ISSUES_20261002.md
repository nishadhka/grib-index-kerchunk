# Frisky / Dask worker issues — 2026-10-01 to 2026-10-02

A problem report from a **small** run, written to be read against
`REALIZATION_COST.md`, which is the record of the **large** one (192.4 h of
cluster time, 887 forecast dates, 88.0 TB read from AWS, 14.9 TB written).

This run extended the corpus forward by **seven dates**, 2026-09-25 … 2026-10-01,
through the whole chain: pars → virtual store → mirror → realize → mirror →
Layer 2→3. Everything landed and is verified. The point of this document is not
the result; it is that a seven-date run hit **nine** distinct infrastructure or
tooling failures, several of which would be far more expensive at 887 dates.

Questions for the long-run session are collected in §7. Where this document
disagrees with a runbook, the runbook has not yet been corrected.

---

## 1. Cluster topology, as actually found

Worth stating because two documents imply otherwise.

| | address | notes |
|---|---|---|
| Dask scheduler | **local to the gateway**, `0.0.0.0:8786`, dashboard `:8787` | `RUNBOOK_V4_20260926.md` §17.3's example `deploy_workers.py --dask tcp://192.168.1.129:8786` reads as though it lives on a VM |
| Dask workers | 6 × (4 threads, 13 GB) on the EWC VMs | `.10`, `.99`, `.164`, `.165`, `.230`, `.248` |
| frisky scheduler | `192.168.1.164:8796`, dashboard `:8791` | co-resident with a Dask worker |

**Finding the cluster.** VM addresses change on rebuild and the VMs block ICMP,
so `ip neigh | grep -i reachable` is the documented way to find them. That is
necessary but **not sufficient**, and §2.1 is why.

---

## 2. Worker and cluster failures

### 2.1 A VM that is ARP-reachable and serving nothing

After `Client.restart()` the pool came back 6/6 on fresh ports. Within minutes
`192.168.1.165` dropped to 5/6 and stayed down. Its state:

```
ip neigh      -> 192.168.1.165 ... REACHABLE
port 22       -> not answering
dask worker   -> gone from scheduler_info()
```

So the NIC answers ARP while the OS or sshd is wedged. The handover warns
against concluding a VM is *down* from a failed ping; the inverse is just as
wrong — **REACHABLE proves the NIC replies, nothing more**. Any health check
built on `ip neigh` alone will report this host as fine.

### 2.2 The symptom was a module-upload failure, not a worker error

The first Layer 2→3 attempt died here:

```
distributed.comm.core.CommClosedError: in <TCP (closed)
  ConnectionPool.register_worker_plugin local=... remote=tcp://127.0.0.1:8786>:
  Stream is closed
```

`register_worker_plugin` is the `upload_file` path — the step that ships
`nodes.py`, `diagnostics.py` and the driver to the workers. A worker dying
*during* the upload closes the stream and takes down the whole submission,
before any task runs. Nothing had been written (`skip-existing: 0 of 7 already
written`), so the retry was clean, but the traceback names Dask internals and
points nowhere near the actual cause.

This compounds a known trap: `upload_file` **imports each module as it lands**,
so the upload list must be dependency-ordered, driver last. An unordered list
kills the run at startup with an equally unhelpful error.

### 2.3 `Client.restart()` may be what killed it

The restart is required: `_open_era` / `open_store_cached` memoise per process,
so a worker started before a re-mirror serves the stale snapshot. But `.165`
failed within minutes of the restart, having been up and working through all of
stage ③ immediately before.

`REALIZATION_COST.md` §2 already prescribes **a restart every 12 hours** for a
different reason — cluster age costs ~25% throughput, recovered on restart.
If restarts themselves cost a VM ~1-in-6 of the time, that cadence has a failure
budget nobody has priced. **See Q1.**

### 2.4 Version skew, client vs worker

Present throughout, warned about on every connect, ignored:

```
         client          scheduler       worker
msgpack  1.2.1           1.2.1           1.2.2
python   3.12.13.final.0 3.12.13.final.0 3.12.14.final.0
tornado  6.5.7           6.5.7           6.5.8
```

Nothing has been traced to it. Recording it so that if an unexplained
serialisation failure ever appears, this is the first thing to check rather
than the last.

---

## 3. Applying the long run's own heuristic to this run

`REALIZATION_COST.md` §2 gives a rule for telling cluster decline from upstream
throttling: *a monotonic decline with zero retries is the cluster; a rate drop
with retries that heals itself is the source.* Stage ③ here:

| date | wall | retries |
|---|---|---|
| 2026-09-25 | 695.5 s | 0 |
| 2026-09-26 | 648.6 s | 0 |
| 2026-09-27 | 657.0 s | 0 |
| 2026-09-28 | 689.3 s | 0 |
| 2026-09-29 | 738.4 s | **4** |
| 2026-09-30 | 739.2 s | **1** |
| 2026-10-01 | 751.9 s | **1** |

The slowdown (648 → 752 s, +16%) arrives **with** retries, so by that rule it is
the source, not the cluster — over 82 minutes, far too short for age effects.
The heuristic holds on a run two orders of magnitude smaller than the one it
was derived from, which is mild evidence it is a real discriminator.

Layer 2→3, on the reduced 5-worker pool, behaved differently:

```
178 s, 67 s, 45 s, 29 s, 587 s, 0 s, 0 s      7 inits in 15.1 min
```

The `0 s` readings are a **per-worker timer artifact** with
`--inits-in-flight 4`, not short writes — all seven outputs are 11.0–11.1 MB,
1,688,610 rows, 3.61% NaN, and structurally identical to the existing
2026-09-24 corpus date (66 regions × 2 types × 103 features × 51 members ×
7 nodes × 5 windows). Verified by reading the parquets, not by trusting the log.

> `RUNBOOK_REALIZE.md` §3 says a date finishing much faster than its neighbours
> has written fewer blocks. That is true for stage ③ and **false** for the
> Layer 2→3 timer. The two look identical in a log.

---

## 4. Environment and tooling gaps

Each of these stopped a step dead, and none is a data problem.

| what | where | symptom |
|---|---|---|
| `boto3` absent | stage-3 `.venv` **and** `/opt/mamba/envs/dask` | `mirror_ceph_to_source_coop.py` dies on `import boto3` before touching anything. `build_corpus.py` does not need it, so the venv passes a smoke test and fails the mirror |
| `gribberish` absent from PEP-723 header | `2-icechunk-virtual/verify_store_completeness.py` | `zarr.errors.UnknownCodecError: codec 'gribberish' is not available`. `check_store_health.py` declares it; the verifier does not |
| virtual-chunk authorisation undocumented for readers | `2-icechunk-virtual/README.md` | any read of the virtual store raises `a virtual chunk ... resolves to the url prefix s3://ecmwf-forecasts/, to be able to fetch the chunk you need to authorize the virtual chunk container`. Needs `containers_credentials({"s3://ecmwf-forecasts/": s3_anonymous_credentials()})` passed to `Repository.open`; only the *builder* does this |
| `xz`, `bc`, `gcloud`/`gsutil` absent | gateway | extract release tarballs with Python `lzma`; do arithmetic in Python; list GCS with `google-cloud-storage`, not `gsutil` |
| `geopandas` absent everywhere | no env has it | `build_antecedent.py:59` calls `reg.basins_for_countries()` directly instead of reading the region cache, so it needs the geometry stack. This is why the antecedent was never built for 6 of 11 season-years |
| `pip install geopandas` silently skips `pyproj` | `--system-site-packages` venv | the mamba env already provides a `pyproj` whose PROJ data dir is missing, so pip is satisfied and the build fails *later* with `DataDirError`. Needs `--ignore-installed pyproj shapely`. Built as `/home/ubuntu/geo-venv`; confirm with `CRS.from_user_input("ESRI:54034")` |
| `google-cloud-storage` absent | mamba `dask` env and the stage-3 venv | the upload needs it; installed into `geo-venv` |

---

## 5. Credential mechanics — three separate systems, two silent failure modes

| credential | file | lifetime | used by |
|---|---|---|---|
| EWC Ceph `AK`/`SK` | `medium-range-forecast/.env` | long-lived **but see 5.1** | stage ③ sink, both mirrors' source |
| source.coop STS | `3-realize-frisky/.env` | **12 h**, browser PKCE callback | mirror *destinations* only |
| GCP service account | `1-pars-lithops/service_account/…json` | — | pars, virtual store |

Stage ③ needs **no** source.coop credential: `frisky_daily_dag.py:322` opens the
published store `anonymous=True, from_env=False`. Reading a public source.coop
repo is anonymous; credentials are for writing. (`SOURCE_COOP_CREDENTIALS.md` §0
says so, and notes a verification script was once written against the STS token
"purely out of habit".)

### 5.1 `InvalidAccessKeyId` is the lapsed-app-credential symptom

The Ceph key failed with `InvalidAccessKeyId`, which reads as revoked or
rotated. It was neither — the AK/SK were byte-identical to the working pair.
What had lapsed was the **OpenStack application credential** behind it.
`dask-init/ceph_env` documents this ("observed 4 times … the fix is a new
application credential in Horizon, NOT a new AK/SK") but predicts
`PermissionError`. The observed symptom is `InvalidAccessKeyId`: with no app
credential, RadosGW stops recognising the key rather than denying it.

**This cost a false conclusion.** A new AK/SK was requested that was not needed.

### 5.2 A credential fault was reported as a *create*

`sink_icechunk.open_sink()` wraps `Repository.open` in a bare `except Exception`
and then calls `Repository.create`. So a credential or endpoint fault is
indistinguishable from an absent store, and the traceback read:

```
sink_icechunk.py:62  return ic.Repository.create(storage), True
icechunk.IcechunkError: ... unhandled error (InvalidAccessKeyId)
```

A `--repair` of a 24-date season, reported as a create. Nothing was lost only
because `create` failed on the same bad key. **With a valid key and any
transient open fault it would have put an empty store over the prefix, after
which `--repair` would correctly report nothing missing.**

Fixed: `--repair`/`--resume` now pass `create=False` (`63fedbc`). The bare
`except` is still there for the create path.

### 5.3 Two endpoint traps in one variable

`sink_icechunk.py:54` takes the Ceph endpoint from **`AWS_ENDPOINT_URL`** if
set. `3-realize-frisky/.env` sets that to `https://data.source.coop`. So
sourcing the mirror credentials in the same shell as `build_corpus.py` aims the
**Ceph write at source.coop**. Mitigated here by running them in separate
shells with an explicit `unset`.

Separately: `source-coop login --format env` is a no-op — `--format` belongs on
**`creds`**. And `creds --format env` emits only the three `AWS_*` secrets,
**not** `AWS_ENDPOINT_URL` or `AWS_DEFAULT_REGION`, so overwriting `.env` with
its raw output silently redirects every subsequent call at real AWS. Caught here
only because a probe raised `KeyError: 'AWS_ENDPOINT_URL'`.

---

## 6. Measurements, for comparison with the long run

| | this run | `REALIZATION_COST.md` |
|---|---|---|
| stage ③ | 7 dates, **82.0 min**, 2,535 blocks/date | 781 s/date mean, 161 msg/s |
| stage ③ retries | 6 blocks of 17,745 | 654 of 111.7 M messages (5.85/M) |
| stage ② (virtual store) | **22 s/date** | runbook says ~85 s/date — **4× pessimistic** |
| mirror ③ Ceph→source.coop | **398 GB/h**, 120.16 GB, 18,046 objects, 0 errors, **one host**, 4 procs × 48 threads | ~430 GB/h across six VMs |
| Layer 2→3 | 7 inits, 15.1 min, 2.16 min/init, **5 workers** | 50 s/init on 6 VMs |

Two observations. **Mirror ③ reached 398 GB/h from a single gateway** against
430 GB/h documented for six VMs, so `--via-dask` may not be buying much.
And **stage ② is 4× faster than the runbook claims**, which matters for planning
a full republish.

### 6.1 Transient 520s from source.coop, and the pointer contract working

Mirror ② uploaded 19,263 of 19,376 objects and left **113 errors**, all HTTP
**520** (source.coop's generic upstream error), so it **withheld the `repo`
branch pointer** — correct behaviour, leaving readers on the previous coherent
state. A re-run moved the remaining **112** objects (0.38 GB) in **12.6 s** and
wrote the pointer.

113 reported, 112 actually missing: one had landed before its error was
recorded. The error count is an upper bound, not a manifest.

This is the one place the design did exactly the right thing under failure, and
it is worth saying so.

### 6.2 `VERDICT: INCOMPLETE` is correct for `sond2026`

`check_chunks.py` reports 230,685 missing chunks. That is **91 × 2,535**
exactly — the reserved, unwritten slots for 2026-10-02 … 12-31 on a preallocated
122-date axis. All 39 channels hold exactly 2,015 chunks = 31 real dates × 65
steps. The handover already flags that `sond2026` publishes NaN dates by design,
unlike every other season; the consequence is that **its completeness check can
never pass**, so "INCOMPLETE" carries no information for this store.

### 6.3 `--repair` scope, which reads alarmingly

`--repair` must be given the store's **whole** window, because it scans the
manifest by *position in the requested date list*. So the scan prints:

```
repair   248,430 missing chunk(s) across 98 date(s)
```

98 dates, against 7 actually buildable. `build_corpus.py:410` then skips every
date absent from the source (`cannot fill`), so the work is bounded correctly —
but the headline number is 14× the real workload and there is no line that
states the true figure before the run starts.

---

## 7. Questions for the 192.4 h / 14.9 TB session

1. **Do restarts cost VMs?** `.165` died within minutes of `Client.restart()`
   having worked through the preceding 82 minutes. Over ~16 restarts at the
   prescribed 12 h cadence across 192 h, did worker VMs fail at a measurable
   rate, and is the ~25% age penalty worth that? Is there a drain-and-restart
   that is gentler than `Client.restart()`?
2. **How were wedged-but-ARP-reachable VMs detected?** Did any host fail this
   way at scale, and what was the actual liveness probe — scheduler heartbeat,
   port 22, something else?
3. **Was the `register_worker_plugin` / `upload_file` path ever a recurring
   failure?** At 887 dates it must have been submitted many times. Is there a
   retry wrapper, or is the fix to pre-install the modules on the workers?
4. **Did `0.45% of dates finish with holes` correlate with worker loss?** Four
   dates with blocks that exhausted retries and committed anyway, three of them
   in JF 2026 — was that clustered in time with a VM failure, or spread?
5. **Is the throughput ceiling really the source?** Mirror ③ hit 398 GB/h on one
   host here. If one gateway is within 8% of six VMs, is `--via-dask` earning
   its complexity for the mirror stage?
6. **How was the 12 h STS expiry handled unattended over 192 h?** That is ~16
   logins, each needing a browser PKCE callback. Was the mirror re-driven
   per-store from `mirror_all_to_source_coop.sh`'s deadline check, or was there
   a non-interactive credential?
7. **Did the lapsed OpenStack application credential bite the long run?** It is
   recorded as "observed 4 times". Over eight days of cluster time, how was it
   detected and how long did recovery take?

---

## 7b. The downstream half — Layer 3 → 4 → export → upload

Added 2026-10-03. The run continued past realization, and the failures there
are a different family: not the cluster, but **silent partial success**. Every
one of them produced output that passed a count-based check and was wrong.

### 7b.1 `make_briefs.py` is OOM-killed on a whole season

It loads every Layer 3 table before writing a single brief:

```
loaded 155,352,120 rows from 92 files, 7.0 GB
antecedent: 51,700 rows from 13 file(s)
Killed                                            # exit 137, no traceback
```

31 GB box, ~15 GB free, 7 GB of frame plus working set. **92 files is over the
line and 87 is under it**, so whether a season survives is luck: `mam2024` (87)
completed in 30 min, `jja2024` (92) died in 74 s. Month-chunk it — the same
constraint `RUNBOOK_V4` §7 already records for `collect_imerg.py` ("199 days at
once needs ~6.9 GB against a 6 GB budget and is OOM-killed"). 14 chunks of
~31 files each: 0 failures.

**Why this was nearly shipped.** The dead runs left the *previous* briefs in
place, so `ls | wc -l` returned the expected 940 and four of eight season-years
were still dated five days earlier, still saying `_no antecedent rows for this
initialisation._` The audit that works is content, not count:

```bash
grep -l 'no antecedent rows' layer3/v4-*/reports/*.md | wc -l    # must be 0
```

### 7b.2 A legacy directory in a glob, and a race for which version goes live

`layer4-*/reports/*.md` matches the eleven season-year dirs **and** the legacy
`layer4-jja/reports`: **1024 files for 940 destination keys.** 84 basenames
(2026-06-01…08-23) collide with `layer4-jja2026`'s, the contents differ, and the
upload is a 24-thread pool — so which version reached the bucket was a race. It
was caught only because `1024` appeared in the upload log where `940` was
expected. Fixed by enumerating the eleven keys and asserting
`len(names) == len(set(names)) == 940`, then re-verifying the 84 contested dates
by md5 against the bucket: 84/84 match.

This is the **third** instance of the same class in this corpus:
`LEGACY_DIRS` shadowing the 2026 dirs in `export_api.py`, the v2/legacy paths in
`CRMA_MEDIUM_RANGE_DEPLOY.md` §5.2, and now this. A legacy path that still
exists and still contains plausible files is the most expensive kind of stale
state here, because every count-based check passes.

### 7b.3 `--help` on a script that hand-parses `sys.argv`

`build_layer4.py` has no argparse; it reads `sys.argv` by hand with a `getarg`
helper. `--help` is therefore not a flag but an unknown token, and the script
**ran with defaults** — `--src ../../layer3/medium-range`, `--out ../../layer4`,
untagged parameters — rewriting 184 `bn_*`/`julia_evidence_*` files. No harm
done (gitignored derived artifacts, the untagged parameter CSVs had not changed
since 2026-09-16, and `layer4/api-v4/` was untouched), but on a script that
defaults `--out` to a live directory it easily could have been.

Check for `argparse` before passing `--help` to anything in `4-bn-preprocess`.

### 7b.4 `head`/`tail` in a wrapper hides the failure

Three times in two days. `| tail -1` around `make_briefs.py` captured
`antecedent: 51,700 rows from 13 file(s)` — the last line before the kill — so
the log showed a plausible final line and no error. `| tail -20` on the export
dropped the *first* brief-count line and produced a confident, wrong report that
`sond2026` had no briefs at all. Earlier, `| head -N` sent SIGPIPE to writers
before they wrote.

**In a wrapper script, redirect to a file and grep it afterwards.** Reserve
`head`/`tail` for interactive reading.

### 7b.5 Timing as a correctness signal cuts both ways

`RUNBOOK_REALIZE` §3 says a date finishing much faster than its neighbours has
written fewer blocks. True for stage ③. In this half it fired twice more:

| observation | meaning |
|---|---|
| 92 briefs in 74 s vs 87 in 30 min | the fast one was **OOM-killed** |
| Layer 2→3 inits at `0 s` with `--inits-in-flight 4` | a **timer artifact**; outputs were complete and identical in structure |

So "suspiciously fast" is worth investigating and is not itself a verdict. Both
were resolved by reading the output, not the log.

---

## 8. What was fixed in code during this run

| commit | what |
|---|---|
| `f15dcf9` | pars: `f.status == 'success'` compared a bound method to a str — the parallel path could never report success; and the ECMWF index backoff wrapped the lazy `fs.open` instead of the read |
| `ef000e2` | pars: `WAIT_TIMEOUT` 600 → 1500, since the backoff trades failures for wall time |
| `63fedbc` | realize: `--repair`/`--resume` pass `create=False`, so a credential fault cannot be reported as a create |

Not fixed, and worth doing: the `boto3` and `gribberish` dependency gaps (§4),
the `AWS_ENDPOINT_URL` collision (§5.3), and a line in the `--repair` scan
stating how many dates are actually buildable (§6.3).
