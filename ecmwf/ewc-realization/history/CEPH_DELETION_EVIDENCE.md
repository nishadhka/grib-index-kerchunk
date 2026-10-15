# Retiring the Ceph copy: the evidence it was safe

2026-08-23. Why the four realized MAM stores were safe to delete from Ceph
once source.coop held them, and what the season coverage looks like.

## 1. Why deletion was safe

Ceph held the only writable copy of four realized stores, 4,898 GB. Deleting
them is not recoverable — icechunk history does not survive object deletion —
so the gate was two *independent* checks, not one repeated.

A single check was not enough for a specific reason. The realized store
**preallocates its `time` axis to the whole season**. A date that was never
written is therefore not absent: it is on the axis, `.sel(time=...)` finds it,
and it reads back as all-NaN. Nothing raises. So a comparison of Ceph against
source.coop can come back *perfect* while both sides are equally short — the
mirror faithfully copied a hole. Object counts cannot see this.

### Check 1 — did every object arrive unchanged?

Full listing of both sides, `overwritten/` excluded (deliberately never
mirrored):

| store | Ceph obj | Ceph GB | source.coop obj | source.coop GB | Δ GB | snapshots | HEAD |
|---|---|---|---|---|---|---|---|
| `v3-49r1-mam2024` | 243,982 | 1651.75 | 243,982 | 1651.75 | 0.000 | 291 = 291 | `7MB4YH8J09DSKS` |
| `v3-49r1-mam2025` | 235,487 | 1592.77 | 235,487 | 1592.77 | 0.000 | 187 = 187 | `9VVSNV9KKSPS9V` |
| `v3-49r1-mam2026` | 193,610 | 1329.83 | 193,610 | 1329.83 | 0.000 | 224 = 224 | `4QBREPA14W6D6V` |
| `v3-50r1-mam2026-tail` | 47,821 | 323.62 | 47,821 | 323.62 | 0.000 | 41 = 41 | `9X2Z1WP5KH33S9` |
| **total** | **720,900** | **4897.97** | **720,900** | **4897.97** | **0.000** | | |

Identical HEAD snapshot ids on both sides, so the mirror reproduced the commit
history, not merely the bytes.

### Check 2 — is what landed a *complete season*?

`grib-index-kerchunk/ecmwf/check_realized_coverage.py` (committed `bc00287`,
documented in `ecmwf/icechunk-par/REALIZED_EA_SWIO_STORE.md`). It enumerates
`Session.chunk_coordinates` per channel — the manifest knows which chunks
exist without fetching any — and with `--verify-data` reads real bytes to
confirm a "written" date is finite.

It reads **`us-west-2.opendata.source.coop`**, a different bucket alias from
the `data.source.coop` endpoint the mirror writes through. That matters: it
proves the bytes are on source.coop's underlying object store, not merely
echoed back by the API façade we wrote to.

Its verdict on 2026-08-21 was **`49r1-mam2024` 33/92 INCOMPLETE**, missing
2024-04-03 … 2024-05-31. The delta re-mirror that finished 2026-08-23 06:14
was the fix. Re-run after that mirror:

| sub-store | 2026-08-21 | 2026-08-23 | t850 sample |
|---|---|---|---|
| `49r1-mam2024` | 33/92 INCOMPLETE | **92/92 COMPLETE** | finite 1.000, 263.2–302.0 K |
| `49r1-mam2025` | 92/92 | 92/92 COMPLETE | finite 1.000, 261.4–300.8 K |
| `49r1-mam2026` | 73/73 | 73/73 COMPLETE | finite 1.000, 264.6–298.5 K |
| `50r1-mam2026-tail` | 19/19 | 19/19 COMPLETE | finite 1.000, 268.7–302.8 K |

### Check 2b — the two appended channels

That checker probes `t850` and predates the append, so `w700` and `cape` were
checked separately on the same anonymous endpoint. All four stores report
**38 channels**:

| store | `w700` | `cape` | note |
|---|---|---|---|
| `49r1-mam2024` | 87/92 | 87/92 | gap = 2024-03-01 … 03-05 |
| `49r1-mam2025` | 92/92 | 92/92 | no gap |
| `49r1-mam2026` | 73/73 | 73/73 | no gap |
| `50r1-mam2026-tail` | 19/19 | 19/19 | no gap |

The mam2024 gap is **expected-absent, not lost**: 49r1 begins 2024-02-29 and
carries only 83 fields/member/step until 2024-03-06, a set with no `w` and no
CAPE. There is nothing upstream to mirror. Values elsewhere are physical —
`w700` −8.6…4.45 Pa/s, `cape` 0…6180 J/kg.

Deletion ran only after all of the above. `purge_wrong_stores.py` dry-run
reported 722,370 objects / 4898.00 GB — 1,470 objects and 0.03 GB more than the
mirrored figure, which is the small `overwritten/` bookkeeping set, correctly
excluded from the mirror.

## 2. Season coverage in the source store

Read off the time axes on 2026-08-23. The virtual store
`ecmwf_ifs_ens_aws_s3_icechunk_vd` is the only IFS ensemble source published.

| era | dates | span |
|---|---|---|
| `0p4` | 401 | 2023-01-18 … 2024-02-28 |
| `49r1` | 804 | 2024-02-29 … 2026-05-12 |
| `50r1` | 52 | 2026-05-13 … 2026-07-03 |

Two consequences that decide what a season can be:

**A `0p4` season cannot be 38 channels, or share this grid.** 0p4 carries 19
variables and `w` is the only one of the 18 base vars missing; there is no
`cape`/`mucape` either. It is also 0.4 deg, and 15.0E is not one of its grid
points (-180 + 0.4k = 15 gives k = 487.5). So any season before 2024-02-29 is
a separate 36-channel 201x163 dataset, not a slice of this one. Enforced in
code by `is_convective_era` and the guard at `build_corpus.py:276`.

**A season past 2026-07-03 is short at the tail.** JJA 2026 holds 33 of its 92
days for that reason. Size the store to what exists, never to the calendar: the
`time` axis is preallocated at creation, so a 92-day axis with 33 written reads
back as all-NaN on the other 59 with nothing to signal why -- the same silent
failure §1 exists to rule out. The remainder becomes a `-tail` store, concat on
read, as already done for mam2026 / mam2026-tail.

## 3. Running a season, and publishing it

```bash
tmux new-session -d -s jja ./run_jja_seasons.sh   # 2026, 2025, 2024 at 38 ch
tmux attach -t jja                                 # Ctrl-b d to detach
tail -f run_jja_seasons.log
./mirror_jja.sh                                    # after the marker lands
```

Redeploy the workers first -- they hold their own copy of `frisky_daily_dag.py`:

```bash
$P deploy_workers.py --start --workers-per-vm 2    # 12 workers, 48 readers
```

`--workers-per-vm 2` is not optional for throughput. The default of 1 gives 24
readers and about 113 msg/s; 48 readers give 145-178.

### Verifying a finished season

Use the manifest, not the bytes. `check_complete.py` reads chunk data and
produced no output in 30 minutes on a 33-date store before being killed; the
`Session.chunk_coordinates` scan answered the same question in about 3:

```python
async for c in session.chunk_coordinates(f"/{channel}"):
    ...   # expect n_dates * n_steps pairs per channel
```

For jja2026 that is 38 x 33 x 65 = 81,510 chunks, and all 81,510 were present.
Pair it with `check_geolocation.py --prefix <store> --env ../.env`, which tests
the coordinate against the sun rather than against the manifest that produced
it.

### On reading the throughput curve

The rate oscillates 145-178 msg/s with no trend, and single dates dip to 139
for no reason worth chasing. Only a *monotonic* decline is real degradation:
one such slide ran 164 -> 112 over twelve dates with zero retries and was fixed
by a restart, which cost the in-flight date because the supervisor resumes from
the commit log. Retries appearing *with* a rate drop is the other signature --
upstream throttling -- and that one heals itself (27 -> 7 -> 2 -> 0 over four
dates). Do not restart for noise.
