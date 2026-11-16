# Scale, time and compute units: 00z from 2024-03-01, 47 channels, on Colab

Reproduce every number with `python3 -I scale_estimate.py 47` (outputs for 38, 39 and 47 channels are kept in `verify/scale_estimate_{38,39,47}ch_output.txt`).
Inputs are the EWC measurements in [`grib-index-kerchunk/ecmwf/ewc-realization/`](https://github.com/nishadhka/grib-index-kerchunk/blob/fff429693419c4aa81367abb0331920d05ae9a36/ecmwf/ewc-realization/REALIZATION_COST.md) and this project's Colab measurements.
**Time and units are estimates [est]** built on one measured speed (section 1). The channel list is the 47 of [`06_VARIABLES_AND_DYNAMICAL.md`](06_VARIABLES_AND_DYNAMICAL.md) §4;
per-date work is the EWC figure at 39 channels scaled by 47/39.

> **Revision 2026-11-04.** The first version assumed 50 messages/s per runtime (derived from EWC's CPU per message). The first measurement on five Colab runtimes
> (read + decode, no write) gave **about 16 messages/s per runtime**, three times lower, so the central case below is 3× longer and costlier than first stated.

> **First full date, measured (2025-06-02, 2026-11-04):** 75.0 min on 5 runtimes for 47 channels with the **globe** stored, 0.50 units, 35 messages/s overall (read 24.5 s + write 25.3 s per task, one after the other).
> That is 2.4× the per-date time the corrected option-A model gives (32 min) because the run stores ~210 GB instead of ~20 GB. At this speed the 977-date backfill is ~1,220 h and ~490 units. Details: `run/DESIGN_NOTES.md` §9.

## 1. Inputs

| | value | source |
|---|---|---|
| dates | **977** (2024-03-01 → 2026-11-02, 00z); 972 from 2024-03-06, the first date with every channel | calendar |
| messages | 126 k per date at 39 channels (EWC) → **~152 k at 47** → **148 M** | EWC, scaled |
| GRIB read | 99.3 GB per date at 39 channels (EWC) → **~120 GB at 47** → **117 TB** | EWC, scaled |
| stored, box | 16.8 GB per date at 39 channels → **~20 GB at 47** → **19.8 TB** | EWC, scaled |
| EWC speed | **3.46 msg/s per reader**, ~168 msg/s at 48 readers; ~21 ms of CPU per message | EWC `REALIZATION_COST.md` |
| EWC write to source.coop | 126.5 MB/s (455 GB/h) for the mirror, 24 threads | runbook 2026-10-26 |
| **Colab speed (read + decode)** | **6.8–9.9 msg/s per worker process; ~16 msg/s per 2-vCPU runtime; ~80 msg/s for five runtimes** | **measured**: smoke test 2026-11-04, 10 processes reading 102 messages each, memory ≤ 700 MB per process |
| Colab shape | standard, 2 vCPU, ~12 GB, **0.08 units/hr**; high-mem 0.26 units/hr | measured |
| Colab concurrency | **5 runtimes** at once | measured (standard) |
| Colab read from GCS (plain HTTP, 8 samples) | median 82.7 MB/s per VM, 0 retries | measured |
| runtime cap | 12 h (24 h on Pro+ with enough units) | Colab FAQ |
| balance | 599.2 units | measured |

What binds at ~16 messages/s is **not yet separated**: 16 msg/s is ~12.6 MB/s of GRIB per runtime (far below the 83 MB/s the plain HTTP probe reached), so the decode CPU (~125 ms per message
if it is the limit, against ~21 ms on EWC) or the per-request overhead of the virtual-chunk reads could both explain it. The speed does **not** include writing chunks to source.coop.
Cases: pessimistic 12, **central 16 (the measurement)**, optimistic 30 messages/s per runtime.

## 2. How many VMs, and what the 12-hour limit changes

- **VMs at once: 5.** This is the platform's concurrent limit for the account, not a design choice. More VMs would need another account, which the FAQ forbids as a way round limits.
- The 12 h cap does **not** change the number of VMs. It changes how often each is **replaced**: every slot is rebuilt about every 11.25 h
  (12 h less ~10 min bootstrap and a margin), so **~11 runtime creations a day** across the 5 slots.
- Each rebuild also needs a fresh 12 h source.coop credential and a staggered start so the five do not expire together.
- Time is inversely proportional to VMs, and units are unchanged by the number of VMs:

| central case, option A | 1 VM | 2 VMs | 3 VMs | 4 VMs | **5 VMs** |
|---|---|---|---|---|---|
| wall time | 2,576 h (107 d) | 1,288 h (54 d) | 859 h (36 d) | 644 h (27 d) | **515 h (21.5 d)** |
| sessions | 229 | 229 | 229 | 229 | 229 |
| units | 206 | 206 | 206 | 206 | 206 |

## 3. Three things "the dataset" can mean

| | what is stored on source.coop | size | where the bytes live |
|---|---|---|---|
| **C. Global virtual store** | references to GRIB on `gs://` (the stage ② store) | **~17 MB per date → ~17 GB** (all fields, so independent of the channel list) | GCS (US) |
| **A. Global read, box stored** | every message is fetched and decoded as the **full globe** (721×1440); only the 321×261 box, 47 channels, float32 is stored (the EWC product) | **~19.8 TB** (20 GB/date) | source.coop |
| **B. Global realized** | the full 721×1440 grid, 47 channels, float32 | **~245 TB** (251 GB/date) | source.coop |

B's size is A's × 12.39 (global grid points ÷ box points), at the same 0.40 compression ratio as the box **[A]**.
That is ~16× the whole EWC corpus (14.9 TB) in one repository; whether source.coop accepts a repository that size is **unknown** and must be asked first.

## 4. Time and units, 5 standard VMs

**A. Global read and decode, box stored (the EWC product).** The whole globe is read and decoded for every message
(`frisky_daily_dag.py` l.110 and l.401–402: decode, then `.sel()` the box), so the 117 TB read and the decode CPU in this model are global.

| case | msg/s per VM | wall time | days | VM-hours | sessions | units | ≈ USD |
|---|---|---|---|---|---|---|---|
| pessimistic | 12 | 687 h | 28.6 | 3,434 | 305 | 275 | 27 |
| **central (measured)** | **16** | **515 h** | **21.5** | 2,576 | 229 | **206** | **21** |
| optimistic | 30 | 275 h | 11.4 | 1,374 | 122 | 110 | 11 |

The central case is 34% of the current balance. For comparison, EWC at 48 readers would take ~245 h for these 977 dates at 47 channels (~129 h at 96 readers): five Colab runtimes
are about **half as fast as the EWC cluster** at the measured rate. At 39 channels the central case is 427 h and 171 units.

**B. Global realized**

Per message the CPU cost rises because 12× more bytes are compressed (estimated at ~0.75× the speed, since decode dominates), and the write volume rises 12×.
The wall time is the larger of the CPU time and the write time to source.coop.

| case | msg/s per VM | CPU-bound | write-bound (write rate) | wall time | days | VM-hours | sessions | units | ≈ USD |
|---|---|---|---|---|---|---|---|---|---|
| pessimistic | 9 | 916 h | 1,135 h (60 MB/s) | 1,135 h | 47.3 | 5,674 | 504 | 454 | 45 |
| **central** | **12** | 687 h | 538 h (126.5 MB/s) | **687 h** | **28.6** | 3,434 | 305 | **275** | **27** |
| optimistic | 22 | 366 h | 272 h (250 MB/s) | 366 h | 15.3 | 1,832 | 163 | 147 | 15 |

At the measured speed **B is limited by decode CPU in the central case, and by writing to source.coop only in the pessimistic one**; either way it needs weeks and a repository of ~245 TB.

**C. Global virtual store**: 12–19 s per date to read the `.index` files and commit → **~5 h on one machine, 0 compute units**, ~17 GB.
This is the global capture, in the form every consumer already opens (and what the 0p1 run published).

## 4a. Where the bottleneck is: storage, or something else?

Option A, central case (515 h on 5 VMs), by resource:

| resource | demand | capacity | verdict |
|---|---|---|---|
| **read + decode of whole-globe messages** | 148 M messages | 5 runtimes × ~16 msg/s = ~80 msg/s [measured] | **the binding limit**; CPU or request overhead, not yet separated |
| read from GCS | 117 TB ≈ 63 MB/s aggregate ≈ 12.6 MB/s per VM | 83 MB/s per VM by plain HTTP [measured] | about 15% of what the VM can pull |
| GCS request rate | ~80 messages/s | ~5,000 reads/s per bucket [docs] | ~2% |
| write to source.coop | 19.8 TB ≈ 43 h at 126.5 MB/s | the run is 515 h long | ~8% busy, **not the limit** |
| Colab VM disk | streamed, nothing kept | ~226 GB free | not a constraint |

So in A the **storage is not the bottleneck**: the stored result is about 6× smaller than what is read, and the writes take under a tenth of the run.
The cost is the **read-and-decode of the full globe for every message**, now measured at ~16 messages/s per runtime.
Finding out whether CPU or per-request overhead binds is the next measurement; if it is request overhead, larger reads or more threads per runtime could move it.

## 5. One daily date

~152 k messages: **~32 min on 5 VMs, or ~2.6 h on 1 VM, ≈ 0.21 units either way (~$0.02)**, in option A, read + decode only; writing the chunks adds to it.
The daily routine is still small against the balance.

## 6. What would change these numbers

| unknown | effect | how to settle it |
|---|---|---|
| **which resource limits ~16 msg/s per runtime** (decode CPU, or per-request overhead) | could be worth up to 2–3× | profile one runtime: CPU use while reading; vary threads and read size |
| write cost: compress and upload ~160 MB per task to source.coop from a US runtime | adds time not in the measured 16 msg/s | the first full date |
| source.coop repository size and rate limits | may rule out B | ask source.coop |
| Colab capacity and creation limits over days | extra rebuild time, possible refusals (the 6th runtime was refused; `Service Unavailable` after ~15 creations in an hour) | a one-week pilot of one season |
| 12 h cap behaviour (the soak ran 3 h) | rotation overhead | a 13 h test |
| start date: every channel exists from 2024-03-06 | 5 dates fewer (972), about 0.5% less | decide |
| `tcw` exists only from 2024-10-25 | a NaN channel for 233 dates | decide whether to keep it as partial |
| 2025-02-12 step 216 missing on GCS | one date needs an `s3://` fallback | reference builder change |

## 7. Recommendation

1. Publish **C** (the global virtual store): hours, no units, ~17 GB.
2. If a global realized copy is truly required, take it by **season or by variable subset** rather than all 245 TB, and ask source.coop about the size first.
3. Do **A** (global read, box stored) on 5 standard VMs only after the first full date has been timed: at the measured speed it is ~3 weeks and ~200 units, and EWC is faster for the same work.
4. Profile the limit (CPU or request overhead) before scaling: it decides whether Colab is worth using for the backfill, or only for daily dates.
