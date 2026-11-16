# The variable list, and whether dynamical.org can carry part of it

Written 2026-11-03. **Document only: nothing here has been realized.** Availability was checked against the **real `.index` files on
`gs://ecmwf-open-data`** for three dates (2024-03-15, 2025-05-15, 2026-10-21), plus a bisection for the start dates; the dynamical.org
variables come from its catalogue page and from `crma/DYNAMICAL_ENS_HYBRID.md`.

## 1. The current 39 channels

From `ewc-realization/frisky_daily_dag.py` (`CHANNELS`). **`d2m` (GRIB `2d`) is already channel 39**, added last; it exists from 2024-03-06.

| group | channels |
|---|---|
| surface (10) | `tp` `tcwv` `msl` `sp` `ro` `t2m` `skt` `u10` `v10` `lsm` |
| winds (10) | `u`/`v` at 925, 850, 700, 500, 200 |
| humidity (6) | `q` 925, 850, 700, 500; `r` 850, 700 |
| temperature, height (4) | `t` 850, 700, 500; `gh500` |
| vorticity, divergence (6) | `vo` 850, 700, 500; `d` 850, 700, 200 |
| convection (2) | `w700`, `cape` (stored under one name; `cape` before 2024-11-13, `mucape` after) |
| dew point (1) | `d2m` |

## 2. What was asked for, and what the archive can supply

Verified in the index files (pressure levels in 49r1: 50, 100, 150, 200, 250, 300, 400, 500, 600, 700, 850, 925, 1000; 50r1 adds 10).

| requested | in the 39? | available in the archive? | how |
|---|---|---|---|
| U, V at 500, 850, 200 hPa | yes | yes | already realized |
| RH at 700 hPa | yes (`r700`) | yes | already realized |
| `d2m` | **yes, channel 39** | from 2024-03-06 | already realized |
| **RH at 800 hPa** | no | **No: there is no 800 hPa level in any era** | use `r850` and `r700`; interpolate in log-pressure if 800 is wanted |
| **Vertical velocity at 925, 850, 500 hPa** | only `w700` | **yes**, `w` on all levels, whole period | **new channels** `w925`, `w850`, `w500` |
| **OLR** | no | yes, as `ttr` (top net thermal radiation, accumulated from the start of the forecast), from 2024-03-06 | **new channel** `ttr`; OLR = −Δ`ttr`/Δt in post-processing |
| **SST** | no | **No: there is no `sst` parameter in any era** | `skt` (already in the 39) over ocean points is the nearest proxy; `st`/`sot` are soil |
| **K-index** | no | derived | from `t850`, `t700`, `t500` and dew points computed from `t` and `r` (or `q`) at 850 and 700: needs **no new read** |
| **Wet-bulb potential temperature** | surface wet-bulb only (derived) | derived | from `t850`, `q850` (or `r850`) and pressure: **no new read** |

K-index, for reference: K = (T850 − T500) + Td850 − (T700 − Td700), in °C.

## 3. The 14 cGAN fields (`cGAN_tutorial/ifs-0p1-gik/README.md`, ~line 103)

| cGAN field | in the 39? | archive for 2024-03 → 2026-11 |
|---|---|---|
| `cape` (`mucape` from 2024-11-13) | yes | yes |
| `tp`, `sp`, `tcwv`, `t2m` | yes | yes |
| `u700`, `v700` | yes | yes |
| `ssr` | **no** | **yes**, from 2024-03-06 (verified: absent 2024-03-05, present 2024-03-06) |
| `tcw` | **no** | **only from 2024-10-25** (verified by bisection; absent on 2024-03-15) |
| `cp`, `mcc`, `tciw`, `tclw`, `tcrw` | **no** | **only from 2026-10-21 00z** (verified: absent on 2025-05-15, present on 2026-10-21; `cp` and `tciw` bisected to 2026-10-21; 06z began 2026-10-20) |

So 7 of the 14 are already in the 39, one more (`ssr`) is fully available, `tcw` is partial, and **five cannot be back-filled** (they exist only for the last few days).

## 4. The new channel count

| step | channels | note |
|---|---|---|
| current | **39** | includes `d2m`, `r850`, `r700` (RH at 850 and 700 are already in, so none are added) |
| + `w925`, `w850`, `w500` | 42 | whole period |
| + `ttr`, `ssr` | 44 | from 2024-03-06, which is also the first date with all 39 |
| + `tcw` | 45 | NaN for 2024-03-06 → 2024-10-24 (233 dates), real afterwards |
| + `t200`, `t300` | **47** | whole period (verified: 51 members at both levels on 2024-03-06, 2024-03-15 and 2025-05-15). Needed by the cyclone tracker's warm-core test: the corpus has `t500`, `t700`, `t850` but no temperature at 200 or 300 hPa |
| **backfill total** | **47** | |
| + `cp`, `mcc`, `tciw`, `tclw`, `tcrw` | 52 | **forward only, from 2026-10-21**; not a backfill |

Derived from these, with no extra reads: K-index, wet-bulb potential temperature, OLR (de-accumulated `ttr`), and an SST proxy from `skt`.

Effect on the Colab plan (`scale_estimate.py`, 5 standard VMs, 977 dates, **central** case = the measured ~16 messages/s per runtime, global read and decode, box stored):

| channels | messages | GRIB read | stored | wall time | units |
|---|---|---|---|---|---|
| 39 | 123 M | 97 TB | 16.4 TB | 427 h (17.8 d) | 171 |
| **47** | 148 M | 117 TB | 19.8 TB | **515 h (21.5 d)** | **206** |
| 38 (47 minus the 9 dynamical overlaps) | 120 M | 95 TB | 16.0 TB | 416 h (17.4 d) | 167 |

Pessimistic and optimistic cases are in `verify/scale_estimate_*ch_output.txt` (47 channels: 687 h and 275 units, to 275 h and 110 units). Going from 39 to 47 channels costs about **+20% time and units**.
The cost is dominated by decoding the whole globe per message, so each added channel costs the same whether it is a pressure level or a surface field.

## 5. dynamical.org: what it holds

[`ecmwf-ifs-ens-forecast-15-day-0-25-degree`](https://dynamical.org/catalog/ecmwf-ifs-ens-forecast-15-day-0-25-degree/): global 0.25°, 51 members, **00 UTC only**,
`init_time` from **2024-04-01** to present, `lead_time` 0–360 h (3-hourly to 144 h, then 6-hourly), CC BY 4.0, Zarr in Icechunk (read anonymously, STAC asset `icechunk-https`;
`crma/DYNAMICAL_ENS_HYBRID.md` records `s3://dynamical-ecmwf-ifs-ens/…`, `us-west-2`). Chunks are 1 init × 85 leads × 51 members × 32×32 points, so a box read touches few chunks.
The old `data.dynamical.org` access ended 2026-09-30.

Its **19 variables**: `temperature_2m`, `dew_point_temperature_2m`, `precipitation_surface` (rate), `pressure_surface`, `pressure_reduced_to_mean_sea_level`,
`wind_u_10m`, `wind_v_10m`, `wind_u_100m`, `wind_v_100m`, `wind_gust_10m`, `total_cloud_cover_atmosphere`, `temperature_850hpa`, `temperature_925hpa`,
`geopotential_height_500hpa`, `geopotential_height_850hpa`, `geopotential_height_925hpa`, `downward_short_wave_radiation_flux_surface`,
`downward_long_wave_radiation_flux_surface`, `categorical_precipitation_type_surface`.

### Overlap with the variable list

| | channels |
|---|---|
| **in the 39 and in dynamical.org (9)** | `tp` (as a rate), `msl`, `sp`, `t2m`, `u10`, `v10`, `t850`, `gh500`, `d2m` |
| **in the 39, not in dynamical.org (30)** | all winds aloft, `q`, `r`, `vo`, `d`, `t700`, `t500`, `w700`, `cape`, `tcwv`, `ro`, `skt`, `lsm` |
| **in the new 6, in dynamical.org** | **none** (`w925`, `w850`, `w500`, `ttr`, `ssr`, `tcw` are all absent) |
| in dynamical.org, in neither list | `t925`, `gh850`, `gh925`, `u100`/`v100`, 10 m gust, total cloud cover, surface downward SW/LW, precipitation type |

Of the user's requested items, dynamical.org supplies none beyond `d2m` and the winds at 10 m/100 m: no winds aloft, no `w`, no humidity aloft, no radiation at the top of the atmosphere.

## 6. Is it rational to use it for part of the run?

| use | verdict |
|---|---|
| **Replace the realization of the 9 overlapping channels** | **Not worth it.** It saves 9 of 47 channels (about 19%: **~99 h and ~39 units** on the Colab plan at the measured speed), but adds a second store to open and align, a gap (**dynamical.org starts 2024-04-01, so 2024-03-06 → 03-31, 26 dates, are not covered**), unit changes (°C against K; a precipitation *rate* against accumulated `tp`), and a dependency on a third party. The 9 channels would still be needed for those 26 dates |
| **Independent cross-check of the 9 shared channels** | **Yes, worth doing.** Reading it anonymously costs nothing and catches a silent realization fault (the "dates committed with holes" class in `REALIZATION_COST.md` §4) |
| **Days 11–15 lead** | **Yes, for the two nodes it covers** (precipitation and surface humidity): it reaches 15 days where the realization stops at 10 |
| **Supplying the new variables** | **No.** It carries none of them |
| **Fallback while S3 throttles** | Marginal now that GCS is the source and returns no errors |

Where the new variables come from is therefore settled: the **full virtual Icechunk store** (59 variables in 49r1, 54 in 50r1, and the `.index` of every date), not dynamical.org.

## 7. One real date (specified, **not run**: waiting for your approval)

Proposed test, so the 30–90 msg/s range in the model becomes a measurement:

| item | proposal |
|---|---|
| date | **2025-06-02 00z** (49r1, 13 levels, `tcw` present, nothing special about the day); check it is complete first with `verify_gcs_source.py` |
| channels | the final list (47 if approved) |
| references | `../gcs-source/index_to_icechunk.py --date 20250602 --run 00` (about 20 s), then `--verify 12` |
| workers | **1 standard Colab VM** (0.08 units/hr) plus a local scheduler, then the same on 2 VMs to check scaling; stopped immediately afterwards |
| sink | **a scratch prefix, not a published store**: first local disk or GCS, then one write of the same blocks to a `_scratch/` prefix on source.coop |
| measured | wall time, msg/s per VM, CPU per message, decode time against read time, write MB/s to source.coop, retries, memory, units used |
| expected cost | well under 1 unit |
| not changed | nothing is committed to the published stores; the existing `COLAB-FINDINGS` limits still apply |

**Decisions needed from you before it runs:** (1) the final channel list (47, or a different set); (2) the test date; (3) the test sink; (4) how the source.coop credentials reach the workers
([`05_SOURCE_COOP_CLI.md`](05_SOURCE_COOP_CLI.md) §5).
