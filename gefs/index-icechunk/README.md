# GEFS: `.idx` on AWS → virtual Icechunk store, no template

This folder builds a **virtual Icechunk store** of NOAA GEFS straight from the
wgrib2 `.idx` files on `s3://noaa-gefs-pds`. It needs no template, no stage-1
mapping parquets, no per-member pars and no `scan_grib`. The builder reads no
GRIB bytes at all. It follows the ECMWF builder in
`ecmwf/gcs-source/index_to_icechunk.py` (README §1, "Why no template is
needed").

| File | Role |
|---|---|
| `gefs_index_to_icechunk.py` | `.idx` (HTTPS) → refs → virtual Icechunk store; built-in `--verify N` read-back |
| `test_gefs_virtual_store.py` | test routine: structure, bit-for-bit bytes, old-store comparison; exits non-zero on any FAIL |
| `products.py` | product/era/grid table. Mirrors and extends `gefs/grids.py` (adds v11, 1.0°) and imports its origins and v12 grid |

Status (2026-11-16): 2019-03-15 00z built (all 21 members × 65 steps) and
tested: 29 PASS, 0 FAIL, 1 SKIP (§5). A v12 date (2024-03-01) built the same way
is bit-identical to the published template-built store.

---

## 1. How it works

For each (date, run):

1. **One S3 LIST** of the product directory (anonymous ListObjectsV2 over HTTPS).
   This shows which GRIB/`.idx` files exist and gives each object's size.
2. **One GET per GRIB file's `.idx`** (32 threads). Lines look like
   `57:3009772:d=2019031500:PRES:surface:6 hour fcst:ENS=+1`, i.e.
   record : start byte : date : var : level : time : ens.
   - message length = next record's start − this record's start
   - the last record's length = object size (from the LIST) − its start. No HEAD
     requests are needed.
   - sub-records (`3.1:`) are refused, so one chunk is always one decodable field.
3. **Each record becomes a reference** `(s3://noaa-gefs-pds/<file>, offset,
   length)`, keyed by (member, step, name, level).
   - name comes from the `products.NAMES` table (wgrib2 abbrev + level type →
     cfgrib shortName)
   - level is the hPa value for pressure-level fields
   - the builder aborts on duplicate keys, a name that stands for two fields, or
     an unknown level type. A record is never dropped silently.
4. **References are written as virtual chunks**, one GRIB message per chunk,
   using the gribberish Zarr v3 codec. They go into group `{grid}/{run}z`, with
   axes from `products.py`. One commit per date; `time` is the append
   dimension, with manifest splitting of 1 date per shard. Running again with
   the same `--store` and a new date grows the time axis.
5. **Virtual chunk container:** `s3://noaa-gefs-pds/` (anonymous S3,
   `us-east-1`) is registered at creation. Readers authorize it with
   `icechunk.s3_anonymous_credentials()`.

Store schema:

```
{grid}/{run}z/
  sfc var  (time, number, step, latitude, longitude)                 chunk (1,1,1,ny,nx)
  pl var   (time, number, step, isobaricInhPa, latitude, longitude)  chunk (1,1,1,1,ny,nx)
  number   0 = control gec00, N = gepNN
  step     the product's full axis; --max-step/--members only limit what is written
  latitude 90 → -90, longitude 0 → 360-d (GEFS scans from 0°E, gefs/grids.py)
```

## 2. How it differs from the old (template) method

| | old: `gefs/build_gefs_icechunk.py` (+ lithops stage 1-3) | new: this folder |
|---|---|---|
| inputs | template `gik-fmrc-gefs-20241112.tar.gz` (2,430 mapping parquets) + deflated zstore, then 30 per-member pars per date on GCS | `.idx` files only |
| work per date | stage 2 merges fresh `.idx` with the template mapping; stage 3 writes pars; the builder parses the pars (`ast.literal_eval` of a kerchunk dict) | 1 LIST + 1 GET per GRIB file |
| products | v12 `pgrb2sp25` (0.25°) only | v12 `pgrb2sp25` and v11 `pgrb2a` (1.0°); add a product with one table entry |
| control | omitted (`number` = 1..30) | included as `number=0` |
| fields | surface 2-D fields only. Layered fields (soil, CAPE/CIN 180-0 mb, helicity) were dropped as template stubs | every `.idx` record. Layered fields get a `_{typeOfLevel}` suffix |
| axes | `gefs/grids.py` | the same, via `products.py` |

Array names in a v12 group are the published store's names. All 34 old names
appear unchanged (§5c). The new store adds
`cape/cin_pressureFromGroundLayer`, `hlcy_heightAboveGroundLayer`,
`st/soilw_depthBelowLandLayer`.

## 3. Products and eras (checked on the bucket, 2026-11-16)

| product | era | dates | layout | members | steps | grid |
|---|---|---|---|---|---|---|
| `v11-1p00` | v11 | 2018-07-27 .. 2020-09-22 | `gefs.{d}/{r}/pgrb2a/{m}.t{r}z.pgrb2af{hh}` (`%02d`: f00..f96, f102..f384) | gec00 + gep01..20 (21) | 0..384 h every 6 h (65) | 1.0°, 181 × 360 |
| `v12-0p25s` | v12 | 2020-09-23 .. | `gefs.{d}/{r}/atmos/pgrb2sp25/{m}.t{r}z.pgrb2s.0p25.f%03d` | gec00 + gep01..30 (31) | 0..240 h every 3 h (81) | 0.25°, 721 × 1440 |

What `gefs.20190315/00/` holds:

- **Directories:** only `pgrb2a/` (1.0°, 85 records per step; 5.8 GB per run)
  and `pgrb2b/` (secondary fields, 31.6 GB). There is no 0.5° or 0.25° product
  in v11.
- **Why `pgrb2a`:** the existing stores use v12 `pgrb2sp25` (0.25°, "primary"
  surface fields) from 2020-09-23 on. `pgrb2a` is the closest v11 equivalent,
  and it holds the same surface fields plus 12 pressure levels.
- **Grid:** Section 3 decoded from the bytes gives Ni 360, Nj 181, Di = Dj = 1.0,
  La1 90, Lo1 0, scan mode 0. It has the same 0°E origin as v12.
- **Analysis:** a separate `anl` file exists per member. It is not ingested: the
  v12 store has no analysis either, and `f00` is step 0.

## 4. Commands

The commands below use the existing environment `~/venvs/realvenv/bin/python`
(icechunk 2.1.1, zarr 3.2.1, gribberish 1.6.0). No pyarrow is needed.

```bash
cd gefs/index-icechunk
S=/tmp/.../scratchpad/gefs-test

# build one date (all members, all steps), then read 24 chunks back
python gefs_index_to_icechunk.py --date 20190315 --run 00 --store $S/gefs-v11-20190315 --verify 24
# grow the time axis
python gefs_index_to_icechunk.py --date 20190316 --run 00 --store $S/gefs-v11-20190315
# a subset (schema unchanged, other cells stay NaN)
python gefs_index_to_icechunk.py --date 20190315 --store /tmp/x --members gec00 gep01 --max-step 48
# a v12 date (product picked by era), used for the old-vs-new comparison
python gefs_index_to_icechunk.py --date 20240301 --store $S/gefs-v12-20240301

# test routine
python test_gefs_virtual_store.py --store $S/gefs-v11-20190315 --date 20190315 --n 60 \
    --compare-new-store $S/gefs-v12-20240301 --compare-date 20240301
```

Open a store:

```python
import icechunk, xarray as xr, gribberish.zarr  # noqa: F401
repo = icechunk.Repository.open(
    icechunk.local_filesystem_storage(path),
    authorize_virtual_chunk_access=icechunk.containers_credentials(
        {"s3://noaa-gefs-pds/": icechunk.s3_anonymous_credentials()}))
ds = xr.open_zarr(repo.readonly_session("main").store, group="1p00/00z",
                  consolidated=False, zarr_format=3)
# {'time': 2, 'number': 21, 'step': 65, 'isobaricInhPa': 12, 'latitude': 181, 'longitude': 360}
```

## 5. Results for 2019-03-15 00z

### Build

| | value |
|---|---|
| files read | 1,365 `.idx` (21 members × 65 steps) + 1 LIST; **0 gaps** |
| refs written | **115,752**: 36 variables (30 single-level + 6 on 12 pressure levels: `gh t r u v w`) |
| time | `.idx` read 19.0 s, commit 1.1 s, verify of 24 chunks 17.3 s; **37.9 s wall** in total |
| store size | **2.3 MB** for one date (4.6 MB after adding 2019-03-16: 31.8 s, 115,752 refs) |
| built-in verify | 24/24 chunks equal |

Fields per step, the same for every member, control included:

- `f00`: 71 records. Accumulated and averaged fields (`tp`, `tmax`, `tmin`,
  `c*` precipitation types, fluxes, radiation, `tcc`) have no f00 message, so
  those cells read NaN. The old store does the same for `tp` at f000.
- `f06`..`f384`: 85 records.
- `f204`: 86 records. `orog` (HGT:surface) appears at f00 **and** f204 in every
  member, and nowhere else.
- `tp` is a 6-hour bucket (`0-6`, `6-12`, ... `hour acc`), not a running total.

### Test routine (`test_gefs_virtual_store.py`): 29 PASS, 0 FAIL, 1 SKIP, 195 s

**(a) Structure:**

- Container registered; group attributes say `v11-1p00`.
- Coordinates equal the table: number 0..20, step 0..384 (65), 12 levels,
  lat 181, lon 360.
- The table equals Section 3 of real first-step and last-step messages.
- Variables in the store equal variables in the `.idx` (36). The 18 core
  variables are present.
- All 21 members and 65 steps are present, with no missing files.
- Every one of the **115,752** chunks in the store matches a re-read `.idx`
  record: 0 missing, 0 extra. Each chunk's stored length equals its
  `.idx`-derived length (0 differ).

**(b) Bytes:** **60/60** chunks read through icechunk + zarr equal a direct
HTTPS range read + gribberish decode, bit for bit.

- The sample covers all 36 variables, 20 members and 40 steps, and includes f000
  and f384, the control and gep20, and pressure-level fields.
- In every sample, the decoded message's own metadata agrees with its `.idx`
  line: abbrev, init time, valid time, level in Pa, ENS number, 181 × 360 grid,
  message size.

**(c) Old store:** the published template-built store
(`s3://e4drr-project/forecasts/noaa_gefs_aws_s3_icechunk_vd`, group `0p25/00z`,
opened anonymously in 62 s) covers **2020-09-23..2026-04-15, v12 0.25° only**.

- **SKIP:** it has no 2019-03-15 data and no 1° product, so the 2019 store has
  nothing to compare with.
- **Overlap check instead:** 2024-03-01 00z was built with this builder
  (product `v12-0p25s`: 95,046 refs from 2,511 `.idx` files in 34.9 s, 1.9 MB,
  verify 24/24) and compared with the old store for the same date:
  - all 34 old variable names are present unchanged
  - latitude, longitude and step axes are equal
  - **77/77 fields are bit-identical** across all 34 variables (random member and
    step per variable, plus random extras). This includes `tp` f000, which is
    NaN in both stores.

2019-03-16 was also tested (24 PASS, 0 FAIL, with old-store check skipped).

## 6. Known limits

- **Local stores only.** `--store` is a local directory. Writing to s3:// or gs://
  would need a `resolve_storage` like the ECMWF builder's.
- **v11 before 2018-07-27 is not supported.** Before that date the files sit
  flat in `gefs.{d}/{r}/` with `f000` names. 20200923 and 20200924 hold both v11
  `pgrb2a` and v12 `atmos/`; `era_for` gives v12 there.
- **`pgrb2b` (v11) and `pgrb2bp5`/`pgrb2ap5` (v12) are not wired in.** Each is one
  more `PRODUCTS` entry plus any new `NAMES` keys. Unknown fields get a printed,
  deterministic fallback name; they are never dropped.
- **Only 00z was exercised.** 06/12/18z use the same layout and code path.
- **Appends are sequential.** Appending an earlier date leaves `time` unsorted (a
  note is printed); readers should `sortby("time")`. The build is not
  parallel-safe on one local store, which icechunk warns about.
- **The level axis is a superset.** Pressure-level variables do not exist at
  every level (v11 `t`/`r` have no 300/400 hPa, `gh` none at 400, `w` only
  850 hPa). The missing levels read NaN.
- **gribberish knows no abbreviation for some NCEP fields.** It reports
  `missing` for ULWRF, so that metadata check skips the abbrev for those fields
  only. Bytes are still compared.
- **`products.py` mirrors `gefs/grids.py`.** This work was confined to this
  folder, so the v11 grid/era entries were not added to `gefs/grids.py`. Moving
  them there is a copy-paste.
