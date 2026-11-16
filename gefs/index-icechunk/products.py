"""GEFS products on s3://noaa-gefs-pds that the template-free builder knows.

This MIRRORS gefs/grids.py and extends it with the pre-v12 era. gefs/grids.py
is imported (its LON_ORIGIN / LAT_ORIGIN and its v12 0.25 deg grid are reused,
never retyped); the v11 1.0 deg grid is added here only because this folder was
written without touching files outside it. Folding the `GRIDS["1p00"]`,
`ERAS["v11"]` and `ERA_BOUNDS["v11"]` entries below into gefs/grids.py is a
copy-paste follow-up.

One product = one Icechunk group `{grid}/{run}z`, the group naming of
gefs/build_gefs_icechunk.py (`0p25/00z`).

  product   era  grid  bucket layout (checked 2026-11-16)                     dates
  -------   ---  ----  -----------------------------------------------------  ---------------------
  v11-1p00  v11  1p00  gefs.{d}/{r}/pgrb2a/{m}.t{r}z.pgrb2af{hh}  hh=%02d       20180727 .. 20200922
  v12-0p25s v12  0p25  gefs.{d}/{r}/atmos/pgrb2sp25/{m}.t{r}z.pgrb2s.0p25.f%03d 20200923 ..

v11 facts, read off the bucket for 20190315/00 (not assumed):
  * only pgrb2a (1.0 deg, 85 records/step) and pgrb2b exist -- no 0.5 or 0.25
    deg product. pgrb2a is the v11 counterpart of v12 pgrb2sp25 ("primary"
    fields) and the only one with the surface fields the v12 store carries.
  * 21 members: gec00 (control, idx says `ENS=low-res ctl`) + gep01..gep20.
  * steps f00..f384 every 6 h (65) plus a separate `anl` file (not ingested:
    the v12 store has no analysis either; f00 is step 0).
  * Before 20180727 the same files sit flat in gefs.{d}/{r}/ named f000 (3
    digits); not supported here (bisected boundary: flat 20180726, subdir 20180727).
  * 20200923 and 20200924 carry BOTH pgrb2a (v11, parallel run) and atmos/ (v12);
    from 20200925 only atmos/. era_for() gives v12 from 20200923.
"""
from __future__ import annotations

import struct
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))   # gefs/
import grids as G  # noqa: E402  -- the single source of truth for v12 + origins

BUCKET = "noaa-gefs-pds"
S3_PREFIX = f"s3://{BUCKET}/"
HTTP_PREFIX = f"https://{BUCKET}.s3.amazonaws.com/"
REGION = "us-east-1"

# Grids. 0p25 is gefs/grids.py's; 1p00 is new (Section 3 of 20190315 gep01 f06
# decoded: Ni 360 Nj 181 Di=Dj 1.0, La1 90 La2 -90, Lo1 0 Lo2 359, scan 0).
GRIDS = dict(G.GRIDS)
GRIDS["1p00"] = dict(ny=181, nx=360, dlat=1.0, dlon=1.0)

ERA_BOUNDS = {"v11": (("20180727", 0), ("20200922", 18))} | dict(G.ERA_BOUNDS)

PRODUCTS = {
    "v11-1p00": dict(
        era="v11", grid="1p00",
        key="gefs.{date}/{run}/pgrb2a/{member}.t{run}z.pgrb2af{step:02d}",
        list_prefix="gefs.{date}/{run}/pgrb2a/",
        members=("gec00",) + tuple(f"gep{i:02d}" for i in range(1, 21)),
        steps=tuple(range(0, 385, 6)),
        levels=(10, 50, 100, 200, 250, 300, 400, 500, 700, 850, 925, 1000),
    ),
    "v12-0p25s": dict(
        era="v12", grid="0p25",
        key="gefs.{date}/{run}/atmos/pgrb2sp25/{member}.t{run}z.pgrb2s.0p25.f{step:03d}",
        list_prefix="gefs.{date}/{run}/atmos/pgrb2sp25/",
        members=G.MEMBERS_PUBLISHED,          # gec00 + gep01..gep30
        steps=tuple(int(s) for s in G.STEPS),  # 0..240 by 3
        levels=(),
    ),
}
PRODUCT_OF_ERA = {"v11": "v11-1p00", "v12": "v12-0p25s"}


def era_for(date: str, run="00") -> str:
    k = (str(date), int(str(run)))
    for name, (lo, hi) in ERA_BOUNDS.items():
        if (lo is None or k >= lo) and (hi is None or k <= hi):
            return name
    raise KeyError(f"{date} {run}z is outside every known GEFS era "
                   f"(pgrb2a subdir layout begins 20180727)")


def product_for(date: str, run="00") -> str:
    return PRODUCT_OF_ERA[era_for(date, run)]


def group_of(product: str, run: str) -> str:
    return f"{PRODUCTS[product]['grid']}/{run}z"


def member_number(member: str) -> int:
    """gec00 -> 0, gepNN -> NN (ECMWF convention: number 0 is the control)."""
    return int(member[3:])


def latitudes(grid: str) -> np.ndarray:
    g = GRIDS[grid]
    return np.linspace(G.LAT_ORIGIN, G.LAT_ORIGIN - (g["ny"] - 1) * g["dlat"],
                       g["ny"], dtype="float64")


def longitudes(grid: str) -> np.ndarray:
    g = GRIDS[grid]
    return G.LON_ORIGIN + np.arange(g["nx"], dtype="float64") * g["dlon"]


# ---------------------------------------------------------------------------
# wgrib2 .idx level text -> (typeOfLevel, level). Anything unknown raises: a
# record is never dropped silently.
# ---------------------------------------------------------------------------
_FIXED_LEVELS = {
    "surface": "surface", "mean sea level": "meanSea",
    "entire atmosphere (considered as a single layer)": "atmosphereSingleLayer",
    "entire atmosphere": "atmosphere", "top of atmosphere": "nominalTop",
    "cloud ceiling": "cloudCeiling",
}
LAYER_TYPES = ("depthBelowLandLayer", "pressureFromGroundLayer", "heightAboveGroundLayer")


def parse_level(text: str):
    """('500 mb') -> ('isobaricInhPa', 500.0); ('surface') -> ('surface', None)."""
    t = text.strip()
    if t in _FIXED_LEVELS:
        return _FIXED_LEVELS[t], None
    if t.endswith(" mb above ground"):
        return "pressureFromGroundLayer", t[:-len(" mb above ground")]
    if t.endswith(" m below ground"):
        return "depthBelowLandLayer", t[:-len(" m below ground")]
    if t.endswith(" m above ground"):
        v = t[:-len(" m above ground")]
        return ("heightAboveGroundLayer", v) if "-" in v else ("heightAboveGround", float(v))
    if t.endswith(" mb"):
        return "isobaricInhPa", float(t[:-3])
    raise ValueError(f"unknown .idx level {text!r} -- add it to products.parse_level")


# (wgrib2 abbrev, typeOfLevel[, level]) -> zarr array name. Names are the
# cfgrib shortNames gefs/build_gefs_icechunk.py's store uses (t2m, tp, u10,
# sulwrf_surface, gh ...), so a v12 group built here has the published store's
# names. Layer fields the old builder skipped get an explicit _{typeOfLevel}
# suffix, so `cape` always means surface CAPE in every group.
NAMES = {
    ("HGT", "isobaricInhPa"): "gh", ("TMP", "isobaricInhPa"): "t",
    ("RH", "isobaricInhPa"): "r", ("UGRD", "isobaricInhPa"): "u",
    ("VGRD", "isobaricInhPa"): "v", ("VVEL", "isobaricInhPa"): "w",
    ("HGT", "surface"): "orog", ("HGT", "cloudCeiling"): "gh",
    ("PRES", "surface"): "sp", ("PRMSL", "meanSea"): "prmsl", ("MSLET", "meanSea"): "mslet",
    ("TMP", "heightAboveGround", 2.0): "t2m", ("RH", "heightAboveGround", 2.0): "r2",
    ("DPT", "heightAboveGround", 2.0): "d2m",
    ("TMAX", "heightAboveGround", 2.0): "tmax", ("TMIN", "heightAboveGround", 2.0): "tmin",
    ("UGRD", "heightAboveGround", 10.0): "u10", ("VGRD", "heightAboveGround", 10.0): "v10",
    ("TSOIL", "depthBelowLandLayer"): "st_depthBelowLandLayer",
    ("SOILW", "depthBelowLandLayer"): "soilw_depthBelowLandLayer",
    ("WEASD", "surface"): "sdwe", ("SNOD", "surface"): "sde", ("ICETK", "surface"): "sithick",
    ("APCP", "surface"): "tp", ("CSNOW", "surface"): "csnow", ("CICEP", "surface"): "cicep",
    ("CFRZR", "surface"): "cfrzr", ("CRAIN", "surface"): "crain", ("CPOFP", "surface"): "cpofp",
    ("LHTFL", "surface"): "avg_slhtf", ("SHTFL", "surface"): "avg_ishf",
    ("PWAT", "atmosphereSingleLayer"): "pwat", ("TCDC", "atmosphere"): "tcc",
    ("DSWRF", "surface"): "sdswrf", ("DLWRF", "surface"): "sdlwrf",
    ("USWRF", "surface"): "suswrf", ("ULWRF", "surface"): "sulwrf_surface",
    ("ULWRF", "nominalTop"): "sulwrf_nominalTop",
    ("CAPE", "surface"): "cape", ("CIN", "surface"): "cin",
    ("CAPE", "pressureFromGroundLayer"): "cape_pressureFromGroundLayer",
    ("CIN", "pressureFromGroundLayer"): "cin_pressureFromGroundLayer",
    ("HLCY", "heightAboveGroundLayer"): "hlcy_heightAboveGroundLayer",
    ("VIS", "surface"): "vis", ("GUST", "surface"): "gust",
}


def array_name(abbrev: str, tol: str, level) -> tuple[str, bool]:
    """(name, known). Unknown fields get a deterministic fallback name."""
    for k in ((abbrev, tol, level), (abbrev, tol)):
        if k in NAMES:
            return NAMES[k], True
    lev = "" if level is None or tol == "isobaricInhPa" else f"{level:g}".replace("-", "_")
    return f"{abbrev.lower()}_{tol}{lev}", False


# ---------------------------------------------------------------------------
# GRIB2 Section 3 (template 3.0) of one message -- the grid a message really
# carries, read from its bytes (as gefs/grids.verify does).
# ---------------------------------------------------------------------------
def grid_header(msg: bytes) -> dict:
    assert msg[:4] == b"GRIB", f"not a GRIB message: {msg[:4]!r}"
    p, sec3 = 16, None
    while p < len(msg) and msg[p:p + 4] != b"7777":
        ln = struct.unpack(">I", msg[p:p + 4])[0]
        if msg[p + 4] == 3:
            sec3 = msg[p:p + ln]
            break
        p += ln
    assert sec3 is not None, "no Section 3"

    def u4(o):
        return struct.unpack(">I", sec3[o - 1:o + 3])[0]

    def s4(o):
        v = u4(o)
        return -(v & 0x7FFFFFFF) if v & 0x80000000 else v

    return dict(template=struct.unpack(">H", sec3[12:14])[0], Ni=u4(31), Nj=u4(35),
                La1=s4(47) / 1e6, Lo1=s4(51) / 1e6, La2=s4(56) / 1e6, Lo2=s4(60) / 1e6,
                Di=u4(64) / 1e6, Dj=u4(68) / 1e6, scanning_mode=sec3[71])


def check_grid_header(hdr: dict, grid: str) -> list[str]:
    """Mismatches between a message's Section 3 and the grid table ([] = ok)."""
    g, lat, lon = GRIDS[grid], latitudes(grid), longitudes(grid)
    want = dict(template=0, Ni=g["nx"], Nj=g["ny"], La1=lat[0], La2=lat[-1],
                Lo1=lon[0], Lo2=lon[-1], Di=g["dlon"], Dj=g["dlat"], scanning_mode=0)
    return [f"{k}: grib {hdr[k]} != table {v}" for k, v in want.items()
            if abs(float(hdr[k]) - float(v)) > 1e-6]


def _self_check():
    for name, g in GRIDS.items():
        lat, lon = latitudes(name), longitudes(name)
        assert lat.shape == (g["ny"],) and lon.shape == (g["nx"],)
        assert lat[0] == 90.0 and lat[-1] == -90.0
        assert lon[0] == 0.0 and abs(lon[-1] - (360 - g["dlon"])) < 1e-9
    assert era_for("20190315") == "v11" and era_for("20200923") == "v12"
    assert len(PRODUCTS["v11-1p00"]["steps"]) == 65


_self_check()
