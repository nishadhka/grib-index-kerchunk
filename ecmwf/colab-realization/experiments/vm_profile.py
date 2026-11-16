"""Where does the CPU go on a Colab runtime? Run on an IDLE runtime (colab exec -f vm_profile.py). Reads real ECMWF messages, then times each stage alone."""
import os, sys, time, json, urllib.request, concurrent.futures as cf
import numpy as np, gribberish, zarr
from zarr.codecs import BloscCodec, ZstdCodec
from zarr.storage import MemoryStore
U = "https://storage.googleapis.com/ecmwf-open-data/20250603/00z/ifs/0p25/enfo/20250603000000-24h-enfo-ef"
idx = [json.loads(l) for l in urllib.request.urlopen(U + ".index", timeout=60).read().decode().splitlines() if l.strip()]
rows = [r for r in idx if r.get("param") in ("2t", "tp", "msl", "tcwv") and r.get("number") is not None][:16]
def get(r):
    o, n = int(r["_offset"]), int(r["_length"])
    return urllib.request.urlopen(urllib.request.Request(U + ".grib2", headers={"Range": f"bytes={o}-{o+n-1}"}), timeout=60).read()
t = time.perf_counter(); bufs = [get(r) for r in rows]; dt = time.perf_counter() - t
out = {"cpu": [l.split(":")[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")][0], "ncpu": os.cpu_count(),
       "fetch_seq_ms_per_msg": round(dt * 1000 / len(bufs)), "msg_MB": round(np.mean([len(b) for b in bufs]) / 1e6, 2)}
with cf.ThreadPoolExecutor(8) as ex:
    t = time.perf_counter(); list(ex.map(get, rows * 2)); dt = time.perf_counter() - t
out["fetch_8threads_msg_per_s"] = round(len(rows) * 2 / dt, 1); out["fetch_8threads_MBps"] = round(out["fetch_8threads_msg_per_s"] * out["msg_MB"], 1)
def dec(b): return gribberish.parse_grib_array(b, 0)
ts = []
for b in bufs * 2:
    t = time.perf_counter(); a = dec(b); ts.append(time.perf_counter() - t)
out["decode_ms_median"] = round(np.median(ts) * 1000, 1)
t = time.perf_counter(); f32 = [np.ascontiguousarray(np.asarray(dec(b)).reshape(721, 1440), dtype=np.float32) for b in bufs]; out["decode+cast_ms"] = round((time.perf_counter() - t) * 1000 / len(bufs), 1)
for nt in (1, 2, 4):                                     # does decoding scale across threads (GIL released)?
    with cf.ThreadPoolExecutor(nt) as ex:
        t = time.perf_counter(); list(ex.map(dec, bufs * 3)); dt = time.perf_counter() - t
    out[f"decode_{nt}thr_msg_per_s"] = round(len(bufs) * 3 / dt, 1)
t = time.perf_counter(); blk = np.stack((f32 * 4)[:51]); out["stack_51_ms"] = round((time.perf_counter() - t) * 1000)
for name, comp in (("blosc_zstd3_shuffle", BloscCodec(cname="zstd", clevel=3, shuffle="shuffle")), ("blosc_zstd1_shuffle", BloscCodec(cname="zstd", clevel=1, shuffle="shuffle")), ("blosc_lz4_shuffle", BloscCodec(cname="lz4", clevel=5, shuffle="shuffle")), ("zstd1_noshuffle", ZstdCodec(level=1))):
    st = MemoryStore(); a = zarr.create_array(st, name="a", shape=blk.shape, chunks=(51, 181, 360), dtype="float32", compressors=comp, fill_value=np.float32("nan"), zarr_format=3)
    t = time.perf_counter(); a[:] = blk; dt = time.perf_counter() - t
    n = sum(len(v) for k, v in st._store_dict.items() if "/c/" in k)
    out[name] = {"ms_per_msg": round(dt * 1000 / 51, 1), "stored_over_raw": round(n / blk.nbytes, 3)}
print(json.dumps(out, indent=1))
