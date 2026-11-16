"""Second verification: is the ECMWF IFS ENS open data still on gs://ecmwf-open-data, in the US?

Checks, all anonymous and read-only (LIST requests plus one bucket-metadata GET):

1. bucket location / storage class / billing mode (is it still a US bucket, not requester-pays);
2. every 00z date from --start to --end has the ENS 0p25 `enfo` objects on GCS, and the
   per-date object count and byte total is consistent with the other dates of the same era;
3. a sample of dates (every --aws-every-th, plus every date that looks odd on GCS) is compared
   key-by-key and size-by-size against s3://ecmwf-forecasts (eu-central-1).

Writes verify/gcs_coverage.csv, verify/aws_vs_gcs.csv and verify/summary.json next to this file.
Usage: python verify_gcs_source.py --start 2024-03-01 --end 2026-11-02 [--aws-every 15]
"""
import argparse, csv, datetime as dt, json, os, re, statistics, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "verify")
GCS_META = "https://storage.googleapis.com/storage/v1/b/ecmwf-open-data"
GCS_LIST = GCS_META + "/o"
AWS = "https://ecmwf-forecasts.s3.eu-central-1.amazonaws.com/"


def get(url, tries=4):
    for i in range(tries):
        try:
            return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "colab-realization-verify"}), timeout=60).read()
        except Exception:
            if i == tries - 1:
                raise
            import time; time.sleep(1 + 2 * i)


def gcs_list(prefix):
    items, tok = {}, None
    while True:
        q = {"prefix": prefix, "maxResults": 1000, "fields": "nextPageToken,items(name,size)"}
        if tok:
            q["pageToken"] = tok
        j = json.loads(get(GCS_LIST + "?" + urllib.parse.urlencode(q)))
        for o in j.get("items", []):
            items[o["name"]] = int(o["size"])
        tok = j.get("nextPageToken")
        if not tok:
            return items


def aws_list(prefix):
    items, tok = {}, None
    while True:
        q = {"list-type": 2, "prefix": prefix, "max-keys": 1000}
        if tok:
            q["continuation-token"] = tok
        x = get(AWS + "?" + urllib.parse.urlencode(q)).decode()
        for k, s in re.findall(r"<Key>([^<]+)</Key>.*?<Size>(\d+)</Size>", x, flags=re.S):
            items[k] = int(s)
        m = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", x)
        tok = m.group(1) if m else None
        if not tok:
            return items


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2024-03-01")
    ap.add_argument("--end", default=dt.date.today().isoformat())
    ap.add_argument("--run", default="00")
    ap.add_argument("--aws-every", type=int, default=15)
    ap.add_argument("--threads", type=int, default=6)
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)

    meta = json.loads(get(GCS_META + "?fields=name,location,locationType,storageClass,timeCreated,updated,billing"))
    print("bucket:", meta)

    d0, d1 = dt.date.fromisoformat(a.start), dt.date.fromisoformat(a.end)
    dates = [(d0 + dt.timedelta(n)).strftime("%Y%m%d") for n in range((d1 - d0).days + 1)]
    pre = lambda d: "%s/%sz/ifs/0p25/enfo/" % (d, a.run)

    def scan(d):
        it = gcs_list(pre(d))
        idx = [k for k in it if k.endswith(".index")]
        grb = [k for k in it if k.endswith(".grib2")]
        return {"date": d, "n_index": len(idx), "n_grib2": len(grb), "bytes": sum(it[k] for k in grb), "items": it}

    with ThreadPoolExecutor(a.threads) as ex:
        rows = list(ex.map(scan, dates))

    mode_n = statistics.mode(r["n_grib2"] for r in rows if r["n_grib2"])
    med_b = statistics.median(r["bytes"] for r in rows if r["bytes"])
    for r in rows:
        r["odd"] = (r["n_grib2"] != mode_n) or (r["n_index"] != r["n_grib2"]) or not (0.5 * med_b < r["bytes"] < 1.5 * med_b)
    with open(os.path.join(OUT, "gcs_coverage.csv"), "w", newline="") as f:
        w = csv.writer(f); w.writerow(["date", "n_grib2", "n_index", "grib2_bytes", "odd"])
        for r in rows:
            w.writerow([r["date"], r["n_grib2"], r["n_index"], r["bytes"], int(r["odd"])])

    sample = [r for i, r in enumerate(rows) if i % a.aws_every == 0 or r["odd"] or i == len(rows) - 1]

    def cmp(r):
        aws = aws_list(pre(r["date"]))
        g = r["items"]
        only_a = sorted(set(aws) - set(g)); only_g = sorted(set(g) - set(aws))
        diff = [k for k in set(aws) & set(g) if aws[k] != g[k]]
        return {"date": r["date"], "aws_n": len(aws), "gcs_n": len(g), "only_aws": len(only_a), "only_gcs": len(only_g),
                "size_diff": len(diff), "example": (only_a + only_g + diff)[:1]}

    with ThreadPoolExecutor(4) as ex:
        cmps = list(ex.map(cmp, sample))
    with open(os.path.join(OUT, "aws_vs_gcs.csv"), "w", newline="") as f:
        w = csv.writer(f); w.writerow(["date", "aws_n", "gcs_n", "only_aws", "only_gcs", "size_diff", "example"])
        for c in cmps:
            w.writerow([c["date"], c["aws_n"], c["gcs_n"], c["only_aws"], c["only_gcs"], c["size_diff"], c["example"]])

    summary = {
        "checked_at": dt.datetime.now().isoformat(timespec="seconds"),
        "bucket": meta,
        "range": [a.start, a.end], "run": a.run, "dates": len(rows),
        "dates_with_no_objects": [r["date"] for r in rows if r["n_grib2"] == 0],
        "typical_grib2_per_date": mode_n, "median_grib2_bytes_per_date": med_b,
        "odd_dates": [(r["date"], r["n_grib2"], r["n_index"], r["bytes"]) for r in rows if r["odd"]],
        "aws_compared_dates": len(cmps),
        "aws_mismatch_dates": [(c["date"], c["only_aws"], c["only_gcs"], c["size_diff"]) for c in cmps if c["only_aws"] or c["only_gcs"] or c["size_diff"]],
        "total_grib2_bytes_TB": round(sum(r["bytes"] for r in rows) / 1e12, 1),
    }
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), indent=1)
    print(json.dumps({k: v for k, v in summary.items() if k != "bucket"}, indent=1)[:3500])


if __name__ == "__main__":
    main()
