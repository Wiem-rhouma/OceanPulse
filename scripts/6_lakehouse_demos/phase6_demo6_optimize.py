import os
import statistics
import time
from datetime import date, timedelta
from pathlib import Path

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pds
from deltalake import DeltaTable, write_deltalake
from dotenv import load_dotenv

PROJECT_DIR = Path(r"C:\Users\wiwir\OceanPulse")
load_dotenv(PROJECT_DIR / ".env")

SO = {
    "AWS_ENDPOINT_URL": os.environ["S3_ENDPOINT_URL"],
    "AWS_ACCESS_KEY_ID": os.environ["S3_ACCESS_KEY"],
    "AWS_SECRET_ACCESS_KEY": os.environ["S3_SECRET_KEY"],
    "AWS_REGION": os.environ.get("S3_REGION", "us-east-1"),
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    "timeout": "600s",
    "connect_timeout": "60s",
}
BUCKET = "oceanpulse-silver"
SILVER = f"s3://{BUCKET}/fishing_silver"
TARGET = f"s3://{BUCKET}/demo6_optimize"
OUT = PROJECT_DIR / "phase6"
OUT.mkdir(parents=True, exist_ok=True)

YEAR = 2016
MONTHS = range(1, 7)          # use range(1, 13) for the full year
FLAG, GEAR = "ESP", "trawlers"
REPEATS = 3
checks = []

print("=" * 60)
print("  OCEANPULSE - PHASE 6, DEMO 6: COMPACTION + Z-ORDER")
print("=" * 60)

# ---- start clean ----
s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])
for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix="demo6_optimize/"):
    objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
    if objs:
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})


def open_dt():
    return DeltaTable(TARGET, storage_options=SO)


# ---- 1. Build the copy with many small commits ----
silver = DeltaTable(SILVER, storage_options=SO).to_pyarrow_dataset()
print(f"\n[1] Building a copy of {YEAR}, months {min(MONTHS)}-{max(MONTHS)}, "
      f"in small commits")
commits = 0
for m in MONTHS:
    first = date(YEAR, m, 1)
    nxt = date(YEAR + 1, 1, 1) if m == 12 else date(YEAR, m + 1, 1)
    edges = [first, first + timedelta(days=7), first + timedelta(days=14),
             first + timedelta(days=21), nxt]
    for a, b in zip(edges[:-1], edges[1:]):
        flt = ((pds.field("year") == YEAR) & (pds.field("month") == m)
               & (pds.field("date") >= a) & (pds.field("date") < b))
        reader = silver.scanner(filter=flt, batch_size=250_000).to_reader()
        write_deltalake(TARGET, reader, mode="append",
                        partition_by=["year", "month"], storage_options=SO)
        commits += 1
    print(f"    month {m:02d} written (4 commits)")
print(f"    total commits: {commits}")


# ---- measurement helpers ----
def to_pandas_any(obj):
    for fn in (lambda o: pa.table(o), lambda o: pa.record_batch(o)):
        try:
            r = fn(obj)
            return r.to_pandas()
        except Exception:
            continue
    return None


def file_stats(dt):
    """files, total MB, and files that could contain the query (from log stats)."""
    uris = dt.file_uris()
    df = to_pandas_any(dt.get_add_actions(flatten=True))
    size_mb = could = None
    if df is not None:
        size_col = next((c for c in df.columns if "size" in c.lower()), None)
        if size_col:
            size_mb = float(df[size_col].sum()) / 1024**2

        def col(prefix, name):
            return next((c for c in df.columns
                         if c.lower().startswith(prefix) and c.lower().endswith(name)), None)
        mnf, mxf = col("min", "flag"), col("max", "flag")
        mng, mxg = col("min", "geartype"), col("max", "geartype")
        if all([mnf, mxf, mng, mxg]):
            ok = pd.Series(True, index=df.index)
            for mn, mx, val in ((mnf, mxf, FLAG), (mng, mxg, GEAR)):
                known = df[mn].notna() & df[mx].notna()
                inside = (df[mn].astype(str) <= val) & (df[mx].astype(str) >= val)
                ok &= (~known) | inside
            could = int(ok.sum())
    return len(uris), size_mb, could


def content(dt):
    """rows, total fishing hours, matching rows - read in batches (safe for string types)."""
    rows = matches = 0
    fh = 0.0
    sc = dt.to_pyarrow_dataset().scanner(
        columns=["flag", "geartype", "fishing_hours"], batch_size=1_000_000)
    for b in sc.to_batches():
        rows += b.num_rows
        fh += pc.sum(b.column(2)).as_py() or 0.0
        f = b.column(0).cast(pa.string())
        g = b.column(1).cast(pa.string())
        hit = pc.and_(pc.equal(f, FLAG), pc.equal(g, GEAR))
        matches += pc.sum(pc.cast(hit, pa.int64())).as_py() or 0
    return rows, fh, matches


def timed_query(dt):
    """Median seconds of a filtered scan, or None if pyarrow cannot filter this layout."""
    times = []
    try:
        for _ in range(REPEATS):
            ds = dt.to_pyarrow_dataset()
            t0 = time.perf_counter()
            t = ds.to_table(columns=["fishing_hours"],
                            filter=(pds.field("flag") == FLAG)
                            & (pds.field("geartype") == GEAR))
            times.append(time.perf_counter() - t0)
        return statistics.median(times), t.num_rows
    except Exception as e:
        print(f"      (timed filter unavailable: {type(e).__name__})")
        return None, None


results = []


def measure(label):
    dt = open_dt()
    n_files, size_mb, could = file_stats(dt)
    rows, fh, matches = content(dt)
    q_time, q_rows = timed_query(dt)
    r = {"stage": label, "version": dt.version(), "files": n_files,
         "total_mb": round(size_mb, 1) if size_mb is not None else None,
         "avg_file_mb": round(size_mb / n_files, 2) if size_mb else None,
         "files_that_could_match": could,
         "query_median_s": round(q_time, 3) if q_time is not None else None,
         "rows": rows, "fishing_hours": round(fh, 2), "matching_rows": matches}
    results.append(r)
    print(f"    {label}: version {r['version']}, files={n_files}, "
          f"size={r['total_mb']} MB, files that could match={could}, "
          f"query median={r['query_median_s']} s")
    print(f"      rows={rows:,}  fishing hours={fh:,.2f}  "
          f"rows matching {FLAG}/{GEAR}={matches:,}")
    return r


def run_optimize(kind, **kw):
    dt = open_dt()
    fn = dt.optimize.compact if kind == "compact" else dt.optimize.z_order
    try:
        return fn(max_concurrent_tasks=1, **kw)
    except TypeError:
        return fn(**kw)


# ---- 2. Baseline ----
print("\n[2] Baseline (many small files)")
base = measure("1_baseline")

# ---- 3. Compaction ----
print("\n[3] OPTIMIZE (compaction)")
t0 = time.perf_counter()
m1 = run_optimize("compact")
print(f"    took {time.perf_counter() - t0:.1f} s | metrics: "
      f"added={m1.get('numFilesAdded')}, removed={m1.get('numFilesRemoved')}")
comp = measure("2_compacted")

# ---- 4. Z-order ----
print(f"\n[4] Z-ORDER by flag, geartype")
t0 = time.perf_counter()
m2 = run_optimize("z_order", columns=["flag", "geartype"])
print(f"    took {time.perf_counter() - t0:.1f} s | metrics: "
      f"added={m2.get('numFilesAdded')}, removed={m2.get('numFilesRemoved')}")
zo = measure("3_zordered")

# ---- 5. Checks ----
same = lambda a, b: (a["rows"], a["fishing_hours"], a["matching_rows"]) == \
                    (b["rows"], b["fishing_hours"], b["matching_rows"])
checks.append(("compaction kept all data identical", same(base, comp)))
checks.append(("z-order kept all data identical", same(base, zo)))
checks.append(("compaction reduced the number of files", comp["files"] < base["files"]))
checks.append(("some rows match the test query", base["matching_rows"] > 0))

res = pd.DataFrame(results)
res.to_csv(OUT / "demo6_measurements.csv", index=False)

print("\n[5] Summary")
print(res[["stage", "version", "files", "total_mb", "avg_file_mb",
           "files_that_could_match", "query_median_s"]].to_string(index=False))
print(f"\nMeasurements written: {OUT / 'demo6_measurements.csv'}")

print("\nCHECKS")
for name, ok in checks:
    print(f"  {'OK ' if ok else 'FAIL'}  {name}")
print("\nRESULT:", "PASS" if all(ok for _, ok in checks) else "CHECK")
print("Note: Z-order benefit is measured, not asserted. Read the table above.")
print("=" * 60)