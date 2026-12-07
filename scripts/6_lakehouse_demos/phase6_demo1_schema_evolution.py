import os
from pathlib import Path

import boto3
import pyarrow as pa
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
}
BRONZE = "s3://oceanpulse-bronze/fishing_bronze"
BUCKET = "oceanpulse-silver"
TEST = f"s3://{BUCKET}/test_schema_evolution"
checks = []
def count_filled(dataset, flt=None):
    """(total rows, rows where vessel_class is not NULL), read in batches."""
    total = filled = 0
    for b in dataset.scanner(columns=["vessel_class"], filter=flt,
                             batch_size=1_000_000).to_batches():
        total += b.num_rows
        filled += b.num_rows - b.column(0).null_count
    return total, filled

def open_b(v=None):
    return DeltaTable(BRONZE, version=v, storage_options=SO)


def cols(v=None):
    return [f.name for f in open_b(v).schema().fields]


print("=" * 60)
print("  OCEANPULSE - PHASE 6, DEMO 1: SCHEMA EVOLUTION")
print("=" * 60)

# ---- Part A: the real Bronze table ----
last = open_b().version()
lo, hi = 0, last                       # schema only grows -> binary search
while lo < hi:
    mid = (lo + hi) // 2
    if "vessel_class" in cols(mid):
        hi = mid
    else:
        lo = mid + 1
change_v = lo
print(f"\n[A] Bronze: latest version {last}")
print(f"    'vessel_class' first appears at version {change_v}")
print(f"    columns before (v{change_v - 1}): {len(cols(change_v - 1))}")
print(f"    columns after  (v{change_v})    : {len(cols(change_v))}")
checks.append(("column added at one version", change_v > 0))

fb = set(open_b(change_v - 1).file_uris())
fa = set(open_b(change_v).file_uris())
print(f"\n    files before: {len(fb)} | after: {len(fa)} | "
      f"old files still present: {fb <= fa} | new files: {len(fa - fb)}")
checks.append(("old files not rewritten", fb <= fa))

ds = open_b().to_pyarrow_dataset()
for batch in ("batch_2012", "batch_2020"):
    f = pds.field("_batch_id") == batch
    total, filled = count_filled(ds, f)
    print(f"    {batch}: rows={total:,}  vessel_class filled={filled:,}  "
          f"NULL={total - filled:,}")
    checks.append((f"{batch} vessel_class",
                   filled == 0 if batch == "batch_2012" else filled == total))

old = open_b(change_v - 1).to_pyarrow_dataset()
print(f"\n    Time travel to v{change_v - 1}: has vessel_class = "
      f"{'vessel_class' in old.schema.names}, "
      f"batch_2012 rows = {old.count_rows(filter=pds.field('_batch_id') == 'batch_2012'):,}")
checks.append(("time travel shows old schema", "vessel_class" not in old.schema.names))

# ---- Part B: reject by default, accept with schema_mode='merge' ----
print("\n[B] Test table: mismatched schema, default vs merge")
s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])
for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix="test_schema_evolution/"):
    objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
    if objs:
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})

base_cols = ["date", "latitude", "longitude", "flag", "geartype",
             "hours", "fishing_hours", "mmsi_present"]
narrow = ds.head(1000, columns=base_cols,
                 filter=pds.field("_batch_id") == "batch_2012")
wide = narrow.append_column("vessel_class", pa.array(["large_scale"] * 1000))

write_deltalake(TEST, narrow, mode="append", storage_options=SO)
print(f"    v0 written: {narrow.num_columns} columns, {narrow.num_rows} rows")

try:
    write_deltalake(TEST, wide, mode="append", storage_options=SO)
    rejected = False
except Exception as e:
    rejected = True
    print(f"    default write with 9 columns REJECTED ({type(e).__name__})")
v_after_fail = DeltaTable(TEST, storage_options=SO).version()
print(f"    table version after the rejected write: {v_after_fail} (unchanged)")
checks.append(("mismatch rejected by default", rejected))
checks.append(("failed write left no version", v_after_fail == 0))

write_deltalake(TEST, wide, mode="append", schema_mode="merge", storage_options=SO)
dt = DeltaTable(TEST, storage_options=SO)
t = dt.to_pyarrow_dataset()
total, filled = count_filled(t)
print(f"    with schema_mode='merge': version {dt.version()}, "
      f"{len(dt.schema().fields)} columns, rows={total:,}, "
      f"vessel_class filled={filled:,}, NULL={total - filled:,}")
checks.append(("merge accepted, old rows NULL",
               (total, filled, dt.version()) == (2000, 1000, 1)))

print("\nCHECKS")
for name, ok in checks:
    print(f"  {'OK ' if ok else 'FAIL'}  {name}")
print("\nRESULT:", "PASS" if all(ok for _, ok in checks) else "CHECK")
print("=" * 60)