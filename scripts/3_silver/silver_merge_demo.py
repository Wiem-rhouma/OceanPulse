import os
from datetime import date
from pathlib import Path

import boto3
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
}
BUCKET = "oceanpulse-silver"
SILVER_URI = f"s3://{BUCKET}/fishing_silver"
DEMO_URI = f"s3://{BUCKET}/silver_merge_demo"

print("=" * 60)
print("  OCEANPULSE - PHASE 3: MERGE INCREMENTAL DEMO")
print("=" * 60)

# Start clean so the demo is repeatable
s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])
for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix="silver_merge_demo/"):
    objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
    if objs:
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})

# 1. Source data: Silver, June 1-5 2020, one gear type (small)
silver = DeltaTable(SILVER_URI, storage_options=SO).to_pyarrow_dataset()
flt = ((pds.field("year") == 2020) & (pds.field("month") == 6)
       & (pds.field("date") >= date(2020, 6, 1))
       & (pds.field("date") <= date(2020, 6, 5))
       & (pds.field("geartype") == "set_gillnets"))
full = silver.to_table(filter=flt)
print(f"Source rows (June 1-5, set_gillnets): {full.num_rows:,}")


def days(d1, d2):
    return full.filter(pc.and_(pc.greater_equal(full["date"], date(2020, 6, d1)),
                               pc.less_equal(full["date"], date(2020, 6, d2))))


batch_a = days(1, 3)   # initial load
batch_b = days(3, 5)   # new batch, overlaps on June 3
overlap = days(3, 3).num_rows
print(f"Batch A (June 1-3): {batch_a.num_rows:,} rows")
print(f"Batch B (June 3-5): {batch_b.num_rows:,} rows  (overlap with A: {overlap:,})")

# 2. APPEND batch A
write_deltalake(DEMO_URI, batch_a, mode="append", storage_options=SO)
dt = DeltaTable(DEMO_URI, storage_options=SO)
print(f"\nAfter APPEND A : {dt.to_pyarrow_dataset().count_rows():,} rows "
      f"(version {dt.version()})")


# 3. MERGE batch B (insert only the rows whose _silver_id is new)
def merge(batch):
    dt = DeltaTable(DEMO_URI, storage_options=SO)
    return (dt.merge(source=batch,
                     predicate="t._silver_id = s._silver_id",
                     source_alias="s", target_alias="t")
              .when_not_matched_insert_all()
              .execute())


m1 = merge(batch_b)
dt = DeltaTable(DEMO_URI, storage_options=SO)
n1 = dt.to_pyarrow_dataset().count_rows()
print(f"After MERGE B  : {n1:,} rows (version {dt.version()}), "
      f"inserted={m1.get('num_target_rows_inserted')}")

# 4. Replay the same MERGE (idempotency)
m2 = merge(batch_b)
dt = DeltaTable(DEMO_URI, storage_options=SO)
n2 = dt.to_pyarrow_dataset().count_rows()
print(f"MERGE B again  : {n2:,} rows (version {dt.version()}), "
      f"inserted={m2.get('num_target_rows_inserted')}")

# 5. Verification
ids = dt.to_pyarrow_dataset().to_table(columns=["_silver_id", "date"])
distinct = pc.count_distinct(ids["_silver_id"]).as_py()
naive = batch_a.num_rows + batch_b.num_rows
print("\nCHECKS")
print(f"Expected rows (June 1-5)       : {full.num_rows:,}")
print(f"Rows in demo table             : {n2:,}")
print(f"Distinct _silver_id            : {distinct:,}")
print(f"A plain APPEND would have given: {naive:,}  "
      f"({naive - full.num_rows:,} duplicates)")

ok = (n1 == full.num_rows and n2 == full.num_rows and distinct == n2)
print("\nRESULT:", "PASS - MERGE is idempotent, no duplicates" if ok
      else "CHECK - numbers differ from expectation")