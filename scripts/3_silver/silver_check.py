import os
from pathlib import Path

import pyarrow.dataset as pds
from deltalake import DeltaTable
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

bronze = DeltaTable("s3://oceanpulse-bronze/fishing_bronze", storage_options=SO)
silver = DeltaTable("s3://oceanpulse-silver/fishing_silver", storage_options=SO)
bds, sds = bronze.to_pyarrow_dataset(), silver.to_pyarrow_dataset()

print(f"Bronze version: {bronze.version()}  |  Silver version: {silver.version()}")
print(f"Silver files: {len(silver.file_uris())}")
print(f"\n{'year':<6}{'bronze':>16}{'silver':>16}  status")

tb = ts = 0
for y in range(2012, 2021):
    b = bds.count_rows(filter=pds.field("_batch_id") == f"batch_{y}")
    s = sds.count_rows(filter=pds.field("year") == y)
    tb, ts = tb + b, ts + s
    print(f"{y:<6}{b:>16,}{s:>16,}  {'OK' if b == s else 'MISMATCH'}")

print(f"{'TOTAL':<6}{tb:>16,}{ts:>16,}  {'OK' if tb == ts else 'MISMATCH'}")

# Months present per year (expect 12 each)
for y in range(2012, 2021):
    t = sds.to_table(columns=["month"], filter=pds.field("year") == y)
    print(f"{y}: months present = {sorted(set(t['month'].to_pylist()))}")

# Quarantine table: should not exist or be empty on the real data
try:
    q = DeltaTable("s3://oceanpulse-silver/fishing_quarantine", storage_options=SO)
    print(f"\nQuarantine rows: {q.to_pyarrow_dataset().count_rows():,}")
except Exception:
    print("\nQuarantine table: not created (no rejected rows on the real data)")