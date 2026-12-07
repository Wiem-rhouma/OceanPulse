import os
from pathlib import Path

import pyarrow.dataset as pds
from deltalake import DeltaTable
from dotenv import load_dotenv

PROJECT_DIR = Path(r"C:\Users\wiwir\OceanPulse")
load_dotenv(PROJECT_DIR / ".env")

STORAGE_OPTIONS = {
    "AWS_ENDPOINT_URL": os.environ["S3_ENDPOINT_URL"],
    "AWS_ACCESS_KEY_ID": os.environ["S3_ACCESS_KEY"],
    "AWS_SECRET_ACCESS_KEY": os.environ["S3_SECRET_KEY"],
    "AWS_REGION": os.environ.get("S3_REGION", "us-east-1"),
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

dt = DeltaTable(f"s3://{os.environ['S3_BUCKET']}/fishing_bronze",
                storage_options=STORAGE_OPTIONS)
ds = dt.to_pyarrow_dataset()

print(f"Version: {dt.version()}")
print(f"Files in table: {len(dt.file_uris())}")

# Row count per batch (partition filter, no full scan)
total = 0
for y in range(2012, 2021):
    n = ds.count_rows(filter=pds.field("_batch_id") == f"batch_{y}")
    total += n
    print(f"  batch_{y}: {n:,}")
print(f"Total: {total:,}")

# Schema evolution proof
for label, b in [("batch_2019", "batch_2019"), ("batch_2020", "batch_2020")]:
    t = ds.to_table(columns=["vessel_class"],
                    filter=pds.field("_batch_id") == b)
    print(f"{label}: vessel_class non-null = "
          f"{t['vessel_class'].drop_null().length():,} / {t.num_rows:,}")

# Sample rows
print(ds.head(3, filter=pds.field("_batch_id") == "batch_2020").to_pandas()
      .to_string(index=False))