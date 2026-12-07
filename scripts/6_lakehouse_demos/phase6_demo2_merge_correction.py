import os
from pathlib import Path
from datetime import date

import boto3
import pyarrow as pa
import pyarrow.dataset as pds
import pandas as pd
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
SILVER = f"s3://{BUCKET}/fishing_silver"
TARGET = f"s3://{BUCKET}/demo2_correction"
OUT = PROJECT_DIR / "phase6"
OUT.mkdir(parents=True, exist_ok=True)
checks = []

print("=" * 60)
print("  OCEANPULSE - PHASE 6, DEMO 2: MERGE CORRECTION + AUDIT")
print("=" * 60)

# Start clean so the demo is repeatable
s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])
for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix="demo2_correction/"):
    objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
    if objs:
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})

# 1. Build the target table (version 0)
silver = DeltaTable(SILVER, storage_options=SO).to_pyarrow_dataset()
flt = ((pds.field("year") == 2020) & (pds.field("month") == 6)
       & (pds.field("date") >= date(2020, 6, 1))
       & (pds.field("date") <= date(2020, 6, 3))
       & (pds.field("geartype") == "set_gillnets"))
src = silver.to_table(filter=flt)
write_deltalake(TARGET, src, mode="append", storage_options=SO)
print(f"\n[1] Target table created: {src.num_rows:,} rows (version 0)")

# 2. Corrections: halve fishing_hours on 1,000 rows (SIMULATED correction)
df0 = src.to_pandas()
sel = (df0[(df0.hours > 0) & (df0.fishing_hours > 0)]
       .sort_values("_silver_id").head(1000).copy())
sel["new_fishing_hours"] = (sel.fishing_hours * 0.5).round(6)
corr = pa.Table.from_pandas(
    sel[["_silver_id", "new_fishing_hours"]].assign(
        correction_reason="SIMULATED receiver error: fishing_hours halved"),
    preserve_index=False)
expected_delta = float((sel.fishing_hours - sel.new_fishing_hours).sum())
print(f"[2] Corrections prepared: {corr.num_rows:,} rows, "
      f"expected change in fishing hours = -{expected_delta:,.2f}")

# 3. MERGE
dt = DeltaTable(TARGET, storage_options=SO)
m = (dt.merge(source=corr,
              predicate="t._silver_id = s._silver_id",
              source_alias="s", target_alias="t")
       .when_matched_update(updates={
           "fishing_hours": "s.new_fishing_hours",
           "fishing_ratio": "s.new_fishing_hours / t.hours",
       })
       .execute())
dt = DeltaTable(TARGET, storage_options=SO)
print(f"[3] MERGE done: version {dt.version()}, "
      f"rows updated = {m.get('num_target_rows_updated')}, "
      f"rows inserted = {m.get('num_target_rows_inserted')}")
checks.append(("MERGE updated 1,000 rows",
               m.get("num_target_rows_updated") == 1000))
checks.append(("MERGE inserted nothing", m.get("num_target_rows_inserted") == 0))

# 4. Audit with time travel: v0 vs v1
before = DeltaTable(TARGET, version=0, storage_options=SO) \
    .to_pyarrow_dataset().to_table().to_pandas()
after = DeltaTable(TARGET, version=1, storage_options=SO) \
    .to_pyarrow_dataset().to_table().to_pandas()
print(f"\n[4] Audit: v0 has {len(before):,} rows, v1 has {len(after):,} rows")
checks.append(("row count unchanged", len(before) == len(after)))

j = before.merge(after, on="_silver_id", suffixes=("_b", "_a"))
checks.append(("same keys in both versions", len(j) == len(before)))

changed = j[(j.fishing_hours_b - j.fishing_hours_a).abs() > 1e-9]
ids_changed, ids_expected = set(changed._silver_id), set(sel._silver_id)
print(f"    rows whose fishing_hours changed: {len(changed):,}")
checks.append(("exactly the 1,000 targeted rows changed", ids_changed == ids_expected))

unchanged_cols = ["date", "latitude", "longitude", "flag", "geartype",
                  "hours", "mmsi_present", "vessel_class"]
others_ok = all((j[c + "_b"] == j[c + "_a"]).all() for c in unchanged_cols)
untouched = j[~j._silver_id.isin(ids_expected)]
others_ok &= bool(((untouched.fishing_hours_b - untouched.fishing_hours_a).abs()
                   < 1e-12).all())
print(f"    all other columns and all other rows identical: {others_ok}")
checks.append(("everything else identical", others_ok))

actual_delta = float(before.fishing_hours.sum() - after.fishing_hours.sum())
print(f"    total fishing hours: {before.fishing_hours.sum():,.2f} -> "
      f"{after.fishing_hours.sum():,.2f} (change -{actual_delta:,.2f})")
checks.append(("total change matches prediction",
               abs(actual_delta - expected_delta) < 1e-3))

audit = changed[["_silver_id", "date_b", "flag_b", "geartype_b", "hours_b",
                 "fishing_hours_b", "fishing_hours_a"]].rename(columns={
    "date_b": "date", "flag_b": "flag", "geartype_b": "geartype",
    "hours_b": "hours", "fishing_hours_b": "fishing_hours_before",
    "fishing_hours_a": "fishing_hours_after"})
audit.to_csv(OUT / "demo2_audit_changes.csv", index=False)
print(f"    audit file written: {OUT / 'demo2_audit_changes.csv'}")

# 5. Transaction history
print("\n[5] Transaction history (newest first):")
for h in DeltaTable(TARGET, storage_options=SO).history():
    met = h.get("operationMetrics") or {}
    print(f"    {h.get('operation'):8s} "
          f"updated={met.get('num_updated_rows', met.get('num_target_rows_updated', '-'))} "
          f"inserted={met.get('num_added_rows', met.get('num_target_rows_inserted', '-'))}")

print("\nCHECKS")
for name, ok in checks:
    print(f"  {'OK ' if ok else 'FAIL'}  {name}")
print("\nRESULT:", "PASS" if all(ok for _, ok in checks) else "CHECK")
print("=" * 60)