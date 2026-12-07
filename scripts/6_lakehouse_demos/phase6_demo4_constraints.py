import os
from datetime import date
from pathlib import Path

import boto3
import pandas as pd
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
BUCKET = "oceanpulse-silver"
SILVER = f"s3://{BUCKET}/fishing_silver"
T_CHK = f"s3://{BUCKET}/demo4_constrained"
T_RAW = f"s3://{BUCKET}/demo4_unconstrained"
OUT = PROJECT_DIR / "phase6"
OUT.mkdir(parents=True, exist_ok=True)
checks, log_rows = [], []

CONSTRAINTS = {
    "chk_fishing_le_hours": "fishing_hours <= hours",
    "chk_hours_nonneg": "hours >= 0",
    "chk_latitude_range": "latitude BETWEEN -90 AND 90",
}

print("=" * 60)
print("  OCEANPULSE - PHASE 6, DEMO 4: CHECK CONSTRAINT + ATOMICITY")
print("=" * 60)

# ---- start clean ----
s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])
for prefix in ("demo4_constrained/", "demo4_unconstrained/"):
    for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=BUCKET, Prefix=prefix):
        objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if objs:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})


def n_rows(uri):
    return DeltaTable(uri, storage_options=SO).to_pyarrow_dataset().count_rows()


def version(uri):
    return DeltaTable(uri, storage_options=SO).version()


def make_batch(base, n, tag, bad=None):
    """n rows from base with new ids. bad = (index, column, value) to corrupt one row."""
    b = base.slice(0, n)
    b = b.set_column(b.schema.get_field_index("_silver_id"), "_silver_id",
                     pa.array([f"demo4_{tag}_{i}" for i in range(n)], pa.string()))
    if bad:
        idx, col, val = bad
        vals = b[col].to_pylist()
        vals[idx] = val(b["hours"].to_pylist()[idx]) if callable(val) else val
        b = b.set_column(b.schema.get_field_index(col), col, pa.array(vals, pa.float64()))
    return b


def try_write(uri, batch, label):
    v0, n0 = version(uri), n_rows(uri)
    try:
        write_deltalake(uri, batch, mode="append", storage_options=SO)
        accepted, msg = True, ""
    except Exception as e:
        accepted, msg = False, f"{type(e).__name__}: {str(e).splitlines()[0][:140]}"
    v1, n1 = version(uri), n_rows(uri)
    print(f"    {label}")
    print(f"      -> {'ACCEPTED' if accepted else 'REJECTED'} | version {v0} -> {v1} | "
          f"rows {n0:,} -> {n1:,}")
    if msg:
        print(f"      error: {msg}")
    log_rows.append({"test": label, "batch_rows": batch.num_rows,
                     "result": "ACCEPTED" if accepted else "REJECTED",
                     "version_before": v0, "version_after": v1,
                     "rows_before": n0, "rows_after": n1, "error": msg})
    return accepted, v0, v1, n0, n1


# ---- 1. Build the base data ----
silver = DeltaTable(SILVER, storage_options=SO).to_pyarrow_dataset()
src = silver.to_table(filter=(
    (pds.field("year") == 2020) & (pds.field("month") == 6)
    & (pds.field("date") >= date(2020, 6, 1))
    & (pds.field("date") <= date(2020, 6, 3))
    & (pds.field("geartype") == "set_gillnets")))
print(f"\n[1] Base data: {src.num_rows:,} rows from Silver")
write_deltalake(T_CHK, src, mode="append", storage_options=SO)
write_deltalake(T_RAW, src, mode="append", storage_options=SO)
BASE = src.num_rows

# ---- 2. Add CHECK constraints ----
print("\n[2] Add CHECK constraints to the constrained table")
for name, expr in CONSTRAINTS.items():
    DeltaTable(T_CHK, storage_options=SO).alter.add_constraint({name: expr})
    print(f"    added {name}: {expr}")
cfg = DeltaTable(T_CHK, storage_options=SO).metadata().configuration
stored = {k: v for k, v in cfg.items() if k.startswith("delta.constraints.")}
print(f"    constraints stored in the table metadata: {len(stored)}")
for k, v in stored.items():
    print(f"      {k} = {v}")
checks.append(("3 constraints stored in metadata", len(stored) == 3))
print(f"    table version now: {version(T_CHK)}")

# ---- 3. Valid batch ----
print("\n[3] Writes to the constrained table")
ok, v0, v1, n0, n1 = try_write(T_CHK, make_batch(src, 100, "valid"),
                               "A. 100 valid rows")
checks.append(("A: valid batch accepted, +100 rows, new version",
               ok and n1 == n0 + 100 and v1 == v0 + 1))

# ---- 4. Atomicity: 999 good rows + 1 bad row ----
bad_fh = make_batch(src, 1000, "badfh", bad=(500, "fishing_hours", lambda h: h + 5))
ok, v0, v1, n0, n1 = try_write(
    T_CHK, bad_fh, "B. 1,000 rows, only 1 has fishing_hours > hours")
checks.append(("B: whole batch rejected", not ok))
checks.append(("B: atomic - no version, no rows (999 valid rows not written)",
               v1 == v0 and n1 == n0))

bad_h = make_batch(src, 50, "neg", bad=(10, "hours", -1.0))
ok, v0, v1, n0, n1 = try_write(T_CHK, bad_h, "C. 50 rows, 1 has hours = -1")
checks.append(("C: negative hours rejected, table unchanged",
               (not ok) and v1 == v0 and n1 == n0))

bad_lat = make_batch(src, 50, "lat", bad=(10, "latitude", 95.0))
ok, v0, v1, n0, n1 = try_write(T_CHK, bad_lat, "D. 50 rows, 1 has latitude = 95")
checks.append(("D: latitude 95 rejected, table unchanged",
               (not ok) and v1 == v0 and n1 == n0))

# ---- 5. Contrast: no constraint ----
print("\n[4] Same bad batch B written to a table WITHOUT constraints")
ok, v0, v1, n0, n1 = try_write(T_RAW, bad_fh, "E. same 1,000-row batch, no constraint")
checks.append(("E: accepted without constraint, all 1,000 rows written",
               ok and n1 == n0 + 1000))

# ---- 6. Cannot add a constraint over violating data ----
print("\n[5] Add the constraint to the polluted table")
try:
    DeltaTable(T_RAW, storage_options=SO).alter.add_constraint(
        {"chk_fishing_le_hours": "fishing_hours <= hours"})
    added, msg = True, ""
except Exception as e:
    added, msg = False, f"{type(e).__name__}: {str(e).splitlines()[0][:140]}"
print(f"    -> {'ADDED' if added else 'REFUSED'} {msg}")
checks.append(("constraint refused when existing data violates it", not added))
log_rows.append({"test": "F. add constraint to polluted table", "batch_rows": 0,
                 "result": "ADDED" if added else "REFUSED",
                 "version_before": "", "version_after": "",
                 "rows_before": "", "rows_after": "", "error": msg})

# ---- 7. Final state ----
print("\n[6] History of the constrained table (newest first)")
for h in DeltaTable(T_CHK, storage_options=SO).history():
    print(f"    {h.get('operation')}")

pd.DataFrame(log_rows).to_csv(OUT / "demo4_constraint_tests.csv", index=False)
print(f"\nTest log written: {OUT / 'demo4_constraint_tests.csv'}")

print("\nCHECKS")
for name, ok in checks:
    print(f"  {'OK ' if ok else 'FAIL'}  {name}")
print("\nRESULT:", "PASS" if all(ok for _, ok in checks) else "CHECK")
print("=" * 60)