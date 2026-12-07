import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import duckdb
import pandas as pd
from botocore.exceptions import ClientError
from deltalake import write_deltalake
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
}
BUCKET = "oceanpulse-silver"
T_SILVER = f"s3://{BUCKET}/test_silver"
T_QUAR = f"s3://{BUCKET}/test_quarantine"

matches = sorted((PROJECT_DIR / "data" / "extracted" / "2020").rglob("*2020-06-01.csv"))
if not matches:
    raise SystemExit("Cannot find the 2020-06-01 CSV under data/extracted/2020")
SRC = matches[0]
print(f"Source file: {SRC}")

gear = pd.read_csv(PROJECT_DIR / "exploration" / "results" / "05_activity_by_gear.csv")
gear_sql = ",".join("'" + g + "'" for g in sorted(gear["geartype"].dropna().unique()))

s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])
try:
    s3.head_bucket(Bucket=BUCKET)
except ClientError:
    s3.create_bucket(Bucket=BUCKET)

# Start clean so the test is repeatable
for prefix in ("test_silver/", "test_quarantine/"):
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if objs:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})

con = duckdb.connect(":memory:")


def to_arrow(sql):
    """Arrow table from a query, whatever the DuckDB version calls the method."""
    rel = con.sql(sql)
    for name in ("to_arrow_table", "arrow", "fetch_arrow_table"):
        if hasattr(rel, name):
            res = getattr(rel, name)()
            return res.read_all() if hasattr(res, "read_all") else res
    raise RuntimeError("No Arrow method found in this DuckDB version")


# 1. 18,000 real rows, numbered 1..18000
con.execute(f"""
    CREATE TABLE base AS
    SELECT row_number() OVER () AS rn, *
    FROM (
        SELECT CAST(date AS DATE) AS date,
               CAST(cell_ll_lat AS DOUBLE) AS latitude,
               CAST(cell_ll_lon AS DOUBLE) AS longitude,
               flag, geartype,
               CAST(hours AS DOUBLE) AS hours,
               CAST(fishing_hours AS DOUBLE) AS fishing_hours,
               CAST(mmsi_present AS BIGINT) AS mmsi_present
        FROM read_csv('{SRC.as_posix()}', header=true, all_varchar=true)
        WHERE CAST(hours AS DOUBLE) > 1
          AND CAST(fishing_hours AS DOUBLE) < CAST(hours AS DOUBLE)
        LIMIT 18000
    )
""")
n_base = con.execute("SELECT COUNT(*) FROM base").fetchall()[0][0]
if n_base != 18000:
    raise SystemExit(f"Only {n_base} usable rows in the source file, need 18000")

# 2. Test batch with labelled defects (2,000 rows each)
con.execute("""
    CREATE TABLE test_batch AS
    SELECT
        CASE WHEN rn BETWEEN 2001 AND 4000 THEN DATE '2025-01-01' ELSE date END AS date,
        CASE WHEN rn BETWEEN 1 AND 2000 THEN 95.0 ELSE latitude END AS latitude,
        longitude,
        CASE WHEN rn BETWEEN 4001 AND 6000 THEN '' ELSE flag END AS flag,
        CASE WHEN rn BETWEEN 6001 AND 8000 THEN 'submarine' ELSE geartype END AS geartype,
        CASE WHEN rn BETWEEN 8001 AND 10000 THEN -1.0 ELSE hours END AS hours,
        CASE WHEN rn BETWEEN 10001 AND 12000 THEN hours + 5 ELSE fishing_hours END AS fishing_hours,
        mmsi_present
    FROM base
    UNION ALL
    SELECT date, latitude, longitude, flag, geartype, hours, fishing_hours, mmsi_present
    FROM base WHERE rn BETWEEN 12001 AND 14000
""")
total_in = con.execute("SELECT COUNT(*) FROM test_batch").fetchall()[0][0]
print(f"Test batch built: {total_in:,} rows")

# 3. Same rules as silver_build.py
con.execute(f"""
    CREATE TABLE tagged AS
    SELECT *,
      md5(concat_ws('|', CAST(date AS VARCHAR), CAST(latitude AS VARCHAR),
                    CAST(longitude AS VARCHAR), flag, geartype)) AS _silver_id,
      concat_ws(',',
        CASE WHEN NOT COALESCE(latitude BETWEEN -90 AND 90
                               AND longitude BETWEEN -180 AND 180, false) THEN 'R1_coordinates' END,
        CASE WHEN NOT COALESCE(date BETWEEN DATE '2012-01-01' AND DATE '2020-12-31', false)
             THEN 'R2_date_range' END,
        CASE WHEN NOT COALESCE(flag IS NOT NULL AND TRIM(flag) <> '', false) THEN 'R3_flag_missing' END,
        CASE WHEN NOT COALESCE(geartype IN ({gear_sql}), false) THEN 'R4_geartype_unknown' END,
        CASE WHEN NOT COALESCE(hours >= 0 AND fishing_hours >= 0, false) THEN 'R5_negative_hours' END,
        CASE WHEN NOT COALESCE(fishing_hours <= hours, false) THEN 'R6_fishing_gt_hours' END
      ) AS reject_reason
    FROM test_batch
""")

now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S+00")
valid = to_arrow(f"""
    SELECT *, TIMESTAMPTZ '{now}' AS _silver_at FROM tagged
    WHERE reject_reason = ''
    QUALIFY row_number() OVER (PARTITION BY _silver_id ORDER BY date) = 1
""")
quar = to_arrow(f"""
    SELECT *, TIMESTAMPTZ '{now}' AS _quarantined_at FROM tagged
    WHERE reject_reason <> ''
""")

write_deltalake(T_SILVER, valid, mode="append", storage_options=SO)
write_deltalake(T_QUAR, quar, mode="append", storage_options=SO)

# 4. Verify against expectations
n_valid, n_quar = valid.num_rows, quar.num_rows
dups = total_in - n_valid - n_quar
print(f"\nSilver rows     : {n_valid:,}   (expected 6,000)")
print(f"Quarantine rows : {n_quar:,}   (expected 12,000)")
print(f"Duplicates      : {dups:,}   (expected 2,000)")

print("\nQuarantine by rule:")
print(quar.to_pandas().groupby("reject_reason").size().to_string())

expected = (6000, 12000, 2000)
actual = (n_valid, n_quar, dups)
print("\nRESULT:", "PASS - rules catch every injected defect"
      if actual == expected else "CHECK - numbers differ from expectation")
con.close()