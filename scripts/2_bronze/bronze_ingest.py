import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
import duckdb
import pyarrow.compute as pc
import pyarrow.dataset as pds
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake
from dotenv import load_dotenv

PROJECT_DIR = Path(r"C:\Users\wiwir\OceanPulse")
load_dotenv(PROJECT_DIR / ".env")

ENDPOINT = os.environ["S3_ENDPOINT_URL"]
ACCESS = os.environ["S3_ACCESS_KEY"]
SECRET = os.environ["S3_SECRET_KEY"]
REGION = os.environ.get("S3_REGION", "us-east-1")
BUCKET = os.environ["S3_BUCKET"]
if not ACCESS or not SECRET:
    raise SystemExit("S3_ACCESS_KEY / S3_SECRET_KEY are empty in .env")

# Usage: python bronze_ingest.py [first_year] [last_year]
first = int(sys.argv[1]) if len(sys.argv) > 1 else 2012
last = int(sys.argv[2]) if len(sys.argv) > 2 else 2020
YEARS = range(first, last + 1)

DATA_DIR = PROJECT_DIR / "data" / "extracted"
TEMP_DIR = PROJECT_DIR / "exploration" / "duckdb_temp"
TEMP_DIR.mkdir(parents=True, exist_ok=True)
TABLE_URI = f"s3://{BUCKET}/fishing_bronze"
SIMULATED_V2_YEAR = 2020

EXPECTED_ROWS = {
    2012: 13_075_812, 2013: 47_302_725, 2014: 58_082_821,
    2015: 71_545_094, 2016: 98_763_593, 2017: 149_032_490,
    2018: 187_120_756, 2019: 210_586_555, 2020: 237_070_088,
}

STORAGE_OPTIONS = {
    "AWS_ENDPOINT_URL": ENDPOINT,
    "AWS_ACCESS_KEY_ID": ACCESS,
    "AWS_SECRET_ACCESS_KEY": SECRET,
    "AWS_REGION": REGION,
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

print("=" * 60)
print(f"  OCEANPULSE - PHASE 2: BRONZE INGESTION ({first}-{last})")
print("=" * 60)

# 1. Bucket
s3 = boto3.client("s3", endpoint_url=ENDPOINT, aws_access_key_id=ACCESS,
                  aws_secret_access_key=SECRET, region_name=REGION)
try:
    s3.head_bucket(Bucket=BUCKET)
except ClientError:
    s3.create_bucket(Bucket=BUCKET)
print(f"Bucket '{BUCKET}' OK")


def open_table():
    try:
        return DeltaTable(TABLE_URI, storage_options=STORAGE_OPTIONS)
    except Exception:
        return None


def rows_in_batch(dt, batch_id):
    return dt.to_pyarrow_dataset().count_rows(
        filter=pds.field("_batch_id") == batch_id)


# 2. Which years are COMPLETE (row count matches), which are partial
complete = set()
dt = open_table()
if dt is None:
    print("No Bronze table yet.")
else:
    col = dt.to_pyarrow_dataset().to_table(columns=["_batch_id"])["_batch_id"]
    for b in sorted(pc.unique(col).to_pylist()):
        y = int(b.split("_")[1])
        n = rows_in_batch(dt, b)
        if n == EXPECTED_ROWS[y]:
            complete.add(b)
        else:
            print(f"{b}: PARTIAL ({n:,} of {EXPECTED_ROWS[y]:,}) -> will be reloaded")
            dt.delete(f"_batch_id = '{b}'")
    print(f"Complete batches: {sorted(complete)}")

# 3. DuckDB, minimal footprint
con = duckdb.connect(":memory:")
con.execute("SET memory_limit='1500MB'")
con.execute("SET threads=1")
con.execute("SET preserve_insertion_order=true")
con.execute(f"SET temp_directory='{TEMP_DIR.as_posix()}'")

# 4. One batch per year, loaded month by month
for year in YEARS:
    batch_id = f"batch_{year}"
    if batch_id in complete:
        print(f"\n{batch_id}: already ingested, skipped")
        continue

    simulated = (year == SIMULATED_V2_YEAR)
    extra = (", CASE WHEN geartype IN ('trawlers','tuna_purse_seines',"
             "'purse_seines','other_purse_seines','drifting_longlines') "
             "THEN 'large_scale' ELSE 'other' END AS vessel_class"
             if simulated else "")
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S+00")
    print(f"\n{batch_id}: loading by month (schema "
          f"{'v2_SIMULATED' if simulated else 'v1'})")

    for month in range(1, 13):
        glob = (DATA_DIR / str(year)).as_posix() + f"/**/*-{year}-{month:02d}-*.csv"
        rel = con.sql(f"""
            SELECT
                CAST(date AS DATE)            AS date,
                CAST(cell_ll_lat AS DOUBLE)   AS latitude,
                CAST(cell_ll_lon AS DOUBLE)   AS longitude,
                flag, geartype,
                CAST(hours AS DOUBLE)         AS hours,
                CAST(fishing_hours AS DOUBLE) AS fishing_hours,
                CAST(mmsi_present AS BIGINT)  AS mmsi_present
                {extra},
                regexp_extract(filename, '[^/\\\\]+$') AS _source_file,
                TIMESTAMPTZ '{now}'           AS _ingested_at,
                '{batch_id}'                  AS _batch_id
            FROM read_csv('{glob}', header=true, union_by_name=true,
                          all_varchar=true, filename=true)
        """)
        reader = rel.to_arrow_reader(250_000)
        write_deltalake(
            TABLE_URI, reader,
            mode="append",
            partition_by=["_batch_id"],
            schema_mode="merge",
            storage_options=STORAGE_OPTIONS,
        )
        print(f"  {year}-{month:02d} written")

    dt = open_table()
    n = rows_in_batch(dt, batch_id)
    exp = EXPECTED_ROWS[year]
    print(f"{batch_id}: {n:,} rows -> "
          f"{'OK' if n == exp else f'MISMATCH (expected {exp:,})'}")

con.close()

# 5. Summary
dt = open_table()
print("\n" + "-" * 60)
print(f"Table version: {dt.version()}")
for f in dt.schema().fields:
    print(f"  {f.name:15s} {f.type}")
print("=" * 60)