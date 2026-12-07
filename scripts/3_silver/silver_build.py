import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import boto3
import duckdb
import pandas as pd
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

BRONZE_URI = "s3://oceanpulse-bronze/fishing_bronze"
SILVER_BUCKET = "oceanpulse-silver"
SILVER_URI = f"s3://{SILVER_BUCKET}/fishing_silver"
QUAR_URI = f"s3://{SILVER_BUCKET}/fishing_quarantine"

# Usage: python silver_build.py [first_year] [last_year]
first = int(sys.argv[1]) if len(sys.argv) > 1 else 2012
last = int(sys.argv[2]) if len(sys.argv) > 2 else 2012

TEMP_DIR = PROJECT_DIR / "exploration" / "duckdb_temp"
TEMP_DIR.mkdir(parents=True, exist_ok=True)

SO = {
    "AWS_ENDPOINT_URL": ENDPOINT,
    "AWS_ACCESS_KEY_ID": ACCESS,
    "AWS_SECRET_ACCESS_KEY": SECRET,
    "AWS_REGION": REGION,
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

# Known gear types, taken from the exploration report 05
gear = pd.read_csv(PROJECT_DIR / "exploration" / "results" / "05_activity_by_gear.csv")
KNOWN_GEARS = sorted(gear["geartype"].dropna().unique())
gear_sql = ",".join("'" + g.replace("'", "''") + "'" for g in KNOWN_GEARS)

COLS = ["date", "latitude", "longitude", "flag", "geartype", "hours",
        "fishing_hours", "mmsi_present", "vessel_class",
        "_source_file", "_batch_id", "_ingested_at"]

print("=" * 60)
print(f"  OCEANPULSE - PHASE 3: SILVER BUILD ({first}-{last})")
print("=" * 60)
print(f"Known gear types ({len(KNOWN_GEARS)}): {KNOWN_GEARS}")

# Silver bucket
s3 = boto3.client("s3", endpoint_url=ENDPOINT, aws_access_key_id=ACCESS,
                  aws_secret_access_key=SECRET, region_name=REGION)
try:
    s3.head_bucket(Bucket=SILVER_BUCKET)
except ClientError:
    s3.create_bucket(Bucket=SILVER_BUCKET)
print(f"Bucket '{SILVER_BUCKET}' OK")

bronze = DeltaTable(BRONZE_URI, storage_options=SO).to_pyarrow_dataset()

try:
    silver_ds = DeltaTable(SILVER_URI, storage_options=SO).to_pyarrow_dataset()
except Exception:
    silver_ds = None

con = duckdb.connect(":memory:")
con.execute("SET memory_limit='2GB'")
con.execute("SET threads=1")
con.execute("SET preserve_insertion_order=false")
con.execute(f"SET temp_directory='{TEMP_DIR.as_posix()}'")
con.execute("SET max_temp_directory_size='50GiB'")

# Quality rules -> reject_reason ('' = valid)
TAGGED = f"""
    SELECT *,
      md5(concat_ws('|', CAST(date AS VARCHAR), CAST(latitude AS VARCHAR),
                    CAST(longitude AS VARCHAR), flag, geartype)) AS _silver_id,
      concat_ws(',',
        CASE WHEN NOT COALESCE(latitude BETWEEN -90 AND 90
                               AND longitude BETWEEN -180 AND 180, false)
             THEN 'R1_coordinates' END,
        CASE WHEN NOT COALESCE(date BETWEEN DATE '2012-01-01'
                               AND DATE '2020-12-31', false)
             THEN 'R2_date_range' END,
        CASE WHEN NOT COALESCE(flag IS NOT NULL AND TRIM(flag) <> '', false)
             THEN 'R3_flag_missing' END,
        CASE WHEN NOT COALESCE(geartype IN ({gear_sql}), false)
             THEN 'R4_geartype_unknown' END,
        CASE WHEN NOT COALESCE(hours >= 0 AND fishing_hours >= 0, false)
             THEN 'R5_negative_hours' END,
        CASE WHEN NOT COALESCE(fishing_hours <= hours, false)
             THEN 'R6_fishing_gt_hours' END
      ) AS reject_reason
    FROM src
"""

SILVER_SELECT = f"""
    SELECT _silver_id, date, latitude, longitude, flag, geartype, hours,
           fishing_hours, mmsi_present, vessel_class,
           CAST(YEAR(date) AS INTEGER)  AS year,
           CAST(MONTH(date) AS INTEGER) AS month,
           CASE WHEN hours > 0 THEN fishing_hours / hours END AS fishing_ratio,
           fishing_hours > 0 AS is_fishing_active,
           _source_file, _batch_id, _ingested_at,
           TIMESTAMPTZ '{{now}}' AS _silver_at
    FROM ({TAGGED})
    WHERE reject_reason = ''
    QUALIFY row_number() OVER (PARTITION BY _silver_id ORDER BY _source_file) = 1
"""

QUAR_SELECT = f"""
    SELECT date, latitude, longitude, flag, geartype, hours, fishing_hours,
           mmsi_present, vessel_class, _source_file, _batch_id, _ingested_at,
           reject_reason, TIMESTAMPTZ '{{now}}' AS _quarantined_at
    FROM ({TAGGED}) WHERE reject_reason <> ''
"""


def month_filter(y, m):
    start = date(y, m, 1)
    end = date(y + 1, 1, 1) if m == 12 else date(y, m + 1, 1)
    return ((pds.field("_batch_id") == f"batch_{y}")
            & (pds.field("date") >= start) & (pds.field("date") < end))


def load_src(y, m):
    """Fresh stream of one Bronze month, registered as 'src'."""
    rdr = bronze.scanner(columns=COLS, filter=month_filter(y, m),
                         batch_size=250_000).to_reader()
    con.register("src", rdr)


def unload_src():
    try:
        con.execute("SELECT 1").fetchall()   # closes any open result
        con.unregister("src")
    except Exception:
        pass


summary = []
for y in range(first, last + 1):
    for m in range(1, 13):
        if silver_ds is not None:
            done = silver_ds.count_rows(
                filter=(pds.field("year") == y) & (pds.field("month") == m))
            if done > 0:
                print(f"{y}-{m:02d}: already in Silver ({done:,} rows), skipped")
                continue

        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S+00")

        # Pass 1: counts
        load_src(y, m)
        n_src, n_bad = con.execute(f"""
            SELECT COUNT(*), COUNT(*) FILTER (WHERE reject_reason <> '')
            FROM ({TAGGED})
        """).fetchall()[0]
        unload_src()
        if n_src == 0:
            print(f"{y}-{m:02d}: no rows in Bronze")
            continue

        # Pass 2: quarantine (only if needed). Written BEFORE Silver.
        if n_bad > 0:
            load_src(y, m)
            q = con.sql(QUAR_SELECT.format(now=now)).to_arrow_reader(250_000)
            write_deltalake(QUAR_URI, q, mode="append",
                            partition_by=["_batch_id"], schema_mode="merge",
                            storage_options=SO)
            unload_src()

        # Pass 3: Silver (valid + deduplicated). Its presence marks the month done.
        load_src(y, m)
        reader = con.sql(SILVER_SELECT.format(now=now)).to_arrow_reader(250_000)
        write_deltalake(SILVER_URI, reader, mode="append",
                        partition_by=["year", "month"], schema_mode="merge",
                        storage_options=SO)
        unload_src()

        silver_ds = DeltaTable(SILVER_URI, storage_options=SO).to_pyarrow_dataset()
        n_silver = silver_ds.count_rows(
            filter=(pds.field("year") == y) & (pds.field("month") == m))
        n_dup = n_src - n_bad - n_silver
        ok = "OK" if n_dup >= 0 else "CHECK"
        print(f"{y}-{m:02d}: bronze={n_src:,}  silver={n_silver:,}  "
              f"quarantine={n_bad:,}  duplicates_removed={n_dup:,}  {ok}")
        summary.append((y, m, n_src, n_silver, n_bad, n_dup))

con.close()

print("\n" + "-" * 60)
if summary:
    df = pd.DataFrame(summary, columns=["year", "month", "bronze", "silver",
                                        "quarantine", "dups"])
    print(df.groupby("year")[["bronze", "silver", "quarantine", "dups"]]
          .sum().to_string())
try:
    dt = DeltaTable(SILVER_URI, storage_options=SO)
    print(f"Silver version: {dt.version()}")
    for f in dt.schema().fields:
        print(f"  {f.name:18s} {f.type}")
except Exception as e:
    print("Silver table not readable yet:", e)
print("=" * 60)