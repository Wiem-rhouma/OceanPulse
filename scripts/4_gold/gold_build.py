import os
import sys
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

first = int(sys.argv[1]) if len(sys.argv) > 1 else 2012
last = int(sys.argv[2]) if len(sys.argv) > 2 else first

GOLD_BUCKET = "oceanpulse-gold"
SILVER_URI = "s3://oceanpulse-silver/fishing_silver"
T_TIME = f"s3://{GOLD_BUCKET}/gold_effort_by_time"
T_AREA = f"s3://{GOLD_BUCKET}/gold_effort_by_area"
T_FLAG = f"s3://{GOLD_BUCKET}/gold_effort_by_flag_gear"

TEMP_DIR = PROJECT_DIR / "exploration" / "duckdb_temp"
TEMP_DIR.mkdir(parents=True, exist_ok=True)

print("=" * 60)
print(f"  OCEANPULSE - PHASE 4: GOLD BUILD ({first}-{last})")
print("=" * 60)

s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])
try:
    s3.head_bucket(Bucket=GOLD_BUCKET)
except ClientError:
    s3.create_bucket(Bucket=GOLD_BUCKET)
print(f"Bucket '{GOLD_BUCKET}' OK")

# Expected totals per year, from the exploration report (raw CSVs)
exp = pd.read_csv(PROJECT_DIR / "exploration" / "results" / "02_yearly_evolution.csv")
exp = exp.set_index("year")[["total_records", "total_fishing_hours"]]

silver = DeltaTable(SILVER_URI, storage_options=SO).to_pyarrow_dataset()
ref_flags = DeltaTable("s3://oceanpulse-silver/ref_flags",
                       storage_options=SO).to_pyarrow_dataset().to_table()
ref_gear = DeltaTable("s3://oceanpulse-silver/ref_geartype",
                      storage_options=SO).to_pyarrow_dataset().to_table()

con = duckdb.connect(":memory:")
con.execute("SET memory_limit='2GB'")
con.execute("SET threads=1")
con.execute("SET preserve_insertion_order=false")
con.execute(f"SET temp_directory='{TEMP_DIR.as_posix()}'")
con.execute("SET max_temp_directory_size='50GiB'")
con.register("ref_flags", ref_flags)
con.register("ref_geartype", ref_gear)

COLS = ["year", "month", "latitude", "longitude", "flag", "geartype",
        "hours", "fishing_hours"]


def write_year(uri, reader, y):
    """Overwrite only the partition year=y (create the table if needed)."""
    try:
        DeltaTable(uri, storage_options=SO)
        exists = True
    except Exception:
        exists = False
    if exists:
        write_deltalake(uri, reader, mode="overwrite", partition_by=["year"],
                        predicate=f"year = {y}", storage_options=SO)
    else:
        write_deltalake(uri, reader, mode="overwrite", partition_by=["year"],
                        storage_options=SO)


QUERIES = {
    T_TIME: """
        SELECT year, month,
               SUM(n_records) AS n_records,
               SUM(hours) AS total_hours,
               SUM(fishing_hours) AS total_fishing_hours,
               SUM(fishing_hours) / NULLIF(SUM(hours), 0) AS fishing_share,
               COUNT(DISTINCT flag) AS n_flags,
               COUNT(DISTINCT geartype) AS n_gear_types,
               COUNT(DISTINCT (cell_lat, cell_lon)) AS n_cells
        FROM part GROUP BY year, month ORDER BY month""",
    T_AREA: """
        SELECT year, month, cell_lat, cell_lon,
               SUM(n_records) AS n_records,
               SUM(hours) AS total_hours,
               SUM(fishing_hours) AS total_fishing_hours
        FROM part GROUP BY year, month, cell_lat, cell_lon""",
    T_FLAG: """
        SELECT p.year, p.flag,
               COALESCE(rf.country_name_fr, 'Non mappé') AS country_name_fr,
               p.geartype,
               rg.geartype_label_fr, rg.gear_category,
               p.n_records, p.total_hours, p.total_fishing_hours,
               p.total_fishing_hours / NULLIF(p.total_hours, 0) AS fishing_share
        FROM (SELECT year, flag, geartype,
                     SUM(n_records) AS n_records,
                     SUM(hours) AS total_hours,
                     SUM(fishing_hours) AS total_fishing_hours
              FROM part GROUP BY year, flag, geartype) p
        LEFT JOIN ref_flags rf ON rf.flag = p.flag
        LEFT JOIN ref_geartype rg ON rg.geartype = p.geartype""",
}

results = []
for y in range(first, last + 1):
    print(f"\n--- {y} ---")
    con.execute("DROP TABLE IF EXISTS part")
    con.execute("""
        CREATE TABLE part (year INTEGER, month INTEGER,
                           cell_lat INTEGER, cell_lon INTEGER,
                           flag VARCHAR, geartype VARCHAR,
                           n_records BIGINT, hours DOUBLE, fishing_hours DOUBLE)""")

    # One streamed scan per month -> small intermediate table
    for m in range(1, 13):
        rdr = silver.scanner(
            columns=COLS,
            filter=(pds.field("year") == y) & (pds.field("month") == m),
            batch_size=250_000).to_reader()
        con.register("src", rdr)
        con.execute("""
            INSERT INTO part
            SELECT year, month,
                   CAST(floor(latitude) AS INTEGER),
                   CAST(floor(longitude) AS INTEGER),
                   flag, geartype,
                   COUNT(*), SUM(hours), SUM(fishing_hours)
            FROM src GROUP BY ALL""").fetchall()
        con.unregister("src")
        print(f"  {y}-{m:02d} scanned")

    n_part = con.execute("SELECT COUNT(*) FROM part").fetchall()[0][0]
    print(f"  intermediate rows: {n_part:,}")

    # Write the three Gold tables for this year only
    for uri, q in QUERIES.items():
        reader = con.sql(q).to_arrow_reader(250_000)
        write_year(uri, reader, y)
        name = uri.rsplit("/", 1)[1]
        print(f"  {name}: partition year={y} written")

    # Reconcile with the exploration report
    e_rec = int(exp.loc[y, "total_records"])
    e_fh = float(exp.loc[y, "total_fishing_hours"])
    for uri in QUERIES:
        name = uri.rsplit("/", 1)[1]
        ds = DeltaTable(uri, storage_options=SO).to_pyarrow_dataset()
        t = ds.to_table(columns=[c for c in ds.schema.names
                                 if c in ("n_records", "total_fishing_hours")],
                        filter=pds.field("year") == y).to_pandas()
        rec, fh = int(t["n_records"].sum()), float(t["total_fishing_hours"].sum())
        ok = rec == e_rec and abs(fh - e_fh) <= 1e-6 * e_fh
        print(f"  CHECK {name:26s} rows={len(t):>8,} records={rec:,} "
              f"fishing_h={fh:,.1f} -> {'OK' if ok else 'MISMATCH'}")
        results.append(ok)

con.close()

print("\n" + "=" * 60)
for uri in QUERIES:
    dt = DeltaTable(uri, storage_options=SO)
    print(f"{uri.rsplit('/', 1)[1]}: version {dt.version()}")
print("RESULT:", "PASS" if all(results) else "CHECK - see MISMATCH lines")
print("=" * 60)