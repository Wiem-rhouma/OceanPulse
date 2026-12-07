import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import boto3
import duckdb
import pandas as pd
import pyarrow as pa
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

GOV_BUCKET = "oceanpulse-governance"
BRONZE_URI = "s3://oceanpulse-bronze/fishing_bronze"
SILVER_URI = "s3://oceanpulse-silver/fishing_silver"
T_LOG = f"s3://{GOV_BUCKET}/quality_log"
T_RULES = f"s3://{GOV_BUCKET}/quality_rules"
T_TEST = f"s3://{GOV_BUCKET}/quality_log_test"
OUT = PROJECT_DIR / "governance"
OUT.mkdir(parents=True, exist_ok=True)
TEMP_DIR = PROJECT_DIR / "exploration" / "duckdb_temp"
TEMP_DIR.mkdir(parents=True, exist_ok=True)
checks = []

print("=" * 60)
print(f"  OCEANPULSE - PHASE 7: QUALITY LOG ({first}-{last})")
print("=" * 60)

s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])
try:
    s3.head_bucket(Bucket=GOV_BUCKET)
except ClientError:
    s3.create_bucket(Bucket=GOV_BUCKET)
print(f"Bucket '{GOV_BUCKET}' OK")

gear = pd.read_csv(PROJECT_DIR / "exploration" / "results" / "05_activity_by_gear.csv")
gear_sql = ",".join("'" + g.replace("'", "''") + "'"
                    for g in sorted(gear["geartype"].dropna().unique()))

# rule_id, description, condition that must be TRUE for a valid row
RULES = [
    ("R1_coordinates", "latitude in [-90, 90] and longitude in [-180, 180]",
     "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180"),
    ("R2_date_range", "date between 2012-01-01 and 2020-12-31",
     "date BETWEEN DATE '2012-01-01' AND DATE '2020-12-31'"),
    ("R3_flag_missing", "flag is not null and not empty",
     "flag IS NOT NULL AND TRIM(flag) <> ''"),
    ("R4_geartype_unknown", "geartype is one of the 16 known gear types",
     f"geartype IN ({gear_sql})"),
    ("R5_negative_hours", "hours >= 0 and fishing_hours >= 0",
     "hours >= 0 AND fishing_hours >= 0"),
    ("R6_fishing_gt_hours", "fishing_hours <= hours",
     "fishing_hours <= hours"),
]
fail_exprs = [f"NOT COALESCE({ok}, false)" for _, _, ok in RULES]
any_expr = " OR ".join(f"({e})" for e in fail_exprs)
RULE_SQL = ("SELECT COUNT(*), "
            + ", ".join(f"COUNT(*) FILTER (WHERE {e})" for e in fail_exprs)
            + f", COUNT(*) FILTER (WHERE {any_expr}) FROM src")

now_str = lambda: datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def write_year(uri, table, y):
    """Overwrite only the partition year=y (create the table if needed)."""
    try:
        DeltaTable(uri, storage_options=SO)
        exists = True
    except Exception:
        exists = False
    if exists:
        write_deltalake(uri, table, mode="overwrite", partition_by=["year"],
                        predicate=f"year = {y}", storage_options=SO)
    else:
        write_deltalake(uri, table, mode="overwrite", partition_by=["year"],
                        storage_options=SO)


# ---- 1. Rules table ----
rules_df = pd.DataFrame(
    [{"rule_id": r, "description": d, "condition_sql": c,
      "layer": "silver", "action_on_failure": "quarantine"} for r, d, c in RULES]
    + [{"rule_id": "D1_duplicate", "description":
        "one row per _silver_id (date, latitude, longitude, flag, geartype)",
        "condition_sql": "row_number() over (partition by _silver_id) = 1",
        "layer": "silver", "action_on_failure": "drop (keep first)"}])
write_deltalake(T_RULES, pa.Table.from_pandas(rules_df, preserve_index=False),
                mode="overwrite", storage_options=SO)
rules_df.to_csv(OUT / "quality_rules.csv", index=False)
print(f"\n[1] quality_rules written: {len(rules_df)} rules")

# ---- 2. Real data: re-evaluate the rules on Bronze, month by month ----
bronze = DeltaTable(BRONZE_URI, storage_options=SO).to_pyarrow_dataset()
silver = DeltaTable(SILVER_URI, storage_options=SO).to_pyarrow_dataset()
COLS = ["date", "latitude", "longitude", "flag", "geartype",
        "hours", "fishing_hours"]

con = duckdb.connect(":memory:")
con.execute("SET memory_limit='2GB'")
con.execute("SET threads=1")
con.execute("SET preserve_insertion_order=false")
con.execute(f"SET temp_directory='{TEMP_DIR.as_posix()}'")
con.execute("SET max_temp_directory_size='50GiB'")


def month_filter(y, m):
    start = date(y, m, 1)
    end = date(y + 1, 1, 1) if m == 12 else date(y, m + 1, 1)
    return ((pds.field("_batch_id") == f"batch_{y}")
            & (pds.field("date") >= start) & (pds.field("date") < end))


print("\n[2] Rule evaluation on Bronze")
for y in range(first, last + 1):
    batch_id = f"batch_{y}"
    run_at = now_str()
    rows = []
    sum_checked = 0
    for m in range(1, 13):
        rdr = bronze.scanner(columns=COLS, filter=month_filter(y, m),
                             batch_size=250_000).to_reader()
        con.register("src", rdr)
        res = con.execute(RULE_SQL).fetchall()[0]
        con.unregister("src")
        n, fails, any_fail = res[0], list(res[1:1 + len(RULES)]), res[-1]
        n_silver = silver.count_rows(
            filter=(pds.field("year") == y) & (pds.field("month") == m))
        dups = n - any_fail - n_silver
        sum_checked += n

        entries = [(r[0], f) for r, f in zip(RULES, fails)]
        entries += [("ANY_RULE_quarantined", any_fail), ("D1_duplicate", dups)]
        for rid, f in entries:
            rows.append({"source": "real_data", "batch_id": batch_id, "year": y,
                         "month": m, "rule_id": rid, "rows_checked": n,
                         "rows_failed": int(f),
                         "failed_pct": round(100.0 * f / n, 6) if n else 0.0,
                         "status": "PASS" if f == 0 else "ROWS_FAILED",
                         "silver_rows": n_silver, "run_at_utc": run_at})
        print(f"  {y}-{m:02d}: checked={n:,}  failed_any={any_fail:,}  "
              f"duplicates={dups:,}  silver={n_silver:,}")
        checks.append((f"{y}-{m:02d}: duplicates not negative", dups >= 0))

    n_batch = bronze.count_rows(filter=pds.field("_batch_id") == batch_id)
    print(f"  {y}: monthly total {sum_checked:,} vs Bronze batch {n_batch:,}")
    checks.append((f"{y}: monthly counts add up to the Bronze batch",
                   sum_checked == n_batch))
    write_year(T_LOG, pa.Table.from_pandas(pd.DataFrame(rows), preserve_index=False), y)
    print(f"  {y}: quality_log partition written")
con.close()

# ---- 3. Injected test: summarise the quarantine test ----
print("\n[3] Injected-error test (SIMULATED)")
TEST_CHECKED = 20_000      # rows in the test batch built by silver_quarantine_test.py
try:
    q = DeltaTable("s3://oceanpulse-silver/test_quarantine", storage_options=SO) \
        .to_pyarrow_dataset().to_table(columns=["reject_reason"]).to_pandas()
    n_valid = DeltaTable("s3://oceanpulse-silver/test_silver", storage_options=SO) \
        .to_pyarrow_dataset().count_rows()
    trows = []
    for rid, _, _ in RULES:
        f = int(q["reject_reason"].str.contains(rid, regex=False).sum())
        trows.append({"source": "injected_test_SIMULATED",
                      "batch_id": "test_2020-06-01", "rule_id": rid,
                      "rows_checked": TEST_CHECKED, "rows_failed": f})
    trows.append({"source": "injected_test_SIMULATED", "batch_id": "test_2020-06-01",
                  "rule_id": "ANY_RULE_quarantined", "rows_checked": TEST_CHECKED,
                  "rows_failed": len(q)})
    dups_test = TEST_CHECKED - n_valid - len(q)
    trows.append({"source": "injected_test_SIMULATED", "batch_id": "test_2020-06-01",
                  "rule_id": "D1_duplicate", "rows_checked": TEST_CHECKED,
                  "rows_failed": dups_test})
    tdf = pd.DataFrame(trows)
    tdf["run_at_utc"] = now_str()
    write_deltalake(T_TEST, pa.Table.from_pandas(tdf, preserve_index=False),
                    mode="overwrite", storage_options=SO)
    tdf.to_csv(OUT / "quality_log_test.csv", index=False)
    print(tdf[["rule_id", "rows_checked", "rows_failed"]].to_string(index=False))
    exp = {"R1_coordinates": 2000, "R2_date_range": 2000, "R3_flag_missing": 2000,
           "R4_geartype_unknown": 2000, "R5_negative_hours": 2000,
           "R6_fishing_gt_hours": 4000, "ANY_RULE_quarantined": 12000,
           "D1_duplicate": 2000}
    got = dict(zip(tdf.rule_id, tdf.rows_failed))
    checks.append(("injected test matches the injected defects", got == exp))
except Exception as e:
    print(f"  test tables not available ({type(e).__name__}); skipped")

# ---- 4. Export the full log ----
log_all = DeltaTable(T_LOG, storage_options=SO).to_pyarrow_dataset() \
    .to_table().to_pandas().sort_values(["year", "month", "rule_id"])
log_all.to_csv(OUT / "quality_log.csv", index=False)
print(f"\n[4] quality_log.csv: {len(log_all):,} rows, years "
      f"{sorted(log_all.year.unique())}")
summ = (log_all[log_all.rule_id.isin(["ANY_RULE_quarantined", "D1_duplicate"])]
        .pivot_table(index="year", columns="rule_id", values="rows_failed", aggfunc="sum"))
chk = log_all[log_all.rule_id == "D1_duplicate"].groupby("year")["rows_checked"].sum()
summ.insert(0, "rows_checked", chk)
print(summ.to_string())

print("\nCHECKS")
for name, ok in checks:
    print(f"  {'OK ' if ok else 'FAIL'}  {name}")
print("\nRESULT:", "PASS" if all(ok for _, ok in checks) else "CHECK")
print("=" * 60)