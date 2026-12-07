import os
from pathlib import Path

import pandas as pd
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
    "connect_timeout": "60s",
}
RES = PROJECT_DIR / "exploration" / "results"
GOV = PROJECT_DIR / "governance"
GOV.mkdir(parents=True, exist_ok=True)
YEARS = range(2012, 2021)
rows = []


def check(section, name, ok, detail=""):
    rows.append({"section": section, "check": name,
                 "result": "OK" if ok else "FAIL", "detail": detail})
    print(f"  {'OK ' if ok else 'FAIL'}  {name}" + (f"  [{detail}]" if detail else ""))


def dt(bucket, name):
    return DeltaTable(f"s3://{bucket}/{name}", storage_options=SO)


print("=" * 60)
print("  OCEANPULSE - PHASE 7: FINAL CHECKS")
print("=" * 60)

# ---------------------------------------------------------------- 1. Chain
print("\n[1] Row counts across the chain")
inv = pd.read_csv(RES / "13_file_inventory.csv")
inv_year = inv.groupby("year")["n_rows"].sum()
inv_year.index = inv_year.index.astype(int)
exp = pd.read_csv(RES / "02_yearly_evolution.csv").set_index("year")

check("chain", "3,284 source CSV files in the inventory", len(inv) == 3284, f"{len(inv)} files")
check("chain", "source total = 1,072,579,934 rows",
      int(inv_year.sum()) == 1_072_579_934, f"{int(inv_year.sum()):,}")

bds = dt("oceanpulse-bronze", "fishing_bronze").to_pyarrow_dataset()
sds = dt("oceanpulse-silver", "fishing_silver").to_pyarrow_dataset()
gold = {}
for n in ("gold_effort_by_time", "gold_effort_by_area", "gold_effort_by_flag_gear"):
    t = dt("oceanpulse-gold", n).to_pyarrow_dataset().to_table(
        columns=["year", "n_records", "total_fishing_hours"]).to_pandas()
    gold[n] = t.groupby("year")[["n_records", "total_fishing_hours"]].sum()

for y in YEARS:
    src = int(inv_year[y])
    b = bds.count_rows(filter=pds.field("_batch_id") == f"batch_{y}")
    s = sds.count_rows(filter=pds.field("year") == y)
    check("chain", f"{y}: source = Bronze = Silver", src == b == s,
          f"{src:,} / {b:,} / {s:,}")
    e_fh = float(exp.loc[y, "total_fishing_hours"])
    for n, g in gold.items():
        rec, fh = int(g.loc[y, "n_records"]), float(g.loc[y, "total_fishing_hours"])
        check("chain", f"{y}: {n} records and fishing hours match",
              rec == src and abs(fh - e_fh) <= 1e-6 * e_fh,
              f"records={rec:,} hours={fh:,.1f}")

# ---------------------------------------------------------------- 2. Schema
print("\n[2] Schema")
bcols = [f.name for f in dt("oceanpulse-bronze", "fishing_bronze").schema().fields]
scols = [f.name for f in dt("oceanpulse-silver", "fishing_silver").schema().fields]
check("schema", "Bronze has 12 columns incl. vessel_class",
      len(bcols) == 12 and "vessel_class" in bcols, f"{len(bcols)} columns")
check("schema", "Silver has 18 columns incl. _silver_id",
      len(scols) == 18 and "_silver_id" in scols, f"{len(scols)} columns")
tot = filled = 0
for b in bds.scanner(columns=["vessel_class"],
                     filter=pds.field("_batch_id") == "batch_2012",
                     batch_size=1_000_000).to_batches():
    tot += b.num_rows
    filled += b.num_rows - b.column(0).null_count
check("schema", "vessel_class is NULL on all 2012 Bronze rows (read in batches)",
      tot == 13_075_812 and filled == 0, f"rows={tot:,} filled={filled}")

# ---------------------------------------------------------------- 3. Governance
print("\n[3] Governance")
ql = dt("oceanpulse-governance", "quality_log").to_pyarrow_dataset().to_table().to_pandas()
check("governance", "quality_log has 864 rows (9 years x 12 months x 8 entries)",
      len(ql) == 864, f"{len(ql)} rows")
real = ql[ql.source == "real_data"]
check("governance", "quality_log: 0 quarantined and 0 duplicates on real data",
      int(real[real.rule_id.isin(["ANY_RULE_quarantined", "D1_duplicate"])]
          .rows_failed.sum()) == 0)
check("governance", "quality_log covers 108 months",
      real[["year", "month"]].drop_duplicates().shape[0] == 108)

lin = dt("oceanpulse-governance", "lineage_log").to_pyarrow_dataset().to_table().to_pandas()
check("governance", "lineage_log has 205 links", len(lin) == 205, f"{len(lin)} links")
check("governance", "lineage_log covers bronze, silver and gold",
      set(lin.layer) == {"bronze", "silver", "gold"})

tc = dt("oceanpulse-governance", "table_catalog").to_pyarrow_dataset().to_table().to_pandas()
cc = dt("oceanpulse-governance", "column_catalog").to_pyarrow_dataset().to_table().to_pandas()
pipe = cc[cc.table_kind != "demo/test"]
check("governance", "table_catalog lists the 5 pipeline tables",
      {"fishing_bronze", "fishing_silver", "gold_effort_by_time",
       "gold_effort_by_area", "gold_effort_by_flag_gear"} <= set(tc.table_name))
check("governance", "column documentation coverage is 100%",
      bool((pipe.description_source == "dictionary").all()),
      f"{len(cc)} columns in the catalog")

data_ok = all(r["result"] == "OK" for r in rows)

# ---------------------------------------------------------------- 4. Files
print("\n[4] Output files (do not affect the result)")
EXPECTED = {
    "exploration/results": [f"{n}.csv" for n in (
        "01_global_overview", "02_yearly_evolution", "03_monthly_evolution",
        "04_activity_by_flag", "05_activity_by_gear", "06_mmsi_present_distribution",
        "07_global_data_quality", "08_top_100_fishing_cells",
        "09_yearly_activity_by_gear", "10_yearly_activity_by_flag",
        "13_file_inventory", "14_data_dictionary_draft", "15_missing_days",
        "16_batch_candidates")],
    "scenarios": [
        "scenario1_hotspots_map.png", "scenario1_hotspots_map.html",
        "scenario1_hotspots_top5000.csv", "scenario1_top100_fishing_grounds.csv",
        "scenario2_annual_trend.png", "scenario2_annual_trend.csv",
        "scenario3_seasonality.png", "scenario3_seasonality.csv",
        "scenario4_flags.png", "scenario4_flags_top50.csv",
        "scenario5_gear.png", "scenario5_gear_categories.csv", "scenario5_gear_by_year.csv",
        "scenario6_concentration.png", "scenario6_concentration.csv",
        "scenario7_time_travel.png", "scenario7_time_travel.csv",
        "scenario8_partition_recalc.csv",
        "sql/scenario1_hotspots.sql", "sql/scenario2_annual_trend.sql",
        "sql/scenario3_seasonality.sql", "sql/scenario4_flags.sql",
        "sql/scenario5_gear_categories.sql", "sql/scenario5b_gear_by_year.sql",
        "sql/scenario6_concentration.sql"],
    "phase6": [f"demo{i}_output.txt" for i in range(1, 7)] + [
        "demo2_audit_changes.csv", "demo3_deletion_registry.csv",
        "demo4_constraint_tests.csv", "demo5_history.csv", "demo5_versions.csv",
        "demo6_measurements.csv"],
    "governance": [
        "quality_rules.csv", "quality_log.csv", "quality_log_test.csv",
        "lineage_log.csv", "lineage_summary.csv", "table_catalog.csv",
        "column_catalog.csv", "catalog.md", "quality_log_output.txt",
        "lineage_log_output.txt", "catalog_output.txt"],
}
missing = []
for folder, names in EXPECTED.items():
    absent = [n for n in names if not (PROJECT_DIR / folder / n).exists()]
    print(f"  {folder:22s} {len(names) - len(absent)}/{len(names)} present")
    for n in absent:
        missing.append(f"{folder}/{n}")
        rows.append({"section": "files", "check": f"{folder}/{n}",
                     "result": "MISSING", "detail": ""})
if missing:
    print("\n  Missing files:")
    for m in missing:
        print(f"    - {m}")

pd.DataFrame(rows).to_csv(GOV / "final_checks.csv", index=False)
n_ok = sum(r["result"] == "OK" for r in rows)
n_fail = sum(r["result"] == "FAIL" for r in rows)
print(f"\nData checks: {n_ok} OK, {n_fail} FAIL | files missing: {len(missing)}")
print("RESULT:", "PASS" if data_ok else "CHECK - see FAIL lines")
print(f"Written: {GOV / 'final_checks.csv'}")
print("=" * 60)