from pathlib import Path
import duckdb
import pandas as pd

PROJECT_DIR = Path(r"C:\Users\wiwir\OceanPulse")
DATA_DIR = PROJECT_DIR / "data" / "extracted"
WORK_DIR = PROJECT_DIR / "exploration"
RESULTS_DIR = WORK_DIR / "results"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)
P = (WORK_DIR / "parquet").as_posix() + "/fishing_*.parquet"

con = duckdb.connect(":memory:")
con.execute("SET memory_limit='3GB'")
con.execute("SET threads=2")
con.execute("SET preserve_insertion_order=false")

print("=" * 60)
print("       OCEANPULSE - PHASE 1 CHECKS (GLOBAL SCOPE)")
print("=" * 60)

# ---------- 1. Inventory: size + rows per file ----------
print("\n[1/4] File inventory")
rows = con.execute(f"""
    SELECT STRFTIME(date_clean, '%Y-%m-%d') AS day, COUNT(*) AS n_rows
    FROM read_parquet('{P}')
    WHERE date_clean IS NOT NULL
    GROUP BY day
""").fetchdf()

inv = pd.DataFrame([
    {"file": f.name, "year": f.parent.name, "day": f.stem[-10:],
     "size_mb": round(f.stat().st_size / 1024**2, 3)}
    for f in sorted(DATA_DIR.rglob("*.csv"))
]).merge(rows, on="day", how="left")
inv.to_csv(RESULTS_DIR / "13_file_inventory.csv", index=False)

unmatched = inv["n_rows"].isna().sum()
print(f"{len(inv)} files, {inv.size_mb.sum() / 1024:.2f} GB extracted, "
      f"{int(inv.n_rows.sum()):,} rows")
if unmatched:
    print(f"WARNING: {unmatched} files did not match a date (check file naming)")
print(inv.groupby("year").agg(
    files=("file", "count"),
    size_gb=("size_mb", lambda s: round(s.sum() / 1024, 3)),
    rows=("n_rows", "sum")).to_string())
print(f"Rows per file: min {int(inv.n_rows.min()):,} / "
      f"mean {int(inv.n_rows.mean()):,} / max {int(inv.n_rows.max()):,}")

# ---------- 2. Missing days ----------
print("\n[2/4] Missing days")
all_days = pd.date_range("2012-01-01", "2020-12-31").strftime("%Y-%m-%d")
missing = sorted(set(all_days) - set(inv["day"]))
print(f"{len(missing)} missing days: {missing}")
pd.DataFrame({"missing_day": missing}).to_csv(
    RESULTS_DIR / "15_missing_days.csv", index=False)

# ---------- 3. Data dictionary (one scan) ----------
print("\n[3/4] Data dictionary")
r = con.execute(f"""
    SELECT
      COUNT(*) FILTER (WHERE date_clean IS NULL),    MIN(date_clean),    MAX(date_clean),
      COUNT(*) FILTER (WHERE latitude IS NULL),      MIN(latitude),      MAX(latitude),
      COUNT(*) FILTER (WHERE longitude IS NULL),     MIN(longitude),     MAX(longitude),
      COUNT(*) FILTER (WHERE flag IS NULL),          MIN(flag),          MAX(flag),
      COUNT(*) FILTER (WHERE geartype IS NULL),      MIN(geartype),      MAX(geartype),
      COUNT(*) FILTER (WHERE hours IS NULL),         MIN(hours),         MAX(hours),
      COUNT(*) FILTER (WHERE fishing_hours IS NULL), MIN(fishing_hours), MAX(fishing_hours),
      COUNT(*) FILTER (WHERE mmsi_present IS NULL),  MIN(mmsi_present),  MAX(mmsi_present)
    FROM read_parquet('{P}')
""").fetchone()

meta = [
    ("date", "cell_ll... (CSV: date)", "DATE", "Observation day"),
    ("latitude", "cell_ll_lat", "DOUBLE", "Latitude of the lower-left corner of the grid cell"),
    ("longitude", "cell_ll_lon", "DOUBLE", "Longitude of the lower-left corner of the grid cell"),
    ("flag", "flag", "VARCHAR", "Vessel flag state (country code)"),
    ("geartype", "geartype", "VARCHAR", "Fishing gear type"),
    ("hours", "hours", "DOUBLE", "Vessel hours present in the cell that day"),
    ("fishing_hours", "fishing_hours", "DOUBLE", "Apparent fishing hours in the cell that day"),
    ("mmsi_present", "mmsi_present", "BIGINT", "Number of distinct vessels (MMSI) in the cell that day"),
]
meta[0] = ("date", "date", "DATE", "Observation day")

dico = pd.DataFrame([
    {"column": n, "csv_name": c, "target_type": t, "description": d,
     "nulls": r[i * 3], "min": r[i * 3 + 1], "max": r[i * 3 + 2]}
    for i, (n, c, t, d) in enumerate(meta)
])
print(dico.to_string(index=False))
dico.to_csv(RESULTS_DIR / "14_data_dictionary_draft.csv", index=False)

# ---------- 4. Batch candidates (5 consecutive days, mid-2020) ----------
print("\n[4/4] Batch candidates")
cand = inv[(inv.day >= "2020-06-01") & (inv.day <= "2020-06-05")][
    ["file", "day", "size_mb", "n_rows"]]
print(cand.to_string(index=False))
cand.to_csv(RESULTS_DIR / "16_batch_candidates.csv", index=False)

con.close()
print("\nDONE - files 13 to 16 are in", RESULTS_DIR)