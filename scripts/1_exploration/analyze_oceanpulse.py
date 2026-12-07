from pathlib import Path
import csv
import shutil
import duckdb

# ============================================================
# 1. CONFIGURATION
# ============================================================
PROJECT_DIR = Path(r"C:\Users\wiwir\OceanPulse")
DATA_DIR = PROJECT_DIR / "data" / "extracted"

# >>> Mets WORK_DIR sur un disque avec au moins 5-10 Go libres (ex: D:\OceanPulse_work)
WORK_DIR = PROJECT_DIR / "exploration"

RESULTS_DIR = WORK_DIR / "results"
TEMP_DIR = WORK_DIR / "duckdb_temp"
PARQUET_DIR = WORK_DIR / "parquet"
DB_PATH = WORK_DIR / "oceanpulse_exploration.duckdb"

YEARS = range(2012, 2021)
EXPECTED_COLUMNS = {
    "date", "cell_ll_lat", "cell_ll_lon", "flag",
    "geartype", "hours", "fishing_hours", "mmsi_present",
}

MEMORY_LIMIT = "3GB"
THREADS = 2
MIN_FREE_GB = 5

def sql_path(p: Path) -> str:
    return str(p.resolve()).replace("\\", "/").replace("'", "''")

# ============================================================
# 2. VERIFICATIONS
# ============================================================
print("\n" + "=" * 60)
print("       OCEANPULSE - GLOBAL DATA EXPLORATION")
print("=" * 60)

if not DATA_DIR.exists():
    raise FileNotFoundError(f"Dossier des donnees introuvable : {DATA_DIR}")

for d in (WORK_DIR, RESULTS_DIR, TEMP_DIR, PARQUET_DIR):
    d.mkdir(parents=True, exist_ok=True)

free_gb = shutil.disk_usage(WORK_DIR).free / 1024**3
print(f"Espace libre sur le disque de travail : {free_gb:.1f} Go")
if free_gb < MIN_FREE_GB:
    raise RuntimeError(
        f"Seulement {free_gb:.1f} Go libres. Change WORK_DIR vers un autre "
        f"disque ou libere de l'espace (minimum conseille : {MIN_FREE_GB} Go)."
    )

# ============================================================
# 3. INVENTAIRE + SCHEMA
# ============================================================
print("\n[1/7] INVENTAIRE DES DONNEES")
files_by_year = {}
for year in YEARS:
    year_dir = DATA_DIR / str(year)
    if not year_dir.exists():
        raise FileNotFoundError(f"Dossier manquant pour {year} : {year_dir}")
    files = sorted(year_dir.rglob("*.csv"))
    if not files:
        raise RuntimeError(f"Aucun CSV pour {year}")
    files_by_year[year] = files
    print(f"{year} : {len(files)} fichiers CSV")

total_files = sum(len(f) for f in files_by_year.values())
print("-" * 60)
print(f"Nombre total de fichiers CSV : {total_files}")

print("\n[2/7] VERIFICATION DU SCHEMA")
schema_errors = []
for files in files_by_year.values():
    for fp in files:
        try:
            with open(fp, "r", encoding="utf-8-sig", newline="") as f:
                header = next(csv.reader(f))
            cols = {c.strip() for c in header}
            if cols != EXPECTED_COLUMNS:
                schema_errors.append({"file": str(fp),
                                      "missing": EXPECTED_COLUMNS - cols,
                                      "unexpected": cols - EXPECTED_COLUMNS})
        except Exception as e:
            schema_errors.append({"file": str(fp), "error": str(e)})

if schema_errors:
    for e in schema_errors[:10]:
        print(e)
    raise RuntimeError("Verification du schema echouee.")
print("Les fichiers possedent tous les 8 champs attendus.")

# ============================================================
# 4. DUCKDB (base d'agregats sur le disque, 148 Go libres)
# ============================================================
print("\n[3/7] INITIALISATION DE DUCKDB")
AGG_DB = WORK_DIR / "oceanpulse_agg.duckdb"
if AGG_DB.exists():
    AGG_DB.unlink()

con = duckdb.connect(str(AGG_DB))
con.execute("SET memory_limit = '3GB'")
con.execute("SET threads = 2")
con.execute(f"SET temp_directory = '{sql_path(TEMP_DIR)}'")
con.execute("SET max_temp_directory_size = '50GiB'")
con.execute("SET preserve_insertion_order = false")
print("Connexion DuckDB reussie.")

# ============================================================
# 5. CSV -> PARQUET (ignore si deja fait)
# ============================================================
print("\n[4/7] CONVERSION CSV -> PARQUET")
for year, files in files_by_year.items():
    out = PARQUET_DIR / f"fishing_{year}.parquet"
    if out.exists():
        print(f"{year} : deja converti, ignore")
        continue
    files_sql = ",".join(f"'{sql_path(p)}'" for p in files)
    tmp_out = out.with_suffix(".tmp")
    con.execute(f"""
        COPY (
            SELECT TRY_CAST(date AS DATE) AS date_clean,
                   TRY_CAST(cell_ll_lat AS DOUBLE) AS latitude,
                   TRY_CAST(cell_ll_lon AS DOUBLE) AS longitude,
                   flag, geartype,
                   TRY_CAST(hours AS DOUBLE) AS hours,
                   TRY_CAST(fishing_hours AS DOUBLE) AS fishing_hours,
                   TRY_CAST(mmsi_present AS BIGINT) AS mmsi_present
            FROM read_csv([{files_sql}], header=true, union_by_name=true,
                          all_varchar=true, null_padding=true)
        ) TO '{sql_path(tmp_out)}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    tmp_out.rename(out)
    print(f"{year} : OK")

# ============================================================
# 6. AGREGATION ANNEE PAR ANNEE (depuis le Parquet)
# ============================================================
print("\n[5/7] AGREGATION ANNEE PAR ANNEE")

con.execute("""
    CREATE TABLE agg_day (
        date_clean DATE, flag VARCHAR, geartype VARCHAR, mmsi_present BIGINT,
        n_records BIGINT, hours DOUBLE, fishing_hours DOUBLE,
        n_bad_num BIGINT, n_bad_mmsi BIGINT, n_bad_coord BIGINT,
        n_fish_gt_hours BIGINT, n_neg_hours BIGINT, n_neg_fishing BIGINT
    )
""")
con.execute("""
    CREATE TABLE agg_cell (
        year INTEGER, latitude DOUBLE, longitude DOUBLE,
        n_records BIGINT, hours DOUBLE, fishing_hours DOUBLE
    )
""")

for year in files_by_year:
    pq = sql_path(PARQUET_DIR / f"fishing_{year}.parquet")

    con.execute(f"""
        INSERT INTO agg_day
        SELECT date_clean, flag, geartype, mmsi_present,
               COUNT(*), SUM(hours), SUM(fishing_hours),
               COUNT(*) FILTER (WHERE hours IS NULL OR fishing_hours IS NULL),
               COUNT(*) FILTER (WHERE mmsi_present IS NULL),
               COUNT(*) FILTER (WHERE latitude IS NULL OR longitude IS NULL
                                OR latitude < -90 OR latitude > 90
                                OR longitude < -180 OR longitude > 180),
               COUNT(*) FILTER (WHERE fishing_hours > hours),
               COUNT(*) FILTER (WHERE hours < 0),
               COUNT(*) FILTER (WHERE fishing_hours < 0)
        FROM read_parquet('{pq}')
        GROUP BY date_clean, flag, geartype, mmsi_present
    """)

    con.execute(f"""
        INSERT INTO agg_cell
        SELECT {year}, latitude, longitude, COUNT(*), SUM(hours), SUM(fishing_hours)
        FROM read_parquet('{pq}')
        WHERE latitude IS NOT NULL AND longitude IS NOT NULL
        GROUP BY latitude, longitude
    """)
    print(f"{year} : OK")

# ============================================================
# 7. RAPPORTS (sur les tables d'agregats)
# ============================================================
print("\n[6/7] ANALYSE EXPLORATOIRE")

def export_csv(query, filename):
    out = sql_path(RESULTS_DIR / filename)
    con.execute(f"COPY ({query}) TO '{out}' (HEADER, DELIMITER ',')")
    print(f"Rapport genere : {filename}")

queries = {
 "01_global_overview.csv": """
    SELECT SUM(n_records) AS total_records, MIN(date_clean) AS first_date,
           MAX(date_clean) AS last_date, COUNT(DISTINCT date_clean) AS distinct_days,
           COUNT(DISTINCT flag) AS distinct_flags,
           COUNT(DISTINCT geartype) AS distinct_gear_types,
           SUM(hours) AS total_hours, SUM(fishing_hours) AS total_fishing_hours,
           SUM(hours)/SUM(n_records) AS average_hours,
           SUM(fishing_hours)/SUM(n_records) AS average_fishing_hours
    FROM agg_day""",
 "02_yearly_evolution.csv": """
    SELECT YEAR(date_clean) AS year, SUM(n_records) AS total_records,
           COUNT(DISTINCT date_clean) AS active_days,
           COUNT(DISTINCT flag) AS distinct_flags,
           COUNT(DISTINCT geartype) AS distinct_gear_types,
           SUM(hours) AS total_hours, SUM(fishing_hours) AS total_fishing_hours,
           SUM(fishing_hours)/SUM(n_records) AS average_fishing_hours
    FROM agg_day WHERE date_clean IS NOT NULL GROUP BY year ORDER BY year""",
 "03_monthly_evolution.csv": """
    SELECT STRFTIME(date_clean, '%Y-%m') AS year_month,
           SUM(n_records) AS total_records, SUM(hours) AS total_hours,
           SUM(fishing_hours) AS total_fishing_hours
    FROM agg_day WHERE date_clean IS NOT NULL
    GROUP BY year_month ORDER BY year_month""",
 "04_activity_by_flag.csv": """
    SELECT flag, SUM(n_records) AS total_records, SUM(hours) AS total_hours,
           SUM(fishing_hours) AS total_fishing_hours
    FROM agg_day GROUP BY flag ORDER BY total_fishing_hours DESC""",
 "05_activity_by_gear.csv": """
    SELECT geartype, SUM(n_records) AS total_records, SUM(hours) AS total_hours,
           SUM(fishing_hours) AS total_fishing_hours
    FROM agg_day GROUP BY geartype ORDER BY total_fishing_hours DESC""",
 "06_mmsi_present_distribution.csv": """
    SELECT CAST(mmsi_present AS VARCHAR) AS mmsi_present_value,
           SUM(n_records) AS total_records
    FROM agg_day GROUP BY mmsi_present_value ORDER BY total_records DESC""",
 "07_global_data_quality.csv": """
    SELECT SUM(n_records) AS total_records,
           SUM(n_records) FILTER (WHERE date_clean IS NULL) AS invalid_dates,
           SUM(n_bad_coord) AS invalid_or_out_of_range_coordinates,
           SUM(n_records) FILTER (WHERE flag IS NULL OR TRIM(flag)='') AS missing_flags,
           SUM(n_records) FILTER (WHERE geartype IS NULL OR TRIM(geartype)='') AS missing_gear_types,
           SUM(n_bad_num) AS invalid_hours_or_fishing_hours,
           SUM(n_bad_mmsi) AS invalid_mmsi_present,
           SUM(n_neg_hours) AS negative_hours,
           SUM(n_neg_fishing) AS negative_fishing_hours,
           SUM(n_fish_gt_hours) AS fishing_hours_greater_than_hours
    FROM agg_day""",
 "08_top_100_fishing_cells.csv": """
    SELECT latitude, longitude, SUM(n_records) AS total_records,
           SUM(hours) AS total_hours, SUM(fishing_hours) AS total_fishing_hours
    FROM agg_cell GROUP BY latitude, longitude
    ORDER BY total_fishing_hours DESC LIMIT 100""",
 "09_yearly_activity_by_gear.csv": """
    SELECT YEAR(date_clean) AS year, geartype, SUM(n_records) AS total_records,
           SUM(fishing_hours) AS total_fishing_hours
    FROM agg_day WHERE date_clean IS NOT NULL
    GROUP BY year, geartype ORDER BY year, total_fishing_hours DESC""",
 "10_yearly_activity_by_flag.csv": """
    SELECT YEAR(date_clean) AS year, flag, SUM(n_records) AS total_records,
           SUM(fishing_hours) AS total_fishing_hours
    FROM agg_day WHERE date_clean IS NOT NULL
    GROUP BY year, flag ORDER BY year, total_fishing_hours DESC""",
}

for fname, q in queries.items():
    try:
        export_csv(q, fname)
    except Exception as e:
        print(f"ECHEC {fname} : {e}")   # un rapport en echec ne bloque pas les autres

print("\n[6/7] RESULTATS PRINCIPAUX")
for title, key in [("VUE D'ENSEMBLE", "01_global_overview.csv"),
                   ("EVOLUTION ANNUELLE", "02_yearly_evolution.csv"),
                   ("QUALITE DES DONNEES", "07_global_data_quality.csv")]:
    print(f"\n{title}")
    print(con.execute(queries[key]).fetchdf().to_string(index=False))

con.close()
print("\n[7/7] TERMINE")
print("=" * 60)
print(f"Parquet : {PARQUET_DIR}\nResultats : {RESULTS_DIR}")
