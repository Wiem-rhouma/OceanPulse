# OceanPulse

A Lakehouse pipeline on global fishing-activity data (Global Fishing Watch daily fleet CSVs, 2012-2020), built with Delta Lake, DuckDB and SeaweedFS (S3-compatible storage).

**Authors:** Rhouma Wiem and Loujein Mbarek

## Overview

| Item | Value |
|---|---|
| Source | 3,284 daily CSV files, 8 columns, 53.27 GB extracted |
| Period | 2012-01-01 to 2020-12-31 (4 days missing, all in 2013) |
| Rows | 1,072,579,934 |
| Scope | Worldwide (the Tunisian-waters coverage check was not used) |
| Architecture | Bronze -> Silver -> Gold (medallion), plus governance tables |

## Architecture

| Layer | Table | Content |
|---|---|---|
| Bronze | `fishing_bronze` | Raw values, normalised names and types, `_source_file`, `_ingested_at`, `_batch_id`. One batch per year, partitioned by batch. |
| Silver | `fishing_silver` | Technical id `_silver_id`, 6 quality rules, deduplication, derived columns, partitioned by year and month. |
| Silver | `ref_flags`, `ref_geartype` | Reference tables (French country names, gear categories). |
| Gold | `gold_effort_by_time`, `gold_effort_by_area`, `gold_effort_by_flag_gear` | Business aggregates, partitioned by year, recalculated per partition with overwrite and predicate. |
| Governance | `quality_rules`, `quality_log`, `lineage_log`, `table_catalog`, `column_catalog` | Quality, lineage and catalog. |

Verified: source, Bronze and Silver agree on rows for every year, and each Gold table matches the raw-CSV exploration report on records and fishing hours (48 of 48 checks in `phase7_final_checks.py`).

## Repository structure

```
scripts/
  1_exploration/       analyze_oceanpulse.py, phase1_checks.py, phase1_make_batches.py
  2_bronze/            bronze_ingest.py, bronze_check.py, cleanup_bronze.py
  3_silver/            silver_build.py, silver_check.py, silver_grain_check.py,
                       silver_quarantine_test.py, ref_tables.py, silver_merge_demo.py
  4_gold/              gold_build.py
  5_scenarios/         phase5_scenarios_a.py, _b.py, _c.py
  6_lakehouse_demos/   phase6_demo1 ... phase6_demo6
  7_governance/        phase7_quality_log.py, phase7_lineage_log.py,
                       phase7_catalog.py, phase7_final_checks.py
exploration/results/   exploration reports (CSV)
scenarios/             business scenarios: SQL, CSV, charts, interactive map
phase6/                Lakehouse demonstration outputs
governance/            quality log, lineage log, catalog, final checks
docker/                SeaweedFS setup
```

Not in the repository (too large or secret): `data/`, `exploration/parquet/`, DuckDB files, `.env`.

## Setup

1. Python 3.13 virtual environment, then `pip install deltalake duckdb pyarrow pandas boto3 python-dotenv matplotlib plotly`.
2. Start SeaweedFS with Docker (see `docker/`). S3 endpoint: `http://localhost:8333`.
3. Create a `.env` file in the project root (never commit it):

```
S3_ENDPOINT_URL=http://localhost:8333
S3_ACCESS_KEY=<your key>
S3_SECRET_KEY=<your secret>
S3_REGION=us-east-1
S3_BUCKET=oceanpulse-bronze
```

4. Extract the CSVs to `data/extracted/<year>/`.

Note: the scripts define `PROJECT_DIR` as an absolute Windows path (`C:\Users\wiwir\OceanPulse`). Change it at the top of each script if the project lives elsewhere.

## Run order

```powershell
python .\scripts\1_exploration\analyze_oceanpulse.py
python .\scripts\1_exploration\phase1_checks.py
python .\scripts\2_bronze\bronze_ingest.py 2012 2020
python .\scripts\2_bronze\bronze_check.py
python .\scripts\3_silver\silver_build.py 2012 2020
python .\scripts\3_silver\ref_tables.py
python .\scripts\3_silver\silver_check.py
python .\scripts\4_gold\gold_build.py 2012 2020
python .\scripts\5_scenarios\phase5_scenarios_a.py
python .\scripts\5_scenarios\phase5_scenarios_b.py
python .\scripts\5_scenarios\phase5_scenarios_c.py
python .\scripts\6_lakehouse_demos\phase6_demo1_schema_evolution.py   # then demo2 ... demo6
python .\scripts\7_governance\phase7_quality_log.py 2012 2020
python .\scripts\7_governance\phase7_lineage_log.py
python .\scripts\7_governance\phase7_catalog.py
python .\scripts\7_governance\phase7_final_checks.py
```

Large years (2018-2020) are loaded month by month because of a Windows memory limit. Re-running a script skips what is already loaded.

## Business scenarios (Phase 5)

1. Fishing hotspots (1 degree cells), static map and interactive HTML map
2. Annual trend of fishing effort
3. Seasonality by month
4. Flag-state comparison
5. Gear comparison by category
6. Concentration of effort over time
7. Lakehouse: time travel on a Gold table
8. Lakehouse: partition recalculation (only the recomputed year is rewritten)

## Lakehouse demonstrations (Phase 6)

1. Schema evolution
2. Correction with MERGE, audited with time travel
3. Deletion across layers, VACUUM and a deletion registry
4. CHECK constraints and atomicity
5. Transaction history, time travel by timestamp, RESTORE
6. Compaction, Z-order and a measured comparison


