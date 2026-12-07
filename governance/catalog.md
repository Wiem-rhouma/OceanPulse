# OceanPulse table catalog

Generated automatically on 2026-12-07 12:10:12 UTC from the Delta logs. Row counts come from log statistics. Sizes count current files only.

## Pipeline tables

| Layer | Table | Version | Files | Size | Rows | Partitions | Description |
|---|---|---|---|---|---|---|---|
| bronze | fishing_bronze | 41 | 94 | 6.8 GB | 1,072,579,934 | _batch_id | Raw daily CSV data 2012-2020, one batch per year, plus technical columns |
| gold | gold_effort_by_area | 10 | 9 | 30.6 MB | 1,641,413 | year | Fishing effort by year, month and 1-degree cell |
| gold | gold_effort_by_flag_gear | 10 | 9 | 275.3 KB | 6,257 | year | Fishing effort by year, flag and gear type, with labels |
| gold | gold_effort_by_time | 10 | 9 | 28.9 KB | 108 | year | Fishing effort by year and month |
| silver | fishing_silver | 107 | 494 | 42.5 GB | 1,072,579,934 | year,month | Validated, deduplicated data with technical id and derived columns |
| silver | ref_flags | 2 | 1 | 4.3 KB | 304 | (none) | Reference: flag code to French country name |
| silver | ref_geartype | 2 | 1 | 1.7 KB | 16 | (none) | Reference: gear type to French label and category |

### fishing_bronze

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | date | date | yes | Observation day |
| 2 | latitude | double | yes | Latitude of the lower-left corner of the grid cell |
| 3 | longitude | double | yes | Longitude of the lower-left corner of the grid cell |
| 4 | flag | string | yes | Vessel flag state (country code) |
| 5 | geartype | string | yes | Fishing gear type |
| 6 | hours | double | yes | Vessel hours present in the cell that day |
| 7 | fishing_hours | double | yes | Apparent fishing hours in the cell that day |
| 8 | mmsi_present | long | yes | Number of distinct vessels (MMSI) in the cell that day |
| 9 | _source_file | string | yes | Daily CSV file the row came from |
| 10 | _ingested_at | timestamp | yes | Bronze ingestion time (UTC) |
| 11 | _batch_id | string | yes | Batch identifier (batch_YYYY) |
| 12 | vessel_class | string | yes | SIMULATED column: large_scale or other, derived from geartype |

### gold_effort_by_area

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | year | integer | yes | Calendar year |
| 2 | month | integer | yes | Calendar month |
| 3 | cell_lat | integer | yes | Floor of latitude (1-degree cell) |
| 4 | cell_lon | integer | yes | Floor of longitude (1-degree cell) |
| 5 | n_records | decimal(38,0) | yes | Number of Silver records aggregated |
| 6 | total_hours | double | yes | Sum of hours |
| 7 | total_fishing_hours | double | yes | Sum of fishing_hours |

### gold_effort_by_flag_gear

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | year | integer | yes | Calendar year |
| 2 | flag | string | yes | Vessel flag state (country code) |
| 3 | country_name_fr | string | yes | French country name, or 'Non mappé' |
| 4 | geartype | string | yes | Fishing gear type |
| 5 | geartype_label_fr | string | yes | French gear label |
| 6 | gear_category | string | yes | Gear category (7 groups) |
| 7 | n_records | decimal(38,0) | yes | Number of Silver records aggregated |
| 8 | total_hours | double | yes | Sum of hours |
| 9 | total_fishing_hours | double | yes | Sum of fishing_hours |
| 10 | fishing_share | double | yes | total_fishing_hours / total_hours |

### gold_effort_by_time

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | year | integer | yes | Calendar year |
| 2 | month | integer | yes | Calendar month |
| 3 | n_records | decimal(38,0) | yes | Number of Silver records aggregated |
| 4 | total_hours | double | yes | Sum of hours |
| 5 | total_fishing_hours | double | yes | Sum of fishing_hours |
| 6 | fishing_share | double | yes | total_fishing_hours / total_hours |
| 7 | n_flags | long | yes | Distinct flags |
| 8 | n_gear_types | long | yes | Distinct gear types |
| 9 | n_cells | long | yes | Distinct 1-degree cells |

### fishing_silver

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | _silver_id | string | yes | Technical id: md5 of date, latitude, longitude, flag, geartype |
| 2 | date | date | yes | Observation day |
| 3 | latitude | double | yes | Latitude of the lower-left corner of the grid cell |
| 4 | longitude | double | yes | Longitude of the lower-left corner of the grid cell |
| 5 | flag | string | yes | Vessel flag state (country code) |
| 6 | geartype | string | yes | Fishing gear type |
| 7 | hours | double | yes | Vessel hours present in the cell that day |
| 8 | fishing_hours | double | yes | Apparent fishing hours in the cell that day |
| 9 | mmsi_present | long | yes | Number of distinct vessels (MMSI) in the cell that day |
| 10 | vessel_class | string | yes | SIMULATED column: large_scale or other, derived from geartype |
| 11 | year | integer | yes | Calendar year |
| 12 | month | integer | yes | Calendar month |
| 13 | fishing_ratio | double | yes | fishing_hours / hours |
| 14 | is_fishing_active | boolean | yes | True when fishing_hours > 0 |
| 15 | _source_file | string | yes | Daily CSV file the row came from |
| 16 | _batch_id | string | yes | Batch identifier (batch_YYYY) |
| 17 | _ingested_at | timestamp | yes | Bronze ingestion time (UTC) |
| 18 | _silver_at | timestamp | yes | Silver processing time (UTC) |

### ref_flags

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | flag | string | yes | Vessel flag state (country code) |
| 2 | country_name_fr | string | yes | French country name, or 'Non mappé' |
| 3 | is_mapped | boolean | yes | True when the flag has a country name |

### ref_geartype

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | geartype | string | yes | Fishing gear type |
| 2 | geartype_label_fr | string | yes | French gear label |
| 3 | gear_category | string | yes | Gear category (7 groups) |

## Governance tables

| Layer | Table | Version | Files | Size | Rows | Partitions | Description |
|---|---|---|---|---|---|---|---|
| governance | lineage_log | 0 | 1 | 11.8 KB | 205 | (none) | Reconstructed lineage between table versions |
| governance | quality_log | 8 | 9 | 33.3 KB | 864 | year | Rule results per month, from re-evaluating Bronze |
| governance | quality_log_test | 2 | 1 | 2.3 KB | 8 | (none) | Rule results on the SIMULATED injected-error test |
| governance | quality_rules | 2 | 1 | 2.8 KB | 7 | (none) | Quality rules (R1-R6 and duplicate rule D1) |

### lineage_log

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | link_id | long | yes | Sequential lineage link identifier |
| 2 | layer | string | yes | Medallion layer (bronze, silver, gold) |
| 3 | target_table | string | yes | Table produced by this link |
| 4 | target_version | long | yes | Version of the target table |
| 5 | target_commit_utc | string | yes | Commit time of the target version (UTC) |
| 6 | target_operation | string | yes | Delta operation of the target commit |
| 7 | target_partition | string | yes | Partition written by the commit |
| 8 | rows_added | long | yes | Rows added by the commit, from file statistics |
| 9 | source_table | string | yes | Table the target was built from |
| 10 | source_version | long | yes | Version of the source table that was read |
| 11 | source_detail | string | yes | Description of the source data used |
| 12 | link_method | string | yes | How the link was established |
| 13 | confidence | string | yes | documented, verified or reconstructed |
| 14 | note | string | yes | Extra remark, e.g. simulated schema change or recomputation |

### quality_log

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | source | string | yes | Origin of the result: real_data or injected_test_SIMULATED |
| 2 | batch_id | string | yes | Batch identifier the rule was evaluated on |
| 3 | year | long | yes | Calendar year |
| 4 | month | long | yes | Calendar month |
| 5 | rule_id | string | yes | Quality rule identifier |
| 6 | rows_checked | long | yes | Rows evaluated |
| 7 | rows_failed | long | yes | Rows failing the rule |
| 8 | failed_pct | double | yes | rows_failed as a percentage of rows_checked |
| 9 | status | string | yes | PASS or ROWS_FAILED |
| 10 | silver_rows | long | yes | Rows present in Silver for that month |
| 11 | run_at_utc | string | yes | Time the quality check ran (UTC) |

### quality_log_test

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | source | string | yes | Origin of the result: real_data or injected_test_SIMULATED |
| 2 | batch_id | string | yes | Batch identifier the rule was evaluated on |
| 3 | rule_id | string | yes | Quality rule identifier |
| 4 | rows_checked | long | yes | Rows evaluated |
| 5 | rows_failed | long | yes | Rows failing the rule |
| 6 | run_at_utc | string | yes | Time the quality check ran (UTC) |

### quality_rules

| # | Column | Type | Nullable | Description |
|---|---|---|---|---|
| 1 | rule_id | string | yes | Quality rule identifier |
| 2 | description | string | yes | Rule description |
| 3 | condition_sql | string | yes | SQL condition a valid row must satisfy |
| 4 | layer | string | yes | Medallion layer (bronze, silver, gold) |
| 5 | action_on_failure | string | yes | What happens to a row failing the rule |

## Demo and test tables (Phase 3 and Phase 6, not part of the pipeline)

| Table | Version | Files | Size | Rows |
|---|---|---|---|---|
| demo2_correction | 1 | 1 | 4.7 MB | 111,351 |
| demo3_bronze | 3 | 1 | 540.4 KB | 90,226 |
| demo3_deletion_registry | 0 | 1 | 4.2 KB | 6 |
| demo3_gold | 3 | 1 | 3.3 KB | 52 |
| demo3_silver | 3 | 1 | 2.4 MB | 90,226 |
| demo4_constrained | 4 | 2 | 4.6 MB | 111,451 |
| demo4_unconstrained | 1 | 2 | 4.6 MB | 112,351 |
| demo5_history | 3 | 1 | 4.6 MB | 111,351 |
| demo6_optimize | 25 | 15 | 1.1 GB | 44,890,523 |
| silver_merge_demo | 1 | 2 | 7.0 MB | 166,774 |
| test_quarantine | 0 | 1 | 560.5 KB | 12,000 |
| test_schema_evolution | 1 | 2 | 32.1 KB | 2,000 |
| test_silver | 0 | 1 | 303.1 KB | 6,000 |
