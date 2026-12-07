import os
import re
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pandas as pd
import pyarrow as pa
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
BUCKETS = {"oceanpulse-bronze": "bronze", "oceanpulse-silver": "silver",
           "oceanpulse-gold": "gold", "oceanpulse-governance": "governance"}
GOV = "oceanpulse-governance"
SELF = {"table_catalog", "column_catalog"}
OUT = PROJECT_DIR / "governance"
OUT.mkdir(parents=True, exist_ok=True)
NOW = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
checks = []

TABLE_DOC = {
    "fishing_bronze": "Raw daily CSV data 2012-2020, one batch per year, plus technical columns",
    "fishing_silver": "Validated, deduplicated data with technical id and derived columns",
    "ref_flags": "Reference: flag code to French country name",
    "ref_geartype": "Reference: gear type to French label and category",
    "gold_effort_by_time": "Fishing effort by year and month",
    "gold_effort_by_area": "Fishing effort by year, month and 1-degree cell",
    "gold_effort_by_flag_gear": "Fishing effort by year, flag and gear type, with labels",
    "quality_rules": "Quality rules (R1-R6 and duplicate rule D1)",
    "quality_log": "Rule results per month, from re-evaluating Bronze",
    "quality_log_test": "Rule results on the SIMULATED injected-error test",
    "lineage_log": "Reconstructed lineage between table versions",
}
COL_DOC = {
    "date": "Observation day",
    "latitude": "Latitude of the lower-left corner of the grid cell",
    "longitude": "Longitude of the lower-left corner of the grid cell",
    "flag": "Vessel flag state (country code)",
    "geartype": "Fishing gear type",
    "hours": "Vessel hours present in the cell that day",
    "fishing_hours": "Apparent fishing hours in the cell that day",
    "mmsi_present": "Number of distinct vessels (MMSI) in the cell that day",
    "vessel_class": "SIMULATED column: large_scale or other, derived from geartype",
    "_source_file": "Daily CSV file the row came from",
    "_ingested_at": "Bronze ingestion time (UTC)",
    "_batch_id": "Batch identifier (batch_YYYY)",
    "_silver_id": "Technical id: md5 of date, latitude, longitude, flag, geartype",
    "_silver_at": "Silver processing time (UTC)",
    "year": "Calendar year", "month": "Calendar month",
    "fishing_ratio": "fishing_hours / hours",
    "is_fishing_active": "True when fishing_hours > 0",
    "cell_lat": "Floor of latitude (1-degree cell)",
    "cell_lon": "Floor of longitude (1-degree cell)",
    "n_records": "Number of Silver records aggregated",
    "total_hours": "Sum of hours", "total_fishing_hours": "Sum of fishing_hours",
    "fishing_share": "total_fishing_hours / total_hours",
    "n_flags": "Distinct flags", "n_gear_types": "Distinct gear types",
    "n_cells": "Distinct 1-degree cells",
    "country_name_fr": "French country name, or 'Non mappé'",
    "geartype_label_fr": "French gear label", "gear_category": "Gear category (7 groups)",
    "is_mapped": "True when the flag has a country name",
    "rule_id": "Quality rule identifier", "description": "Rule description",
    "condition_sql": "SQL condition a valid row must satisfy",
    "rows_checked": "Rows evaluated", "rows_failed": "Rows failing the rule",
    "reject_reason": "Rules failed by a rejected row",
        "source": "Origin of the result: real_data or injected_test_SIMULATED",
    "batch_id": "Batch identifier the rule was evaluated on",
    "status": "PASS or ROWS_FAILED",
    "failed_pct": "rows_failed as a percentage of rows_checked",
    "silver_rows": "Rows present in Silver for that month",
    "run_at_utc": "Time the quality check ran (UTC)",
    "action_on_failure": "What happens to a row failing the rule",
    "layer": "Medallion layer (bronze, silver, gold)",
    "link_id": "Sequential lineage link identifier",
    "target_table": "Table produced by this link",
    "target_version": "Version of the target table",
    "target_commit_utc": "Commit time of the target version (UTC)",
    "target_operation": "Delta operation of the target commit",
    "target_partition": "Partition written by the commit",
    "rows_added": "Rows added by the commit, from file statistics",
    "source_table": "Table the target was built from",
    "source_version": "Version of the source table that was read",
    "source_detail": "Description of the source data used",
    "link_method": "How the link was established",
    "confidence": "documented, verified or reconstructed",
    "note": "Extra remark, e.g. simulated schema change or recomputation",
}


def clean_type(t):
    s = str(t)
    m = re.search(r'PrimitiveType\("([^"]+)"\)', s)
    return m.group(1) if m else s


def to_pdf(obj):
    for fn in (lambda o: pa.table(o), lambda o: pa.record_batch(o)):
        try:
            return fn(obj).to_pandas()
        except Exception:
            continue
    raise RuntimeError("cannot convert add actions")


def human(n):
    if n is None:
        return ""
    for u in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or u == "TB":
            return f"{n:.1f} {u}"
        n /= 1024


print("=" * 60)
print("  OCEANPULSE - PHASE 7: TABLE CATALOG")
print("=" * 60)

s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])

# ---- 1. Discover tables ----
found = []
for bucket, layer in BUCKETS.items():
    try:
        pages = s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Delimiter="/")
        prefixes = [p["Prefix"] for pg in pages for p in pg.get("CommonPrefixes", [])]
    except Exception as e:
        print(f"  bucket {bucket} not readable ({type(e).__name__})")
        continue
    for pre in prefixes:
        r = s3.list_objects_v2(Bucket=bucket, Prefix=pre + "_delta_log/", MaxKeys=1)
        name = pre.rstrip("/")
        if r.get("KeyCount", 0) > 0 and name not in SELF:
            found.append((layer, bucket, name))
print(f"\n[1] Discovered {len(found)} Delta tables")

# ---- 2. Describe each table ----
trows, crows, errors = [], [], []
for layer, bucket, name in found:
    uri = f"s3://{bucket}/{name}"
    kind = ("demo/test" if name.startswith(("demo", "test_", "silver_merge_demo"))
                    else "governance" if layer == "governance" else "pipeline")
    try:
        dt = DeltaTable(uri, storage_options=SO)
        add = to_pdf(dt.get_add_actions(flatten=True))
        size_col = next((c for c in add.columns
                         if c.lower() in ("size_bytes", "size")), None)
        rec_col = next((c for c in add.columns if c.lower() == "num_records"), None)
        size = int(add[size_col].sum()) if size_col else None
        rows = int(add[rec_col].sum()) if rec_col and add[rec_col].notna().all() else None
        hist = dt.history()
        ts = [h["timestamp"] / 1000.0 for h in hist if h.get("timestamp")]
        meta = dt.metadata()
        parts = list(getattr(meta, "partition_columns", []) or [])
        fields = dt.schema().fields

        scan_rows = None
        if rows is not None and rows < 5_000_000:
            scan_rows = dt.to_pyarrow_dataset().count_rows()

        trows.append({
            "layer": layer, "table_name": name, "table_kind": kind, "location": uri,
            "description": TABLE_DOC.get(name, "undocumented"),
            "current_version": int(dt.version()), "n_files": len(dt.file_uris()),
            "size_bytes": size, "size_human": human(size), "row_count": rows,
            "row_count_source": "log statistics", "row_count_scanned": scan_rows,
            "n_columns": len(fields),
            "partition_columns": ",".join(parts) if parts else "(none)",
            "first_commit_utc": datetime.fromtimestamp(min(ts), tz=timezone.utc)
            .strftime("%Y-%m-%d %H:%M:%S") if ts else "",
            "last_commit_utc": datetime.fromtimestamp(max(ts), tz=timezone.utc)
            .strftime("%Y-%m-%d %H:%M:%S") if ts else "",
            "catalog_generated_utc": NOW,
        })
        for i, f in enumerate(fields, 1):
            d = COL_DOC.get(f.name)
            crows.append({
                "layer": layer, "table_name": name, "table_kind": kind,
                "ordinal": i, "column_name": f.name,
                "data_type": clean_type(f.type), "nullable": bool(f.nullable),
                "is_partition_column": f.name in parts,
                "description": d or "undocumented",
                "description_source": "dictionary" if d else "undocumented"})
        print(f"  {layer:10s} {name:28s} v{dt.version():<4d} files={len(dt.file_uris()):<4d} "
              f"rows={rows if rows is not None else 'n/a'}")
    except Exception as e:
        errors.append((uri, f"{type(e).__name__}: {str(e).splitlines()[0][:100]}"))
        print(f"  {layer:10s} {name:28s} ERROR {type(e).__name__}")

tcat = pd.DataFrame(trows).sort_values(["table_kind", "layer", "table_name"]).reset_index(drop=True)
ccat = pd.DataFrame(crows)
print(f"\n[2] {len(tcat)} tables described, {len(ccat)} columns, {len(errors)} errors")
for u, m in errors:
    print(f"    could not read {u}: {m}")

# ---- 3. Checks against numbers verified earlier ----
def get(name, col):
    r = tcat[(tcat.table_name == name) & (tcat.table_kind != "demo/test")]
    return r.iloc[0][col] if len(r) else None


EXPECT_ROWS = {"fishing_bronze": 1_072_579_934, "fishing_silver": 1_072_579_934,
               "gold_effort_by_time": 108, "ref_geartype": 16, "ref_flags": 304,
               "quality_rules": 7, "quality_log": 864, "lineage_log": 205}
EXPECT_VER = {"fishing_bronze": 41, "fishing_silver": 107, "gold_effort_by_time": 10,
              "gold_effort_by_area": 10, "gold_effort_by_flag_gear": 10}
for n, e in EXPECT_ROWS.items():
    v = get(n, "row_count")
    checks.append((f"{n}: row count {e:,}", v is not None and int(v) == e))
for n, e in EXPECT_VER.items():
    v = get(n, "current_version")
    checks.append((f"{n}: version {e}", v is not None and int(v) == e))
chk = tcat.dropna(subset=["row_count_scanned"])
checks.append((f"stats row count equals scanned count ({len(chk)} small tables)",
               bool((chk.row_count == chk.row_count_scanned).all())))
checks.append(("no table failed to open", not errors))
checks.append(("all 5 pipeline tables of the 3 layers present",
               {"fishing_bronze", "fishing_silver", "gold_effort_by_time",
                "gold_effort_by_area", "gold_effort_by_flag_gear"}
               <= set(tcat.table_name)))

pipe = ccat[ccat.table_kind != "demo/test"]
cov = 100.0 * (pipe.description_source == "dictionary").mean()
print(f"\n[3] Column documentation coverage (pipeline + governance tables): {cov:.0f}%")
und = sorted(pipe[pipe.description_source == "undocumented"].column_name.unique())
print(f"    undocumented columns: {und if und else 'none'}")

# ---- 4. Write outputs ----
tw = tcat.copy()
for c in ("size_bytes", "row_count", "row_count_scanned"):
    tw[c] = tw[c].astype("Int64")
write_deltalake(f"s3://{GOV}/table_catalog", pa.Table.from_pandas(tw, preserve_index=False),
                mode="overwrite", schema_mode="overwrite", storage_options=SO)
write_deltalake(f"s3://{GOV}/column_catalog", pa.Table.from_pandas(ccat, preserve_index=False),
                mode="overwrite", schema_mode="overwrite", storage_options=SO)
tcat.to_csv(OUT / "table_catalog.csv", index=False)
ccat.to_csv(OUT / "column_catalog.csv", index=False)

md = [f"# OceanPulse table catalog", "",
      f"Generated automatically on {NOW} UTC from the Delta logs. "
      "Row counts come from log statistics. Sizes count current files only.", ""]
for kind, title in (("pipeline", "Pipeline tables"), ("governance", "Governance tables")):
    sub = tcat[tcat.table_kind == kind]
    if sub.empty:
        continue
    md += [f"## {title}", "",
           "| Layer | Table | Version | Files | Size | Rows | Partitions | Description |",
           "|---|---|---|---|---|---|---|---|"]
    for r in sub.itertuples():
        rc = f"{int(r.row_count):,}" if pd.notna(r.row_count) else "n/a"
        md.append(f"| {r.layer} | {r.table_name} | {r.current_version} | {r.n_files} | "
                  f"{r.size_human} | {rc} | {r.partition_columns} | {r.description} |")
    md.append("")
    for r in sub.itertuples():
        md += [f"### {r.table_name}", "", "| # | Column | Type | Nullable | Description |",
               "|---|---|---|---|---|"]
        for c in ccat[(ccat.table_name == r.table_name) & (ccat.table_kind == kind)].itertuples():
            md.append(f"| {c.ordinal} | {c.column_name} | {c.data_type} | "
                      f"{'yes' if c.nullable else 'no'} | {c.description} |")
        md.append("")
demo = tcat[tcat.table_kind == "demo/test"]
if len(demo):
    md += ["## Demo and test tables (Phase 3 and Phase 6, not part of the pipeline)", "",
           "| Table | Version | Files | Size | Rows |", "|---|---|---|---|---|"]
    for r in demo.itertuples():
        rc = f"{int(r.row_count):,}" if pd.notna(r.row_count) else "n/a"
        md.append(f"| {r.table_name} | {r.current_version} | {r.n_files} | {r.size_human} | {rc} |")
    md.append("")
(OUT / "catalog.md").write_text("\n".join(md), encoding="utf-8")

print("\n[4] Table summary")
print(tcat[["layer", "table_name", "table_kind", "current_version", "n_files",
            "size_human", "row_count"]].to_string(index=False))
print(f"\nFiles written to {OUT}: table_catalog.csv, column_catalog.csv, catalog.md")

print("\nCHECKS")
for name, ok in checks:
    print(f"  {'OK ' if ok else 'FAIL'}  {name}")
print("\nRESULT:", "PASS" if all(ok for _, ok in checks) else "CHECK")
print("=" * 60)