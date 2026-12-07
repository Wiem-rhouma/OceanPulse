import os
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
import pyarrow.compute as pc
import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as pds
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
}
BUCKET = "oceanpulse-silver"
BRONZE = "s3://oceanpulse-bronze/fishing_bronze"
SILVER = f"s3://{BUCKET}/fishing_silver"
COPIES = {
    "bronze": f"s3://{BUCKET}/demo3_bronze",
    "silver": f"s3://{BUCKET}/demo3_silver",
    "gold":   f"s3://{BUCKET}/demo3_gold",
}
REGISTRY = f"s3://{BUCKET}/demo3_deletion_registry"
OUT = PROJECT_DIR / "phase6"
OUT.mkdir(parents=True, exist_ok=True)
REQUEST_ID = "DEL-" + uuid.uuid4().hex[:8]
REASON = "SIMULATED erasure request: remove all records of one flag"
checks = []

print("=" * 60)
print("  OCEANPULSE - PHASE 6, DEMO 3: DELETION ACROSS LAYERS")
print("=" * 60)
print(f"Request id: {REQUEST_ID}")

# ---- start clean ----
s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])
for prefix in ("demo3_bronze/", "demo3_silver/", "demo3_gold/",
               "demo3_deletion_registry/"):
    for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=BUCKET, Prefix=prefix):
        objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if objs:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})

# ---- 1. Build the three small copies ----
day_flt = ((pds.field("date") >= date(2020, 6, 1))
           & (pds.field("date") <= date(2020, 6, 3))
           & (pds.field("geartype") == "set_gillnets"))
b_src = DeltaTable(BRONZE, storage_options=SO).to_pyarrow_dataset().to_table(
    filter=day_flt & (pds.field("_batch_id") == "batch_2020"))
s_src = DeltaTable(SILVER, storage_options=SO).to_pyarrow_dataset().to_table(
    filter=day_flt & (pds.field("year") == 2020) & (pds.field("month") == 6))

sdf = s_src.to_pandas()
g_df = (sdf.groupby(["year", "flag", "geartype"], as_index=False)
        .agg(n_records=("flag", "size"), total_hours=("hours", "sum"),
             total_fishing_hours=("fishing_hours", "sum")))
g_src = pa.Table.from_pandas(g_df, preserve_index=False)

write_deltalake(COPIES["bronze"], b_src, mode="append", storage_options=SO)
write_deltalake(COPIES["silver"], s_src, mode="append", storage_options=SO)
write_deltalake(COPIES["gold"], g_src, mode="append", storage_options=SO)
print(f"\n[1] Copies built: bronze={b_src.num_rows:,} rows, "
      f"silver={s_src.num_rows:,} rows, gold={g_src.num_rows:,} rows")

# ---- 2. Choose the flag to erase (most rows in the sample) ----
FLAG = sdf["flag"].value_counts().index[0]
PRED = f"flag = '{FLAG}'"
fl = pds.field("flag") == FLAG


def n_flag(uri, version=None):
    """Rows where flag == FLAG, counted in batches (safe for string / string_view)."""
    ds = DeltaTable(uri, version=version, storage_options=SO).to_pyarrow_dataset()
    n = 0
    for b in ds.scanner(columns=["flag"], batch_size=1_000_000).to_batches():
        col = b.column(0).cast(pa.string())
        n += pc.sum(pc.cast(pc.equal(col, FLAG), pa.int64())).as_py() or 0
    return n


def n_all(uri, version=None):
    return DeltaTable(uri, version=version, storage_options=SO) \
        .to_pyarrow_dataset().count_rows()


before = {k: n_flag(u) for k, u in COPIES.items()}
total_before = {k: n_all(u) for k, u in COPIES.items()}
gold_records = int(g_df.loc[g_df.flag == FLAG, "n_records"].sum())
print(f"\n[2] Flag chosen for erasure: {FLAG}")
print(f"    rows with this flag: bronze={before['bronze']:,}  "
      f"silver={before['silver']:,}  gold={before['gold']:,} "
      f"(gold n_records={gold_records:,})")
checks.append(("flag present in every layer", all(v > 0 for v in before.values())))
checks.append(("bronze and silver agree, gold n_records agrees",
               before["bronze"] == before["silver"] == gold_records))

# ---- registry helper (append-only Delta table) ----
registry_rows = []


def log(event, layer, uri, v_before, v_after, rows_deleted, rows_remaining, note=""):
    registry_rows.append({
        "request_id": REQUEST_ID, "event": event, "layer": layer,
        "table": uri.rsplit("/", 1)[1], "predicate": PRED, "reason": REASON,
        "version_before": int(v_before), "version_after": int(v_after),
        "rows_deleted": int(rows_deleted), "rows_remaining": int(rows_remaining),
        "note": note,
        "event_time_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    })


# ---- 3. DELETE in all three layers ----
print("\n[3] DELETE in every layer")
v_before = {}
for layer, uri in COPIES.items():
    dt = DeltaTable(uri, storage_options=SO)
    v_before[layer] = dt.version()
    m = dt.delete(PRED)
    dt = DeltaTable(uri, storage_options=SO)
    deleted = m.get("num_deleted_rows", 0)
    remaining = n_all(uri)
    print(f"    {layer:6s}: version {v_before[layer]} -> {dt.version()}, "
          f"deleted={deleted:,}, remaining={remaining:,}")
    log("DELETE", layer, uri, v_before[layer], dt.version(), deleted, remaining)
    checks.append((f"{layer}: deleted count matches", deleted == before[layer]))
    checks.append((f"{layer}: remaining = total - deleted",
                   remaining == total_before[layer] - before[layer]))

print("\n[4] Current version: rows of the erased flag")
for layer, uri in COPIES.items():
    n = n_flag(uri)
    print(f"    {layer:6s}: {n}")
    checks.append((f"{layer}: current version has 0 rows of {FLAG}", n == 0))

# ---- 5. Time travel BEFORE vacuum: data is still readable ----
print("\n[5] Time travel to the version before the delete (before VACUUM)")
for layer, uri in COPIES.items():
    n = n_flag(uri, v_before[layer])
    print(f"    {layer:6s} v{v_before[layer]}: {n:,} rows of {FLAG} still readable")
    checks.append((f"{layer}: old version still readable before VACUUM",
                   n == before[layer]))

# ---- 6. VACUUM ----
print("\n[6] VACUUM (retention 0 h, for the demo only)")


def vacuum(dt, dry):
    try:
        return dt.vacuum(retention_hours=0, dry_run=dry,
                         enforce_retention_duration=False)
    except TypeError:
        return dt.vacuum(retain_hours=0, dry_run=dry,
                         enforce_retention_duration=False)


for layer, uri in COPIES.items():
    dt = DeltaTable(uri, storage_options=SO)
    to_remove = vacuum(dt, True)
    print(f"    {layer:6s}: dry run lists {len(to_remove)} file(s) to remove")
    removed = vacuum(DeltaTable(uri, storage_options=SO), False)
    v_now = DeltaTable(uri, storage_options=SO).version()
    log("VACUUM", layer, uri, v_now, v_now, 0, n_all(uri),
        note=f"{len(removed)} file(s) physically removed")
    checks.append((f"{layer}: VACUUM removed files", len(removed) > 0))

print("\n[7] Time travel AFTER VACUUM")
for layer, uri in COPIES.items():
    try:
        n = n_flag(uri, v_before[layer])
        readable = True
    except Exception as e:
        readable = False
        print(f"    {layer:6s} v{v_before[layer]}: FAILED to read "
              f"({type(e).__name__}) -> data physically gone")
    if readable:
        print(f"    {layer:6s} v{v_before[layer]}: still returns {n:,} rows")
    checks.append((f"{layer}: old version unreadable after VACUUM", not readable))
    cur = n_all(uri)
    print(f"    {layer:6s} current version still readable: {cur:,} rows")
    checks.append((f"{layer}: current version intact", cur == total_before[layer] - before[layer]))

# ---- 8. Registry ----
reg = pd.DataFrame(registry_rows)
write_deltalake(REGISTRY, pa.Table.from_pandas(reg, preserve_index=False),
                mode="append", storage_options=SO)
reg_back = DeltaTable(REGISTRY, storage_options=SO).to_pyarrow_dataset().to_table().to_pandas()
reg_back = reg_back.sort_values(["event", "layer"]).reset_index(drop=True)
reg_back.to_csv(OUT / "demo3_deletion_registry.csv", index=False)
print(f"\n[8] Deletion registry: {len(reg_back)} entries "
      f"-> {OUT / 'demo3_deletion_registry.csv'}")
print(reg_back[["event", "layer", "table", "version_before", "version_after",
                "rows_deleted", "rows_remaining"]].to_string(index=False))
checks.append(("registry has 3 DELETE + 3 VACUUM entries", len(reg_back) == 6))

print("\nCHECKS")
for name, ok in checks:
    print(f"  {'OK ' if ok else 'FAIL'}  {name}")
print("\nRESULT:", "PASS" if all(ok for _, ok in checks) else "CHECK")
print("=" * 60)