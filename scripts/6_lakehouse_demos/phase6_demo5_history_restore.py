import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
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
SILVER = f"s3://{BUCKET}/fishing_silver"
TARGET = f"s3://{BUCKET}/demo5_history"
OUT = PROJECT_DIR / "phase6"
OUT.mkdir(parents=True, exist_ok=True)
checks = []

print("=" * 60)
print("  OCEANPULSE - PHASE 6, DEMO 5: HISTORY, TIME TRAVEL, RESTORE")
print("=" * 60)

# ---- start clean ----
s3 = boto3.client("s3", endpoint_url=SO["AWS_ENDPOINT_URL"],
                  aws_access_key_id=SO["AWS_ACCESS_KEY_ID"],
                  aws_secret_access_key=SO["AWS_SECRET_ACCESS_KEY"],
                  region_name=SO["AWS_REGION"])
for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix="demo5_history/"):
    objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
    if objs:
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})


def open_dt(version=None):
    return DeltaTable(TARGET, version=version, storage_options=SO)


def stats(dt):
    """(rows, total fishing hours) of a DeltaTable object."""
    t = dt.to_pyarrow_dataset().to_table(columns=["fishing_hours"])
    return t.num_rows, float(pc.sum(t["fishing_hours"]).as_py())


# ---- 1. Build three versions ----
silver = DeltaTable(SILVER, storage_options=SO).to_pyarrow_dataset()
base_flt = ((pds.field("year") == 2020) & (pds.field("month") == 6)
            & (pds.field("geartype") == "set_gillnets"))
src = silver.to_table(filter=base_flt & (pds.field("date") >= date(2020, 6, 1))
                      & (pds.field("date") <= date(2020, 6, 3)))
write_deltalake(TARGET, src, mode="append", storage_options=SO)
print(f"\n[1] v0 WRITE: {src.num_rows:,} rows")
time.sleep(2)

df0 = src.to_pandas()
sel = (df0[(df0.hours > 0) & (df0.fishing_hours > 0)]
       .sort_values("_silver_id").head(1000).copy())
sel["new_fishing_hours"] = (sel.fishing_hours * 0.5).round(6)
corr = pa.Table.from_pandas(sel[["_silver_id", "new_fishing_hours"]],
                            preserve_index=False)
(open_dt().merge(source=corr, predicate="t._silver_id = s._silver_id",
                 source_alias="s", target_alias="t")
 .when_matched_update(updates={
     "fishing_hours": "s.new_fishing_hours",
     "fishing_ratio": "s.new_fishing_hours / t.hours"})
 .execute())
print("    v1 MERGE: 1,000 rows corrected (SIMULATED correction)")
time.sleep(2)

new_rows = silver.to_table(filter=base_flt & (pds.field("date") == date(2020, 6, 4))).slice(0, 100)
write_deltalake(TARGET, new_rows, mode="append", storage_options=SO)
print(f"    v2 WRITE: {new_rows.num_rows} rows appended (June 4)")
time.sleep(2)

# ---- 2. History export ----
print("\n[2] Transaction history")
hist = open_dt().history()          # newest first


def commit_ms(h):
    return h.get("timestamp")


rows = []
for i, h in enumerate(hist):
    v = h.get("version", len(hist) - 1 - i)
    met = h.get("operationMetrics") or {}
    ts = datetime.fromtimestamp(commit_ms(h) / 1000, tz=timezone.utc)
    rows.append({"version": v, "committed_utc": ts.strftime("%Y-%m-%d %H:%M:%S"),
                 "operation": h.get("operation"),
                 "metrics": str(met)})
hdf = pd.DataFrame(rows).sort_values("version").reset_index(drop=True)
print(hdf[["version", "committed_utc", "operation"]].to_string(index=False))
checks.append(("history has 3 entries: WRITE, MERGE, WRITE",
               list(hdf.operation) == ["WRITE", "MERGE", "WRITE"]))
commit_time = {int(r.version): datetime.strptime(r.committed_utc, "%Y-%m-%d %H:%M:%S")
               .replace(tzinfo=timezone.utc) for r in hdf.itertuples()}

# ---- 3. State at each version ----
print("\n[3] Time travel by version")
state = {}
for v in range(3):
    n, fh = stats(open_dt(v))
    state[v] = (n, fh)
    print(f"    v{v}: rows={n:,}  total fishing hours={fh:,.2f}")
checks.append(("v1 has same rows as v0", state[1][0] == state[0][0]))
checks.append(("v1 fishing hours lower than v0", state[1][1] < state[0][1]))
checks.append(("v2 has 100 more rows than v1", state[2][0] == state[1][0] + new_rows.num_rows))

# ---- 4. Time travel by timestamp ----
print("\n[4] Time travel by timestamp")
ts_query = commit_time[1] + timedelta(seconds=1)
dt_ts = open_dt()
dt_ts.load_as_version(ts_query)
n, fh = stats(dt_ts)
print(f"    as of {ts_query:%Y-%m-%d %H:%M:%S} UTC -> version {dt_ts.version()}, "
      f"rows={n:,}, fishing hours={fh:,.2f}")
checks.append(("timestamp between v1 and v2 resolves to v1",
               dt_ts.version() == 1 and (n, round(fh, 2)) == (state[1][0], round(state[1][1], 2))))

# ---- 5. RESTORE to v0 ----
print("\n[5] RESTORE to version 0")
open_dt().restore(0)
dt = open_dt()
n, fh = stats(dt)
print(f"    current version: {dt.version()}, rows={n:,}, fishing hours={fh:,.2f}")
checks.append(("restore created a new version (3)", dt.version() == 3))
checks.append(("current data equals v0",
               n == state[0][0] and round(fh, 2) == round(state[0][1], 2)))
for v in (1, 2):
    nv, fv = stats(open_dt(v))
    print(f"    v{v} still readable: rows={nv:,}, fishing hours={fv:,.2f}")
    checks.append((f"v{v} still readable after restore",
                   (nv, round(fv, 2)) == (state[v][0], round(state[v][1], 2))))

# ---- 6. Final history ----
print("\n[6] History after restore (newest first)")
final = open_dt().history()
for h in final:
    print(f"    {h.get('operation')}")
checks.append(("RESTORE is logged as an operation",
               any("RESTORE" in str(h.get("operation")).upper() for h in final)))

full_rows = []
for i, h in enumerate(final):
    v = h.get("version", len(final) - 1 - i)
    ts = datetime.fromtimestamp(commit_ms(h) / 1000, tz=timezone.utc)
    full_rows.append({"version": v, "committed_utc": ts.strftime("%Y-%m-%d %H:%M:%S"),
                      "operation": h.get("operation"),
                      "metrics": str(h.get("operationMetrics") or {})})
pd.DataFrame(full_rows).sort_values("version").to_csv(
    OUT / "demo5_history.csv", index=False)
pd.DataFrame([{"version": v, "rows": state[v][0],
               "total_fishing_hours": round(state[v][1], 2)} for v in state]
             + [{"version": "3 (restored)", "rows": n,
                 "total_fishing_hours": round(fh, 2)}]
             ).to_csv(OUT / "demo5_versions.csv", index=False)
print(f"\nFiles written: {OUT / 'demo5_history.csv'}, {OUT / 'demo5_versions.csv'}")

print("\nCHECKS")
for name, ok in checks:
    print(f"  {'OK ' if ok else 'FAIL'}  {name}")
print("\nRESULT:", "PASS" if all(ok for _, ok in checks) else "CHECK")
print("=" * 60)