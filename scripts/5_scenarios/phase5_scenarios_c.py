import os
import re
from datetime import datetime, timezone
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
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
}
OUT = PROJECT_DIR / "scenarios"
OUT.mkdir(parents=True, exist_ok=True)
TABLES = ["gold_effort_by_time", "gold_effort_by_area", "gold_effort_by_flag_gear"]
COLS = ["year", "n_records", "total_fishing_hours"]


def open_dt(name, version=None):
    return DeltaTable(f"s3://oceanpulse-gold/{name}", version=version,
                      storage_options=SO)


def yearly(name, version=None):
    t = open_dt(name, version).to_pyarrow_dataset().to_table(columns=COLS).to_pandas()
    return t.groupby("year")[["n_records", "total_fishing_hours"]].sum()


print("=" * 60)
print("  OCEANPULSE - PHASE 5: SCENARIOS 7-8 (LAKEHOUSE)")
print("=" * 60)

# =====================================================================
# SCENARIO 7 - Time travel on gold_effort_by_time
# =====================================================================
print("\n[Scenario 7] Time travel on gold_effort_by_time")
T = "gold_effort_by_time"
dt = open_dt(T)
last = dt.version()
hist = dt.history()


def commit_time(v):
    for i, h in enumerate(hist):
        hv = h.get("version", len(hist) - 1 - i)   # history is newest first
        if hv == v and h.get("timestamp"):
            return datetime.fromtimestamp(h["timestamp"] / 1000, tz=timezone.utc
                                          ).strftime("%Y-%m-%d %H:%M")
    return ""


rows, per_version = [], {}
for v in range(last + 1):
    g = yearly(T, v)
    per_version[v] = g["total_fishing_hours"]
    rows.append({
        "version": v, "committed_utc": commit_time(v),
        "years_present": f"{g.index.min()}-{g.index.max()}",
        "n_years": len(g),
        "total_records": int(g["n_records"].sum()),
        "total_fishing_hours": round(float(g["total_fishing_hours"].sum()), 1),
    })
s7 = pd.DataFrame(rows)
s7.to_csv(OUT / "scenario7_time_travel.csv", index=False)
print(s7.to_string(index=False))

pv = pd.DataFrame(per_version).T.fillna(0) / 1e6
fig, ax = plt.subplots(figsize=(11, 5.5))
bottom = pd.Series(0.0, index=pv.index)
for year in pv.columns:
    ax.bar(pv.index, pv[year], bottom=bottom, label=str(year))
    bottom += pv[year]
ax.set_xlabel("Table version")
ax.set_ylabel("Fishing hours in the table (millions)")
ax.set_title("Time travel: gold_effort_by_time at each version")
ax.set_xticks(list(pv.index))
ax.legend(title="Year", loc="center left", bbox_to_anchor=(1, 0.5), fontsize=8)
ax.grid(axis="y", alpha=0.3)
fig.tight_layout()
fig.savefig(OUT / "scenario7_time_travel.png", dpi=150)
plt.close(fig)
print("  saved scenario7_time_travel.png")

# =====================================================================
# SCENARIO 8 - Only the recomputed partition changes
# =====================================================================
print("\n[Scenario 8] Partition recalculation: latest version vs the one before")


def files_by_year(name, v):
    d = {}
    for f in open_dt(name, v).file_uris():
        d.setdefault(int(re.search(r"year=(\d{4})", f).group(1)), set()).add(f)
    return d


out_rows, all_ok = [], True
for name in TABLES:
    after = open_dt(name).version()
    before = after - 1
    fb, fa = files_by_year(name, before), files_by_year(name, after)
    yb, ya = yearly(name, before), yearly(name, after)
    print(f"\n{name}: version {before} -> {after}")
    for y in sorted(set(fb) | set(fa)):
        same_files = fb.get(y, set()) == fa.get(y, set())
        same_rec = int(yb.loc[y, "n_records"]) == int(ya.loc[y, "n_records"])
        fh_b, fh_a = float(yb.loc[y, "total_fishing_hours"]), float(ya.loc[y, "total_fishing_hours"])
        same_fh = abs(fh_a - fh_b) <= 1e-6 * max(fh_b, 1.0)
        status = "UNTOUCHED" if same_files else "REWRITTEN"
        out_rows.append({"table": name, "year": y, "version_before": before,
                         "version_after": after, "files_status": status,
                         "same_records": same_rec, "same_fishing_hours": same_fh})
        all_ok &= same_rec and same_fh
        print(f"  {y}: files {status:9s} | records equal={same_rec} | "
              f"fishing hours equal={same_fh}")

s8 = pd.DataFrame(out_rows)
s8.to_csv(OUT / "scenario8_partition_recalc.csv", index=False)
rewritten = sorted(s8[s8.files_status == "REWRITTEN"].year.unique())
print(f"\nPartitions rewritten: {rewritten}")
print("RESULT:", "PASS - only the recomputed partition changed, data identical"
      if all_ok and rewritten == [2012] else "CHECK - see lines above")
print("=" * 60)