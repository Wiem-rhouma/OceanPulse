import os
import re
from datetime import datetime, timezone
from pathlib import Path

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
BRONZE = "s3://oceanpulse-bronze/fishing_bronze"
SILVER = "s3://oceanpulse-silver/fishing_silver"
REF_FLAGS = "s3://oceanpulse-silver/ref_flags"
REF_GEAR = "s3://oceanpulse-silver/ref_geartype"
GOLD = {n: f"s3://oceanpulse-gold/{n}" for n in
        ("gold_effort_by_time", "gold_effort_by_area", "gold_effort_by_flag_gear")}
T_LINEAGE = "s3://oceanpulse-governance/lineage_log"
OUT = PROJECT_DIR / "governance"
OUT.mkdir(parents=True, exist_ok=True)
checks = []

print("=" * 60)
print("  OCEANPULSE - PHASE 7: LINEAGE LOG")
print("=" * 60)


def open_dt(uri, version=None):
    return DeltaTable(uri, version=version, storage_options=SO)


def fmt(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def to_pdf(obj):
    for fn in (lambda o: pa.table(o), lambda o: pa.record_batch(o)):
        try:
            return fn(obj).to_pandas()
        except Exception:
            continue
    raise RuntimeError("Cannot convert add actions to pandas")


def history_map(uri):
    dt = open_dt(uri)
    hist = dt.history()
    out = {}
    for i, h in enumerate(hist):
        v = int(h.get("version", len(hist) - 1 - i))
        out[v] = (h["timestamp"] / 1000.0, h.get("operation"))
    if len(out) != dt.version() + 1:
        print(f"  WARNING: history of {uri.rsplit('/', 1)[1]} has {len(out)} "
              f"entries for version {dt.version()}")
    return out


def scan_versions(uri):
    """For each version: files added / removed compared with the version before."""
    last = open_dt(uri).version()
    prev, steps = {}, []
    for v in range(last + 1):
        dt = open_dt(uri, v)
        cur = {u.rsplit("/", 1)[1]: u for u in dt.file_uris()}
        steps.append({"v": v,
                      "added": [cur[k] for k in cur if k not in prev],
                      "removed": [prev[k] for k in prev if k not in cur],
                      "ncols": len(dt.schema().fields)})
        prev = cur
    return steps


def add_stats(uri):
    df = to_pdf(open_dt(uri).get_add_actions(flatten=True))
    pcol = next(c for c in df.columns if c.lower() == "path")
    df["fname"] = df[pcol].astype(str).str.rsplit("/", n=1).str[-1]
    return df.set_index("fname")


def col(df, kind, name):
    return next((c for c in df.columns
                 if c.lower().startswith(kind) and c.lower().endswith(name)), None)


def version_at(hmap, ts):
    ok = [v for v, (t, _) in hmap.items() if t <= ts]
    return max(ok) if ok else None


rows = []


def add_row(layer, table, v, ts, op, part, nrows, src_table, src_v, src_detail,
            method, conf, note=""):
    rows.append({
        "layer": layer, "target_table": table, "target_version": v,
        "target_commit_utc": fmt(ts), "target_operation": op,
        "target_partition": part, "rows_added": nrows,
        "source_table": src_table, "source_version": src_v,
        "source_detail": src_detail, "link_method": method,
        "confidence": conf, "note": note})


# ------------------------------------------------------------ Bronze
print("\n[1] Bronze")
b_steps = scan_versions(BRONZE)
b_add = add_stats(BRONZE)
b_hist = history_map(BRONZE)
b_min, b_max = col(b_add, "min", "date"), col(b_add, "max", "date")
b_n = next((c for c in b_add.columns if c.lower() == "num_records"), None)
STATS_OK = bool(b_min and b_max)
print(f"  {len(b_steps)} versions | date statistics available: {STATS_OK} | "
      f"row counts available: {bool(b_n)}")

bv = {}
for s in b_steps:
    names = [u.rsplit("/", 1)[1] for u in s["added"]]
    batches = sorted({re.search(r"_batch_id=([^/]+)", u).group(1) for u in s["added"]})
    sub = b_add.loc[[n for n in names if n in b_add.index]]
    mn = pd.to_datetime(sub[b_min]).min() if STATS_OK and len(sub) else pd.NaT
    mx = pd.to_datetime(sub[b_max]).max() if STATS_OK and len(sub) else pd.NaT
    nrows = int(sub[b_n].sum()) if b_n and len(sub) else None
    bv[s["v"]] = {"batches": batches, "min": mn, "max": mx, "rows": nrows,
                  "ts": b_hist[s["v"]][0]}
    prev_cols = b_steps[s["v"] - 1]["ncols"] if s["v"] > 0 else s["ncols"]
    note = (f"schema grew {prev_cols}->{s['ncols']} columns (SIMULATED vessel_class)"
            if s["ncols"] != prev_cols else "")
    batch = batches[0] if batches else ""
    year = batch.replace("batch_", "")
    rng = (f"{mn.date()}..{mx.date()}" if pd.notna(mn) else "n/a")
    add_row("bronze", "fishing_bronze", s["v"], b_hist[s["v"]][0],
            b_hist[s["v"]][1], f"_batch_id={batch}", nrows,
            f"csv:data/extracted/{year}", None,
            f"daily CSV files, rows dated {rng}",
            "ingestion script design (bronze_ingest.py)", "documented", note)

checks.append(("Bronze: every commit adds files to exactly one batch",
               all(len(i["batches"]) == 1 for i in bv.values())))

# ------------------------------------------------------------ Silver
print("\n[2] Silver")
s_steps = scan_versions(SILVER)
s_add = add_stats(SILVER)
s_hist = history_map(SILVER)
s_n = next((c for c in s_add.columns if c.lower() == "num_records"), None)
print(f"  {len(s_steps)} versions")


def bronze_commits_for(y, m):
    first = pd.Timestamp(y, m, 1)
    last = first + pd.offsets.MonthEnd(0)
    vs = []
    for v, i in bv.items():
        if i["batches"] != [f"batch_{y}"]:
            continue
        if STATS_OK and pd.notna(i["min"]):
            if i["min"] <= last and i["max"] >= first:
                vs.append(v)
        else:
            vs.append(v)
    return vs


silver_parts, silver_rows_by_year = {}, {}
one_partition = no_removal = True
for s in s_steps:
    parts = {(int(re.search(r"year=(\d+)", u).group(1)),
              int(re.search(r"month=(\d+)", u).group(1))) for u in s["added"]}
    one_partition &= len(parts) == 1
    no_removal &= len(s["removed"]) == 0
    if len(parts) != 1:
        continue
    y, m = next(iter(parts))
    silver_parts[s["v"]] = (y, m)
    names = [u.rsplit("/", 1)[1] for u in s["added"]]
    sub = s_add.loc[[n for n in names if n in s_add.index]]
    nrows = int(sub[s_n].sum()) if s_n and len(sub) else None
    if nrows is not None:
        silver_rows_by_year[y] = silver_rows_by_year.get(y, 0) + nrows
    ts, op = s_hist[s["v"]]
    bread = version_at(b_hist, ts)
    bc = bronze_commits_for(y, m)
    add_row("silver", "fishing_silver", s["v"], ts, op,
            f"year={y}/month={m}", nrows,
            "fishing_bronze", bread,
            f"batch_{y}, rows dated {y}-{m:02d}, from Bronze commit(s) "
            f"{','.join('v' + str(v) for v in bc)}",
            ("file statistics (commits) + commit timestamps (version read)"
             if STATS_OK else "load order (commits) + commit timestamps"),
            "verified" if STATS_OK else "inferred")

expected_parts = {(y, m) for y in range(2012, 2021) for m in range(1, 13)}
checks.append(("Silver: every commit adds exactly one month partition", one_partition))
checks.append(("Silver: no commit removes files", no_removal))
checks.append(("Silver: the 108 commits cover the 108 months exactly",
               sorted(silver_parts.values()) == sorted(expected_parts)
               and len(silver_parts) == 108))
checks.append(("Silver: all commits happened after the last Bronze commit "
               "(so Bronze version read = latest)",
               min(t for t, _ in s_hist.values()) > max(t for t, _ in b_hist.values())))
if b_n:
    bronze_rows_by_year = {}
    for i in bv.values():
        y = int(i["batches"][0].replace("batch_", ""))
        bronze_rows_by_year[y] = bronze_rows_by_year.get(y, 0) + (i["rows"] or 0)
    checks.append(("Silver rows per year equal Bronze rows per batch "
                   "(from file statistics)", silver_rows_by_year == bronze_rows_by_year))

# ------------------------------------------------------------ Gold
print("\n[3] Gold")
s_last_ts = max(t for t, _ in s_hist.values())
try:
    rf_hist, rg_hist = history_map(REF_FLAGS), history_map(REF_GEAR)
except Exception:
    rf_hist = rg_hist = None
gold_year_seq = {}
gold_latest = {}
for name, uri in GOLD.items():
    steps, hist = scan_versions(uri), history_map(uri)
    seq, single_year = [], True
    for s in steps:
        ya = {int(re.search(r"year=(\d+)", u).group(1)) for u in s["added"]}
        yr = {int(re.search(r"year=(\d+)", u).group(1)) for u in s["removed"]}
        single_year &= len(ya) == 1
        if len(ya) != 1:
            continue
        y = next(iter(ya))
        seq.append(y)
        gold_latest[(name, y)] = s["v"]
        ts, op = hist[s["v"]]
        sread = version_at(s_hist, ts)
        note = f"recomputation: files of year={y} replaced" if yr else ""
        add_row("gold", name, s["v"], ts, op, f"year={y}", None,
                "fishing_silver", sread,
                f"partition year={y}, all 12 months (per gold_build.py design)",
                "commit timestamps (version) + build script design (partition)",
                "reconstructed", note)
        if name == "gold_effort_by_flag_gear" and rf_hist and rg_hist:
            for rn, rh in (("ref_flags", rf_hist), ("ref_geartype", rg_hist)):
                add_row("gold", name, s["v"], ts, op, f"year={y}", None,
                        rn, version_at(rh, ts), "reference join (country / gear labels)",
                        "commit timestamps", "reconstructed", note)
    gold_year_seq[name] = seq
    print(f"  {name}: versions 0-{len(steps) - 1}, years per version: {seq}")
    checks.append((f"{name}: every commit touches exactly one year", single_year))
    checks.append((f"{name}: all 9 years present", set(seq) == set(range(2012, 2021))))
    checks.append((f"{name}: all commits after the last Silver commit",
                   min(t for t, _ in hist.values()) > s_last_ts))
seqs = list(gold_year_seq.values())
checks.append(("Gold: the 3 tables were built in the same year order",
               all(s == seqs[0] for s in seqs)))

# ------------------------------------------------------------ Write
log = pd.DataFrame(rows)
log.insert(0, "link_id", range(1, len(log) + 1))
log["target_version"] = log["target_version"].astype("Int64")
log["source_version"] = log["source_version"].astype("Int64")
log["rows_added"] = log["rows_added"].astype("Int64")
write_deltalake(T_LINEAGE, pa.Table.from_pandas(log, preserve_index=False),
                mode="overwrite", storage_options=SO)
log.to_csv(OUT / "lineage_log.csv", index=False)
print(f"\n[4] lineage_log: {len(log)} links")
print(log.groupby(["layer", "confidence"]).size().to_string())

# ------------------------------------------------------------ Summary per year
summ = []
for y in range(2012, 2021):
    sv = [v for v, (yy, _) in silver_parts.items() if yy == y]
    bc = [v for v, i in bv.items() if i["batches"] == [f"batch_{y}"]]
    g = log[(log.layer == "gold") & (log.target_partition == f"year={y}")
            & (log.source_table == "fishing_silver")]
    summ.append({
        "year": y,
        "bronze_commits": f"v{min(bc)}-v{max(bc)}" if bc else "",
        "silver_commits": f"v{min(sv)}-v{max(sv)}" if sv else "",
        "gold_current_versions": ", ".join(f"{n.replace('gold_effort_by_', '')}=v{gold_latest[(n, y)]}"
                                           for n in GOLD),
        "gold_read_silver_version": ",".join(sorted({str(v) for v in g.source_version})),
    })
sdf = pd.DataFrame(summ)
sdf.to_csv(OUT / "lineage_summary.csv", index=False)
print("\n[5] Lineage per year")
print(sdf.to_string(index=False))

print("\nCHECKS")
for name, ok in checks:
    print(f"  {'OK ' if ok else 'FAIL'}  {name}")
print("\nRESULT:", "PASS" if all(ok for _, ok in checks) else "CHECK")
print("=" * 60)