import os
from pathlib import Path

import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import plotly.express as px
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
SQL_DIR = OUT / "sql"
for d in (OUT, SQL_DIR):
    d.mkdir(parents=True, exist_ok=True)

print("=" * 60)
print("  OCEANPULSE - PHASE 5: SCENARIOS 1-3")
print("=" * 60)

# ---------- Load the Gold tables (small enough for memory) ----------
def load(name, cols):
    ds = DeltaTable(f"s3://oceanpulse-gold/{name}", storage_options=SO).to_pyarrow_dataset()
    return ds.to_table(columns=cols)

g_area = load("gold_effort_by_area",
              ["year", "month", "cell_lat", "cell_lon",
               "n_records", "total_hours", "total_fishing_hours"])
g_time = load("gold_effort_by_time",
              ["year", "month", "n_records", "total_hours", "total_fishing_hours"])
print(f"gold_effort_by_area: {g_area.num_rows:,} rows | "
      f"gold_effort_by_time: {g_time.num_rows:,} rows")

con = duckdb.connect(":memory:")
con.register("g_area", g_area)
con.register("g_time", g_time)


def run(name, sql):
    (SQL_DIR / f"{name}.sql").write_text(sql.strip() + "\n", encoding="utf-8")
    return con.execute(sql).fetchdf()


# =====================================================================
# SCENARIO 1 - Fishing hotspots
# =====================================================================
print("\n[Scenario 1] Fishing hotspots")
SQL1 = """
SELECT cell_lat, cell_lon,
       SUM(n_records)             AS n_records,
       SUM(total_hours)           AS total_hours,
       SUM(total_fishing_hours)   AS total_fishing_hours,
       SUM(total_fishing_hours) / NULLIF(SUM(total_hours), 0) AS fishing_share,
       CASE WHEN SUM(total_fishing_hours) / NULLIF(SUM(total_hours), 0) < 0.10
            THEN 'port_or_anchorage_likely' ELSE 'fishing_ground' END AS cell_type
FROM g_area
GROUP BY cell_lat, cell_lon
HAVING SUM(total_fishing_hours) > 0
ORDER BY total_fishing_hours DESC
"""
s1 = run("scenario1_hotspots", SQL1)
total_fh = s1["total_fishing_hours"].sum()
print(f"  cells with fishing: {len(s1):,}")
top100 = s1.head(100)
print(f"  top 100 cells = {top100['total_fishing_hours'].sum() / total_fh:.2%} of effort")
print(f"  top 100 likely ports/anchorages: "
      f"{(top100['cell_type'] == 'port_or_anchorage_likely').sum()}")
print(f"  top 10 cells:\n{s1.head(10)[['cell_lat','cell_lon','total_fishing_hours','fishing_share','cell_type']].to_string(index=False)}")

s1.head(5000).to_csv(OUT / "scenario1_hotspots_top5000.csv", index=False)
s1[s1.cell_type == "fishing_ground"].head(100).to_csv(
    OUT / "scenario1_top100_fishing_grounds.csv", index=False)

s1 = s1.assign(lon_c=s1.cell_lon + 0.5, lat_c=s1.cell_lat + 0.5,
               log_fh=np.log10(s1.total_fishing_hours))

# 1a. static PNG
plot_df = s1.sort_values("total_fishing_hours")
fig, ax = plt.subplots(figsize=(15, 7.5))
sc = ax.scatter(plot_df.lon_c, plot_df.lat_c, c=plot_df.log_fh,
                s=3, cmap="inferno_r", marker="s", linewidths=0)
top20 = s1.head(20)
ax.scatter(top20.lon_c, top20.lat_c, s=60, facecolors="none",
           edgecolors="cyan", linewidths=1.2, label="Top 20 cells")
ax.set_xlim(-180, 180)
ax.set_ylim(-80, 85)
ax.set_xlabel("Longitude")
ax.set_ylabel("Latitude")
ax.set_title("Global fishing effort 2012-2020 (1° cells, apparent fishing hours)")
ax.grid(alpha=0.25)
ax.legend(loc="lower left")
cb = fig.colorbar(sc, ax=ax, pad=0.01)
cb.set_label("log10(fishing hours)")
fig.tight_layout()
fig.savefig(OUT / "scenario1_hotspots_map.png", dpi=150)
plt.close(fig)
print("  saved scenario1_hotspots_map.png")

# 1b. interactive HTML (top 20,000 cells to keep the file light)
inter = s1.head(20000).copy()
inter["fishing_share_pct"] = (inter.fishing_share * 100).round(1)
inter["fishing_hours_k"] = (inter.total_fishing_hours / 1000).round(1)
fig = px.scatter_geo(
    inter, lat="lat_c", lon="lon_c", color="log_fh",
    color_continuous_scale="Turbo",
    hover_data={"fishing_hours_k": True, "fishing_share_pct": True,
                "cell_type": True, "log_fh": False,
                "lat_c": False, "lon_c": False},
    labels={"log_fh": "log10(fishing h)",
            "fishing_hours_k": "Fishing hours (k)",
            "fishing_share_pct": "Fishing share (%)",
            "cell_type": "Cell type"},
    projection="natural earth",
    title="Global fishing hotspots 2012-2020 (top 20,000 cells, 1°)")
fig.update_traces(marker=dict(size=4, opacity=0.8))
fig.update_layout(height=700, margin=dict(l=0, r=0, t=50, b=0))
fig.write_html(OUT / "scenario1_hotspots_map.html", include_plotlyjs=True)
print("  saved scenario1_hotspots_map.html")

# =====================================================================
# SCENARIO 2 - Annual trend
# =====================================================================
print("\n[Scenario 2] Annual trend")
SQL2 = """
WITH y AS (
    SELECT year,
           SUM(n_records)           AS n_records,
           SUM(total_hours)         AS total_hours,
           SUM(total_fishing_hours) AS total_fishing_hours
    FROM g_time GROUP BY year
)
SELECT year, n_records, total_hours, total_fishing_hours,
       total_fishing_hours / n_records AS fishing_hours_per_record,
       100.0 * (total_fishing_hours / LAG(total_fishing_hours) OVER (ORDER BY year) - 1)
           AS fishing_hours_growth_pct
FROM y ORDER BY year
"""
s2 = run("scenario2_annual_trend", SQL2)
s2.to_csv(OUT / "scenario2_annual_trend.csv", index=False)
print(s2.round(3).to_string(index=False))

fig, axes = plt.subplots(1, 2, figsize=(14, 5))
axes[0].plot(s2.year, s2.total_fishing_hours / 1e6, marker="o", color="#1f77b4")
axes[0].set_title("Apparent fishing hours per year")
axes[0].set_ylabel("Million hours")
axes[1].plot(s2.year, s2.n_records / 1e6, marker="o", color="#d62728", label="Records (M)")
axes[1].set_ylabel("Records (millions)", color="#d62728")
ax2 = axes[1].twinx()
ax2.plot(s2.year, s2.fishing_hours_per_record, marker="s", color="#2ca02c")
ax2.set_ylabel("Fishing hours per record", color="#2ca02c")
axes[1].set_title("Records grow faster than fishing hours (coverage effect)")
for a in axes:
    a.grid(alpha=0.3)
    a.set_xticks(list(s2.year))
fig.tight_layout()
fig.savefig(OUT / "scenario2_annual_trend.png", dpi=150)
plt.close(fig)
print("  saved scenario2_annual_trend.png")

# =====================================================================
# SCENARIO 3 - Seasonality
# =====================================================================
print("\n[Scenario 3] Seasonality (2013-2020)")
SQL3 = """
WITH m AS (
    SELECT year, month, SUM(total_fishing_hours) AS fh
    FROM g_time WHERE year BETWEEN 2013 AND 2020
    GROUP BY year, month
), y AS (
    SELECT year, AVG(fh) AS avg_fh FROM m GROUP BY year
)
SELECT m.month,
       AVG(m.fh / y.avg_fh) AS seasonal_index,
       MIN(m.fh / y.avg_fh) AS min_index,
       MAX(m.fh / y.avg_fh) AS max_index
FROM m JOIN y USING (year)
GROUP BY m.month ORDER BY m.month
"""
s3 = run("scenario3_seasonality", SQL3)
s3.to_csv(OUT / "scenario3_seasonality.csv", index=False)
print(s3.round(3).to_string(index=False))

names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
         "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
fig, ax = plt.subplots(figsize=(11, 5))
colors = ["#d62728" if v == s3.seasonal_index.max() else "#1f77b4"
          for v in s3.seasonal_index]
ax.bar(names, s3.seasonal_index, color=colors)
ax.errorbar(names, s3.seasonal_index,
            yerr=[s3.seasonal_index - s3.min_index, s3.max_index - s3.seasonal_index],
            fmt="none", ecolor="black", capsize=3, alpha=0.6)
ax.axhline(1.0, color="gray", linestyle="--")
ax.set_ylabel("Seasonal index (1.0 = yearly monthly average)")
ax.set_title("Seasonality of fishing effort, 2013-2020 (bars = mean, whiskers = min/max)")
ax.grid(axis="y", alpha=0.3)
fig.tight_layout()
fig.savefig(OUT / "scenario3_seasonality.png", dpi=150)
plt.close(fig)
print("  saved scenario3_seasonality.png")

con.close()
print("\nDONE. Everything is in", OUT)
print("=" * 60)