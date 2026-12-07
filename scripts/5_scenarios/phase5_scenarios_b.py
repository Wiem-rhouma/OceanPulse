import os
from pathlib import Path

import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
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
print("  OCEANPULSE - PHASE 5: SCENARIOS 4-6")
print("=" * 60)

ds = DeltaTable("s3://oceanpulse-gold/gold_effort_by_flag_gear",
                storage_options=SO).to_pyarrow_dataset()
g_flag = ds.to_table(columns=["year", "flag", "country_name_fr", "geartype",
                              "gear_category", "n_records", "total_hours",
                              "total_fishing_hours"])
print(f"gold_effort_by_flag_gear: {g_flag.num_rows:,} rows")

con = duckdb.connect(":memory:")
con.register("g_flag", g_flag)


def run(name, sql):
    (SQL_DIR / f"{name}.sql").write_text(sql.strip() + "\n", encoding="utf-8")
    return con.execute(sql).fetchdf()


# =====================================================================
# SCENARIO 4 - Flag-state comparison
# =====================================================================
print("\n[Scenario 4] Flag-state comparison")
SQL4 = """
WITH f AS (
    SELECT flag, ANY_VALUE(country_name_fr) AS country,
           SUM(n_records)           AS n_records,
           SUM(total_hours)         AS total_hours,
           SUM(total_fishing_hours) AS total_fishing_hours
    FROM g_flag GROUP BY flag HAVING SUM(total_fishing_hours) > 0
)
SELECT ROW_NUMBER() OVER (ORDER BY total_fishing_hours DESC) AS rank,
       flag, country, n_records, total_hours, total_fishing_hours,
       100.0 * total_fishing_hours / SUM(total_fishing_hours) OVER () AS share_pct,
       100.0 * SUM(total_fishing_hours) OVER (ORDER BY total_fishing_hours DESC)
             / SUM(total_fishing_hours) OVER () AS cumulative_share_pct,
       100.0 * total_fishing_hours / NULLIF(total_hours, 0) AS fishing_share_pct
FROM f ORDER BY total_fishing_hours DESC
"""
s4 = run("scenario4_flags", SQL4)
s4.head(50).to_csv(OUT / "scenario4_flags_top50.csv", index=False)
top10 = s4.head(10)
print(top10.round(2).to_string(index=False))
print(f"  flags with fishing: {len(s4)} | top 10 = "
      f"{top10['share_pct'].sum():.1f}% of effort")

fig, axes = plt.subplots(1, 2, figsize=(15, 6))
labels = [f"{r.flag} ({r.country})" for r in top10.itertuples()][::-1]
axes[0].barh(labels, (top10.total_fishing_hours / 1e6)[::-1], color="#1f77b4")
axes[0].set_xlabel("Fishing hours (millions)")
axes[0].set_title("Top 10 flags by fishing effort, 2012-2020")
for i, v in enumerate(top10.share_pct[::-1]):
    axes[0].text(top10.total_fishing_hours.max() / 1e6 * 0.01, i, f"{v:.1f}%",
                 va="center", color="white", fontsize=9)
axes[1].barh(labels, top10.fishing_share_pct[::-1], color="#ff7f0e")
axes[1].axvline(100 * s4.total_fishing_hours.sum()
                / (s4.total_hours.sum()), color="gray", linestyle="--",
                label="World average")
axes[1].set_xlabel("Fishing hours as % of total vessel hours")
axes[1].set_title("Share of time spent fishing")
axes[1].legend()
for a in axes:
    a.grid(axis="x", alpha=0.3)
fig.tight_layout()
fig.savefig(OUT / "scenario4_flags.png", dpi=150)
plt.close(fig)
print("  saved scenario4_flags.png")

# =====================================================================
# SCENARIO 5 - Gear comparison by category
# =====================================================================
print("\n[Scenario 5] Gear comparison")
SQL5 = """
SELECT gear_category,
       SUM(n_records)           AS n_records,
       SUM(total_hours)         AS total_hours,
       SUM(total_fishing_hours) AS total_fishing_hours,
       100.0 * SUM(total_fishing_hours) / SUM(SUM(total_fishing_hours)) OVER ()
           AS share_pct,
       100.0 * SUM(total_fishing_hours) / NULLIF(SUM(total_hours), 0)
           AS fishing_share_pct
FROM g_flag GROUP BY gear_category ORDER BY total_fishing_hours DESC
"""
s5 = run("scenario5_gear_categories", SQL5)
s5.to_csv(OUT / "scenario5_gear_categories.csv", index=False)
print(s5.round(2).to_string(index=False))

SQL5B = """
SELECT year, gear_category,
       SUM(total_fishing_hours) AS total_fishing_hours,
       100.0 * SUM(total_fishing_hours)
             / SUM(SUM(total_fishing_hours)) OVER (PARTITION BY year) AS share_pct
FROM g_flag GROUP BY year, gear_category ORDER BY year, gear_category
"""
s5b = run("scenario5b_gear_by_year", SQL5B)
s5b.to_csv(OUT / "scenario5_gear_by_year.csv", index=False)
pv = s5b.pivot(index="year", columns="gear_category", values="share_pct").fillna(0)
pv = pv[s5.gear_category.tolist()]

fig, axes = plt.subplots(1, 2, figsize=(15, 5.5))
axes[0].bar(s5.gear_category, s5.share_pct, color="#2ca02c")
for i, r in enumerate(s5.itertuples()):
    axes[0].text(i, r.share_pct + 0.5, f"{r.fishing_share_pct:.0f}%\nfishing",
                 ha="center", fontsize=8)
axes[0].set_ylabel("Share of fishing hours (%)")
axes[0].set_title("Fishing effort by gear category\n(label = share of time spent fishing)")
axes[0].tick_params(axis="x", rotation=30)
axes[1].stackplot(pv.index, pv.T.values, labels=pv.columns)
axes[1].set_title("Gear mix over time (% of yearly fishing hours)")
axes[1].set_xticks(list(pv.index))
axes[1].set_ylim(0, 100)
axes[1].legend(loc="center left", bbox_to_anchor=(1, 0.5), fontsize=8)
for a in axes:
    a.grid(alpha=0.3)
fig.tight_layout()
fig.savefig(OUT / "scenario5_gear.png", dpi=150)
plt.close(fig)
print("  saved scenario5_gear.png")

# =====================================================================
# SCENARIO 6 - Concentration of effort over time
# =====================================================================
print("\n[Scenario 6] Concentration over time")
SQL6 = """
WITH f AS (
    SELECT year, flag, SUM(total_fishing_hours) AS fh
    FROM g_flag GROUP BY year, flag HAVING SUM(total_fishing_hours) > 0
), r AS (
    SELECT year, flag, fh,
           fh / SUM(fh) OVER (PARTITION BY year) AS share,
           ROW_NUMBER() OVER (PARTITION BY year ORDER BY fh DESC) AS rk
    FROM f
)
SELECT year,
       COUNT(*)                                   AS n_flags_with_fishing,
       100 * SUM(share) FILTER (WHERE rk = 1)     AS top1_share_pct,
       100 * SUM(share) FILTER (WHERE rk <= 5)    AS top5_share_pct,
       100 * SUM(share) FILTER (WHERE rk <= 10)   AS top10_share_pct,
       SUM(share * share)                         AS hhi
FROM r GROUP BY year ORDER BY year
"""
s6 = run("scenario6_concentration", SQL6)
s6.to_csv(OUT / "scenario6_concentration.csv", index=False)
print(s6.round(3).to_string(index=False))

fig, axes = plt.subplots(1, 2, figsize=(14, 5))
axes[0].plot(s6.year, s6.top1_share_pct, marker="o", label="Top 1 flag")
axes[0].plot(s6.year, s6.top5_share_pct, marker="o", label="Top 5 flags")
axes[0].plot(s6.year, s6.top10_share_pct, marker="o", label="Top 10 flags")
axes[0].set_ylabel("% of yearly fishing hours")
axes[0].set_title("Share of effort held by the leading flags")
axes[0].legend()
axes[1].bar(s6.year, s6.n_flags_with_fishing, color="#9467bd")
axes[1].set_title("Number of flags with fishing activity (coverage effect)")
for a in axes:
    a.grid(alpha=0.3)
    a.set_xticks(list(s6.year))
fig.tight_layout()
fig.savefig(OUT / "scenario6_concentration.png", dpi=150)
plt.close(fig)
print("  saved scenario6_concentration.png")

con.close()
print("\nDONE. Everything is in", OUT)
print("=" * 60)