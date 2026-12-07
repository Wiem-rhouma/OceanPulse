SELECT year, gear_category,
       SUM(total_fishing_hours) AS total_fishing_hours,
       100.0 * SUM(total_fishing_hours)
             / SUM(SUM(total_fishing_hours)) OVER (PARTITION BY year) AS share_pct
FROM g_flag GROUP BY year, gear_category ORDER BY year, gear_category
