SELECT gear_category,
       SUM(n_records)           AS n_records,
       SUM(total_hours)         AS total_hours,
       SUM(total_fishing_hours) AS total_fishing_hours,
       100.0 * SUM(total_fishing_hours) / SUM(SUM(total_fishing_hours)) OVER ()
           AS share_pct,
       100.0 * SUM(total_fishing_hours) / NULLIF(SUM(total_hours), 0)
           AS fishing_share_pct
FROM g_flag GROUP BY gear_category ORDER BY total_fishing_hours DESC
