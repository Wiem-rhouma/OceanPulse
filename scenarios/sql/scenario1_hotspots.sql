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
