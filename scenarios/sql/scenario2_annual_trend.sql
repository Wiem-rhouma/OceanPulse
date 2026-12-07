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
