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
