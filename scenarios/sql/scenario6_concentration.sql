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
