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
