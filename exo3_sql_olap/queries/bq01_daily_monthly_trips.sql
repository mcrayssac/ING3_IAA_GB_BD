-- BQ1: How many trips start on each day and in each month of the study period?
-- Groupings: 'day' and 'month', one row for every day and every month of dw.dim_date, then
-- 'without_date_key', the trips without a pickup_date_key.
-- Columns: grouping, date_key, full_date, year_month, trips.
WITH day_trips AS (
    SELECT d.date_key, d.full_date, d.year_month, count(f.trip_id) AS trips
    FROM dw.dim_date AS d
    LEFT JOIN dw.fact_trip AS f ON f.pickup_date_key = d.date_key
    GROUP BY d.date_key, d.full_date, d.year_month
),
result AS (
    SELECT 1 AS grouping_rank, 'day' AS grouping, date_key, full_date, year_month, trips
    FROM day_trips
    UNION ALL
    SELECT 2, 'month', NULL, NULL, year_month, sum(trips)::bigint
    FROM day_trips
    GROUP BY year_month
    UNION ALL
    SELECT 3, 'without_date_key', NULL, NULL, NULL, count(f.trip_id)
    FROM dw.fact_trip AS f
    WHERE f.pickup_date_key IS NULL
)
SELECT grouping, date_key, full_date, year_month, trips
FROM result
ORDER BY grouping_rank, date_key, year_month COLLATE "C";
