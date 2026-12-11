-- BQ2: On average, how many trips start in each hour of each day of the week?
-- Groupings: 'weekday_hour', one row for each of the 7 x 24 combinations, then
-- 'without_date_key' and 'outside_source_months', the trips that the first grouping leaves out.
-- Both trips and days count only the days whose year_month is a source_month of dw.fact_trip.
-- Columns: grouping, iso_day_of_week, day_name, is_weekend, pickup_hour, trips, days,
-- trips_per_day.
WITH source_day AS (
    SELECT d.date_key, d.iso_day_of_week
    FROM dw.dim_date AS d
    WHERE d.year_month IN (
        SELECT m.year_month
        FROM (SELECT DISTINCT year_month FROM dw.dim_date) AS m
        WHERE EXISTS (SELECT 1 FROM dw.fact_trip AS f WHERE f.source_month = m.year_month)
    )
),
weekday_hour AS (
    SELECT w.iso_day_of_week, w.day_name, w.is_weekend, h.pickup_hour::smallint AS pickup_hour
    FROM (SELECT DISTINCT iso_day_of_week, day_name, is_weekend FROM dw.dim_date) AS w
    CROSS JOIN generate_series(0, 23) AS h (pickup_hour)
),
weekday_days AS (
    SELECT iso_day_of_week, count(date_key) AS days
    FROM source_day
    GROUP BY iso_day_of_week
),
hour_trips AS (
    SELECT s.iso_day_of_week, f.pickup_hour, count(f.trip_id) AS trips
    FROM dw.fact_trip AS f
    JOIN source_day AS s ON s.date_key = f.pickup_date_key
    GROUP BY s.iso_day_of_week, f.pickup_hour
),
result AS (
    SELECT 1 AS grouping_rank, 'weekday_hour' AS grouping, w.iso_day_of_week, w.day_name,
        w.is_weekend, w.pickup_hour, coalesce(t.trips, 0) AS trips, coalesce(n.days, 0) AS days,
        coalesce(t.trips, 0)::numeric / nullif(n.days, 0) AS trips_per_day
    FROM weekday_hour AS w
    LEFT JOIN weekday_days AS n ON n.iso_day_of_week = w.iso_day_of_week
    LEFT JOIN hour_trips AS t
        ON t.iso_day_of_week = w.iso_day_of_week AND t.pickup_hour = w.pickup_hour
    UNION ALL
    SELECT 2, 'without_date_key', NULL, NULL, NULL, NULL, count(f.trip_id), NULL, NULL
    FROM dw.fact_trip AS f
    WHERE f.pickup_date_key IS NULL
    UNION ALL
    SELECT 3, 'outside_source_months', NULL, NULL, NULL, NULL, count(f.trip_id), NULL, NULL
    FROM dw.fact_trip AS f
    WHERE f.pickup_date_key IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM source_day AS s WHERE s.date_key = f.pickup_date_key)
)
SELECT grouping, iso_day_of_week, day_name, is_weekend, pickup_hour, trips, days, trips_per_day
FROM result
ORDER BY grouping_rank, iso_day_of_week, pickup_hour;
