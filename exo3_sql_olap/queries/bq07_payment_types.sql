-- BQ7: How do trips and receipts split by payment type, including Flex Fare?
-- Groupings: 'payment_type' over every trip; 'payment_type_month', one row for every month of
-- dw.dim_date for each payment type with trips that have a pickup_date_key; 'without_date_key',
-- the trips that 'payment_type_month' leaves out. trips_share divides by the trips of the
-- grouping, within the same month for 'payment_type_month'.
-- Columns: grouping, payment_type, payment_type_name, year_month, trips, trips_share,
-- total_amount_sum, total_amount_coverage, total_amount_incomplete.
WITH trip_cell AS (
    SELECT f.payment_type, f.payment_type_unrecognized, f.pickup_date_key,
        count(f.trip_id) AS trips,
        sum(f.total_amount) AS total_amount_sum,
        count(f.total_amount) AS total_amount_values
    FROM dw.fact_trip AS f
    GROUP BY f.payment_type, f.payment_type_unrecognized, f.pickup_date_key
),
payment_cell AS (
    SELECT
        coalesce(c.payment_type, c.payment_type_unrecognized) AS payment_type,
        CASE
            WHEN c.payment_type IS NOT NULL THEN p.payment_type_name
            WHEN c.payment_type_unrecognized IS NOT NULL THEN '(unrecognized)'
            ELSE '(missing)'
        END AS payment_type_name,
        d.year_month, c.trips, c.total_amount_sum, c.total_amount_values
    FROM trip_cell AS c
    LEFT JOIN dw.dim_payment_type AS p ON p.payment_type = c.payment_type
    LEFT JOIN dw.dim_date AS d ON d.date_key = c.pickup_date_key
),
month_cell AS (
    SELECT payment_type, payment_type_name, year_month, sum(trips) AS trips,
        sum(total_amount_sum) AS total_amount_sum,
        sum(total_amount_values) AS total_amount_values
    FROM payment_cell
    WHERE year_month IS NOT NULL
    GROUP BY payment_type, payment_type_name, year_month
),
month_group AS (
    SELECT g.payment_type, g.payment_type_name, m.year_month,
        coalesce(c.trips, 0) AS trips,
        CASE WHEN c.trips IS NULL THEN 0 ELSE c.total_amount_sum END AS total_amount_sum,
        coalesce(c.total_amount_values, 0) AS total_amount_values
    FROM (SELECT DISTINCT payment_type, payment_type_name FROM month_cell) AS g
    CROSS JOIN (SELECT DISTINCT year_month FROM dw.dim_date) AS m
    LEFT JOIN month_cell AS c
        ON c.payment_type IS NOT DISTINCT FROM g.payment_type
        AND c.payment_type_name = g.payment_type_name
        AND c.year_month = m.year_month
),
result AS (
    SELECT 1 AS grouping_rank, payment_type, payment_type_name, NULL AS year_month,
        sum(trips) AS trips, sum(total_amount_sum) AS total_amount_sum,
        sum(total_amount_values) AS total_amount_values
    FROM payment_cell
    GROUP BY payment_type, payment_type_name
    UNION ALL
    SELECT 2, payment_type, payment_type_name, year_month, trips, total_amount_sum,
        total_amount_values
    FROM month_group
    UNION ALL
    SELECT 3, NULL, NULL, NULL, coalesce(sum(trips), 0), NULL, NULL
    FROM payment_cell
    WHERE year_month IS NULL
)
SELECT
    CASE grouping_rank
        WHEN 1 THEN 'payment_type'
        WHEN 2 THEN 'payment_type_month'
        ELSE 'without_date_key'
    END AS grouping,
    payment_type, payment_type_name, year_month,
    trips::bigint AS trips,
    CASE
        WHEN grouping_rank IN (1, 2)
            THEN trips / nullif(sum(trips) OVER (PARTITION BY grouping_rank, year_month), 0)
    END AS trips_share,
    total_amount_sum,
    total_amount_values / nullif(trips, 0) AS total_amount_coverage,
    total_amount_values < nullif(trips, 0) AS total_amount_incomplete
FROM result
ORDER BY grouping_rank, payment_type NULLS LAST, year_month COLLATE "C";
