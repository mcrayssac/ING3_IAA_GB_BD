-- BQ6: What do passengers pay per month, per pickup hour, and per pickup borough, and how does
-- the total split into its components?
-- Groupings: 'month', one row for every month of dw.dim_date, then 'without_date_key',
-- 'pickup_hour', 'without_pickup_hour', and 'pickup_borough'. Each 'without_' row counts the
-- trips that the grouping before it leaves out. total_amount is the reported total.
-- Columns: grouping, year_month, pickup_hour, borough_id, borough_name, trips, then for each of
-- the ten amounts in table order: <amount>_sum, <amount>_coverage, <amount>_incomplete.
WITH cell AS (
    SELECT row_number() OVER () AS cell_id, d.year_month, f.pickup_hour, f.pu_location_id,
        f.pu_location_id_unrecognized,
        count(f.trip_id) AS trips,
        sum(f.fare_amount) AS fare_amount_sum,
        count(f.fare_amount) AS fare_amount_values,
        sum(f.extra) AS extra_sum,
        count(f.extra) AS extra_values,
        sum(f.mta_tax) AS mta_tax_sum,
        count(f.mta_tax) AS mta_tax_values,
        sum(f.tip_amount) AS tip_amount_sum,
        count(f.tip_amount) AS tip_amount_values,
        sum(f.tolls_amount) AS tolls_amount_sum,
        count(f.tolls_amount) AS tolls_amount_values,
        sum(f.improvement_surcharge) AS improvement_surcharge_sum,
        count(f.improvement_surcharge) AS improvement_surcharge_values,
        sum(f.total_amount) AS total_amount_sum,
        count(f.total_amount) AS total_amount_values,
        sum(f.congestion_surcharge) AS congestion_surcharge_sum,
        count(f.congestion_surcharge) AS congestion_surcharge_values,
        sum(f.airport_fee) AS airport_fee_sum,
        count(f.airport_fee) AS airport_fee_values,
        sum(f.cbd_congestion_fee) AS cbd_congestion_fee_sum,
        count(f.cbd_congestion_fee) AS cbd_congestion_fee_values
    FROM dw.fact_trip AS f
    LEFT JOIN dw.dim_date AS d ON d.date_key = f.pickup_date_key
    GROUP BY d.year_month, f.pickup_hour, f.pu_location_id, f.pu_location_id_unrecognized
),
cell_group AS (
    SELECT 1 AS grouping_rank, m.year_month, NULL::smallint AS pickup_hour,
        NULL::integer AS zone_case, NULL::smallint AS borough_id, NULL::text AS borough_name,
        c.cell_id
    FROM (SELECT DISTINCT year_month FROM dw.dim_date) AS m
    LEFT JOIN cell AS c ON c.year_month = m.year_month
    UNION ALL
    SELECT 3, NULL, c.pickup_hour, NULL, NULL, NULL, c.cell_id
    FROM cell AS c
    WHERE c.pickup_hour IS NOT NULL
    UNION ALL
    SELECT 5, NULL, NULL,
        CASE
            WHEN c.pu_location_id IS NOT NULL THEN 1
            WHEN c.pu_location_id_unrecognized IS NOT NULL THEN 2
            ELSE 3
        END,
        z.borough_id,
        CASE
            WHEN c.pu_location_id IS NOT NULL THEN b.borough_name
            WHEN c.pu_location_id_unrecognized IS NOT NULL THEN '(unrecognized)'
            ELSE '(missing)'
        END,
        c.cell_id
    FROM cell AS c
    LEFT JOIN dw.dim_zone AS z ON z.location_id = c.pu_location_id
    LEFT JOIN dw.dim_borough AS b ON b.borough_id = z.borough_id
),
result AS (
    SELECT g.grouping_rank, g.year_month, g.pickup_hour, g.zone_case, g.borough_id,
        g.borough_name,
        coalesce(sum(c.trips), 0) AS trips,
        CASE WHEN coalesce(sum(c.trips), 0) = 0 THEN 0 ELSE sum(c.fare_amount_sum) END
            AS fare_amount_sum,
        sum(c.fare_amount_values) / nullif(sum(c.trips), 0) AS fare_amount_coverage,
        sum(c.fare_amount_values) < nullif(sum(c.trips), 0) AS fare_amount_incomplete,
        CASE WHEN coalesce(sum(c.trips), 0) = 0 THEN 0 ELSE sum(c.extra_sum) END AS extra_sum,
        sum(c.extra_values) / nullif(sum(c.trips), 0) AS extra_coverage,
        sum(c.extra_values) < nullif(sum(c.trips), 0) AS extra_incomplete,
        CASE WHEN coalesce(sum(c.trips), 0) = 0 THEN 0 ELSE sum(c.mta_tax_sum) END AS mta_tax_sum,
        sum(c.mta_tax_values) / nullif(sum(c.trips), 0) AS mta_tax_coverage,
        sum(c.mta_tax_values) < nullif(sum(c.trips), 0) AS mta_tax_incomplete,
        CASE WHEN coalesce(sum(c.trips), 0) = 0 THEN 0 ELSE sum(c.tip_amount_sum) END
            AS tip_amount_sum,
        sum(c.tip_amount_values) / nullif(sum(c.trips), 0) AS tip_amount_coverage,
        sum(c.tip_amount_values) < nullif(sum(c.trips), 0) AS tip_amount_incomplete,
        CASE WHEN coalesce(sum(c.trips), 0) = 0 THEN 0 ELSE sum(c.tolls_amount_sum) END
            AS tolls_amount_sum,
        sum(c.tolls_amount_values) / nullif(sum(c.trips), 0) AS tolls_amount_coverage,
        sum(c.tolls_amount_values) < nullif(sum(c.trips), 0) AS tolls_amount_incomplete,
        CASE WHEN coalesce(sum(c.trips), 0) = 0 THEN 0 ELSE sum(c.improvement_surcharge_sum) END
            AS improvement_surcharge_sum,
        sum(c.improvement_surcharge_values) / nullif(sum(c.trips), 0)
            AS improvement_surcharge_coverage,
        sum(c.improvement_surcharge_values) < nullif(sum(c.trips), 0)
            AS improvement_surcharge_incomplete,
        CASE WHEN coalesce(sum(c.trips), 0) = 0 THEN 0 ELSE sum(c.total_amount_sum) END
            AS total_amount_sum,
        sum(c.total_amount_values) / nullif(sum(c.trips), 0) AS total_amount_coverage,
        sum(c.total_amount_values) < nullif(sum(c.trips), 0) AS total_amount_incomplete,
        CASE WHEN coalesce(sum(c.trips), 0) = 0 THEN 0 ELSE sum(c.congestion_surcharge_sum) END
            AS congestion_surcharge_sum,
        sum(c.congestion_surcharge_values) / nullif(sum(c.trips), 0)
            AS congestion_surcharge_coverage,
        sum(c.congestion_surcharge_values) < nullif(sum(c.trips), 0)
            AS congestion_surcharge_incomplete,
        CASE WHEN coalesce(sum(c.trips), 0) = 0 THEN 0 ELSE sum(c.airport_fee_sum) END
            AS airport_fee_sum,
        sum(c.airport_fee_values) / nullif(sum(c.trips), 0) AS airport_fee_coverage,
        sum(c.airport_fee_values) < nullif(sum(c.trips), 0) AS airport_fee_incomplete,
        CASE WHEN coalesce(sum(c.trips), 0) = 0 THEN 0 ELSE sum(c.cbd_congestion_fee_sum) END
            AS cbd_congestion_fee_sum,
        sum(c.cbd_congestion_fee_values) / nullif(sum(c.trips), 0) AS cbd_congestion_fee_coverage,
        sum(c.cbd_congestion_fee_values) < nullif(sum(c.trips), 0)
            AS cbd_congestion_fee_incomplete
    FROM cell_group AS g
    LEFT JOIN cell AS c ON c.cell_id = g.cell_id
    GROUP BY g.grouping_rank, g.year_month, g.pickup_hour, g.zone_case, g.borough_id,
        g.borough_name
    UNION ALL
    SELECT 2, NULL, NULL, NULL, NULL, NULL, coalesce(sum(trips), 0),
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL
    FROM cell
    WHERE year_month IS NULL
    UNION ALL
    SELECT 4, NULL, NULL, NULL, NULL, NULL, coalesce(sum(trips), 0),
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL
    FROM cell
    WHERE pickup_hour IS NULL
)
SELECT
    CASE grouping_rank
        WHEN 1 THEN 'month'
        WHEN 2 THEN 'without_date_key'
        WHEN 3 THEN 'pickup_hour'
        WHEN 4 THEN 'without_pickup_hour'
        ELSE 'pickup_borough'
    END AS grouping,
    year_month, pickup_hour, borough_id, borough_name,
    trips::bigint AS trips,
    fare_amount_sum, fare_amount_coverage, fare_amount_incomplete,
    extra_sum, extra_coverage, extra_incomplete,
    mta_tax_sum, mta_tax_coverage, mta_tax_incomplete,
    tip_amount_sum, tip_amount_coverage, tip_amount_incomplete,
    tolls_amount_sum, tolls_amount_coverage, tolls_amount_incomplete,
    improvement_surcharge_sum, improvement_surcharge_coverage, improvement_surcharge_incomplete,
    total_amount_sum, total_amount_coverage, total_amount_incomplete,
    congestion_surcharge_sum, congestion_surcharge_coverage, congestion_surcharge_incomplete,
    airport_fee_sum, airport_fee_coverage, airport_fee_incomplete,
    cbd_congestion_fee_sum, cbd_congestion_fee_coverage, cbd_congestion_fee_incomplete
FROM result
ORDER BY grouping_rank, year_month COLLATE "C", pickup_hour, zone_case, borough_id;
