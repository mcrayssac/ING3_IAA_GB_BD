-- BQ9: How do vendors compare in trips, receipts, buffered records, and flagged records?
-- Groupings: 'vendor' over every trip; 'vendor_month', one row for every month of dw.dim_date
-- for each vendor with trips that have a pickup_date_key; 'without_date_key', the trips that
-- 'vendor_month' leaves out; 'vendor_store_and_fwd'. A flagged trip has at least one flag.
-- Columns: grouping, vendor_id, vendor_name, year_month, store_and_fwd_flag,
-- store_and_fwd_name, trips, total_amount_sum, total_amount_coverage, total_amount_incomplete,
-- store_and_fwd_flag_coverage, flagged_trips.
WITH trip_cell AS (
    SELECT f.vendor_id, f.vendor_id_unrecognized, f.pickup_date_key, f.store_and_fwd_flag,
        f.store_and_fwd_flag_unrecognized,
        count(f.trip_id) AS trips,
        sum(f.total_amount) AS total_amount_sum,
        count(f.total_amount) AS total_amount_values,
        count(coalesce(f.store_and_fwd_flag, f.store_and_fwd_flag_unrecognized))
            AS store_and_fwd_flag_values,
        count(f.trip_id) FILTER (WHERE cardinality(f.quality_flags) > 0) AS flagged_trips
    FROM dw.fact_trip AS f
    GROUP BY f.vendor_id, f.vendor_id_unrecognized, f.pickup_date_key, f.store_and_fwd_flag,
        f.store_and_fwd_flag_unrecognized
),
vendor_cell AS (
    SELECT
        coalesce(c.vendor_id, c.vendor_id_unrecognized) AS vendor_id,
        CASE
            WHEN c.vendor_id IS NOT NULL THEN v.vendor_name
            WHEN c.vendor_id_unrecognized IS NOT NULL THEN '(unrecognized)'
            ELSE '(missing)'
        END AS vendor_name,
        d.year_month,
        coalesce(c.store_and_fwd_flag, c.store_and_fwd_flag_unrecognized) AS store_and_fwd_flag,
        CASE
            WHEN c.store_and_fwd_flag IS NOT NULL THEN s.store_and_fwd_name
            WHEN c.store_and_fwd_flag_unrecognized IS NOT NULL THEN '(unrecognized)'
            ELSE '(missing)'
        END AS store_and_fwd_name,
        c.trips, c.total_amount_sum, c.total_amount_values, c.store_and_fwd_flag_values,
        c.flagged_trips
    FROM trip_cell AS c
    LEFT JOIN dw.dim_vendor AS v ON v.vendor_id = c.vendor_id
    LEFT JOIN dw.dim_store_and_fwd AS s ON s.store_and_fwd_flag = c.store_and_fwd_flag
    LEFT JOIN dw.dim_date AS d ON d.date_key = c.pickup_date_key
),
month_cell AS (
    SELECT vendor_id, vendor_name, year_month, sum(trips) AS trips,
        sum(total_amount_sum) AS total_amount_sum,
        sum(total_amount_values) AS total_amount_values,
        sum(store_and_fwd_flag_values) AS store_and_fwd_flag_values,
        sum(flagged_trips) AS flagged_trips
    FROM vendor_cell
    WHERE year_month IS NOT NULL
    GROUP BY vendor_id, vendor_name, year_month
),
result AS (
    SELECT 1 AS grouping_rank, vendor_id, vendor_name, NULL AS year_month,
        NULL AS store_and_fwd_flag, NULL AS store_and_fwd_name, sum(trips) AS trips,
        sum(total_amount_sum) AS total_amount_sum,
        sum(total_amount_values) AS total_amount_values,
        sum(store_and_fwd_flag_values) AS store_and_fwd_flag_values,
        sum(flagged_trips) AS flagged_trips
    FROM vendor_cell
    GROUP BY vendor_id, vendor_name
    UNION ALL
    SELECT 2, g.vendor_id, g.vendor_name, m.year_month, NULL, NULL, coalesce(c.trips, 0),
        CASE WHEN c.trips IS NULL THEN 0 ELSE c.total_amount_sum END,
        coalesce(c.total_amount_values, 0), coalesce(c.store_and_fwd_flag_values, 0),
        coalesce(c.flagged_trips, 0)
    FROM (SELECT DISTINCT vendor_id, vendor_name FROM month_cell) AS g
    CROSS JOIN (SELECT DISTINCT year_month FROM dw.dim_date) AS m
    LEFT JOIN month_cell AS c
        ON c.vendor_id IS NOT DISTINCT FROM g.vendor_id
        AND c.vendor_name = g.vendor_name
        AND c.year_month = m.year_month
    UNION ALL
    SELECT 3, NULL, NULL, NULL, NULL, NULL, coalesce(sum(trips), 0), NULL, NULL, NULL, NULL
    FROM vendor_cell
    WHERE year_month IS NULL
    UNION ALL
    SELECT 4, vendor_id, vendor_name, NULL, store_and_fwd_flag, store_and_fwd_name, sum(trips),
        sum(total_amount_sum), sum(total_amount_values), sum(store_and_fwd_flag_values),
        sum(flagged_trips)
    FROM vendor_cell
    GROUP BY vendor_id, vendor_name, store_and_fwd_flag, store_and_fwd_name
)
SELECT
    CASE grouping_rank
        WHEN 1 THEN 'vendor'
        WHEN 2 THEN 'vendor_month'
        WHEN 3 THEN 'without_date_key'
        ELSE 'vendor_store_and_fwd'
    END AS grouping,
    vendor_id, vendor_name, year_month, store_and_fwd_flag, store_and_fwd_name,
    trips::bigint AS trips,
    total_amount_sum,
    total_amount_values / nullif(trips, 0) AS total_amount_coverage,
    total_amount_values < nullif(trips, 0) AS total_amount_incomplete,
    store_and_fwd_flag_values / nullif(trips, 0) AS store_and_fwd_flag_coverage,
    flagged_trips::bigint AS flagged_trips
FROM result
ORDER BY grouping_rank, vendor_id NULLS LAST, year_month COLLATE "C",
    store_and_fwd_flag COLLATE "C" NULLS LAST;
