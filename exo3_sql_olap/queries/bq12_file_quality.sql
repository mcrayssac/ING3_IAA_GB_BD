-- BQ12: Among the accepted trips of each source file, which flags occur and which fields are
-- incomplete? Every row of dw.fact_trip is an accepted trip.
-- Groupings: 'source_month'; 'source_month_flag', with one occurrence per flag of a trip;
-- 'source_month_payment_type', by exact payment code as in the validation summary, with the
-- coverage of each published field that may be NULL; 'source_month_request_source'.
-- request_source and its coverage use only the months whose schema variant has the column.
-- Columns: grouping, source_month, quality_flag, payment_type, payment_type_name,
-- request_source, trips, flagged_trips, pickup_without_date_key_trips, flag_occurrences, then
-- <field>_coverage for each nullable column of dw.fact_trip that holds a published field, in
-- table order, a key column and its _unrecognized column counting as one field.
WITH trip_cell AS (
    SELECT f.source_month, f.payment_type, f.payment_type_unrecognized, f.request_source,
        count(f.trip_id) AS trips,
        count(f.trip_id) FILTER (WHERE cardinality(f.quality_flags) > 0) AS flagged_trips,
        count(f.trip_id) FILTER (
            WHERE f.tpep_pickup_datetime IS NOT NULL AND f.pickup_date_key IS NULL
        ) AS pickup_without_date_key_trips,
        count(coalesce(f.vendor_id, f.vendor_id_unrecognized)) AS vendor_id_values,
        count(f.tpep_pickup_datetime) AS tpep_pickup_datetime_values,
        count(f.tpep_dropoff_datetime) AS tpep_dropoff_datetime_values,
        count(f.passenger_count) AS passenger_count_values,
        count(f.trip_distance) AS trip_distance_values,
        count(coalesce(f.ratecode_id, f.ratecode_id_unrecognized)) AS ratecode_id_values,
        count(coalesce(f.store_and_fwd_flag, f.store_and_fwd_flag_unrecognized))
            AS store_and_fwd_flag_values,
        count(coalesce(f.pu_location_id, f.pu_location_id_unrecognized))
            AS pu_location_id_values,
        count(coalesce(f.do_location_id, f.do_location_id_unrecognized))
            AS do_location_id_values,
        count(coalesce(f.payment_type, f.payment_type_unrecognized)) AS payment_type_values,
        count(f.fare_amount) AS fare_amount_values,
        count(f.extra) AS extra_values,
        count(f.mta_tax) AS mta_tax_values,
        count(f.tip_amount) AS tip_amount_values,
        count(f.tolls_amount) AS tolls_amount_values,
        count(f.improvement_surcharge) AS improvement_surcharge_values,
        count(f.total_amount) AS total_amount_values,
        count(f.congestion_surcharge) AS congestion_surcharge_values,
        count(f.airport_fee) AS airport_fee_values,
        count(f.cbd_congestion_fee) AS cbd_congestion_fee_values,
        count(f.request_source) AS request_source_values,
        count(f.trip_duration_seconds) AS trip_duration_seconds_values
    FROM dw.fact_trip AS f
    GROUP BY f.source_month, f.payment_type, f.payment_type_unrecognized, f.request_source
),
month_cell AS (
    SELECT c.*,
        c.source_month IN ('2026-06', '2026-07') AS has_request_source,
        coalesce(c.payment_type, c.payment_type_unrecognized) AS payment_code,
        CASE
            WHEN c.payment_type IS NOT NULL THEN p.payment_type_name
            WHEN c.payment_type_unrecognized IS NOT NULL THEN '(unrecognized)'
            ELSE '(missing)'
        END AS payment_type_name
    FROM trip_cell AS c
    LEFT JOIN dw.dim_payment_type AS p ON p.payment_type = c.payment_type
),
flag_count AS (
    SELECT f.source_month, q.quality_flag, count(q.quality_flag) AS flag_occurrences
    FROM dw.fact_trip AS f
    CROSS JOIN LATERAL unnest(f.quality_flags) AS q (quality_flag)
    GROUP BY f.source_month, q.quality_flag
),
result AS (
    SELECT 1 AS grouping_rank, source_month, NULL AS quality_flag, NULL::bigint AS payment_type,
        NULL AS payment_type_name, NULL AS request_source, sum(trips) AS trips,
        sum(flagged_trips) AS flagged_trips,
        sum(pickup_without_date_key_trips) AS pickup_without_date_key_trips,
        NULL::bigint AS flag_occurrences,
        NULL::numeric AS vendor_id_coverage,
        NULL::numeric AS tpep_pickup_datetime_coverage,
        NULL::numeric AS tpep_dropoff_datetime_coverage,
        NULL::numeric AS passenger_count_coverage,
        NULL::numeric AS trip_distance_coverage,
        NULL::numeric AS ratecode_id_coverage,
        NULL::numeric AS store_and_fwd_flag_coverage,
        NULL::numeric AS pu_location_id_coverage,
        NULL::numeric AS do_location_id_coverage,
        NULL::numeric AS payment_type_coverage,
        NULL::numeric AS fare_amount_coverage,
        NULL::numeric AS extra_coverage,
        NULL::numeric AS mta_tax_coverage,
        NULL::numeric AS tip_amount_coverage,
        NULL::numeric AS tolls_amount_coverage,
        NULL::numeric AS improvement_surcharge_coverage,
        NULL::numeric AS total_amount_coverage,
        NULL::numeric AS congestion_surcharge_coverage,
        NULL::numeric AS airport_fee_coverage,
        NULL::numeric AS cbd_congestion_fee_coverage,
        NULL::numeric AS request_source_coverage,
        NULL::numeric AS trip_duration_seconds_coverage
    FROM month_cell
    GROUP BY source_month
    UNION ALL
    SELECT 2, source_month, quality_flag, NULL, NULL, NULL, NULL, NULL, NULL, flag_occurrences,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
    FROM flag_count
    UNION ALL
    SELECT 3, source_month, NULL, payment_code, payment_type_name, NULL, sum(trips), NULL, NULL,
        NULL,
        sum(vendor_id_values) / nullif(sum(trips), 0),
        sum(tpep_pickup_datetime_values) / nullif(sum(trips), 0),
        sum(tpep_dropoff_datetime_values) / nullif(sum(trips), 0),
        sum(passenger_count_values) / nullif(sum(trips), 0),
        sum(trip_distance_values) / nullif(sum(trips), 0),
        sum(ratecode_id_values) / nullif(sum(trips), 0),
        sum(store_and_fwd_flag_values) / nullif(sum(trips), 0),
        sum(pu_location_id_values) / nullif(sum(trips), 0),
        sum(do_location_id_values) / nullif(sum(trips), 0),
        sum(payment_type_values) / nullif(sum(trips), 0),
        sum(fare_amount_values) / nullif(sum(trips), 0),
        sum(extra_values) / nullif(sum(trips), 0),
        sum(mta_tax_values) / nullif(sum(trips), 0),
        sum(tip_amount_values) / nullif(sum(trips), 0),
        sum(tolls_amount_values) / nullif(sum(trips), 0),
        sum(improvement_surcharge_values) / nullif(sum(trips), 0),
        sum(total_amount_values) / nullif(sum(trips), 0),
        sum(congestion_surcharge_values) / nullif(sum(trips), 0),
        sum(airport_fee_values) / nullif(sum(trips), 0),
        sum(cbd_congestion_fee_values) / nullif(sum(trips), 0),
        CASE
            WHEN bool_and(has_request_source)
                THEN sum(request_source_values) / nullif(sum(trips), 0)
        END,
        sum(trip_duration_seconds_values) / nullif(sum(trips), 0)
    FROM month_cell
    GROUP BY source_month, payment_code, payment_type_name
    UNION ALL
    SELECT 4, source_month, NULL, NULL, NULL, request_source, sum(trips), NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
    FROM month_cell
    WHERE has_request_source
    GROUP BY source_month, request_source
)
SELECT
    CASE grouping_rank
        WHEN 1 THEN 'source_month'
        WHEN 2 THEN 'source_month_flag'
        WHEN 3 THEN 'source_month_payment_type'
        ELSE 'source_month_request_source'
    END AS grouping,
    source_month, quality_flag, payment_type, payment_type_name, request_source,
    trips::bigint AS trips,
    flagged_trips::bigint AS flagged_trips,
    pickup_without_date_key_trips::bigint AS pickup_without_date_key_trips,
    flag_occurrences,
    vendor_id_coverage, tpep_pickup_datetime_coverage, tpep_dropoff_datetime_coverage,
    passenger_count_coverage, trip_distance_coverage, ratecode_id_coverage,
    store_and_fwd_flag_coverage, pu_location_id_coverage, do_location_id_coverage,
    payment_type_coverage, fare_amount_coverage, extra_coverage, mta_tax_coverage,
    tip_amount_coverage, tolls_amount_coverage, improvement_surcharge_coverage,
    total_amount_coverage, congestion_surcharge_coverage, airport_fee_coverage,
    cbd_congestion_fee_coverage, request_source_coverage, trip_duration_seconds_coverage
FROM result
ORDER BY grouping_rank, source_month COLLATE "C", quality_flag COLLATE "C",
    payment_type NULLS LAST, request_source COLLATE "C" NULLS LAST;
