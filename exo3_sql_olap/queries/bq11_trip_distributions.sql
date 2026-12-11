-- BQ11: How are distance, duration, speed, and passenger count distributed?
-- Groupings: 'month', one row for every month of dw.dim_date, then 'without_date_key', the
-- trips without a pickup_date_key, then 'pickup_borough'. Each measure uses the trips where its
-- fields are usable, and its coverage divides their number by the trips of the group. Speed
-- needs trip_distance and trip_duration_seconds above 0. fare_per_mile needs trip_distance
-- above 0 and fare_amount. Percentiles use percentile_cont, and means include zeros.
-- Columns: grouping, year_month, borough_id, borough_name, trips, then for trip_distance and
-- trip_duration_seconds: <field>_mean, <field>_median, <field>_p90, <field>_coverage,
-- <field>_zero_trips, then speed_mph_mean, speed_mph_median, speed_mph_coverage, fare_per_mile,
-- fare_per_mile_coverage, passenger_count_mean, passenger_count_coverage,
-- passenger_count_zero_trips, passenger_count_null_trips, above_review_marker_trips.
WITH trip_group AS (
    SELECT 1 AS grouping_rank, d.year_month, NULL::integer AS zone_case,
        NULL::smallint AS borough_id, NULL::text AS borough_name, f.trip_id, f.trip_distance,
        f.trip_duration_seconds, f.fare_amount, f.passenger_count, f.quality_flags
    FROM dw.dim_date AS d
    LEFT JOIN dw.fact_trip AS f ON f.pickup_date_key = d.date_key
    UNION ALL
    SELECT 3, NULL,
        CASE
            WHEN f.pu_location_id IS NOT NULL THEN 1
            WHEN f.pu_location_id_unrecognized IS NOT NULL THEN 2
            ELSE 3
        END,
        z.borough_id,
        CASE
            WHEN f.pu_location_id IS NOT NULL THEN b.borough_name
            WHEN f.pu_location_id_unrecognized IS NOT NULL THEN '(unrecognized)'
            ELSE '(missing)'
        END,
        f.trip_id, f.trip_distance, f.trip_duration_seconds, f.fare_amount, f.passenger_count,
        f.quality_flags
    FROM dw.fact_trip AS f
    LEFT JOIN dw.dim_zone AS z ON z.location_id = f.pu_location_id
    LEFT JOIN dw.dim_borough AS b ON b.borough_id = z.borough_id
),
trip_measure AS (
    SELECT grouping_rank, year_month, zone_case, borough_id, borough_name, trip_id,
        trip_distance, trip_duration_seconds, passenger_count, quality_flags,
        CASE
            WHEN trip_distance IS NOT NULL AND trip_duration_seconds > 0
                THEN trip_distance * 3600 / trip_duration_seconds
        END AS speed_mph,
        trip_distance > 0 AND fare_amount IS NOT NULL AS fare_per_mile_usable,
        fare_amount
    FROM trip_group
),
measure AS (
    SELECT grouping_rank, year_month, zone_case, borough_id, borough_name,
        count(trip_id) AS trips,
        avg(trip_distance) AS trip_distance_mean,
        percentile_cont(ARRAY[0.5, 0.9]) WITHIN GROUP (ORDER BY trip_distance)
            AS trip_distance_percentiles,
        count(trip_distance)::numeric / nullif(count(trip_id), 0) AS trip_distance_coverage,
        count(trip_id) FILTER (WHERE trip_distance = 0) AS trip_distance_zero_trips,
        avg(trip_duration_seconds) AS trip_duration_seconds_mean,
        percentile_cont(ARRAY[0.5, 0.9]) WITHIN GROUP (ORDER BY trip_duration_seconds)
            AS trip_duration_seconds_percentiles,
        count(trip_duration_seconds)::numeric / nullif(count(trip_id), 0)
            AS trip_duration_seconds_coverage,
        count(trip_id) FILTER (WHERE trip_duration_seconds = 0)
            AS trip_duration_seconds_zero_trips,
        avg(speed_mph) AS speed_mph_mean,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY speed_mph) AS speed_mph_median,
        count(speed_mph)::numeric / nullif(count(trip_id), 0) AS speed_mph_coverage,
        sum(fare_amount) FILTER (WHERE fare_per_mile_usable)
            / sum(trip_distance) FILTER (WHERE fare_per_mile_usable) AS fare_per_mile,
        count(trip_id) FILTER (WHERE fare_per_mile_usable)::numeric
            / nullif(count(trip_id), 0) AS fare_per_mile_coverage,
        avg(passenger_count) AS passenger_count_mean,
        count(passenger_count)::numeric / nullif(count(trip_id), 0) AS passenger_count_coverage,
        count(trip_id) FILTER (WHERE passenger_count = 0) AS passenger_count_zero_trips,
        count(trip_id) FILTER (WHERE passenger_count IS NULL) AS passenger_count_null_trips,
        count(trip_id) FILTER (
            WHERE quality_flags @> ARRAY['above_review_marker:trip_distance']
        ) AS above_review_marker_trips
    FROM trip_measure
    GROUP BY grouping_rank, year_month, zone_case, borough_id, borough_name
),
result AS (
    SELECT grouping_rank, zone_case, year_month, borough_id, borough_name, trips,
        trip_distance_mean, trip_distance_percentiles[1] AS trip_distance_median,
        trip_distance_percentiles[2] AS trip_distance_p90, trip_distance_coverage,
        trip_distance_zero_trips, trip_duration_seconds_mean,
        trip_duration_seconds_percentiles[1] AS trip_duration_seconds_median,
        trip_duration_seconds_percentiles[2] AS trip_duration_seconds_p90,
        trip_duration_seconds_coverage, trip_duration_seconds_zero_trips, speed_mph_mean,
        speed_mph_median, speed_mph_coverage, fare_per_mile, fare_per_mile_coverage,
        passenger_count_mean, passenger_count_coverage, passenger_count_zero_trips,
        passenger_count_null_trips, above_review_marker_trips
    FROM measure
    UNION ALL
    SELECT 2, NULL, NULL, NULL, NULL, count(f.trip_id), NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
    FROM dw.fact_trip AS f
    WHERE f.pickup_date_key IS NULL
)
SELECT
    CASE grouping_rank
        WHEN 1 THEN 'month'
        WHEN 2 THEN 'without_date_key'
        ELSE 'pickup_borough'
    END AS grouping,
    year_month, borough_id, borough_name, trips, trip_distance_mean, trip_distance_median,
    trip_distance_p90, trip_distance_coverage, trip_distance_zero_trips,
    trip_duration_seconds_mean, trip_duration_seconds_median, trip_duration_seconds_p90,
    trip_duration_seconds_coverage, trip_duration_seconds_zero_trips, speed_mph_mean,
    speed_mph_median, speed_mph_coverage, fare_per_mile, fare_per_mile_coverage,
    passenger_count_mean, passenger_count_coverage, passenger_count_zero_trips,
    passenger_count_null_trips, above_review_marker_trips
FROM result
ORDER BY grouping_rank, year_month COLLATE "C", zone_case, borough_id;
