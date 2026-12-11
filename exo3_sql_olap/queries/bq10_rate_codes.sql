-- BQ10: How do trips, fares, and distances vary by rate code?
-- One grouping by rate code over every trip, with the groups '(missing)' and '(unrecognized)'.
-- Means include zeros, and distances above the review marker stay in the mean.
-- Columns: ratecode_id, ratecode_name, trips, fare_amount_mean, fare_amount_coverage,
-- trip_distance_mean, trip_distance_coverage, above_review_marker_trips.
SELECT
    coalesce(f.ratecode_id, f.ratecode_id_unrecognized) AS ratecode_id,
    CASE
        WHEN f.ratecode_id IS NOT NULL THEN r.ratecode_name
        WHEN f.ratecode_id_unrecognized IS NOT NULL THEN '(unrecognized)'
        ELSE '(missing)'
    END AS ratecode_name,
    count(f.trip_id) AS trips,
    avg(f.fare_amount) AS fare_amount_mean,
    count(f.fare_amount)::numeric / nullif(count(f.trip_id), 0) AS fare_amount_coverage,
    avg(f.trip_distance) AS trip_distance_mean,
    count(f.trip_distance)::numeric / nullif(count(f.trip_id), 0) AS trip_distance_coverage,
    count(f.trip_id) FILTER (
        WHERE f.quality_flags @> ARRAY['above_review_marker:trip_distance']
    ) AS above_review_marker_trips
FROM dw.fact_trip AS f
LEFT JOIN dw.dim_ratecode AS r ON r.ratecode_id = f.ratecode_id
GROUP BY f.ratecode_id, f.ratecode_id_unrecognized, r.ratecode_name
ORDER BY coalesce(f.ratecode_id, f.ratecode_id_unrecognized) NULLS LAST;
