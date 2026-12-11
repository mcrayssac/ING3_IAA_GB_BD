-- BQ4: Which zone-to-zone and borough-to-borough flows carry the most trips?
-- Groupings: 'zone_flow', then 'borough_flow', each ordered by trips descending. A flow needs
-- both zone keys matched. A flow that involves zone 264 or 265 has is_geographic false and no
-- trip_distance_mean.
-- Columns: grouping, pu_location_id, pu_zone_name, do_location_id, do_zone_name, pu_borough_id,
-- pu_borough_name, do_borough_id, do_borough_name, is_geographic, trips, trip_distance_mean,
-- trip_distance_coverage, above_review_marker_trips, total_amount_mean, total_amount_coverage.
WITH zone_flow AS (
    SELECT f.pu_location_id, f.do_location_id,
        count(f.trip_id) AS trips,
        sum(f.trip_distance) AS trip_distance_sum,
        count(f.trip_distance) AS trip_distance_values,
        count(f.trip_id) FILTER (
            WHERE f.quality_flags @> ARRAY['above_review_marker:trip_distance']
        ) AS above_review_marker_trips,
        sum(f.total_amount) AS total_amount_sum,
        count(f.total_amount) AS total_amount_values
    FROM dw.fact_trip AS f
    WHERE f.pu_location_id IS NOT NULL AND f.do_location_id IS NOT NULL
    GROUP BY f.pu_location_id, f.do_location_id
),
flow AS (
    SELECT 1 AS grouping_rank, z.pu_location_id, pz.zone_name AS pu_zone_name,
        z.do_location_id, dz.zone_name AS do_zone_name, NULL::smallint AS pu_borough_id,
        NULL AS pu_borough_name, NULL::smallint AS do_borough_id, NULL AS do_borough_name,
        pz.is_geographic AND dz.is_geographic AS is_geographic, z.trips, z.trip_distance_sum,
        z.trip_distance_values, z.above_review_marker_trips, z.total_amount_sum,
        z.total_amount_values
    FROM zone_flow AS z
    JOIN dw.dim_zone AS pz ON pz.location_id = z.pu_location_id
    JOIN dw.dim_zone AS dz ON dz.location_id = z.do_location_id
    UNION ALL
    SELECT 2, NULL, NULL, NULL, NULL, pz.borough_id, pb.borough_name, dz.borough_id,
        db.borough_name, bool_and(pz.is_geographic AND dz.is_geographic), sum(z.trips)::bigint,
        sum(z.trip_distance_sum), sum(z.trip_distance_values)::bigint,
        sum(z.above_review_marker_trips)::bigint, sum(z.total_amount_sum),
        sum(z.total_amount_values)::bigint
    FROM zone_flow AS z
    JOIN dw.dim_zone AS pz ON pz.location_id = z.pu_location_id
    JOIN dw.dim_zone AS dz ON dz.location_id = z.do_location_id
    JOIN dw.dim_borough AS pb ON pb.borough_id = pz.borough_id
    JOIN dw.dim_borough AS db ON db.borough_id = dz.borough_id
    GROUP BY pz.borough_id, pb.borough_name, dz.borough_id, db.borough_name
)
SELECT
    CASE grouping_rank WHEN 1 THEN 'zone_flow' ELSE 'borough_flow' END AS grouping,
    pu_location_id, pu_zone_name, do_location_id, do_zone_name, pu_borough_id, pu_borough_name,
    do_borough_id, do_borough_name, is_geographic, trips,
    CASE
        WHEN is_geographic THEN trip_distance_sum / nullif(trip_distance_values, 0)
    END AS trip_distance_mean,
    trip_distance_values::numeric / nullif(trips, 0) AS trip_distance_coverage,
    above_review_marker_trips,
    total_amount_sum / nullif(total_amount_values, 0) AS total_amount_mean,
    total_amount_values::numeric / nullif(trips, 0) AS total_amount_coverage
FROM flow
ORDER BY grouping_rank, trips DESC, pu_location_id, do_location_id, pu_borough_id,
    do_borough_id;
