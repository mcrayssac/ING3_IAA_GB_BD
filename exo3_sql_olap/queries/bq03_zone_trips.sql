-- BQ3: How many trips start and end in each zone, borough, and service zone?
-- Groupings: 'pickup_zone', 'pickup_borough', 'pickup_service_zone', 'dropoff_zone',
-- 'dropoff_borough', and 'dropoff_service_zone', each over every trip, with the groups
-- '(missing)' and '(unrecognized)' for keys without a dw.dim_zone member.
-- Columns: grouping, location_id, zone_name, is_geographic, borough_id, borough_name,
-- service_zone_id, service_zone_name, trips, trips_share.
WITH zone_trips AS (
    SELECT 1 AS role_rank, 'pickup' AS role, f.pu_location_id AS location_id,
        f.pu_location_id_unrecognized AS location_id_unrecognized, count(f.trip_id) AS trips
    FROM dw.fact_trip AS f
    GROUP BY f.pu_location_id, f.pu_location_id_unrecognized
    UNION ALL
    SELECT 2, 'dropoff', f.do_location_id, f.do_location_id_unrecognized, count(f.trip_id)
    FROM dw.fact_trip AS f
    GROUP BY f.do_location_id, f.do_location_id_unrecognized
),
zone_group AS (
    SELECT t.role_rank, t.role, t.trips,
        CASE
            WHEN t.location_id IS NOT NULL THEN 1
            WHEN t.location_id_unrecognized IS NOT NULL THEN 2
            ELSE 3
        END AS zone_case,
        coalesce(t.location_id, t.location_id_unrecognized) AS location_id,
        CASE
            WHEN t.location_id IS NOT NULL THEN z.zone_name
            WHEN t.location_id_unrecognized IS NOT NULL THEN '(unrecognized)'
            ELSE '(missing)'
        END AS zone_name,
        z.is_geographic, z.borough_id, b.borough_name, z.service_zone_id, s.service_zone_name
    FROM zone_trips AS t
    LEFT JOIN dw.dim_zone AS z ON z.location_id = t.location_id
    LEFT JOIN dw.dim_borough AS b ON b.borough_id = z.borough_id
    LEFT JOIN dw.dim_service_zone AS s ON s.service_zone_id = z.service_zone_id
),
result AS (
    SELECT role_rank, 1 AS level_rank, role || '_zone' AS grouping, zone_case, location_id,
        zone_name, is_geographic, NULL::smallint AS borough_id, NULL AS borough_name,
        NULL::smallint AS service_zone_id, NULL AS service_zone_name, trips
    FROM zone_group
    UNION ALL
    SELECT role_rank, 2, role || '_borough', zone_case, NULL, NULL, NULL, borough_id,
        CASE zone_case WHEN 1 THEN borough_name WHEN 2 THEN '(unrecognized)' ELSE '(missing)' END,
        NULL, NULL, sum(trips)::bigint
    FROM zone_group
    GROUP BY role_rank, role, zone_case, borough_id, borough_name
    UNION ALL
    SELECT role_rank, 3, role || '_service_zone', zone_case, NULL, NULL, NULL, NULL, NULL,
        service_zone_id,
        CASE zone_case
            WHEN 1 THEN service_zone_name
            WHEN 2 THEN '(unrecognized)'
            ELSE '(missing)'
        END,
        sum(trips)::bigint
    FROM zone_group
    GROUP BY role_rank, role, zone_case, service_zone_id, service_zone_name
)
SELECT grouping, location_id, zone_name, is_geographic, borough_id, borough_name, service_zone_id,
    service_zone_name, trips,
    trips::numeric / nullif(sum(trips) OVER (PARTITION BY role_rank, level_rank), 0) AS trips_share
FROM result
ORDER BY role_rank, level_rank, zone_case, location_id, borough_id, service_zone_id;
