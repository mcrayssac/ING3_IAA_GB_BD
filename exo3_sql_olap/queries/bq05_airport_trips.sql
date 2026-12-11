-- BQ5: How many trips start or end at JFK, LaGuardia, and Newark, and what airport fees do
-- they report? An airport zone has the service zone Airports or EWR.
-- Groupings: 'airport_role', then 'airport_role_ratecode'. A trip counts once in each role
-- whose zone is an airport, so pickup and drop-off rows overlap and never add up. Then
-- 'total', one row over every eligible trip, each counted once.
-- Columns: grouping, location_id, zone_name, role, ratecode_id, ratecode_name, trips,
-- airport_fee_sum, airport_fee_coverage, airport_fee_incomplete, total_amount_mean,
-- total_amount_coverage.
WITH airport AS (
    SELECT z.location_id, z.zone_name
    FROM dw.dim_zone AS z
    JOIN dw.dim_service_zone AS s ON s.service_zone_id = z.service_zone_id
    WHERE s.service_zone_name IN ('Airports', 'EWR')
),
trip_cell AS (
    SELECT f.pu_location_id, f.do_location_id, f.ratecode_id, f.ratecode_id_unrecognized,
        count(f.trip_id) AS trips,
        sum(f.airport_fee) AS airport_fee_sum,
        count(f.airport_fee) AS airport_fee_values,
        sum(f.total_amount) AS total_amount_sum,
        count(f.total_amount) AS total_amount_values
    FROM dw.fact_trip AS f
    WHERE f.pu_location_id IN (SELECT location_id FROM airport)
        OR f.do_location_id IN (SELECT location_id FROM airport)
    GROUP BY f.pu_location_id, f.do_location_id, f.ratecode_id, f.ratecode_id_unrecognized
),
role_cell AS (
    SELECT 1 AS role_rank, 'pickup' AS role, a.location_id, a.zone_name, c.ratecode_id,
        c.ratecode_id_unrecognized, c.trips, c.airport_fee_sum, c.airport_fee_values,
        c.total_amount_sum, c.total_amount_values
    FROM trip_cell AS c
    JOIN airport AS a ON a.location_id = c.pu_location_id
    UNION ALL
    SELECT 2, 'dropoff', a.location_id, a.zone_name, c.ratecode_id, c.ratecode_id_unrecognized,
        c.trips, c.airport_fee_sum, c.airport_fee_values, c.total_amount_sum,
        c.total_amount_values
    FROM trip_cell AS c
    JOIN airport AS a ON a.location_id = c.do_location_id
),
result AS (
    SELECT
        CASE GROUPING(c.ratecode_id) WHEN 1 THEN 1 ELSE 2 END AS grouping_rank,
        c.location_id, c.zone_name, c.role_rank, c.role,
        coalesce(c.ratecode_id, c.ratecode_id_unrecognized) AS ratecode_id,
        CASE
            WHEN GROUPING(c.ratecode_id) = 1 THEN NULL
            WHEN c.ratecode_id IS NOT NULL THEN r.ratecode_name
            WHEN c.ratecode_id_unrecognized IS NOT NULL THEN '(unrecognized)'
            ELSE '(missing)'
        END AS ratecode_name,
        sum(c.trips) AS trips, sum(c.airport_fee_sum) AS airport_fee_sum,
        sum(c.airport_fee_values) AS airport_fee_values,
        sum(c.total_amount_sum) AS total_amount_sum,
        sum(c.total_amount_values) AS total_amount_values
    FROM role_cell AS c
    LEFT JOIN dw.dim_ratecode AS r ON r.ratecode_id = c.ratecode_id
    GROUP BY GROUPING SETS (
        (c.location_id, c.zone_name, c.role_rank, c.role),
        (c.location_id, c.zone_name, c.role_rank, c.role, c.ratecode_id,
            c.ratecode_id_unrecognized, r.ratecode_name)
    )
    UNION ALL
    SELECT 3, NULL, NULL, NULL, NULL, NULL, NULL, coalesce(sum(trips), 0),
        CASE WHEN coalesce(sum(trips), 0) = 0 THEN 0 ELSE sum(airport_fee_sum) END,
        sum(airport_fee_values), sum(total_amount_sum), sum(total_amount_values)
    FROM trip_cell
)
SELECT
    CASE grouping_rank
        WHEN 1 THEN 'airport_role'
        WHEN 2 THEN 'airport_role_ratecode'
        ELSE 'total'
    END AS grouping,
    location_id, zone_name, role, ratecode_id, ratecode_name,
    trips::bigint AS trips,
    airport_fee_sum,
    airport_fee_values / nullif(trips, 0) AS airport_fee_coverage,
    airport_fee_values < nullif(trips, 0) AS airport_fee_incomplete,
    total_amount_sum / nullif(total_amount_values, 0) AS total_amount_mean,
    total_amount_values / nullif(trips, 0) AS total_amount_coverage
FROM result
ORDER BY grouping_rank, location_id, role_rank, ratecode_id NULLS LAST;
