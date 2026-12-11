-- BQ8: How much do passengers who pay by card tip, by pickup hour and pickup borough?
-- Card trips have payment_type 1. A card trip is usable when tip_amount is not NULL and
-- fare_amount is above 0. tip_rate is sum(tip_amount) / sum(fare_amount) over usable trips.
-- Groupings: 'pickup_hour', then 'without_pickup_hour', the card trips without a pickup_hour,
-- then 'pickup_borough'.
-- Columns: grouping, pickup_hour, borough_id, borough_name, card_trips, usable_trips,
-- tip_rate_coverage, tip_rate, tipped_share.
WITH card_cell AS (
    SELECT row_number() OVER () AS cell_id, f.pickup_hour, f.pu_location_id,
        f.pu_location_id_unrecognized,
        count(f.trip_id) AS card_trips,
        count(f.trip_id) FILTER (WHERE f.tip_amount IS NOT NULL AND f.fare_amount > 0)
            AS usable_trips,
        sum(f.tip_amount) FILTER (WHERE f.tip_amount IS NOT NULL AND f.fare_amount > 0)
            AS usable_tip_sum,
        sum(f.fare_amount) FILTER (WHERE f.tip_amount IS NOT NULL AND f.fare_amount > 0)
            AS usable_fare_sum,
        count(f.trip_id) FILTER (
            WHERE f.tip_amount IS NOT NULL AND f.fare_amount > 0 AND f.tip_amount > 0
        ) AS tipped_trips
    FROM dw.fact_trip AS f
    WHERE f.payment_type = 1
    GROUP BY f.pickup_hour, f.pu_location_id, f.pu_location_id_unrecognized
),
cell_group AS (
    SELECT 1 AS grouping_rank, c.pickup_hour, NULL::integer AS zone_case,
        NULL::smallint AS borough_id, NULL::text AS borough_name, c.cell_id
    FROM card_cell AS c
    WHERE c.pickup_hour IS NOT NULL
    UNION ALL
    SELECT 3, NULL,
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
    FROM card_cell AS c
    LEFT JOIN dw.dim_zone AS z ON z.location_id = c.pu_location_id
    LEFT JOIN dw.dim_borough AS b ON b.borough_id = z.borough_id
),
result AS (
    SELECT g.grouping_rank, g.pickup_hour, g.zone_case, g.borough_id, g.borough_name,
        sum(c.card_trips) AS card_trips, sum(c.usable_trips) AS usable_trips,
        sum(c.usable_tip_sum) AS usable_tip_sum, sum(c.usable_fare_sum) AS usable_fare_sum,
        sum(c.tipped_trips) AS tipped_trips
    FROM cell_group AS g
    JOIN card_cell AS c ON c.cell_id = g.cell_id
    GROUP BY g.grouping_rank, g.pickup_hour, g.zone_case, g.borough_id, g.borough_name
    UNION ALL
    SELECT 2, NULL, NULL, NULL, NULL, coalesce(sum(card_trips), 0), NULL, NULL, NULL, NULL
    FROM card_cell
    WHERE pickup_hour IS NULL
)
SELECT
    CASE grouping_rank
        WHEN 1 THEN 'pickup_hour'
        WHEN 2 THEN 'without_pickup_hour'
        ELSE 'pickup_borough'
    END AS grouping,
    pickup_hour, borough_id, borough_name,
    card_trips::bigint AS card_trips,
    usable_trips::bigint AS usable_trips,
    usable_trips / nullif(card_trips, 0) AS tip_rate_coverage,
    usable_tip_sum / usable_fare_sum AS tip_rate,
    tipped_trips / nullif(usable_trips, 0) AS tipped_share
FROM result
ORDER BY grouping_rank, pickup_hour, zone_case, borough_id;
