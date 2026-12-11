-- Assertions of check_results.sh on the loaded warehouse nyc_taxi. check_results.sh opens a
-- REPEATABLE READ, READ ONLY transaction and stores, as settings of that transaction, the
-- validation summary of each month (exo3.summary_2026_05 to exo3.summary_2026_07), the names
-- of the query files (exo3.query_files), and the text of each file (exo3.bq01 to exo3.bq12).
-- It then sends this file and ends the transaction with ROLLBACK. Nothing here writes or
-- creates an object. A failed check raises an error that names it.
--
-- The reference values are those of docs/dimensional-model.md and of the M4.3 load in
-- docs/data-sources.md, measured on the three pinned files.

-- Interface I7: the warehouse check of each month is the first statement that reads a table.
DO $check$
DECLARE
    checked_month text;
    summary jsonb;
    trips bigint;
    trips_without_date_key bigint;
BEGIN
    FOREACH checked_month IN ARRAY ARRAY['2026-05', '2026-06', '2026-07'] LOOP
        summary := current_setting('exo3.summary_' || replace(checked_month, '-', '_'))::jsonb;
        SELECT count(trip_id),
            count(*) FILTER (
                WHERE pickup_date_key IS NULL
                    AND tpep_pickup_datetime::date IN (SELECT full_date FROM dw.dim_date)
            )
        INTO trips, trips_without_date_key
        FROM dw.fact_trip
        WHERE source_month = checked_month;
        IF trips IS DISTINCT FROM (summary #>> '{rows,accepted}')::bigint
            OR trips_without_date_key <> 0 THEN
            RAISE EXCEPTION 'check failed: I7 check of %: % trips for % accepted rows, % '
                'trips without a date key', checked_month, trips,
                summary #>> '{rows,accepted}', trips_without_date_key;
        END IF;
    END LOOP;
    PERFORM set_config('exo3.checks', '3', true);
END;
$check$;

-- Each file runs as stored, through a cursor that returns its rows in output order. The
-- checks then read the rows of every file, and some compare them with a direct query.
DO $check$
DECLARE
    query_file text;
    result_row record;
    query_rows jsonb[];
    started timestamptz;
    result jsonb := '{}';
    report text := '';
    failed text[];
    check_count integer;
BEGIN
    FOREACH query_file IN ARRAY string_to_array(current_setting('exo3.query_files'), ' ') LOOP
        query_rows := '{}';
        started := clock_timestamp();
        FOR result_row IN EXECUTE current_setting('exo3.' || left(query_file, 4)) LOOP
            query_rows := query_rows || to_jsonb(result_row);
        END LOOP;
        report := report || format(
            E'%s: %s rows in %s s\n', query_file, cardinality(query_rows),
            round(extract(epoch FROM clock_timestamp() - started), 1)
        );
        result := result || jsonb_build_object(left(query_file, 4), to_jsonb(query_rows));
    END LOOP;
    PERFORM set_config('exo3.report', report, true);

    SELECT array_agg(label) FILTER (WHERE passed IS NOT TRUE), count(*)
    INTO failed, check_count
    FROM (VALUES
        (
            'bq01: 11,458,125 trips with a date key in the months, and the days add up to them',
            (
                SELECT sum((r ->> 'trips')::bigint) FILTER (WHERE r ->> 'grouping' = 'month')
                    = 11458125
                    AND sum((r ->> 'trips')::bigint) FILTER (WHERE r ->> 'grouping' = 'day')
                        = 11458125
                FROM jsonb_array_elements(result -> 'bq01') AS r
            )
        ),
        (
            'bq01: 68 trips without a date key, and one row for each day and month',
            (
                SELECT sum((r ->> 'trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'without_date_key') = 68
                    AND count(*) FILTER (WHERE r ->> 'grouping' = 'day')
                        = (SELECT count(date_key) FROM dw.dim_date)
                    AND count(*) FILTER (WHERE r ->> 'grouping' = 'month')
                        = (SELECT count(DISTINCT year_month) FROM dw.dim_date)
                FROM jsonb_array_elements(result -> 'bq01') AS r
            )
        ),
        (
            'bq02: 168 weekday and hour rows, and with the two counts 11,458,193 trips',
            (
                SELECT count(*) FILTER (WHERE r ->> 'grouping' = 'weekday_hour') = 168
                    AND sum((r ->> 'trips')::bigint) = 11458193
                    AND sum((r ->> 'trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'without_date_key') = 68
                    AND sum((r ->> 'trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'outside_source_months') = 0
                FROM jsonb_array_elements(result -> 'bq02') AS r
            )
        ),
        (
            'bq03: each grouping adds up to 11,458,193 trips and its shares to 1',
            (
                SELECT count(*) = 6
                    AND bool_and(g.trips = 11458193)
                    AND bool_and(abs(g.share - 1) < 1e-12)
                FROM (
                    SELECT sum((r ->> 'trips')::bigint) AS trips,
                        sum((r ->> 'trips_share')::numeric) AS share
                    FROM jsonb_array_elements(result -> 'bq03') AS r
                    GROUP BY r ->> 'grouping'
                ) AS g
            )
        ),
        (
            'bq03: pickup zones 264 and 265 have 12,737 and 6,518 trips, and no key is missing',
            (
                SELECT sum((r ->> 'trips')::bigint) FILTER (
                        WHERE r ->> 'grouping' = 'pickup_zone' AND r ->> 'location_id' = '264'
                    ) = 12737
                    AND sum((r ->> 'trips')::bigint) FILTER (
                        WHERE r ->> 'grouping' = 'pickup_zone' AND r ->> 'location_id' = '265'
                    ) = 6518
                    AND count(*) FILTER (
                        WHERE coalesce(r ->> 'zone_name', r ->> 'borough_name',
                            r ->> 'service_zone_name') IN ('(missing)', '(unrecognized)')
                    ) = 0
                FROM jsonb_array_elements(result -> 'bq03') AS r
            )
        ),
        (
            'bq04: zone flows and borough flows each add up to 11,458,193 trips',
            (
                SELECT sum((r ->> 'trips')::bigint) FILTER (WHERE r ->> 'grouping' = 'zone_flow')
                    = 11458193
                    AND sum((r ->> 'trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'borough_flow') = 11458193
                FROM jsonb_array_elements(result -> 'bq04') AS r
            )
        ),
        (
            'bq04: flows come by trips descending, and 264 and 265 have no mean distance',
            (
                SELECT bool_and(s.trips <= coalesce(s.previous_trips, s.trips))
                    AND bool_and(s.is_geographic OR s.trip_distance_mean IS NULL)
                FROM (
                    SELECT (r ->> 'trips')::bigint AS trips,
                        lag((r ->> 'trips')::bigint)
                            OVER (PARTITION BY r ->> 'grouping' ORDER BY o) AS previous_trips,
                        (r ->> 'is_geographic')::boolean AS is_geographic,
                        r ->> 'trip_distance_mean' AS trip_distance_mean
                    FROM jsonb_array_elements(result -> 'bq04') WITH ORDINALITY AS x (r, o)
                ) AS s
            )
        ),
        (
            'bq05: 945,874 trips once each, 986,817 over both roles, 40,943 at both ends',
            (
                SELECT sum((r ->> 'trips')::bigint) FILTER (WHERE r ->> 'grouping' = 'total')
                        = 945874
                    AND sum((r ->> 'trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'airport_role') = 986817
                    AND (
                        SELECT count(f.trip_id)
                        FROM dw.fact_trip AS f
                        WHERE f.pu_location_id IN (
                                SELECT z.location_id
                                FROM dw.dim_zone AS z
                                JOIN dw.dim_service_zone AS s
                                    ON s.service_zone_id = z.service_zone_id
                                WHERE s.service_zone_name IN ('Airports', 'EWR')
                            )
                            AND f.do_location_id IN (
                                SELECT z.location_id
                                FROM dw.dim_zone AS z
                                JOIN dw.dim_service_zone AS s
                                    ON s.service_zone_id = z.service_zone_id
                                WHERE s.service_zone_name IN ('Airports', 'EWR')
                            )
                    ) = 40943
                FROM jsonb_array_elements(result -> 'bq05') AS r
            )
        ),
        (
            'bq05: the rate code rows of each airport and role add up to its trips',
            (
                SELECT bool_and(g.role_trips = g.ratecode_trips)
                FROM (
                    SELECT sum((r ->> 'trips')::bigint)
                            FILTER (WHERE r ->> 'grouping' = 'airport_role') AS role_trips,
                        sum((r ->> 'trips')::bigint)
                            FILTER (WHERE r ->> 'grouping' = 'airport_role_ratecode')
                            AS ratecode_trips
                    FROM jsonb_array_elements(result -> 'bq05') AS r
                    WHERE r ->> 'grouping' <> 'total'
                    GROUP BY r ->> 'location_id', r ->> 'role'
                ) AS g
            )
        ),
        (
            'bq06: total_amount is 347,859,833.11 over hours and over boroughs',
            (
                SELECT sum((r ->> 'total_amount_sum')::numeric)
                        FILTER (WHERE r ->> 'grouping' = 'pickup_hour') = 347859833.11
                    AND sum((r ->> 'total_amount_sum')::numeric)
                        FILTER (WHERE r ->> 'grouping' = 'pickup_borough') = 347859833.11
                    AND sum((r ->> 'trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'without_pickup_hour') = 0
                FROM jsonb_array_elements(result -> 'bq06') AS r
            )
        ),
        (
            'bq06: the three files report 124,709,721.43, 117,093,902.13, and 106,056,209.55',
            (
                SELECT array_agg(g.total ORDER BY g.source_month)
                    = ARRAY[124709721.43, 117093902.13, 106056209.55]
                FROM (
                    SELECT f.source_month, sum(f.total_amount) AS total
                    FROM dw.fact_trip AS f
                    GROUP BY f.source_month
                ) AS g
            )
        ),
        (
            'bq06: the months hold the total minus the 68 trips without a date key',
            (
                SELECT sum((r ->> 'total_amount_sum')::numeric)
                        FILTER (WHERE r ->> 'grouping' = 'month')
                        = 347859833.11 - (
                            SELECT sum(f.total_amount)
                            FROM dw.fact_trip AS f
                            WHERE f.pickup_date_key IS NULL
                        )
                    AND sum((r ->> 'trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'without_date_key') = 68
                    AND bool_and((r ->> 'total_amount_coverage')::numeric = 1)
                        FILTER (WHERE r ->> 'grouping' NOT LIKE 'without%')
                FROM jsonb_array_elements(result -> 'bq06') AS r
            )
        ),
        (
            'bq07: 2,938,598 Flex Fare trips, 2 of code 5, none of code 6, 68 without a date key',
            (
                SELECT sum((r ->> 'trips')::bigint) FILTER (
                        WHERE r ->> 'grouping' = 'payment_type' AND r ->> 'payment_type' = '0'
                    ) = 2938598
                    AND sum((r ->> 'trips')::bigint) FILTER (
                        WHERE r ->> 'grouping' = 'payment_type' AND r ->> 'payment_type' = '5'
                    ) = 2
                    AND count(*) FILTER (WHERE r ->> 'payment_type' = '6') = 0
                    AND sum((r ->> 'trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'without_date_key') = 68
                FROM jsonb_array_elements(result -> 'bq07') AS r
            )
        ),
        (
            'bq07: 11,458,193 trips and 347,859,833.11, with shares adding up to 1 in each month',
            (
                SELECT sum((r ->> 'trips')::bigint) FILTER (WHERE r ->> 'grouping' = 'payment_type')
                        = 11458193
                    AND sum((r ->> 'total_amount_sum')::numeric)
                        FILTER (WHERE r ->> 'grouping' = 'payment_type') = 347859833.11
                    AND (
                        SELECT bool_and(abs(g.share - 1) < 1e-12) AND count(*) = 4
                        FROM (
                            SELECT sum((s ->> 'trips_share')::numeric) AS share
                            FROM jsonb_array_elements(result -> 'bq07') AS s
                            WHERE s ->> 'grouping' <> 'without_date_key'
                            GROUP BY s ->> 'grouping', s ->> 'year_month'
                        ) AS g
                    )
                FROM jsonb_array_elements(result -> 'bq07') AS r
            )
        ),
        (
            'bq08: the hours and the boroughs each hold the card trips of bq07',
            (
                SELECT sum((r ->> 'card_trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' IN ('pickup_hour', 'without_pickup_hour'))
                        = card.trips
                    AND sum((r ->> 'card_trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'pickup_borough') = card.trips
                    AND card.trips = 7342917
                FROM jsonb_array_elements(result -> 'bq08') AS r
                CROSS JOIN (
                    SELECT (c ->> 'trips')::bigint AS trips
                    FROM jsonb_array_elements(result -> 'bq07') AS c
                    WHERE c ->> 'grouping' = 'payment_type' AND c ->> 'payment_type' = '1'
                ) AS card
                GROUP BY card.trips
            )
        ),
        (
            'bq08: the usable trips are the card trips with a tip and a fare above 0',
            (
                SELECT sum((r ->> 'usable_trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'pickup_hour')
                    = (
                        SELECT count(f.trip_id)
                        FROM dw.fact_trip AS f
                        WHERE f.payment_type = 1
                            AND f.tip_amount IS NOT NULL
                            AND f.fare_amount > 0
                    )
                FROM jsonb_array_elements(result -> 'bq08') AS r
            )
        ),
        (
            'bq09: vendors hold 11,458,193 trips, 347,859,833.11, and 271 flagged trips',
            (
                SELECT sum((r ->> 'trips')::bigint) FILTER (WHERE r ->> 'grouping' = 'vendor')
                        = 11458193
                    AND sum((r ->> 'total_amount_sum')::numeric)
                        FILTER (WHERE r ->> 'grouping' = 'vendor') = 347859833.11
                    AND sum((r ->> 'flagged_trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'vendor') = 271
                    AND sum((r ->> 'trips')::bigint)
                        FILTER (WHERE r ->> 'grouping' = 'vendor_store_and_fwd') = 11458193
                FROM jsonb_array_elements(result -> 'bq09') AS r
            )
        ),
        (
            'bq10: 195,743 trips of code 99, 2,938,598 missing, 192 above the review marker',
            (
                SELECT sum((r ->> 'trips')::bigint) FILTER (WHERE r ->> 'ratecode_id' = '99')
                        = 195743
                    AND sum((r ->> 'trips')::bigint)
                        FILTER (WHERE r ->> 'ratecode_name' = '(missing)') = 2938598
                    AND sum((r ->> 'above_review_marker_trips')::bigint) = 192
                    AND sum((r ->> 'trips')::bigint) = 11458193
                FROM jsonb_array_elements(result -> 'bq10') AS r
            )
        ),
        (
            'bq11: boroughs hold 369,459 zero distances, 31,551 zero passenger counts, 192 above'
                || ' the review marker',
            (
                SELECT sum((r ->> 'trip_distance_zero_trips')::bigint) = 369459
                    AND sum((r ->> 'passenger_count_zero_trips')::bigint) = 31551
                    AND sum((r ->> 'above_review_marker_trips')::bigint) = 192
                    AND sum((r ->> 'trips')::bigint) = 11458193
                FROM jsonb_array_elements(result -> 'bq11') AS r
                WHERE r ->> 'grouping' = 'pickup_borough'
            )
        ),
        (
            'bq11: the mean speed over the usable trips of the boroughs is 17.87 mph',
            (
                SELECT round(
                    sum((r ->> 'speed_mph_mean')::numeric * g.usable_trips) / sum(g.usable_trips),
                    2
                ) = 17.87
                FROM jsonb_array_elements(result -> 'bq11') AS r
                CROSS JOIN LATERAL (
                    SELECT round((r ->> 'speed_mph_coverage')::numeric * (r ->> 'trips')::bigint)
                        AS usable_trips
                ) AS g
                WHERE r ->> 'grouping' = 'pickup_borough'
            )
        ),
        (
            'bq11: the median speed over every usable trip is 9.00 mph',
            (
                SELECT round(
                    percentile_cont(0.5) WITHIN GROUP (
                        ORDER BY f.trip_distance * 3600 / f.trip_duration_seconds
                    )::numeric,
                    2
                ) = 9.00
                FROM dw.fact_trip AS f
                WHERE f.trip_distance IS NOT NULL AND f.trip_duration_seconds > 0
            )
        ),
        (
            'bq12: 271 occurrences on 271 flagged trips, 78, 85, and 108 per file',
            (
                SELECT sum((r ->> 'flag_occurrences')::bigint) = 271
                    AND array_agg((r ->> 'flagged_trips')::bigint ORDER BY r ->> 'source_month')
                        FILTER (WHERE r ->> 'grouping' = 'source_month') = ARRAY[78, 85, 108]::bigint[]
                    AND array_agg(
                        (r ->> 'pickup_without_date_key_trips')::bigint
                        ORDER BY r ->> 'source_month'
                    ) FILTER (WHERE r ->> 'grouping' = 'source_month') = ARRAY[13, 16, 39]::bigint[]
                FROM jsonb_array_elements(result -> 'bq12') AS r
            )
        ),
        (
            'bq12: the flag occurrences of each file',
            (
                SELECT array_agg(
                    (r ->> 'source_month') || ' ' || (r ->> 'quality_flag') || ' '
                        || (r ->> 'flag_occurrences')
                    ORDER BY r ->> 'source_month', r ->> 'quality_flag' COLLATE "C"
                ) = ARRAY[
                    '2026-05 above_review_marker:trip_distance 64',
                    '2026-05 pickup_outside_source_month 14',
                    '2026-06 above_review_marker:trip_distance 67',
                    '2026-06 dropoff_before_pickup 1',
                    '2026-06 pickup_outside_source_month 17',
                    '2026-07 above_review_marker:trip_distance 61',
                    '2026-07 dropoff_before_pickup 1',
                    '2026-07 pickup_outside_source_month 46'
                ]
                FROM jsonb_array_elements(result -> 'bq12') AS r
                WHERE r ->> 'grouping' = 'source_month_flag'
            )
        ),
        (
            'bq12: request_source is NULL on 2,824,068 and 2,560,692 trips, EH0010 is in July'
                || ' only, and May has no row',
            (
                SELECT sum((r ->> 'trips')::bigint) FILTER (
                        WHERE r ->> 'source_month' = '2026-06' AND r ->> 'request_source' IS NULL
                    ) = 2824068
                    AND sum((r ->> 'trips')::bigint) FILTER (
                        WHERE r ->> 'source_month' = '2026-07' AND r ->> 'request_source' IS NULL
                    ) = 2560692
                    AND array_agg(r ->> 'source_month')
                        FILTER (WHERE r ->> 'request_source' = 'EH0010') = ARRAY['2026-07']
                    AND count(*) FILTER (WHERE r ->> 'source_month' = '2026-05') = 0
                FROM jsonb_array_elements(result -> 'bq12') AS r
                WHERE r ->> 'grouping' = 'source_month_request_source'
            )
        ),
        (
            'bq12: the trips of each file equal rows.accepted of its summary',
            (
                SELECT bool_and(
                    (r ->> 'trips')::bigint = (
                        current_setting(
                            'exo3.summary_' || replace(r ->> 'source_month', '-', '_')
                        )::jsonb #>> '{rows,accepted}'
                    )::bigint
                ) AND count(*) = 3
                FROM jsonb_array_elements(result -> 'bq12') AS r
                WHERE r ->> 'grouping' = 'source_month'
            )
        ),
        (
            'bq12: each file and payment code has the trips and coverages of its summary',
            (
                SELECT count(*) = 0
                FROM (VALUES ('2026-05'), ('2026-06'), ('2026-07')) AS m (source_month)
                CROSS JOIN LATERAL jsonb_array_elements(
                    current_setting('exo3.summary_' || replace(m.source_month, '-', '_'))::jsonb
                        -> 'coverageByPaymentType'
                ) AS s (code)
                CROSS JOIN (VALUES
                ('vendor_id', 'VendorID'), ('tpep_pickup_datetime', 'tpep_pickup_datetime'),
                ('tpep_dropoff_datetime', 'tpep_dropoff_datetime'),
                ('passenger_count', 'passenger_count'), ('trip_distance', 'trip_distance'),
                ('ratecode_id', 'RatecodeID'), ('store_and_fwd_flag', 'store_and_fwd_flag'),
                ('pu_location_id', 'PULocationID'), ('do_location_id', 'DOLocationID'),
                ('payment_type', 'payment_type'), ('fare_amount', 'fare_amount'),
                ('extra', 'extra'), ('mta_tax', 'mta_tax'), ('tip_amount', 'tip_amount'),
                ('tolls_amount', 'tolls_amount'),
                ('improvement_surcharge', 'improvement_surcharge'),
                ('total_amount', 'total_amount'),
                ('congestion_surcharge', 'congestion_surcharge'),
                ('airport_fee', 'airport_fee'), ('cbd_congestion_fee', 'cbd_congestion_fee'),
                ('request_source', 'request_source'),
                ('trip_duration_seconds', 'trip_duration_seconds')
                ) AS field (column_name, summary_name)
                LEFT JOIN jsonb_array_elements(result -> 'bq12') AS r
                    ON r ->> 'grouping' = 'source_month_payment_type'
                    AND r ->> 'source_month' = m.source_month
                    AND (r ->> 'payment_type')::bigint
                        IS NOT DISTINCT FROM (s.code ->> 'paymentType')::bigint
                WHERE r IS NULL
                    OR (r ->> 'trips')::bigint <> (s.code ->> 'rows')::bigint
                    OR CASE
                        WHEN field.column_name = 'request_source' AND m.source_month = '2026-05'
                            THEN r -> 'request_source_coverage' <> 'null'
                        ELSE round((r ->> (field.column_name || '_coverage'))::numeric, 12)
                            IS DISTINCT FROM round(
                                (s.code -> 'nonNull' ->> field.summary_name)::numeric
                                    / (s.code ->> 'rows')::numeric,
                                12
                            )
                    END
            )
            AND (
                SELECT count(*)
                FROM jsonb_array_elements(result -> 'bq12') AS r
                WHERE r ->> 'grouping' = 'source_month_payment_type'
            ) = (
                SELECT sum(jsonb_array_length(
                    current_setting('exo3.summary_' || replace(m.source_month, '-', '_'))::jsonb
                        -> 'coverageByPaymentType'
                ))
                FROM (VALUES ('2026-05'), ('2026-06'), ('2026-07')) AS m (source_month)
            )
        ),
        (
            'bq12: the flag occurrences equal the flags counts of summaries without rejected rows',
            (
                SELECT count(*) = 0
                FROM (VALUES ('2026-05'), ('2026-06'), ('2026-07')) AS m (source_month)
                CROSS JOIN LATERAL (
                    SELECT current_setting(
                        'exo3.summary_' || replace(m.source_month, '-', '_')
                    )::jsonb AS summary
                ) AS s
                CROSS JOIN LATERAL jsonb_each(s.summary -> 'flags') AS flag (identifier, occurrences)
                LEFT JOIN jsonb_array_elements(result -> 'bq12') AS r
                    ON r ->> 'grouping' = 'source_month_flag'
                    AND r ->> 'source_month' = m.source_month
                    AND r ->> 'quality_flag' = flag.identifier
                WHERE (s.summary #>> '{rows,rejected}')::bigint <> 0
                    OR coalesce((r ->> 'flag_occurrences')::bigint, 0)
                        <> (flag.occurrences #>> '{}')::bigint
            )
            AND NOT EXISTS (
                SELECT 1
                FROM jsonb_array_elements(result -> 'bq12') AS r
                WHERE r ->> 'grouping' = 'source_month_flag'
                    AND NOT (
                        current_setting('exo3.summary_' || replace(r ->> 'source_month', '-', '_'))
                            ::jsonb -> 'flags' ? (r ->> 'quality_flag')
                    )
            )
        )
    ) AS c (label, passed);

    IF failed IS NOT NULL THEN
        RAISE EXCEPTION 'check failed: %', array_to_string(failed, '; ');
    END IF;
    PERFORM set_config(
        'exo3.checks', (current_setting('exo3.checks')::integer + check_count)::text, true
    );
END;
$check$;

SELECT current_setting('exo3.report');

SELECT format('results_test.sql: %s checks passed', current_setting('exo3.checks'));
