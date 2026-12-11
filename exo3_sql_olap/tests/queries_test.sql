-- Runs the query files of exo3_sql_olap/queries/ on a fixture of 13 trips, inside one
-- transaction that is rolled back. run_tests.sh loads the text of each file into the
-- temporary table query_file before this file, so every check runs the committed text.
--
-- Each file runs in two unchanged forms: through a cursor while the transaction is read-only,
-- and as a temporary view, which the value checks read. Expected values are computed by hand
-- from the fixture. Ratios, means, and percentiles are compared after rounding to 9 decimal
-- places, which absorbs the rounding error of double precision.
--
-- The last two phases run every file again: under other session settings and collations,
-- where rows and order must not change, and on an empty fact table, where only the groups
-- that the queries force remain.

BEGIN;

CREATE FUNCTION pg_temp.approx(value numeric)
RETURNS numeric
LANGUAGE sql
IMMUTABLE
AS $$ SELECT round(value, 9) $$;

CREATE FUNCTION pg_temp.approx(value double precision)
RETURNS numeric
LANGUAGE sql
IMMUTABLE
AS $$ SELECT round(value::numeric, 9) $$;

-- Runs a text through a cursor, in a subtransaction made read-only, and returns its rows in
-- output order. A cursor accepts one statement only. Rolling the subtransaction back ends
-- the read-only mode.
CREATE FUNCTION pg_temp.read_only_rows(body text)
RETURNS jsonb[]
LANGUAGE plpgsql
AS $$
DECLARE
    result_row record;
    captured jsonb[] := '{}';
BEGIN
    BEGIN
        PERFORM set_config('transaction_read_only', 'on', true);
        FOR result_row IN EXECUTE body LOOP
            captured := captured || to_jsonb(result_row);
        END LOOP;
        RAISE EXCEPTION USING ERRCODE = 'QT001', MESSAGE = 'read-only run complete';
    EXCEPTION
        WHEN SQLSTATE 'QT001' THEN
            NULL;
    END;
    RETURN captured;
END;
$$;

-- Rows of each query file in output order, for each phase of this test.
CREATE TEMPORARY TABLE query_row (
    query_name text NOT NULL,
    phase text NOT NULL,
    ordinal bigint NOT NULL,
    row jsonb NOT NULL,
    PRIMARY KEY (query_name, phase, ordinal)
);

CREATE FUNCTION pg_temp.capture(phase text)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    query record;
BEGIN
    FOR query IN SELECT name, body FROM query_file ORDER BY name LOOP
        INSERT INTO query_row (query_name, phase, ordinal, row)
        SELECT query.name, phase, captured.ordinal, captured.row
        FROM unnest(pg_temp.read_only_rows(query.body)) WITH ORDINALITY
            AS captured (row, ordinal);
    END LOOP;
END;
$$;

-- Checks that the captured rows of a file come in the order of the given keys, and that no
-- two rows tie on them.
CREATE FUNCTION pg_temp.assert_order(label text, query_prefix text, order_keys text)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    ordered boolean;
BEGIN
    EXECUTE format(
        'SELECT array_agg(ordinal ORDER BY %1$s, ordinal) = array_agg(ordinal ORDER BY ordinal)
            AND array_agg(ordinal ORDER BY %1$s, ordinal DESC)
                = array_agg(ordinal ORDER BY ordinal)
        FROM query_row
        WHERE left(query_name, 4) = $1 AND phase = $2',
        order_keys
    ) INTO ordered USING query_prefix, 'fixture';
    PERFORM pg_temp.assert_true(label, ordered);
END;
$$;

DO $test$
DECLARE
    state text;
BEGIN
    PERFORM pg_temp.assert_true(
        'query_file holds bq01 to bq12, one file each',
        (SELECT array_agg(left(name, 4) ORDER BY name) FROM query_file) = ARRAY[
            'bq01', 'bq02', 'bq03', 'bq04', 'bq05', 'bq06', 'bq07', 'bq08', 'bq09', 'bq10',
            'bq11', 'bq12'
        ]
    );
    PERFORM pg_temp.assert_true(
        'dw.fact_trip is empty before the fixture',
        NOT EXISTS (SELECT 1 FROM dw.fact_trip)
    );
    BEGIN
        PERFORM pg_temp.read_only_rows('SELECT 1; SELECT 2;');
        state := 'accepted';
    EXCEPTION
        WHEN OTHERS THEN
            state := SQLSTATE;
    END;
    PERFORM pg_temp.assert_true('the cursor rejects a text of two statements', state = '42P11');
    BEGIN
        PERFORM pg_temp.read_only_rows(
            'WITH removed AS (DELETE FROM dw.dim_vendor RETURNING vendor_id) '
            || 'SELECT vendor_id FROM removed'
        );
        state := 'accepted';
    EXCEPTION
        WHEN OTHERS THEN
            state := SQLSTATE;
    END;
    PERFORM pg_temp.assert_true(
        'the read-only run rejects a statement that writes', state = '25006'
    );
    PERFORM pg_temp.assert_true(
        'the read-only mode ends with the run',
        current_setting('transaction_read_only') = 'off'
    );
END;
$test$;

-- The fixture holds the 13 trips below, numbered T1 to T13 in the comments. Each trip
-- overrides fields of a base row: a May card trip from Midtown Center (161) to Upper East Side
-- North (236) on Monday 4 May 2026 at 08:10. The base total_amount, 18.00, differs from the
-- sum of its components, 17.75, so that a total rebuilt from components is detected.
-- Source months are 2026-05 and 2026-06. The 1 July 2026 pickup of T13 lies outside them.
CREATE TEMPORARY TABLE base_trip AS
SELECT jsonb_build_object(
    'vendor_id', 2,
    'tpep_pickup_datetime', '2026-05-04 08:10:00',
    'pickup_date_key', 20260504,
    'pickup_hour', 8,
    'tpep_dropoff_datetime', '2026-05-04 08:20:00',
    'passenger_count', 1,
    'trip_distance', 2.0,
    'ratecode_id', 1,
    'store_and_fwd_flag', 'N',
    'pu_location_id', 161,
    'do_location_id', 236,
    'payment_type', 1,
    'fare_amount', 10.00,
    'extra', 1.00,
    'mta_tax', 0.50,
    'tip_amount', 2.00,
    'tolls_amount', 0.00,
    'improvement_surcharge', 1.00,
    'total_amount', 18.00,
    'congestion_surcharge', 2.50,
    'airport_fee', 0.00,
    'cbd_congestion_fee', 0.75,
    'request_source', NULL,
    'trip_duration_seconds', 600,
    'quality_flags', jsonb_build_array(),
    'source_month', '2026-05'
) AS fields;

INSERT INTO dw.fact_trip (
    vendor_id, vendor_id_unrecognized, tpep_pickup_datetime, pickup_date_key, pickup_hour,
    tpep_dropoff_datetime, passenger_count, trip_distance, ratecode_id, ratecode_id_unrecognized,
    store_and_fwd_flag, store_and_fwd_flag_unrecognized, pu_location_id,
    pu_location_id_unrecognized, do_location_id, do_location_id_unrecognized, payment_type,
    payment_type_unrecognized, fare_amount, extra, mta_tax, tip_amount, tolls_amount,
    improvement_surcharge, total_amount, congestion_surcharge, airport_fee, cbd_congestion_fee,
    request_source, trip_duration_seconds, quality_flags, source_month
)
SELECT
    r.vendor_id, r.vendor_id_unrecognized, r.tpep_pickup_datetime, r.pickup_date_key,
    r.pickup_hour, r.tpep_dropoff_datetime, r.passenger_count, r.trip_distance, r.ratecode_id,
    r.ratecode_id_unrecognized, r.store_and_fwd_flag, r.store_and_fwd_flag_unrecognized,
    r.pu_location_id, r.pu_location_id_unrecognized, r.do_location_id,
    r.do_location_id_unrecognized, r.payment_type, r.payment_type_unrecognized, r.fare_amount,
    r.extra, r.mta_tax, r.tip_amount, r.tolls_amount, r.improvement_surcharge, r.total_amount,
    r.congestion_surcharge, r.airport_fee, r.cbd_congestion_fee, r.request_source,
    r.trip_duration_seconds, r.quality_flags, r.source_month
FROM base_trip AS b
CROSS JOIN (VALUES
    -- T1: the base row.
    ('{}'::jsonb),
    -- T2: card trip with a fare of 0 and a tip, zero duration, two passengers.
    ('{"tpep_pickup_datetime": "2026-05-04 08:40:00", "tpep_dropoff_datetime":
        "2026-05-04 08:40:00", "trip_duration_seconds": 0, "trip_distance": 1.0,
        "passenger_count": 2, "fare_amount": 0.00, "tip_amount": 1.00, "total_amount": 9.00}'),
    -- T3: zero distance and zero passengers, inside Crown Heights North (61), Tuesday 14:00.
    ('{"tpep_pickup_datetime": "2026-05-05 14:00:00", "pickup_date_key": 20260505,
        "pickup_hour": 14, "tpep_dropoff_datetime": "2026-05-05 14:05:00",
        "trip_duration_seconds": 300, "trip_distance": 0.0, "passenger_count": 0,
        "pu_location_id": 61, "do_location_id": 61, "fare_amount": 20.00, "tip_amount": 0.00,
        "total_amount": 26.00}'),
    -- T4: June Flex Fare trip from JFK Airport (132), Monday 09:00, with the fields that a
    -- Flex Fare record leaves NULL.
    ('{"source_month": "2026-06", "vendor_id": 1, "tpep_pickup_datetime": "2026-06-01 09:00:00",
        "pickup_date_key": 20260601, "pickup_hour": 9,
        "tpep_dropoff_datetime": "2026-06-01 09:30:00", "trip_duration_seconds": 1800,
        "trip_distance": 15.0, "passenger_count": null, "ratecode_id": null,
        "store_and_fwd_flag": null, "pu_location_id": 132, "payment_type": 0,
        "fare_amount": 30.00, "extra": 0.00, "tip_amount": 5.00, "total_amount": 37.25,
        "congestion_surcharge": null, "airport_fee": null, "request_source": "HV0003"}'),
    -- T5: June trip with payment code 5 (Unknown), Tuesday 08:15, request_source NULL.
    ('{"source_month": "2026-06", "tpep_pickup_datetime": "2026-06-02 08:15:00",
        "pickup_date_key": 20260602, "tpep_dropoff_datetime": "2026-06-02 08:25:00",
        "payment_type": 5}'),
    -- T6: June dispute with negative amounts from zone 264, Wednesday 20:00.
    ('{"source_month": "2026-06", "tpep_pickup_datetime": "2026-06-03 20:00:00",
        "pickup_date_key": 20260603, "pickup_hour": 20,
        "tpep_dropoff_datetime": "2026-06-03 20:12:00", "trip_duration_seconds": 720,
        "trip_distance": 3.0, "pu_location_id": 264, "do_location_id": 161, "payment_type": 4,
        "fare_amount": -3.00, "extra": 0.00, "mta_tax": -0.50, "tip_amount": 0.00,
        "improvement_surcharge": -1.00, "total_amount": -4.50, "congestion_surcharge": 0.00,
        "cbd_congestion_fee": 0.00}'),
    -- T7: cash trip of vendor 6 with rate code 99 to zone 265, Saturday 23:30.
    ('{"vendor_id": 6, "tpep_pickup_datetime": "2026-05-09 23:30:00",
        "pickup_date_key": 20260509, "pickup_hour": 23,
        "tpep_dropoff_datetime": "2026-05-10 00:30:00", "trip_duration_seconds": 3600,
        "trip_distance": 30.0, "passenger_count": 3, "ratecode_id": 99,
        "pu_location_id": 236, "do_location_id": 265, "payment_type": 2,
        "fare_amount": 60.00, "tip_amount": 0.00, "tolls_amount": 10.00,
        "total_amount": 75.00}'),
    -- T8: card trip from JFK Airport (132) to LaGuardia Airport (138), Wednesday 17:00.
    ('{"tpep_pickup_datetime": "2026-05-06 17:00:00", "pickup_date_key": 20260506,
        "pickup_hour": 17, "tpep_dropoff_datetime": "2026-05-06 17:40:00",
        "trip_duration_seconds": 2400, "trip_distance": 12.0, "pu_location_id": 132,
        "do_location_id": 138, "fare_amount": 40.00, "extra": 2.50, "tip_amount": 8.00,
        "total_amount": 56.50, "congestion_surcharge": 0.00, "airport_fee": 1.75,
        "cbd_congestion_fee": 0.00}'),
    -- T9: cash trip of vendor 1 with rate code 3 to Newark Airport (1), Thursday 06:00, with a
    -- distance above the review marker.
    ('{"vendor_id": 1, "tpep_pickup_datetime": "2026-05-07 06:00:00",
        "pickup_date_key": 20260507, "pickup_hour": 6,
        "tpep_dropoff_datetime": "2026-05-07 07:00:00", "trip_duration_seconds": 3600,
        "trip_distance": 1500.0, "ratecode_id": 3, "do_location_id": 1, "payment_type": 2,
        "fare_amount": 100.00, "extra": 0.00, "tip_amount": 0.00, "tolls_amount": 20.00,
        "total_amount": 124.25, "quality_flags": ["above_review_marker:trip_distance"]}'),
    -- T10: June trip whose six coded fields are unrecognized, the store-and-forward value
    -- being empty, Wednesday 20:30.
    ('{"source_month": "2026-06", "tpep_pickup_datetime": "2026-06-03 20:30:00",
        "pickup_date_key": 20260603, "pickup_hour": 20,
        "tpep_dropoff_datetime": "2026-06-03 20:40:00", "vendor_id": null,
        "vendor_id_unrecognized": 3, "ratecode_id": null, "ratecode_id_unrecognized": 42,
        "store_and_fwd_flag": null, "store_and_fwd_flag_unrecognized": "",
        "pu_location_id": null, "pu_location_id_unrecognized": 300, "do_location_id": null,
        "do_location_id_unrecognized": 999, "payment_type": null,
        "payment_type_unrecognized": 9, "request_source": "A", "quality_flags": [
            "unrecognized_code:RatecodeID", "unrecognized_code:VendorID",
            "unrecognized_code:payment_type", "unrecognized_code:store_and_fwd_flag",
            "unrecognized_zone:DOLocationID", "unrecognized_zone:PULocationID"]}'),
    -- T11: June record whose fields are all NULL except the drop-off time.
    ('{"source_month": "2026-06", "vendor_id": null, "tpep_pickup_datetime": null,
        "pickup_date_key": null, "pickup_hour": null,
        "tpep_dropoff_datetime": "2026-06-10 12:00:00", "passenger_count": null,
        "trip_distance": null, "ratecode_id": null, "store_and_fwd_flag": null,
        "pu_location_id": null, "do_location_id": null, "payment_type": null,
        "fare_amount": null, "extra": null, "mta_tax": null, "tip_amount": null,
        "tolls_amount": null, "improvement_surcharge": null, "total_amount": null,
        "congestion_surcharge": null, "airport_fee": null, "cbd_congestion_fee": null,
        "trip_duration_seconds": null}'),
    -- T12: May card trip of vendor 7 picked up on 30 April at 23:50, so without a date key,
    -- with two flags.
    ('{"vendor_id": 7, "tpep_pickup_datetime": "2026-04-30 23:50:00", "pickup_date_key": null,
        "pickup_hour": 23, "tpep_dropoff_datetime": "2026-05-01 00:10:00",
        "trip_duration_seconds": 1200, "trip_distance": 1200.0, "quality_flags": [
            "above_review_marker:trip_distance", "pickup_outside_source_month"]}'),
    -- T13: June cash trip of vendor 1 picked up on Wednesday 1 July at 00:05, outside the
    -- source months, from 236 to 161 with store_and_fwd_flag Y.
    ('{"source_month": "2026-06", "vendor_id": 1, "tpep_pickup_datetime": "2026-07-01 00:05:00",
        "pickup_date_key": 20260701, "pickup_hour": 0,
        "tpep_dropoff_datetime": "2026-07-01 00:20:00", "trip_duration_seconds": 900,
        "trip_distance": 4.0, "store_and_fwd_flag": "Y", "pu_location_id": 236,
        "do_location_id": 161, "payment_type": 2, "tip_amount": 0.00, "total_amount": 16.00,
        "quality_flags": ["pickup_outside_source_month"]}')
) AS t (overrides)
CROSS JOIN LATERAL jsonb_populate_record(NULL::dw.fact_trip, b.fields || t.overrides) AS r;

DO $test$
DECLARE
    query record;
BEGIN
    FOR query IN SELECT name, body FROM query_file ORDER BY name LOOP
        EXECUTE format(
            'CREATE TEMPORARY VIEW %I AS %s',
            left(query.name, 4),
            regexp_replace(query.body, ';\s*$', '')
        );
    END LOOP;
    PERFORM pg_temp.capture('fixture');
    FOR query IN SELECT name FROM query_file ORDER BY name LOOP
        PERFORM pg_temp.assert_true(
            format('%s: runs read-only through a cursor, as one statement', query.name),
            EXISTS (SELECT 1 FROM query_row WHERE query_name = query.name AND phase = 'fixture')
        );
    END LOOP;
END;
$test$;

-- Expected values of the fixture.
DO $test$
BEGIN
    PERFORM pg_temp.assert_same_rows(
        'bq01: trips of every day and month of dw.dim_date, and trips without a date key',
        $expected$
        SELECT 'day', d.date_key, d.full_date, d.year_month, coalesce(t.trips, 0)::bigint
        FROM dw.dim_date AS d
        LEFT JOIN (VALUES
            (20260504, 2), (20260505, 1), (20260506, 1), (20260507, 1), (20260509, 1),
            (20260601, 1), (20260602, 1), (20260603, 2), (20260701, 1)
        ) AS t (date_key, trips) ON t.date_key = d.date_key
        UNION ALL
        VALUES
            ('month', NULL::integer, NULL::date, '2026-05', 6::bigint),
            ('month', NULL, NULL, '2026-06', 4),
            ('month', NULL, NULL, '2026-07', 1),
            ('without_date_key', NULL, NULL, NULL, 2)
        $expected$,
        $actual$
        SELECT grouping, date_key, full_date, year_month, trips FROM bq01
        $actual$
    );
    PERFORM pg_temp.assert_true(
        'bq01: dw.dim_date holds the 92 days from 1 May to 31 July 2026',
        (SELECT count(*) FROM bq01 WHERE grouping = 'day') = 92
    );
    -- May and June 2026 hold nine Mondays, Tuesdays, Fridays, Saturdays, and Sundays, and
    -- eight Wednesdays and Thursdays. July is not a source month.
    PERFORM pg_temp.assert_same_rows(
        'bq02: trips per day for the 7 x 24 combinations, and the two counts beside them',
        $expected$
        SELECT 'weekday_hour', w.iso_day_of_week, w.day_name, w.is_weekend, h.hour::smallint,
            coalesce(t.trips, 0)::bigint, n.days::bigint,
            pg_temp.approx(coalesce(t.trips, 0)::numeric / n.days)
        FROM (SELECT DISTINCT iso_day_of_week, day_name, is_weekend FROM dw.dim_date) AS w
        CROSS JOIN generate_series(0, 23) AS h (hour)
        JOIN (VALUES (1, 9), (2, 9), (3, 8), (4, 8), (5, 9), (6, 9), (7, 9))
            AS n (iso_day_of_week, days) ON n.iso_day_of_week = w.iso_day_of_week
        LEFT JOIN (VALUES
            (1, 8, 2), (1, 9, 1), (2, 8, 1), (2, 14, 1), (3, 17, 1), (3, 20, 2), (4, 6, 1),
            (6, 23, 1)
        ) AS t (iso_day_of_week, hour, trips)
            ON t.iso_day_of_week = w.iso_day_of_week AND t.hour = h.hour
        UNION ALL
        VALUES
            ('without_date_key', NULL::smallint, NULL::text, NULL::boolean, NULL::smallint,
                2::bigint, NULL::bigint, NULL::numeric),
            ('outside_source_months', NULL, NULL, NULL, NULL, 1, NULL, NULL)
        $expected$,
        $actual$
        SELECT grouping, iso_day_of_week, day_name, is_weekend, pickup_hour, trips, days,
            pg_temp.approx(trips_per_day)
        FROM bq02
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq03: trips and their share for each zone, borough, and service zone of each role',
        $expected$
        SELECT * FROM (VALUES
            ('pickup_zone', 61, 'Crown Heights North', true, NULL::smallint, NULL::text,
                NULL::smallint, NULL::text, 1::bigint, pg_temp.approx(1.0 / 13)),
            ('pickup_zone', 132, 'JFK Airport', true, NULL, NULL, NULL, NULL, 2,
                pg_temp.approx(2.0 / 13)),
            ('pickup_zone', 161, 'Midtown Center', true, NULL, NULL, NULL, NULL, 5,
                pg_temp.approx(5.0 / 13)),
            ('pickup_zone', 236, 'Upper East Side North', true, NULL, NULL, NULL, NULL, 2,
                pg_temp.approx(2.0 / 13)),
            ('pickup_zone', 264, 'N/A', false, NULL, NULL, NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('pickup_zone', 300, '(unrecognized)', NULL, NULL, NULL, NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('pickup_zone', NULL, '(missing)', NULL, NULL, NULL, NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('pickup_borough', NULL, NULL, NULL, 2, 'Brooklyn', NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('pickup_borough', NULL, NULL, NULL, 4, 'Manhattan', NULL, NULL, 7,
                pg_temp.approx(7.0 / 13)),
            ('pickup_borough', NULL, NULL, NULL, 6, 'Queens', NULL, NULL, 2,
                pg_temp.approx(2.0 / 13)),
            ('pickup_borough', NULL, NULL, NULL, 8, 'Unknown', NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('pickup_borough', NULL, NULL, NULL, NULL, '(unrecognized)', NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('pickup_borough', NULL, NULL, NULL, NULL, '(missing)', NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('pickup_service_zone', NULL, NULL, NULL, NULL, NULL, 1, 'Airports', 2,
                pg_temp.approx(2.0 / 13)),
            ('pickup_service_zone', NULL, NULL, NULL, NULL, NULL, 2, 'Boro Zone', 1,
                pg_temp.approx(1.0 / 13)),
            ('pickup_service_zone', NULL, NULL, NULL, NULL, NULL, 4, 'N/A', 1,
                pg_temp.approx(1.0 / 13)),
            ('pickup_service_zone', NULL, NULL, NULL, NULL, NULL, 5, 'Yellow Zone', 7,
                pg_temp.approx(7.0 / 13)),
            ('pickup_service_zone', NULL, NULL, NULL, NULL, NULL, NULL, '(unrecognized)', 1,
                pg_temp.approx(1.0 / 13)),
            ('pickup_service_zone', NULL, NULL, NULL, NULL, NULL, NULL, '(missing)', 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_zone', 1, 'Newark Airport', true, NULL, NULL, NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_zone', 61, 'Crown Heights North', true, NULL, NULL, NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_zone', 138, 'LaGuardia Airport', true, NULL, NULL, NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_zone', 161, 'Midtown Center', true, NULL, NULL, NULL, NULL, 2,
                pg_temp.approx(2.0 / 13)),
            ('dropoff_zone', 236, 'Upper East Side North', true, NULL, NULL, NULL, NULL, 5,
                pg_temp.approx(5.0 / 13)),
            ('dropoff_zone', 265, 'Outside of NYC', false, NULL, NULL, NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_zone', 999, '(unrecognized)', NULL, NULL, NULL, NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_zone', NULL, '(missing)', NULL, NULL, NULL, NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_borough', NULL, NULL, NULL, 2, 'Brooklyn', NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_borough', NULL, NULL, NULL, 3, 'EWR', NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_borough', NULL, NULL, NULL, 4, 'Manhattan', NULL, NULL, 7,
                pg_temp.approx(7.0 / 13)),
            ('dropoff_borough', NULL, NULL, NULL, 5, 'N/A', NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_borough', NULL, NULL, NULL, 6, 'Queens', NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_borough', NULL, NULL, NULL, NULL, '(unrecognized)', NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_borough', NULL, NULL, NULL, NULL, '(missing)', NULL, NULL, 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_service_zone', NULL, NULL, NULL, NULL, NULL, 1, 'Airports', 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_service_zone', NULL, NULL, NULL, NULL, NULL, 2, 'Boro Zone', 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_service_zone', NULL, NULL, NULL, NULL, NULL, 3, 'EWR', 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_service_zone', NULL, NULL, NULL, NULL, NULL, 4, 'N/A', 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_service_zone', NULL, NULL, NULL, NULL, NULL, 5, 'Yellow Zone', 7,
                pg_temp.approx(7.0 / 13)),
            ('dropoff_service_zone', NULL, NULL, NULL, NULL, NULL, NULL, '(unrecognized)', 1,
                pg_temp.approx(1.0 / 13)),
            ('dropoff_service_zone', NULL, NULL, NULL, NULL, NULL, NULL, '(missing)', 1,
                pg_temp.approx(1.0 / 13))
        ) AS expected (grouping, location_id, zone_name, is_geographic, borough_id, borough_name,
            service_zone_id, service_zone_name, trips, trips_share)
        $expected$,
        $actual$
        SELECT grouping, location_id, zone_name, is_geographic, borough_id, borough_name,
            service_zone_id, service_zone_name, trips, pg_temp.approx(trips_share)
        FROM bq03
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq04: zone and borough flows of the trips with both zone keys matched',
        $expected$
        SELECT * FROM (VALUES
            ('zone_flow', 161, 'Midtown Center', 236, 'Upper East Side North', NULL::smallint,
                NULL::text, NULL::smallint, NULL::text, true, 4::bigint, 301.25, 1, 1::bigint,
                15.75, 1),
            ('zone_flow', 61, 'Crown Heights North', 61, 'Crown Heights North', NULL, NULL,
                NULL, NULL, true, 1, 0, 1, 0, 26, 1),
            ('zone_flow', 132, 'JFK Airport', 138, 'LaGuardia Airport', NULL, NULL, NULL, NULL,
                true, 1, 12, 1, 0, 56.5, 1),
            ('zone_flow', 132, 'JFK Airport', 236, 'Upper East Side North', NULL, NULL, NULL,
                NULL, true, 1, 15, 1, 0, 37.25, 1),
            ('zone_flow', 161, 'Midtown Center', 1, 'Newark Airport', NULL, NULL, NULL, NULL,
                true, 1, 1500, 1, 1, 124.25, 1),
            ('zone_flow', 236, 'Upper East Side North', 161, 'Midtown Center', NULL, NULL, NULL,
                NULL, true, 1, 4, 1, 0, 16, 1),
            ('zone_flow', 236, 'Upper East Side North', 265, 'Outside of NYC', NULL, NULL, NULL,
                NULL, false, 1, NULL, 1, 0, 75, 1),
            ('zone_flow', 264, 'N/A', 161, 'Midtown Center', NULL, NULL, NULL, NULL, false, 1,
                NULL, 1, 0, -4.5, 1),
            ('borough_flow', NULL, NULL, NULL, NULL, 4, 'Manhattan', 4, 'Manhattan', true, 5,
                241.8, 1, 1, 15.8, 1),
            ('borough_flow', NULL, NULL, NULL, NULL, 2, 'Brooklyn', 2, 'Brooklyn', true, 1, 0,
                1, 0, 26, 1),
            ('borough_flow', NULL, NULL, NULL, NULL, 4, 'Manhattan', 3, 'EWR', true, 1, 1500, 1,
                1, 124.25, 1),
            ('borough_flow', NULL, NULL, NULL, NULL, 4, 'Manhattan', 5, 'N/A', false, 1, NULL,
                1, 0, 75, 1),
            ('borough_flow', NULL, NULL, NULL, NULL, 6, 'Queens', 4, 'Manhattan', true, 1, 15,
                1, 0, 37.25, 1),
            ('borough_flow', NULL, NULL, NULL, NULL, 6, 'Queens', 6, 'Queens', true, 1, 12, 1,
                0, 56.5, 1),
            ('borough_flow', NULL, NULL, NULL, NULL, 8, 'Unknown', 4, 'Manhattan', false, 1,
                NULL, 1, 0, -4.5, 1)
        ) AS expected (grouping, pu_location_id, pu_zone_name, do_location_id, do_zone_name,
            pu_borough_id, pu_borough_name, do_borough_id, do_borough_name, is_geographic,
            trips, trip_distance_mean, trip_distance_coverage, above_review_marker_trips,
            total_amount_mean, total_amount_coverage)
        $expected$,
        $actual$
        SELECT grouping, pu_location_id, pu_zone_name, do_location_id, do_zone_name, pu_borough_id,
            pu_borough_name, do_borough_id, do_borough_name, is_geographic, trips,
            pg_temp.approx(trip_distance_mean), pg_temp.approx(trip_distance_coverage),
            above_review_marker_trips, pg_temp.approx(total_amount_mean),
            pg_temp.approx(total_amount_coverage)
        FROM bq04
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq05: airport trips by zone and role, by rate code, and in total, each trip once',
        $expected$
        SELECT * FROM (VALUES
            ('airport_role', 1, 'Newark Airport', 'dropoff', NULL::bigint, NULL::text,
                1::bigint, 0, 1, false, 124.25, 1),
            ('airport_role', 132, 'JFK Airport', 'pickup', NULL, NULL, 2, 1.75, 0.5, true,
                46.875, 1),
            ('airport_role', 138, 'LaGuardia Airport', 'dropoff', NULL, NULL, 1, 1.75, 1, false,
                56.5, 1),
            ('airport_role_ratecode', 1, 'Newark Airport', 'dropoff', 3, 'Newark', 1, 0, 1,
                false, 124.25, 1),
            ('airport_role_ratecode', 132, 'JFK Airport', 'pickup', 1, 'Standard rate', 1, 1.75,
                1, false, 56.5, 1),
            ('airport_role_ratecode', 132, 'JFK Airport', 'pickup', NULL, '(missing)', 1, NULL,
                0, true, 37.25, 1),
            ('airport_role_ratecode', 138, 'LaGuardia Airport', 'dropoff', 1, 'Standard rate',
                1, 1.75, 1, false, 56.5, 1),
            ('total', NULL, NULL, NULL, NULL, NULL, 3, 1.75, pg_temp.approx(2.0 / 3), true,
                pg_temp.approx(218.0 / 3), 1)
        ) AS expected (grouping, location_id, zone_name, role, ratecode_id, ratecode_name, trips,
            airport_fee_sum, airport_fee_coverage, airport_fee_incomplete, total_amount_mean,
            total_amount_coverage)
        $expected$,
        $actual$
        SELECT grouping, location_id, zone_name, role, ratecode_id, ratecode_name, trips,
            airport_fee_sum, pg_temp.approx(airport_fee_coverage), airport_fee_incomplete,
            pg_temp.approx(total_amount_mean), pg_temp.approx(total_amount_coverage)
        FROM bq05
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq06: trips and total_amount of each month, pickup hour, and pickup borough',
        $expected$
        SELECT * FROM (VALUES
            ('month', '2026-05', NULL::smallint, NULL::smallint, NULL::text, 6::bigint, 308.75,
                1, false),
            ('month', '2026-06', NULL, NULL, NULL, 4, 68.75, 1, false),
            ('month', '2026-07', NULL, NULL, NULL, 1, 16, 1, false),
            ('without_date_key', NULL, NULL, NULL, NULL, 2, NULL, NULL, NULL),
            ('pickup_hour', NULL, 0, NULL, NULL, 1, 16, 1, false),
            ('pickup_hour', NULL, 6, NULL, NULL, 1, 124.25, 1, false),
            ('pickup_hour', NULL, 8, NULL, NULL, 3, 45, 1, false),
            ('pickup_hour', NULL, 9, NULL, NULL, 1, 37.25, 1, false),
            ('pickup_hour', NULL, 14, NULL, NULL, 1, 26, 1, false),
            ('pickup_hour', NULL, 17, NULL, NULL, 1, 56.5, 1, false),
            ('pickup_hour', NULL, 20, NULL, NULL, 2, 13.5, 1, false),
            ('pickup_hour', NULL, 23, NULL, NULL, 2, 93, 1, false),
            ('without_pickup_hour', NULL, NULL, NULL, NULL, 1, NULL, NULL, NULL),
            ('pickup_borough', NULL, NULL, 2, 'Brooklyn', 1, 26, 1, false),
            ('pickup_borough', NULL, NULL, 4, 'Manhattan', 7, 278.25, 1, false),
            ('pickup_borough', NULL, NULL, 6, 'Queens', 2, 93.75, 1, false),
            ('pickup_borough', NULL, NULL, 8, 'Unknown', 1, -4.5, 1, false),
            ('pickup_borough', NULL, NULL, NULL, '(unrecognized)', 1, 18, 1, false),
            ('pickup_borough', NULL, NULL, NULL, '(missing)', 1, NULL, 0, true)
        ) AS expected (grouping, year_month, pickup_hour, borough_id, borough_name, trips,
            total_amount_sum, total_amount_coverage, total_amount_incomplete)
        $expected$,
        $actual$
        SELECT grouping, year_month, pickup_hour, borough_id, borough_name, trips, total_amount_sum,
            pg_temp.approx(total_amount_coverage), total_amount_incomplete
        FROM bq06
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq06: each of the ten amounts summed per month, total_amount as reported',
        $expected$
        SELECT * FROM (VALUES
            ('2026-05', 'fare_amount', 230.00::numeric),
            ('2026-05', 'extra', 6.50),
            ('2026-05', 'mta_tax', 3.00),
            ('2026-05', 'tip_amount', 11.00),
            ('2026-05', 'tolls_amount', 30.00),
            ('2026-05', 'improvement_surcharge', 6.00),
            ('2026-05', 'total_amount', 308.75),
            ('2026-05', 'congestion_surcharge', 12.50),
            ('2026-05', 'airport_fee', 1.75),
            ('2026-05', 'cbd_congestion_fee', 3.75),
            ('2026-06', 'fare_amount', 47.00),
            ('2026-06', 'extra', 2.00),
            ('2026-06', 'mta_tax', 1.00),
            ('2026-06', 'tip_amount', 9.00),
            ('2026-06', 'tolls_amount', 0.00),
            ('2026-06', 'improvement_surcharge', 2.00),
            ('2026-06', 'total_amount', 68.75),
            ('2026-06', 'congestion_surcharge', 5.00),
            ('2026-06', 'airport_fee', 0.00),
            ('2026-06', 'cbd_congestion_fee', 2.25),
            ('2026-07', 'fare_amount', 10.00),
            ('2026-07', 'extra', 1.00),
            ('2026-07', 'mta_tax', 0.50),
            ('2026-07', 'tip_amount', 0.00),
            ('2026-07', 'tolls_amount', 0.00),
            ('2026-07', 'improvement_surcharge', 1.00),
            ('2026-07', 'total_amount', 16.00),
            ('2026-07', 'congestion_surcharge', 2.50),
            ('2026-07', 'airport_fee', 0.00),
            ('2026-07', 'cbd_congestion_fee', 0.75)
        ) AS expected (year_month, amount, amount_sum)
        $expected$,
        $actual$
        SELECT b.year_month, a.amount, (to_jsonb(b) ->> (a.amount || '_sum'))::numeric
        FROM bq06 AS b
        CROSS JOIN (VALUES
            ('fare_amount'), ('extra'), ('mta_tax'), ('tip_amount'), ('tolls_amount'),
            ('improvement_surcharge'), ('total_amount'), ('congestion_surcharge'), ('airport_fee'),
            ('cbd_congestion_fee')
        ) AS a (amount)
        WHERE b.grouping = 'month'
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq06: the amounts below full coverage, with NULL sums where a group has no value',
        $expected$
        SELECT * FROM (VALUES
            ('month', '2026-06', 'congestion_surcharge', 5.00::numeric, 0.75, true),
            ('month', '2026-06', 'airport_fee', 0, 0.75, true),
            ('pickup_hour', '9', 'congestion_surcharge', NULL, 0, true),
            ('pickup_hour', '9', 'airport_fee', NULL, 0, true),
            ('pickup_borough', 'Queens', 'congestion_surcharge', 0, 0.5, true),
            ('pickup_borough', 'Queens', 'airport_fee', 1.75, 0.5, true),
            ('pickup_borough', '(missing)', 'fare_amount', NULL, 0, true),
            ('pickup_borough', '(missing)', 'extra', NULL, 0, true),
            ('pickup_borough', '(missing)', 'mta_tax', NULL, 0, true),
            ('pickup_borough', '(missing)', 'tip_amount', NULL, 0, true),
            ('pickup_borough', '(missing)', 'tolls_amount', NULL, 0, true),
            ('pickup_borough', '(missing)', 'improvement_surcharge', NULL, 0, true),
            ('pickup_borough', '(missing)', 'total_amount', NULL, 0, true),
            ('pickup_borough', '(missing)', 'congestion_surcharge', NULL, 0, true),
            ('pickup_borough', '(missing)', 'airport_fee', NULL, 0, true),
            ('pickup_borough', '(missing)', 'cbd_congestion_fee', NULL, 0, true)
        ) AS expected (grouping, group_label, amount, amount_sum, amount_coverage,
            amount_incomplete)
        $expected$,
        $actual$
        SELECT b.grouping, coalesce(b.year_month, b.pickup_hour::text, b.borough_name), a.amount,
            (to_jsonb(b) ->> (a.amount || '_sum'))::numeric,
            pg_temp.approx((to_jsonb(b) ->> (a.amount || '_coverage'))::numeric),
            (to_jsonb(b) ->> (a.amount || '_incomplete'))::boolean
        FROM bq06 AS b
        CROSS JOIN (VALUES
            ('fare_amount'), ('extra'), ('mta_tax'), ('tip_amount'), ('tolls_amount'),
            ('improvement_surcharge'), ('total_amount'), ('congestion_surcharge'), ('airport_fee'),
            ('cbd_congestion_fee')
        ) AS a (amount)
        WHERE b.grouping NOT LIKE 'without%'
            AND (to_jsonb(b) ->> (a.amount || '_coverage'))::numeric < 1
        $actual$
    );
    PERFORM pg_temp.assert_true(
        'bq06: the rows beside a grouping hold their trips and no other value',
        NOT EXISTS (
            SELECT 1
            FROM bq06 AS b
            CROSS JOIN LATERAL jsonb_each(to_jsonb(b) - 'grouping' - 'trips') AS e
            WHERE b.grouping LIKE 'without%' AND e.value <> 'null'
        )
    );
    PERFORM pg_temp.assert_same_rows(
        'bq07: trips, shares, and total_amount by payment type and by payment type and month',
        $expected$
        SELECT * FROM (VALUES
            ('payment_type', 0::bigint, 'Flex Fare trip', NULL::text, 1::bigint,
                pg_temp.approx(1.0 / 13), 37.25::numeric, 1, false),
            ('payment_type', 1, 'Credit card', NULL, 5, pg_temp.approx(5.0 / 13), 127.5, 1,
                false),
            ('payment_type', 2, 'Cash', NULL, 3, pg_temp.approx(3.0 / 13), 215.25, 1, false),
            ('payment_type', 4, 'Dispute', NULL, 1, pg_temp.approx(1.0 / 13), -4.5, 1, false),
            ('payment_type', 5, 'Unknown', NULL, 1, pg_temp.approx(1.0 / 13), 18, 1, false),
            ('payment_type', 9, '(unrecognized)', NULL, 1, pg_temp.approx(1.0 / 13), 18, 1,
                false),
            ('payment_type', NULL, '(missing)', NULL, 1, pg_temp.approx(1.0 / 13), NULL, 0,
                true),
            ('payment_type_month', 0, 'Flex Fare trip', '2026-05', 0, 0, 0, NULL, NULL),
            ('payment_type_month', 0, 'Flex Fare trip', '2026-06', 1, 0.25, 37.25, 1, false),
            ('payment_type_month', 0, 'Flex Fare trip', '2026-07', 0, 0, 0, NULL, NULL),
            ('payment_type_month', 1, 'Credit card', '2026-05', 4, pg_temp.approx(4.0 / 6),
                109.5, 1, false),
            ('payment_type_month', 1, 'Credit card', '2026-06', 0, 0, 0, NULL, NULL),
            ('payment_type_month', 1, 'Credit card', '2026-07', 0, 0, 0, NULL, NULL),
            ('payment_type_month', 2, 'Cash', '2026-05', 2, pg_temp.approx(2.0 / 6), 199.25, 1,
                false),
            ('payment_type_month', 2, 'Cash', '2026-06', 0, 0, 0, NULL, NULL),
            ('payment_type_month', 2, 'Cash', '2026-07', 1, 1, 16, 1, false),
            ('payment_type_month', 4, 'Dispute', '2026-05', 0, 0, 0, NULL, NULL),
            ('payment_type_month', 4, 'Dispute', '2026-06', 1, 0.25, -4.5, 1, false),
            ('payment_type_month', 4, 'Dispute', '2026-07', 0, 0, 0, NULL, NULL),
            ('payment_type_month', 5, 'Unknown', '2026-05', 0, 0, 0, NULL, NULL),
            ('payment_type_month', 5, 'Unknown', '2026-06', 1, 0.25, 18, 1, false),
            ('payment_type_month', 5, 'Unknown', '2026-07', 0, 0, 0, NULL, NULL),
            ('payment_type_month', 9, '(unrecognized)', '2026-05', 0, 0, 0, NULL, NULL),
            ('payment_type_month', 9, '(unrecognized)', '2026-06', 1, 0.25, 18, 1, false),
            ('payment_type_month', 9, '(unrecognized)', '2026-07', 0, 0, 0, NULL, NULL),
            ('without_date_key', NULL, NULL, NULL, 2, NULL, NULL, NULL, NULL)
        ) AS expected (grouping, payment_type, payment_type_name, year_month, trips, trips_share,
            total_amount_sum, total_amount_coverage, total_amount_incomplete)
        $expected$,
        $actual$
        SELECT grouping, payment_type, payment_type_name, year_month, trips,
            pg_temp.approx(trips_share), total_amount_sum, pg_temp.approx(total_amount_coverage),
            total_amount_incomplete
        FROM bq07
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq08: card trips, usable trips, tip rate, and tipped share by hour and borough',
        $expected$
        SELECT * FROM (VALUES
            ('pickup_hour', 8::smallint, NULL::smallint, NULL::text, 2::bigint, 1::bigint, 0.5,
                0.2, 1),
            ('pickup_hour', 14, NULL, NULL, 1, 1, 1, 0, 0),
            ('pickup_hour', 17, NULL, NULL, 1, 1, 1, 0.2, 1),
            ('pickup_hour', 23, NULL, NULL, 1, 1, 1, 0.2, 1),
            ('without_pickup_hour', NULL, NULL, NULL, 0, NULL, NULL, NULL, NULL),
            ('pickup_borough', NULL, 2, 'Brooklyn', 1, 1, 1, 0, 0),
            ('pickup_borough', NULL, 4, 'Manhattan', 3, 2, pg_temp.approx(2.0 / 3), 0.2, 1),
            ('pickup_borough', NULL, 6, 'Queens', 1, 1, 1, 0.2, 1)
        ) AS expected (grouping, pickup_hour, borough_id, borough_name, card_trips, usable_trips,
            tip_rate_coverage, tip_rate, tipped_share)
        $expected$,
        $actual$
        SELECT grouping, pickup_hour, borough_id, borough_name, card_trips, usable_trips,
            pg_temp.approx(tip_rate_coverage), pg_temp.approx(tip_rate),
            pg_temp.approx(tipped_share)
        FROM bq08
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq09: vendors by trips, receipts, store-and-forward values, and flagged trips',
        $expected$
        SELECT * FROM (VALUES
            ('vendor', 1, 'Creative Mobile Technologies, LLC', NULL::text, NULL::text,
                NULL::text, 3::bigint, 177.50::numeric, 1, false, pg_temp.approx(2.0 / 3),
                2::bigint),
            ('vendor', 2, 'Curb Mobility, LLC', NULL, NULL, NULL, 6, 123, 1, false, 1, 0),
            ('vendor', 3, '(unrecognized)', NULL, NULL, NULL, 1, 18, 1, false, 1, 1),
            ('vendor', 6, 'Myle Technologies Inc', NULL, NULL, NULL, 1, 75, 1, false, 1, 0),
            ('vendor', 7, 'Helix', NULL, NULL, NULL, 1, 18, 1, false, 1, 1),
            ('vendor', NULL, '(missing)', NULL, NULL, NULL, 1, NULL, 0, true, 0, 0),
            ('vendor_month', 1, 'Creative Mobile Technologies, LLC', '2026-05', NULL, NULL, 1,
                124.25, 1, false, 1, 1),
            ('vendor_month', 1, 'Creative Mobile Technologies, LLC', '2026-06', NULL, NULL, 1,
                37.25, 1, false, 0, 0),
            ('vendor_month', 1, 'Creative Mobile Technologies, LLC', '2026-07', NULL, NULL, 1,
                16, 1, false, 1, 1),
            ('vendor_month', 2, 'Curb Mobility, LLC', '2026-05', NULL, NULL, 4, 109.5, 1, false,
                1, 0),
            ('vendor_month', 2, 'Curb Mobility, LLC', '2026-06', NULL, NULL, 2, 13.5, 1, false,
                1, 0),
            ('vendor_month', 2, 'Curb Mobility, LLC', '2026-07', NULL, NULL, 0, 0, NULL, NULL,
                NULL, 0),
            ('vendor_month', 3, '(unrecognized)', '2026-05', NULL, NULL, 0, 0, NULL, NULL, NULL,
                0),
            ('vendor_month', 3, '(unrecognized)', '2026-06', NULL, NULL, 1, 18, 1, false, 1, 1),
            ('vendor_month', 3, '(unrecognized)', '2026-07', NULL, NULL, 0, 0, NULL, NULL, NULL,
                0),
            ('vendor_month', 6, 'Myle Technologies Inc', '2026-05', NULL, NULL, 1, 75, 1, false,
                1, 0),
            ('vendor_month', 6, 'Myle Technologies Inc', '2026-06', NULL, NULL, 0, 0, NULL,
                NULL, NULL, 0),
            ('vendor_month', 6, 'Myle Technologies Inc', '2026-07', NULL, NULL, 0, 0, NULL,
                NULL, NULL, 0),
            ('without_date_key', NULL, NULL, NULL, NULL, NULL, 2, NULL, NULL, NULL, NULL, NULL),
            ('vendor_store_and_fwd', 1, 'Creative Mobile Technologies, LLC', NULL, 'N',
                'not a store and forward trip', 1, 124.25, 1, false, 1, 1),
            ('vendor_store_and_fwd', 1, 'Creative Mobile Technologies, LLC', NULL, 'Y',
                'store and forward trip', 1, 16, 1, false, 1, 1),
            ('vendor_store_and_fwd', 1, 'Creative Mobile Technologies, LLC', NULL, NULL,
                '(missing)', 1, 37.25, 1, false, 0, 0),
            ('vendor_store_and_fwd', 2, 'Curb Mobility, LLC', NULL, 'N',
                'not a store and forward trip', 6, 123, 1, false, 1, 0),
            ('vendor_store_and_fwd', 3, '(unrecognized)', NULL, '', '(unrecognized)', 1, 18, 1,
                false, 1, 1),
            ('vendor_store_and_fwd', 6, 'Myle Technologies Inc', NULL, 'N',
                'not a store and forward trip', 1, 75, 1, false, 1, 0),
            ('vendor_store_and_fwd', 7, 'Helix', NULL, 'N', 'not a store and forward trip', 1,
                18, 1, false, 1, 1),
            ('vendor_store_and_fwd', NULL, '(missing)', NULL, NULL, '(missing)', 1, NULL, 0,
                true, 0, 0)
        ) AS expected (grouping, vendor_id, vendor_name, year_month, store_and_fwd_flag,
            store_and_fwd_name, trips, total_amount_sum, total_amount_coverage,
            total_amount_incomplete, store_and_fwd_flag_coverage, flagged_trips)
        $expected$,
        $actual$
        SELECT grouping, vendor_id, vendor_name, year_month, store_and_fwd_flag, store_and_fwd_name,
            trips, total_amount_sum, pg_temp.approx(total_amount_coverage), total_amount_incomplete,
            pg_temp.approx(store_and_fwd_flag_coverage), flagged_trips
        FROM bq09
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq10: trips, mean fare, and mean distance of each rate code, 99 apart from NULL',
        $expected$
        SELECT * FROM (VALUES
            (1::bigint, 'Standard rate', 8::bigint, 12.125, 1, 153, 1, 1::bigint),
            (3, 'Newark', 1, 100, 1, 1500, 1, 1),
            (42, '(unrecognized)', 1, 10, 1, 2, 1, 0),
            (99, 'Null/unknown', 1, 60, 1, 30, 1, 0),
            (NULL, '(missing)', 2, 30, 0.5, 15, 0.5, 0)
        ) AS expected (ratecode_id, ratecode_name, trips, fare_amount_mean, fare_amount_coverage,
            trip_distance_mean, trip_distance_coverage, above_review_marker_trips)
        $expected$,
        $actual$
        SELECT ratecode_id, ratecode_name, trips, pg_temp.approx(fare_amount_mean),
            pg_temp.approx(fare_amount_coverage), pg_temp.approx(trip_distance_mean),
            pg_temp.approx(trip_distance_coverage), above_review_marker_trips
        FROM bq10
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq11: distributions of distance, duration, speed, fare per mile, and passengers',
        $expected$
        SELECT * FROM (VALUES
            ('month', '2026-05', NULL::smallint, NULL::text, 6::bigint, 257.5, 7, 765, 1,
                1::bigint, 1750, 1500, 3600, 1, 1::bigint, 312, 18, pg_temp.approx(5.0 / 6),
                pg_temp.approx(210.0 / 1545), pg_temp.approx(5.0 / 6), pg_temp.approx(8.0 / 6),
                1, 1::bigint, 0::bigint, 1::bigint),
            ('month', '2026-06', NULL, NULL, 4, 5.5, 2.5, 11.4, 1, 0, 930, 660, 1476, 1, 0,
                17.25, 13.5, 1, pg_temp.approx(47.0 / 22), 1, 1, 0.75, 0, 1, 0),
            ('month', '2026-07', NULL, NULL, 1, 4, 4, 4, 1, 0, 900, 900, 900, 1, 0, 16, 16, 1,
                2.5, 1, 1, 1, 0, 0, 0),
            ('without_date_key', NULL, NULL, NULL, 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
            ('pickup_borough', NULL, 2, 'Brooklyn', 1, 0, 0, 0, 1, 1, 300, 300, 300, 1, 0, 0, 0,
                1, NULL, 0, 0, 1, 1, 0, 0),
            ('pickup_borough', NULL, 4, 'Manhattan', 7, pg_temp.approx(2739.0 / 7), 4, 1320, 1,
                0, 1500, 900, 3600, 1, 1, pg_temp.approx(5170.0 / 6), 23,
                pg_temp.approx(6.0 / 7), pg_temp.approx(200.0 / 2739), 1,
                pg_temp.approx(10.0 / 7), 1, 0, 0, 2),
            ('pickup_borough', NULL, 6, 'Queens', 2, 13.5, 13.5, 14.7, 1, 0, 2100, 2100, 2340,
                1, 0, 24, 24, 1, pg_temp.approx(70.0 / 27), 1, 1, 0.5, 0, 1, 0),
            ('pickup_borough', NULL, 8, 'Unknown', 1, 3, 3, 3, 1, 0, 720, 720, 720, 1, 0, 15,
                15, 1, -1, 1, 1, 1, 0, 0, 0),
            ('pickup_borough', NULL, NULL, '(unrecognized)', 1, 2, 2, 2, 1, 0, 600, 600, 600, 1,
                0, 12, 12, 1, 5, 1, 1, 1, 0, 0, 0),
            ('pickup_borough', NULL, NULL, '(missing)', 1, NULL, NULL, NULL, 0, 0, NULL, NULL,
                NULL, 0, 0, NULL, NULL, 0, NULL, 0, NULL, 0, 0, 1, 0)
        ) AS expected (grouping, year_month, borough_id, borough_name, trips, trip_distance_mean,
            trip_distance_median, trip_distance_p90, trip_distance_coverage,
            trip_distance_zero_trips, trip_duration_seconds_mean, trip_duration_seconds_median,
            trip_duration_seconds_p90, trip_duration_seconds_coverage,
            trip_duration_seconds_zero_trips, speed_mph_mean, speed_mph_median,
            speed_mph_coverage, fare_per_mile, fare_per_mile_coverage, passenger_count_mean,
            passenger_count_coverage, passenger_count_zero_trips, passenger_count_null_trips,
            above_review_marker_trips)
        $expected$,
        $actual$
        SELECT grouping, year_month, borough_id, borough_name, trips,
            pg_temp.approx(trip_distance_mean), pg_temp.approx(trip_distance_median),
            pg_temp.approx(trip_distance_p90), pg_temp.approx(trip_distance_coverage),
            trip_distance_zero_trips, pg_temp.approx(trip_duration_seconds_mean),
            pg_temp.approx(trip_duration_seconds_median), pg_temp.approx(trip_duration_seconds_p90),
            pg_temp.approx(trip_duration_seconds_coverage), trip_duration_seconds_zero_trips,
            pg_temp.approx(speed_mph_mean), pg_temp.approx(speed_mph_median),
            pg_temp.approx(speed_mph_coverage), pg_temp.approx(fare_per_mile),
            pg_temp.approx(fare_per_mile_coverage), pg_temp.approx(passenger_count_mean),
            pg_temp.approx(passenger_count_coverage), passenger_count_zero_trips,
            passenger_count_null_trips, above_review_marker_trips
        FROM bq11
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq12: accepted trips, flags, payment codes, and request sources of each file',
        $expected$
        SELECT * FROM (VALUES
            ('source_month', '2026-05', NULL::text, NULL::bigint, NULL::text, NULL::text,
                7::bigint, 2::bigint, 1::bigint, NULL::bigint),
            ('source_month', '2026-06', NULL, NULL, NULL, NULL, 6, 2, 0, NULL),
            ('source_month_flag', '2026-05', 'above_review_marker:trip_distance', NULL, NULL,
                NULL, NULL, NULL, NULL, 2),
            ('source_month_flag', '2026-05', 'pickup_outside_source_month', NULL, NULL, NULL,
                NULL, NULL, NULL, 1),
            ('source_month_flag', '2026-06', 'pickup_outside_source_month', NULL, NULL, NULL,
                NULL, NULL, NULL, 1),
            ('source_month_flag', '2026-06', 'unrecognized_code:RatecodeID', NULL, NULL, NULL,
                NULL, NULL, NULL, 1),
            ('source_month_flag', '2026-06', 'unrecognized_code:VendorID', NULL, NULL, NULL,
                NULL, NULL, NULL, 1),
            ('source_month_flag', '2026-06', 'unrecognized_code:payment_type', NULL, NULL, NULL,
                NULL, NULL, NULL, 1),
            ('source_month_flag', '2026-06', 'unrecognized_code:store_and_fwd_flag', NULL, NULL,
                NULL, NULL, NULL, NULL, 1),
            ('source_month_flag', '2026-06', 'unrecognized_zone:DOLocationID', NULL, NULL, NULL,
                NULL, NULL, NULL, 1),
            ('source_month_flag', '2026-06', 'unrecognized_zone:PULocationID', NULL, NULL, NULL,
                NULL, NULL, NULL, 1),
            ('source_month_payment_type', '2026-05', NULL, 1, 'Credit card', NULL, 5, NULL,
                NULL, NULL),
            ('source_month_payment_type', '2026-05', NULL, 2, 'Cash', NULL, 2, NULL, NULL,
                NULL),
            ('source_month_payment_type', '2026-06', NULL, 0, 'Flex Fare trip', NULL, 1, NULL,
                NULL, NULL),
            ('source_month_payment_type', '2026-06', NULL, 2, 'Cash', NULL, 1, NULL, NULL,
                NULL),
            ('source_month_payment_type', '2026-06', NULL, 4, 'Dispute', NULL, 1, NULL, NULL,
                NULL),
            ('source_month_payment_type', '2026-06', NULL, 5, 'Unknown', NULL, 1, NULL, NULL,
                NULL),
            ('source_month_payment_type', '2026-06', NULL, 9, '(unrecognized)', NULL, 1, NULL,
                NULL, NULL),
            ('source_month_payment_type', '2026-06', NULL, NULL, '(missing)', NULL, 1, NULL,
                NULL, NULL),
            ('source_month_request_source', '2026-06', NULL, NULL, NULL, 'A', 1, NULL, NULL,
                NULL),
            ('source_month_request_source', '2026-06', NULL, NULL, NULL, 'HV0003', 1, NULL,
                NULL, NULL),
            ('source_month_request_source', '2026-06', NULL, NULL, NULL, NULL, 4, NULL, NULL,
                NULL)
        ) AS expected (grouping, source_month, quality_flag, payment_type, payment_type_name,
            request_source, trips, flagged_trips, pickup_without_date_key_trips,
            flag_occurrences)
        $expected$,
        $actual$
        SELECT grouping, source_month, quality_flag, payment_type, payment_type_name,
            request_source, trips, flagged_trips, pickup_without_date_key_trips, flag_occurrences
        FROM bq12
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'bq12: the coverages below 1 of each file and payment code, NULL for request_source in May',
        $expected$
        SELECT * FROM (VALUES
            ('2026-05', 1::bigint, 'request_source', NULL::numeric),
            ('2026-05', 2, 'request_source', NULL),
            ('2026-06', 0, 'passenger_count', 0),
            ('2026-06', 0, 'ratecode_id', 0),
            ('2026-06', 0, 'store_and_fwd_flag', 0),
            ('2026-06', 0, 'congestion_surcharge', 0),
            ('2026-06', 0, 'airport_fee', 0),
            ('2026-06', 2, 'request_source', 0),
            ('2026-06', 4, 'request_source', 0),
            ('2026-06', 5, 'request_source', 0),
            ('2026-06', NULL, 'vendor_id', 0),
            ('2026-06', NULL, 'tpep_pickup_datetime', 0),
            ('2026-06', NULL, 'passenger_count', 0),
            ('2026-06', NULL, 'trip_distance', 0),
            ('2026-06', NULL, 'ratecode_id', 0),
            ('2026-06', NULL, 'store_and_fwd_flag', 0),
            ('2026-06', NULL, 'pu_location_id', 0),
            ('2026-06', NULL, 'do_location_id', 0),
            ('2026-06', NULL, 'payment_type', 0),
            ('2026-06', NULL, 'fare_amount', 0),
            ('2026-06', NULL, 'extra', 0),
            ('2026-06', NULL, 'mta_tax', 0),
            ('2026-06', NULL, 'tip_amount', 0),
            ('2026-06', NULL, 'tolls_amount', 0),
            ('2026-06', NULL, 'improvement_surcharge', 0),
            ('2026-06', NULL, 'total_amount', 0),
            ('2026-06', NULL, 'congestion_surcharge', 0),
            ('2026-06', NULL, 'airport_fee', 0),
            ('2026-06', NULL, 'cbd_congestion_fee', 0),
            ('2026-06', NULL, 'request_source', 0),
            ('2026-06', NULL, 'trip_duration_seconds', 0)
        ) AS expected (source_month, payment_type, field, coverage)
        $expected$,
        $actual$
        SELECT b.source_month, b.payment_type, left(e.key, -length('_coverage')), e.value::numeric
        FROM bq12 AS b
        CROSS JOIN LATERAL jsonb_each(to_jsonb(b)) AS e
        WHERE b.grouping = 'source_month_payment_type'
            AND e.key LIKE '%\_coverage'
            AND e.value::numeric IS DISTINCT FROM 1
        $actual$
    );
    PERFORM pg_temp.assert_true(
        'bq12: payment code rows hold the 22 coverages, and the other rows hold none',
        (
            SELECT count(*) FILTER (WHERE b.grouping = 'source_month_payment_type') = 8 * 22
                AND count(e.value) FILTER (
                    WHERE b.grouping <> 'source_month_payment_type' AND e.value <> 'null'
                ) = 0
            FROM bq12 AS b
            CROSS JOIN LATERAL jsonb_each(to_jsonb(b)) AS e
            WHERE e.key LIKE '%\_coverage'
        )
    );
END;
$test$;

DO $test$
BEGIN
    PERFORM pg_temp.assert_order(
        'bq01: rows come by days, then months, then the trips without a date key',
        'bq01',
        $keys$
            array_position(ARRAY['day', 'month', 'without_date_key'], row ->> 'grouping'),
            (row ->> 'date_key')::integer, row ->> 'year_month' COLLATE "C"
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq02: rows come by weekday and hour, then the two counts',
        'bq02',
        $keys$
            array_position(
                ARRAY['weekday_hour', 'without_date_key', 'outside_source_months'],
                row ->> 'grouping'
            ),
            (row ->> 'iso_day_of_week')::integer, (row ->> 'pickup_hour')::integer
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq03: rows come by role, level, documented then unrecognized then missing, then key',
        'bq03',
        $keys$
            array_position(
                ARRAY[
                    'pickup_zone', 'pickup_borough', 'pickup_service_zone', 'dropoff_zone',
                    'dropoff_borough', 'dropoff_service_zone'
                ],
                row ->> 'grouping'
            ),
            coalesce(array_position(
                ARRAY['(unrecognized)', '(missing)'],
                coalesce(row ->> 'zone_name', row ->> 'borough_name', row ->> 'service_zone_name')
            ), 0),
            (row ->> 'location_id')::integer, (row ->> 'borough_id')::integer,
            (row ->> 'service_zone_id')::integer
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq04: rows come by zone flows, then borough flows, each by trips descending, then keys',
        'bq04',
        $keys$
            array_position(ARRAY['zone_flow', 'borough_flow'], row ->> 'grouping'),
            (row ->> 'trips')::bigint DESC, (row ->> 'pu_location_id')::integer,
            (row ->> 'do_location_id')::integer, (row ->> 'pu_borough_id')::integer,
            (row ->> 'do_borough_id')::integer
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq05: rows come by grouping, zone, pickup first, then rate code with missing last',
        'bq05',
        $keys$
            array_position(
                ARRAY['airport_role', 'airport_role_ratecode', 'total'], row ->> 'grouping'
            ),
            (row ->> 'location_id')::integer,
            array_position(ARRAY['pickup', 'dropoff'], row ->> 'role'),
            (row ->> 'ratecode_id')::bigint
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq06: rows come by grouping, then month, hour, or borough with missing last',
        'bq06',
        $keys$
            array_position(
                ARRAY[
                    'month', 'without_date_key', 'pickup_hour', 'without_pickup_hour',
                    'pickup_borough'
                ],
                row ->> 'grouping'
            ),
            row ->> 'year_month' COLLATE "C", (row ->> 'pickup_hour')::integer,
            coalesce(
                array_position(ARRAY['(unrecognized)', '(missing)'], row ->> 'borough_name'), 0
            ),
            (row ->> 'borough_id')::integer
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq07: rows come by grouping, payment code with missing last, then month',
        'bq07',
        $keys$
            array_position(
                ARRAY['payment_type', 'payment_type_month', 'without_date_key'],
                row ->> 'grouping'
            ),
            (row ->> 'payment_type')::bigint, row ->> 'year_month' COLLATE "C"
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq08: rows come by grouping, then hour or borough with unrecognized and missing last',
        'bq08',
        $keys$
            array_position(
                ARRAY['pickup_hour', 'without_pickup_hour', 'pickup_borough'], row ->> 'grouping'
            ),
            (row ->> 'pickup_hour')::integer,
            coalesce(
                array_position(ARRAY['(unrecognized)', '(missing)'], row ->> 'borough_name'), 0
            ),
            (row ->> 'borough_id')::integer
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq09: rows come by grouping, vendor, month, then store-and-forward value',
        'bq09',
        $keys$
            array_position(
                ARRAY['vendor', 'vendor_month', 'without_date_key', 'vendor_store_and_fwd'],
                row ->> 'grouping'
            ),
            (row ->> 'vendor_id')::integer, row ->> 'year_month' COLLATE "C",
            row ->> 'store_and_fwd_flag' COLLATE "C"
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq10: rows come by rate code, with missing last',
        'bq10',
        $keys$
            (row ->> 'ratecode_id')::bigint
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq11: rows come by grouping, then month or borough with unrecognized and missing last',
        'bq11',
        $keys$
            array_position(
                ARRAY['month', 'without_date_key', 'pickup_borough'], row ->> 'grouping'
            ),
            row ->> 'year_month' COLLATE "C",
            coalesce(
                array_position(ARRAY['(unrecognized)', '(missing)'], row ->> 'borough_name'), 0
            ),
            (row ->> 'borough_id')::integer
        $keys$
    );
    PERFORM pg_temp.assert_order(
        'bq12: rows come by grouping, file, flag, payment code, then request source',
        'bq12',
        $keys$
            array_position(
                ARRAY[
                    'source_month', 'source_month_flag', 'source_month_payment_type',
                    'source_month_request_source'
                ],
                row ->> 'grouping'
            ),
            row ->> 'source_month' COLLATE "C", row ->> 'quality_flag' COLLATE "C",
            (row ->> 'payment_type')::bigint, row ->> 'request_source' COLLATE "C"
        $keys$
    );
END;
$test$;

-- The text rules of the query files. code is the text after the header comment.
DO $test$
DECLARE
    query record;
    code text;
    plan json;
BEGIN
    FOR query IN SELECT name, body FROM query_file ORDER BY name LOOP
        code := regexp_replace(query.body, '^(--[^\n]*\n)+', '');
        PERFORM pg_temp.assert_true(
            format('%s: starts with a comment naming the question and columns', query.name),
            query.body ~ ('^-- BQ' || ltrim(substr(query.name, 3, 2), '0') || ': ')
                AND query.body ~ '\n-- Columns: '
        );
        PERFORM pg_temp.assert_true(
            format('%s: is one SELECT or WITH statement ending with a semicolon', query.name),
            code ~* '^(SELECT|WITH)\M' AND strpos(code, ';') = length(rtrim(code, E' \n'))
        );
        PERFORM pg_temp.assert_true(
            format('%s: has comments in its header only', query.name),
            strpos(code, '--') = 0 AND strpos(code, '/*') = 0
        );
        PERFORM pg_temp.assert_true(
            format('%s: uses no clock, setting, psql command, or other statement', query.name),
            code !~* ('\m(now|current_date|current_time|current_timestamp|localtime'
                || '|localtimestamp|clock_timestamp|statement_timestamp|transaction_timestamp'
                || '|timeofday|to_char|timezone|timestamptz|current_setting|set_config'
                || '|search_path|set|show|reset|insert|update|delete|merge|create|alter|drop'
                || '|truncate|copy|grant|revoke|call|do|lock|begin|commit|rollback)\M')
                AND strpos(code, E'\\') = 0
        );
        PERFORM pg_temp.assert_true(
            format('%s: qualifies every table with dw and aliases dw.fact_trip as f', query.name),
            code !~* '\m(from|join)\s+(fact_trip|dim_[a-z_]+)\M'
                AND regexp_count(code, 'dw\.fact_trip\M') > 0
                AND regexp_count(code, 'dw\.fact_trip\M')
                    = regexp_count(code, 'dw\.fact_trip AS f\M')
        );
        PERFORM pg_temp.assert_true(
            format('%s: counts trips with count(f.trip_id) and never with count(*)', query.name),
            strpos(code, 'count(*)') = 0 AND strpos(code, 'count(f.trip_id)') > 0
        );
        PERFORM pg_temp.assert_true(
            format('%s: holds no month literal except the request_source months', query.name),
            CASE left(query.name, 4)
                WHEN 'bq12' THEN regexp_count(code, '''[0-9]{4}-[0-9]{2}') = 2
                    AND strpos(code, $$IN ('2026-06', '2026-07')$$) > 0
                ELSE regexp_count(code, '''[0-9]{4}-[0-9]{2}') = 0
            END
        );
        EXECUTE 'EXPLAIN (VERBOSE, FORMAT JSON) ' || query.body INTO plan;
        PERFORM pg_temp.assert_true(
            format('%s: reads tables of the schema dw only', query.name),
            (
                SELECT array_agg(DISTINCT relation_schema #>> '{}')
                FROM jsonb_path_query(
                    plan::jsonb, 'strict $.** ? (exists (@."Relation Name"))."Schema"'
                ) AS relation_schema
            ) = ARRAY['dw']
        );
    END LOOP;
END;
$test$;

DO $test$
BEGIN
    PERFORM pg_temp.assert_same_rows(
        'every file returns its documented columns in order',
        $expected$
        SELECT * FROM (VALUES
            ('bq01', 'grouping, date_key, full_date, year_month, trips'),
            ('bq02', 'grouping, iso_day_of_week, day_name, is_weekend, pickup_hour, trips, '
                || 'days, trips_per_day'),
            ('bq03', 'grouping, location_id, zone_name, is_geographic, borough_id, '
                || 'borough_name, service_zone_id, service_zone_name, trips, trips_share'),
            ('bq04', 'grouping, pu_location_id, pu_zone_name, do_location_id, do_zone_name, '
                || 'pu_borough_id, pu_borough_name, do_borough_id, do_borough_name, '
                || 'is_geographic, trips, trip_distance_mean, trip_distance_coverage, '
                || 'above_review_marker_trips, total_amount_mean, total_amount_coverage'),
            ('bq05', 'grouping, location_id, zone_name, role, ratecode_id, ratecode_name, '
                || 'trips, airport_fee_sum, airport_fee_coverage, airport_fee_incomplete, '
                || 'total_amount_mean, total_amount_coverage'),
            ('bq06', 'grouping, year_month, pickup_hour, borough_id, borough_name, trips, '
                || 'fare_amount_sum, fare_amount_coverage, fare_amount_incomplete, '
                || 'extra_sum, extra_coverage, extra_incomplete, mta_tax_sum, '
                || 'mta_tax_coverage, mta_tax_incomplete, tip_amount_sum, '
                || 'tip_amount_coverage, tip_amount_incomplete, tolls_amount_sum, '
                || 'tolls_amount_coverage, tolls_amount_incomplete, '
                || 'improvement_surcharge_sum, improvement_surcharge_coverage, '
                || 'improvement_surcharge_incomplete, total_amount_sum, '
                || 'total_amount_coverage, total_amount_incomplete, '
                || 'congestion_surcharge_sum, congestion_surcharge_coverage, '
                || 'congestion_surcharge_incomplete, airport_fee_sum, airport_fee_coverage, '
                || 'airport_fee_incomplete, cbd_congestion_fee_sum, '
                || 'cbd_congestion_fee_coverage, cbd_congestion_fee_incomplete'),
            ('bq07', 'grouping, payment_type, payment_type_name, year_month, trips, '
                || 'trips_share, total_amount_sum, total_amount_coverage, '
                || 'total_amount_incomplete'),
            ('bq08', 'grouping, pickup_hour, borough_id, borough_name, card_trips, '
                || 'usable_trips, tip_rate_coverage, tip_rate, tipped_share'),
            ('bq09', 'grouping, vendor_id, vendor_name, year_month, store_and_fwd_flag, '
                || 'store_and_fwd_name, trips, total_amount_sum, total_amount_coverage, '
                || 'total_amount_incomplete, store_and_fwd_flag_coverage, flagged_trips'),
            ('bq10', 'ratecode_id, ratecode_name, trips, fare_amount_mean, '
                || 'fare_amount_coverage, trip_distance_mean, trip_distance_coverage, '
                || 'above_review_marker_trips'),
            ('bq11', 'grouping, year_month, borough_id, borough_name, trips, '
                || 'trip_distance_mean, trip_distance_median, trip_distance_p90, '
                || 'trip_distance_coverage, trip_distance_zero_trips, '
                || 'trip_duration_seconds_mean, trip_duration_seconds_median, '
                || 'trip_duration_seconds_p90, trip_duration_seconds_coverage, '
                || 'trip_duration_seconds_zero_trips, speed_mph_mean, speed_mph_median, '
                || 'speed_mph_coverage, fare_per_mile, fare_per_mile_coverage, '
                || 'passenger_count_mean, passenger_count_coverage, '
                || 'passenger_count_zero_trips, passenger_count_null_trips, '
                || 'above_review_marker_trips'),
            ('bq12', 'grouping, source_month, quality_flag, payment_type, payment_type_name, '
                || 'request_source, trips, flagged_trips, pickup_without_date_key_trips, '
                || 'flag_occurrences, vendor_id_coverage, tpep_pickup_datetime_coverage, '
                || 'tpep_dropoff_datetime_coverage, passenger_count_coverage, '
                || 'trip_distance_coverage, ratecode_id_coverage, '
                || 'store_and_fwd_flag_coverage, pu_location_id_coverage, '
                || 'do_location_id_coverage, payment_type_coverage, fare_amount_coverage, '
                || 'extra_coverage, mta_tax_coverage, tip_amount_coverage, '
                || 'tolls_amount_coverage, improvement_surcharge_coverage, '
                || 'total_amount_coverage, congestion_surcharge_coverage, '
                || 'airport_fee_coverage, cbd_congestion_fee_coverage, '
                || 'request_source_coverage, trip_duration_seconds_coverage')
        ) AS expected (view_name, columns)
        $expected$,
        $actual$
        SELECT c.relname::text, string_agg(a.attname::text, ', ' ORDER BY a.attnum)
        FROM pg_class AS c
        JOIN pg_attribute AS a ON a.attrelid = c.oid AND a.attnum > 0
        WHERE c.relnamespace = pg_my_temp_schema() AND c.relkind = 'v'
        GROUP BY c.relname
        $actual$
    );
    PERFORM pg_temp.assert_true(
        'column names are snake_case, and each kind of measure has one type',
        NOT EXISTS (
            SELECT 1
            FROM pg_class AS c
            JOIN pg_attribute AS a ON a.attrelid = c.oid AND a.attnum > 0
            WHERE c.relnamespace = pg_my_temp_schema() AND c.relkind = 'v'
                AND NOT (
                    a.attname ~ '^[a-z][a-z0-9]*(_[a-z0-9]+)*$'
                    AND (a.attname <> 'grouping' OR (a.attnum = 1 AND a.atttypid = 'text'::regtype))
                    AND (a.attname !~ '(^|_)trips$|^days$' OR a.atttypid = 'bigint'::regtype)
                    AND (
                        a.attname !~ '_sum$|_coverage$|_share$|_per_day$|^tip_rate$'
                        OR a.atttypid = 'numeric'::regtype
                    )
                    AND (a.attname !~ '_incomplete$|^is_' OR a.atttypid = 'boolean'::regtype)
                )
        )
    );
    PERFORM pg_temp.assert_true(
        'every file except bq10, which has one grouping, starts with the column grouping',
        (
            SELECT array_agg(c.relname::text ORDER BY c.relname)
            FROM pg_class AS c
            JOIN pg_attribute AS a ON a.attrelid = c.oid AND a.attnum = 1
            WHERE c.relnamespace = pg_my_temp_schema() AND c.relkind = 'v'
                AND a.attname <> 'grouping'
        ) = ARRAY['bq10']
    );
END;
$test$;

-- Session independence. The views depend on the columns whose collation changes, so they are
-- dropped first. The ICU root collation sorts upper and lower case together, unlike the C
-- collation, so an ORDER BY on text without COLLATE "C" changes the order of the flags.
DROP VIEW bq01, bq02, bq03, bq04, bq05, bq06, bq07, bq08, bq09, bq10, bq11, bq12;

ALTER TABLE dw.fact_trip
    ALTER COLUMN quality_flags TYPE text[] COLLATE "und-x-icu",
    ALTER COLUMN source_month TYPE text COLLATE "und-x-icu",
    ALTER COLUMN request_source TYPE text COLLATE "und-x-icu",
    ALTER COLUMN store_and_fwd_flag TYPE text COLLATE "und-x-icu",
    ALTER COLUMN store_and_fwd_flag_unrecognized TYPE text COLLATE "und-x-icu";
ALTER TABLE dw.dim_store_and_fwd ALTER COLUMN store_and_fwd_flag TYPE text COLLATE "und-x-icu";
ALTER TABLE dw.dim_date ALTER COLUMN year_month TYPE text COLLATE "und-x-icu";

SET LOCAL search_path = '';
SET LOCAL TimeZone = 'Pacific/Kiritimati';
SET LOCAL DateStyle = 'SQL, DMY';
SET LOCAL IntervalStyle = 'sql_standard';
SET LOCAL lc_monetary = 'C';
SET LOCAL lc_numeric = 'C';
SET LOCAL lc_time = 'C';

DO $test$
DECLARE
    query record;
BEGIN
    PERFORM pg_temp.assert_true(
        'the ICU collation orders the flag identifiers unlike the C collation',
        (
            SELECT array_agg(flag ORDER BY flag COLLATE "und-x-icu")
            FROM unnest(ARRAY['unrecognized_code:RatecodeID', 'unrecognized_code:payment_type'])
                AS flag
        ) <> (
            SELECT array_agg(flag ORDER BY flag COLLATE "C")
            FROM unnest(ARRAY['unrecognized_code:RatecodeID', 'unrecognized_code:payment_type'])
                AS flag
        )
    );
    PERFORM pg_temp.capture('changed_session');
    FOR query IN SELECT name FROM query_file ORDER BY name LOOP
        PERFORM pg_temp.assert_same_rows(
            format('%s: same rows in the same order under other settings and collations',
                query.name),
            format(
                'SELECT ordinal, row FROM query_row WHERE query_name = %L AND phase = %L',
                query.name, 'fixture'
            ),
            format(
                'SELECT ordinal, row FROM query_row WHERE query_name = %L AND phase = %L',
                query.name, 'changed_session'
            )
        );
    END LOOP;
END;
$test$;

-- Empty fact table. Only the groups that a query forces remain, with the counts beside them.
DELETE FROM dw.fact_trip;

DO $test$
BEGIN
    PERFORM pg_temp.capture('empty');
    PERFORM pg_temp.assert_same_rows(
        'empty fact table: the forced groups and the counts beside them remain',
        $expected$
        SELECT * FROM (VALUES
            ('bq01', 'day', 92::bigint), ('bq01', 'month', 3), ('bq01', 'without_date_key', 1),
            ('bq02', 'weekday_hour', 168), ('bq02', 'without_date_key', 1),
            ('bq02', 'outside_source_months', 1), ('bq05', 'total', 1), ('bq06', 'month', 3),
            ('bq06', 'without_date_key', 1), ('bq06', 'without_pickup_hour', 1),
            ('bq07', 'without_date_key', 1), ('bq08', 'without_pickup_hour', 1),
            ('bq09', 'without_date_key', 1), ('bq11', 'month', 3), ('bq11', 'without_date_key', 1)
        ) AS expected (query_prefix, grouping, row_count)
        $expected$,
        $actual$
        SELECT left(query_name, 4), row ->> 'grouping', count(*)
        FROM query_row
        WHERE phase = 'empty'
        GROUP BY left(query_name, 4), row ->> 'grouping'
        $actual$
    );
    PERFORM pg_temp.assert_true(
        'empty fact table: each row counts 0 trips',
        NOT EXISTS (
            SELECT 1
            FROM query_row
            WHERE phase = 'empty'
                AND coalesce(row -> 'trips', row -> 'card_trips') IS DISTINCT FROM '0'
        )
    );
    PERFORM pg_temp.assert_true(
        'empty fact table: counts and sums are 0 or absent, means, shares, and coverages NULL',
        NOT EXISTS (
            SELECT 1
            FROM query_row AS q
            CROSS JOIN LATERAL jsonb_each(q.row) AS e
            WHERE q.phase = 'empty'
                AND (
                    (e.key ~ '(^|_)trips$|^days$|_sum$' AND e.value NOT IN ('0', 'null'))
                    OR (
                        e.key ~ ('_mean$|_median$|_p90$|_coverage$|_incomplete$|_share$'
                            || '|_per_day$|^tip_rate$|^fare_per_mile$')
                        AND e.value <> 'null'
                    )
                )
        )
    );
    PERFORM pg_temp.assert_true(
        'empty fact table: forced groups hold sums, days, and counts of 0, not NULL',
        NOT EXISTS (
            SELECT 1
            FROM query_row AS q
            CROSS JOIN LATERAL jsonb_each(q.row) AS e
            WHERE q.phase = 'empty'
                AND e.value IS DISTINCT FROM '0'
                AND (
                    (left(q.query_name, 4) = 'bq02' AND q.row ->> 'grouping' = 'weekday_hour'
                        AND e.key = 'days')
                    OR (left(q.query_name, 4) = 'bq05' AND e.key = 'airport_fee_sum')
                    OR (left(q.query_name, 4) = 'bq06' AND q.row ->> 'grouping' = 'month'
                        AND e.key LIKE '%\_sum')
                    OR (left(q.query_name, 4) = 'bq11' AND q.row ->> 'grouping' = 'month'
                        AND e.key LIKE '%\_trips')
                )
        )
    );
END;
$test$;

SELECT format('queries_test.sql: %s checks passed', count(*)) FROM test_check;

ROLLBACK;
