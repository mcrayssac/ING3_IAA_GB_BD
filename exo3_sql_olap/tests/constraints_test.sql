-- Inserts the fact rows of the worked examples of docs/dimensional-model.md, then rows that
-- each constraint must reject, inside one transaction that is rolled back.
--
-- Each case overrides fields of a base row. The base row holds the keys, timestamps,
-- duration, and total of the May file example. Its other fields hold ordinary values, as in
-- the synthetic examples of the contract. A time that the documents do not quote is a
-- placeholder inside the documented date and hour.
--
-- PostgreSQL evaluates NOT NULL first, then CHECK constraints in name order, then foreign
-- keys at the end of the statement. Each rejected case therefore violates its expected
-- constraint, and no constraint evaluated before it.

BEGIN;

-- The time zone of the session does not change a timestamp without time zone.
SET LOCAL TimeZone = 'Pacific/Kiritimati';

CREATE TEMPORARY TABLE base_trip AS
SELECT jsonb_build_object(
    'vendor_id', 2,
    'tpep_pickup_datetime', '2026-05-01 00:27:19',
    'pickup_date_key', 20260501,
    'pickup_hour', 0,
    'tpep_dropoff_datetime', '2026-05-01 00:50:08',
    'passenger_count', 1,
    'trip_distance', 17.2,
    'ratecode_id', 2,
    'store_and_fwd_flag', 'N',
    'pu_location_id', 132,
    'do_location_id', 170,
    'payment_type', 1,
    'fare_amount', 70.00,
    'extra', 0.00,
    'mta_tax', 0.50,
    'tip_amount', 16.04,
    'tolls_amount', 8.11,
    'improvement_surcharge', 1.00,
    'total_amount', 100.65,
    'congestion_surcharge', 2.50,
    'airport_fee', 1.75,
    'cbd_congestion_fee', 0.75,
    'request_source', NULL,
    'trip_duration_seconds', 1369,
    'quality_flags', jsonb_build_array(),
    'source_month', '2026-05'
) AS fields;

-- Inserts the base row with the given fields replaced. trip_id is left to PostgreSQL.
CREATE FUNCTION pg_temp.insert_trip(overrides jsonb)
RETURNS void
LANGUAGE sql
AS $$
    INSERT INTO dw.fact_trip (
        vendor_id, vendor_id_unrecognized, tpep_pickup_datetime, pickup_date_key, pickup_hour,
        tpep_dropoff_datetime, passenger_count, trip_distance, ratecode_id,
        ratecode_id_unrecognized, store_and_fwd_flag, store_and_fwd_flag_unrecognized,
        pu_location_id, pu_location_id_unrecognized, do_location_id, do_location_id_unrecognized,
        payment_type, payment_type_unrecognized, fare_amount, extra, mta_tax, tip_amount,
        tolls_amount, improvement_surcharge, total_amount, congestion_surcharge, airport_fee,
        cbd_congestion_fee, request_source, trip_duration_seconds, quality_flags, source_month
    )
    SELECT
        r.vendor_id, r.vendor_id_unrecognized, r.tpep_pickup_datetime, r.pickup_date_key,
        r.pickup_hour, r.tpep_dropoff_datetime, r.passenger_count, r.trip_distance,
        r.ratecode_id, r.ratecode_id_unrecognized, r.store_and_fwd_flag,
        r.store_and_fwd_flag_unrecognized, r.pu_location_id, r.pu_location_id_unrecognized,
        r.do_location_id, r.do_location_id_unrecognized, r.payment_type,
        r.payment_type_unrecognized, r.fare_amount, r.extra, r.mta_tax, r.tip_amount,
        r.tolls_amount, r.improvement_surcharge, r.total_amount, r.congestion_surcharge,
        r.airport_fee, r.cbd_congestion_fee, r.request_source, r.trip_duration_seconds,
        r.quality_flags, r.source_month
    FROM base_trip AS b
    CROSS JOIN LATERAL jsonb_populate_record(NULL::dw.fact_trip, b.fields || overrides) AS r;
$$;

CREATE FUNCTION pg_temp.expect_accepted(label text, overrides jsonb)
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM pg_temp.insert_trip(overrides);
    INSERT INTO test_check VALUES (label);
END;
$$;

CREATE FUNCTION pg_temp.expect_trip_rejected(
    label text,
    overrides jsonb,
    expected_state text,
    expected_name text
)
RETURNS void
LANGUAGE sql
AS $$
    SELECT pg_temp.expect_rejected(
        label,
        format('SELECT pg_temp.insert_trip(%L::jsonb)', overrides),
        expected_state,
        expected_name
    );
$$;

-- The March and November examples load only once dim_date covers their month, as the
-- calendar policy requires. These two days extend the calendar inside this transaction, so
-- the examples receive the date keys that the model gives them.
INSERT INTO dw.dim_date (date_key, full_date, year_month, iso_day_of_week, day_name, is_weekend)
VALUES
    (20260308, date '2026-03-08', '2026-03', 7, 'Sunday', true),
    (20261101, date '2026-11-01', '2026-11', 7, 'Sunday', true);

DO $test$
BEGIN
    PERFORM pg_temp.expect_accepted('May file', '{}');
    PERFORM pg_temp.expect_accepted('identical row kept as a second trip', '{}');
    PERFORM pg_temp.expect_accepted('Flex Fare', '{
        "vendor_id": 1, "ratecode_id": null, "store_and_fwd_flag": null,
        "pu_location_id": 255, "do_location_id": 79, "payment_type": 0,
        "tpep_pickup_datetime": "2026-06-01 00:07:30", "pickup_date_key": 20260601,
        "pickup_hour": 0, "tpep_dropoff_datetime": "2026-06-01 00:21:58",
        "passenger_count": null, "congestion_surcharge": null, "airport_fee": null,
        "total_amount": 24.94, "request_source": "HV0003", "trip_duration_seconds": 868,
        "source_month": "2026-06"}');
    PERFORM pg_temp.expect_accepted('official unknown zone 264', '{
        "ratecode_id": 1, "pu_location_id": 264, "do_location_id": 233,
        "tpep_pickup_datetime": "2026-06-01 05:00:00", "pickup_date_key": 20260601,
        "pickup_hour": 5, "tpep_dropoff_datetime": "2026-06-01 05:20:00",
        "trip_duration_seconds": 1200, "total_amount": 22.31, "source_month": "2026-06"}');
    PERFORM pg_temp.expect_accepted('official zone 265 as drop-off', '{"do_location_id": 265}');
    PERFORM pg_temp.expect_accepted('unmatched zone', '{
        "do_location_id": null, "do_location_id_unrecognized": 999,
        "quality_flags": ["unrecognized_zone:DOLocationID"]}');
    PERFORM pg_temp.expect_accepted('negative total', '{
        "ratecode_id": 1, "do_location_id": 91, "payment_type": 4,
        "tpep_pickup_datetime": "2026-06-01 00:10:00", "pickup_date_key": 20260601,
        "pickup_hour": 0, "tpep_dropoff_datetime": "2026-06-01 00:40:00",
        "trip_duration_seconds": 1800, "total_amount": -50.90, "source_month": "2026-06"}');
    PERFORM pg_temp.expect_accepted('month boundary', '{
        "vendor_id": 1, "ratecode_id": 2, "do_location_id": 230,
        "tpep_pickup_datetime": "2026-05-31 23:58:52", "pickup_date_key": 20260531,
        "pickup_hour": 23, "tpep_dropoff_datetime": "2026-06-01 00:30:29",
        "trip_duration_seconds": 1897}');
    PERFORM pg_temp.expect_accepted('pickup outside the file month', '{
        "ratecode_id": 1, "pu_location_id": 163, "do_location_id": 239,
        "tpep_pickup_datetime": "2026-05-31 23:46:19", "pickup_date_key": 20260531,
        "pickup_hour": 23, "tpep_dropoff_datetime": "2026-05-31 23:52:24",
        "trip_duration_seconds": 365, "quality_flags": ["pickup_outside_source_month"],
        "source_month": "2026-06"}');
    PERFORM pg_temp.expect_accepted('inverted timestamps', '{
        "vendor_id": 6, "ratecode_id": null, "store_and_fwd_flag": null,
        "pu_location_id": 71, "do_location_id": 29, "payment_type": 0,
        "passenger_count": null, "congestion_surcharge": null, "airport_fee": null,
        "tpep_pickup_datetime": "2026-06-04 09:54:00", "pickup_date_key": 20260604,
        "pickup_hour": 9, "tpep_dropoff_datetime": "2026-06-04 09:36:13",
        "trip_duration_seconds": null, "total_amount": 28.67,
        "quality_flags": ["dropoff_before_pickup"], "source_month": "2026-06"}');
    PERFORM pg_temp.expect_accepted('equal timestamps', '{
        "vendor_id": 7, "ratecode_id": 1, "pu_location_id": 140, "do_location_id": 106,
        "tpep_pickup_datetime": "2026-07-01 00:36:59", "pickup_date_key": 20260701,
        "pickup_hour": 0, "tpep_dropoff_datetime": "2026-07-01 00:36:59",
        "trip_distance": 9.62, "trip_duration_seconds": 0, "total_amount": 57.54,
        "source_month": "2026-07"}');
    PERFORM pg_temp.expect_accepted('very long distance', '{
        "ratecode_id": 2, "do_location_id": 230,
        "tpep_pickup_datetime": "2026-05-03 13:00:00", "pickup_date_key": 20260503,
        "pickup_hour": 13, "tpep_dropoff_datetime": "2026-05-03 13:58:53",
        "trip_distance": 5071.01, "trip_duration_seconds": 3533,
        "quality_flags": ["above_review_marker:trip_distance"]}');
    PERFORM pg_temp.expect_accepted('across a clock change', '{
        "tpep_pickup_datetime": "2026-03-08 01:55:00", "pickup_date_key": 20260308,
        "pickup_hour": 1, "tpep_dropoff_datetime": "2026-03-08 03:05:00",
        "trip_duration_seconds": 600, "source_month": "2026-03"}');
    PERFORM pg_temp.expect_accepted('skipped hour', '{
        "tpep_pickup_datetime": "2026-03-08 02:30:00", "pickup_date_key": 20260308,
        "pickup_hour": 2, "tpep_dropoff_datetime": "2026-03-08 03:05:00",
        "trip_duration_seconds": null,
        "quality_flags": ["nonexistent_local_time:tpep_pickup_datetime"],
        "source_month": "2026-03"}');
    PERFORM pg_temp.expect_accepted('repeated hour', '{
        "tpep_pickup_datetime": "2026-11-01 00:50:00", "pickup_date_key": 20261101,
        "pickup_hour": 0, "tpep_dropoff_datetime": "2026-11-01 01:30:00",
        "trip_duration_seconds": null,
        "quality_flags": ["ambiguous_local_time:tpep_dropoff_datetime"],
        "source_month": "2026-11"}');
    PERFORM pg_temp.expect_accepted('fraction of a cent', '{
        "tip_amount": null, "total_amount": 40.00, "quality_flags": ["subcent:tip_amount"]}');
    PERFORM pg_temp.expect_accepted('documented unknown code 99', '{
        "ratecode_id": 99, "tpep_pickup_datetime": "2026-07-10 12:00:00",
        "pickup_date_key": 20260710, "pickup_hour": 12,
        "tpep_dropoff_datetime": "2026-07-10 12:20:00", "trip_duration_seconds": 1200,
        "total_amount": 24.00, "source_month": "2026-07"}');
    PERFORM pg_temp.expect_accepted('missing code', '{"ratecode_id": null}');
    PERFORM pg_temp.expect_accepted('undocumented code', '{
        "ratecode_id": null, "ratecode_id_unrecognized": 42,
        "quality_flags": ["unrecognized_code:RatecodeID"]}');
    PERFORM pg_temp.expect_accepted('two flags', '{
        "trip_distance": null, "do_location_id": null, "do_location_id_unrecognized": 999,
        "total_amount": 18.50,
        "quality_flags": ["negative:trip_distance", "unrecognized_zone:DOLocationID"]}');
    PERFORM pg_temp.expect_accepted('pickup outside the calendar', '{
        "ratecode_id": 1, "pu_location_id": 237, "do_location_id": 48,
        "tpep_pickup_datetime": "2026-08-05 20:54:00", "pickup_date_key": null,
        "pickup_hour": 20, "tpep_dropoff_datetime": "2026-08-05 21:04:08",
        "trip_duration_seconds": 608, "quality_flags": ["pickup_outside_source_month"],
        "source_month": "2026-07"}');
    PERFORM pg_temp.expect_accepted('missing pickup', '{
        "tpep_pickup_datetime": null, "pickup_date_key": null, "pickup_hour": null,
        "trip_duration_seconds": null}');
    PERFORM pg_temp.expect_accepted('empty store-and-forward value', '{
        "store_and_fwd_flag": null, "store_and_fwd_flag_unrecognized": "",
        "quality_flags": ["unrecognized_code:store_and_fwd_flag"]}');
    PERFORM pg_temp.expect_accepted('unrecognized vendor', '{
        "vendor_id": null, "vendor_id_unrecognized": 3,
        "quality_flags": ["unrecognized_code:VendorID"]}');
    PERFORM pg_temp.expect_accepted('unrecognized payment type', '{
        "payment_type": null, "payment_type_unrecognized": 7,
        "quality_flags": ["unrecognized_code:payment_type"]}');
    PERFORM pg_temp.expect_accepted('unmatched pickup zone', '{
        "pu_location_id": null, "pu_location_id_unrecognized": 0,
        "quality_flags": ["unrecognized_zone:PULocationID"]}');

    PERFORM pg_temp.assert_true(
        'every accepted row is stored with its own trip_id',
        (SELECT count(*) = 26 AND count(DISTINCT trip_id) = 26 FROM dw.fact_trip)
    );
    PERFORM pg_temp.assert_same_rows(
        'wall-clock values, keys, and flag order are stored as inserted',
        $expected$
        VALUES
            (timestamp '2026-05-31 23:58:52', 20260531, 23::smallint, '{}'::text[]),
            (timestamp '2026-08-05 20:54:00', NULL, 20::smallint,
                '{pickup_outside_source_month}'::text[]),
            (timestamp '2026-05-01 00:27:19', 20260501, 0::smallint,
                '{negative:trip_distance,unrecognized_zone:DOLocationID}'::text[])
        $expected$,
        $actual$
        SELECT tpep_pickup_datetime, pickup_date_key, pickup_hour, quality_flags
        FROM dw.fact_trip
        WHERE (source_month = '2026-05' AND pickup_hour = 23)
            OR tpep_pickup_datetime = timestamp '2026-08-05 20:54:00'
            OR do_location_id_unrecognized = 999 AND trip_distance IS NULL
        $actual$
    );
END;
$test$;

DO $test$
BEGIN
    PERFORM pg_temp.expect_trip_rejected('NaN distance', '{"trip_distance": "NaN"}',
        '23514', 'ck_fact_trip_trip_distance_range');
    PERFORM pg_temp.expect_trip_rejected('infinite distance', '{"trip_distance": "Infinity"}',
        '23514', 'ck_fact_trip_trip_distance_range');
    PERFORM pg_temp.expect_trip_rejected('minus infinite distance',
        '{"trip_distance": "-Infinity"}', '23514', 'ck_fact_trip_trip_distance_range');
    PERFORM pg_temp.expect_trip_rejected('negative distance', '{"trip_distance": -1}',
        '23514', 'ck_fact_trip_trip_distance_range');
    PERFORM pg_temp.expect_trip_rejected('NaN duration', '{"trip_duration_seconds": "NaN"}',
        '23514', 'ck_fact_trip_trip_duration_seconds_range');
    PERFORM pg_temp.expect_trip_rejected('infinite duration',
        '{"trip_duration_seconds": "Infinity"}', '23514',
        'ck_fact_trip_trip_duration_seconds_range');
    PERFORM pg_temp.expect_trip_rejected('minus infinite duration',
        '{"trip_duration_seconds": "-Infinity"}', '23514',
        'ck_fact_trip_trip_duration_seconds_range');
    PERFORM pg_temp.expect_trip_rejected('negative duration', '{"trip_duration_seconds": -1}',
        '23514', 'ck_fact_trip_trip_duration_seconds_range');
    PERFORM pg_temp.expect_trip_rejected('negative passenger count', '{"passenger_count": -1}',
        '23514', 'ck_fact_trip_passenger_count_range');

    PERFORM pg_temp.expect_trip_rejected('hour 24', '{"pickup_hour": 24}',
        '23514', 'ck_fact_trip_pickup_hour_range');
    PERFORM pg_temp.expect_trip_rejected('hour -1', '{"pickup_hour": -1}',
        '23514', 'ck_fact_trip_pickup_hour_range');
    PERFORM pg_temp.expect_trip_rejected('hour that differs from the pickup', '{"pickup_hour": 5}',
        '23514', 'ck_fact_trip_pickup_hour_value');
    PERFORM pg_temp.expect_trip_rejected('missing hour with a pickup', '{"pickup_hour": null}',
        '23514', 'ck_fact_trip_pickup_hour_value');
    PERFORM pg_temp.expect_trip_rejected('hour without a pickup', '{
        "tpep_pickup_datetime": null, "pickup_date_key": null, "pickup_hour": 0}',
        '23514', 'ck_fact_trip_pickup_hour_value');
    PERFORM pg_temp.expect_trip_rejected('date key that differs from the pickup',
        '{"pickup_date_key": 20260502}', '23514', 'ck_fact_trip_pickup_date_key_value');
    PERFORM pg_temp.expect_trip_rejected('date key without a pickup', '{
        "tpep_pickup_datetime": null, "pickup_date_key": 20260501, "pickup_hour": null}',
        '23514', 'ck_fact_trip_pickup_date_key_value');
    PERFORM pg_temp.expect_trip_rejected('date key outside the calendar', '{
        "tpep_pickup_datetime": "2026-08-05 20:54:00", "pickup_date_key": 20260805,
        "pickup_hour": 20, "tpep_dropoff_datetime": "2026-08-05 21:04:08",
        "trip_duration_seconds": 608, "quality_flags": ["pickup_outside_source_month"],
        "source_month": "2026-07"}', '23503', 'fk_fact_trip_pickup_date_key');

    PERFORM pg_temp.expect_trip_rejected('undocumented vendor in the key column',
        '{"vendor_id": 3}', '23503', 'fk_fact_trip_vendor_id');
    PERFORM pg_temp.expect_trip_rejected('undocumented rate code in the key column',
        '{"ratecode_id": 42}', '23503', 'fk_fact_trip_ratecode_id');
    PERFORM pg_temp.expect_trip_rejected('undocumented store-and-forward value in the key column',
        '{"store_and_fwd_flag": "X"}', '23503', 'fk_fact_trip_store_and_fwd_flag');
    PERFORM pg_temp.expect_trip_rejected('empty store-and-forward value in the key column',
        '{"store_and_fwd_flag": ""}', '23503', 'fk_fact_trip_store_and_fwd_flag');
    PERFORM pg_temp.expect_trip_rejected('unmatched pickup zone in the key column',
        '{"pu_location_id": 999}', '23503', 'fk_fact_trip_pu_location_id');
    PERFORM pg_temp.expect_trip_rejected('unmatched drop-off zone in the key column',
        '{"do_location_id": 0}', '23503', 'fk_fact_trip_do_location_id');
    PERFORM pg_temp.expect_trip_rejected('undocumented payment type in the key column',
        '{"payment_type": 7}', '23503', 'fk_fact_trip_payment_type');

    PERFORM pg_temp.expect_trip_rejected('NULL element in quality_flags',
        '{"quality_flags": [null]}', '23514', 'ck_fact_trip_quality_flags_elements');
    PERFORM pg_temp.expect_trip_rejected('NULL element after a flag',
        '{"quality_flags": ["pickup_outside_source_month", null]}', '23514',
        'ck_fact_trip_quality_flags_elements');
    PERFORM pg_temp.expect_trip_rejected('NULL quality_flags', '{"quality_flags": null}',
        '23502', 'quality_flags');
    PERFORM pg_temp.expect_trip_rejected('NULL source_month', '{"source_month": null}',
        '23502', 'source_month');
    PERFORM pg_temp.expect_trip_rejected('month 13', '{"source_month": "2026-13"}',
        '23514', 'ck_fact_trip_source_month_format');
    PERFORM pg_temp.expect_trip_rejected('month 00', '{"source_month": "2026-00"}',
        '23514', 'ck_fact_trip_source_month_format');
    PERFORM pg_temp.expect_trip_rejected('one-digit month', '{"source_month": "2026-5"}',
        '23514', 'ck_fact_trip_source_month_format');
    PERFORM pg_temp.expect_trip_rejected('two-digit year', '{"source_month": "26-05"}',
        '23514', 'ck_fact_trip_source_month_format');
    PERFORM pg_temp.expect_trip_rejected('trailing space in the month',
        '{"source_month": "2026-05 "}', '23514', 'ck_fact_trip_source_month_format');
    PERFORM pg_temp.expect_rejected('trip_id supplied by the writer',
        $sql$INSERT INTO dw.fact_trip (trip_id, quality_flags, source_month)
            VALUES (1, '{}', '2026-05')$sql$,
        '428C9', NULL);
END;
$test$;

-- For each of the six pairs: both columns set, an _unrecognized value without its flag, and
-- the flag without an _unrecognized value.
DO $test$
DECLARE
    pair record;
BEGIN
    FOR pair IN
        SELECT * FROM (VALUES
            ('vendor_id', '2', '3', 'unrecognized_code:VendorID'),
            ('ratecode_id', '2', '42', 'unrecognized_code:RatecodeID'),
            ('store_and_fwd_flag', '"N"', '"X"', 'unrecognized_code:store_and_fwd_flag'),
            ('pu_location_id', '132', '999', 'unrecognized_zone:PULocationID'),
            ('do_location_id', '170', '999', 'unrecognized_zone:DOLocationID'),
            ('payment_type', '1', '7', 'unrecognized_code:payment_type')
        ) AS pairs (key_column, documented_value, unrecognized_value, flag)
    LOOP
        PERFORM pg_temp.expect_trip_rejected(
            pair.key_column || ': key and _unrecognized columns both set',
            format('{"%s": %s, "%s_unrecognized": %s, "quality_flags": ["%s"]}',
                pair.key_column, pair.documented_value, pair.key_column,
                pair.unrecognized_value, pair.flag)::jsonb,
            '23514', 'ck_fact_trip_' || pair.key_column || '_pair');
        PERFORM pg_temp.expect_trip_rejected(
            pair.key_column || ': _unrecognized value without its flag',
            format('{"%s": null, "%s_unrecognized": %s}',
                pair.key_column, pair.key_column, pair.unrecognized_value)::jsonb,
            '23514', 'ck_fact_trip_' || pair.key_column || '_flag');
        PERFORM pg_temp.expect_trip_rejected(
            pair.key_column || ': flag without an _unrecognized value',
            format('{"quality_flags": ["%s"]}', pair.flag)::jsonb,
            '23514', 'ck_fact_trip_' || pair.key_column || '_flag');
    END LOOP;
END;
$test$;

DO $test$
BEGIN
    PERFORM pg_temp.expect_rejected('date key that differs from its date',
        $sql$INSERT INTO dw.dim_date VALUES
            (20260802, date '2026-08-01', '2026-08', 6, 'Saturday', true)$sql$,
        '23514', 'ck_dim_date_date_key_value');
    PERFORM pg_temp.expect_rejected('year_month that differs from its date',
        $sql$INSERT INTO dw.dim_date VALUES
            (20260801, date '2026-08-01', '2026-8', 6, 'Saturday', true)$sql$,
        '23514', 'ck_dim_date_year_month_value');
    PERFORM pg_temp.expect_rejected('ISO day 8',
        $sql$INSERT INTO dw.dim_date VALUES
            (20260801, date '2026-08-01', '2026-08', 8, 'Saturday', false)$sql$,
        '23514', 'ck_dim_date_iso_day_of_week_range');
    PERFORM pg_temp.expect_rejected('ISO day that differs from its date',
        $sql$INSERT INTO dw.dim_date VALUES
            (20260801, date '2026-08-01', '2026-08', 5, 'Friday', false)$sql$,
        '23514', 'ck_dim_date_iso_day_of_week_value');
    PERFORM pg_temp.expect_rejected('day name that differs from the ISO day',
        $sql$INSERT INTO dw.dim_date VALUES
            (20260801, date '2026-08-01', '2026-08', 6, 'Sunday', true)$sql$,
        '23514', 'ck_dim_date_day_name_value');
    PERFORM pg_temp.expect_rejected('weekend flag that differs from the ISO day',
        $sql$INSERT INTO dw.dim_date VALUES
            (20260801, date '2026-08-01', '2026-08', 6, 'Saturday', false)$sql$,
        '23514', 'ck_dim_date_is_weekend_value');

    PERFORM pg_temp.expect_rejected('second borough with an existing name',
        $sql$INSERT INTO dw.dim_borough VALUES (9, 'Bronx')$sql$,
        '23505', 'uq_dim_borough_borough_name');
    PERFORM pg_temp.expect_rejected('second borough with an existing identifier',
        $sql$INSERT INTO dw.dim_borough VALUES (1, 'Elsewhere')$sql$,
        '23505', 'pk_dim_borough');
    PERFORM pg_temp.expect_rejected('second service zone with an existing name',
        $sql$INSERT INTO dw.dim_service_zone VALUES (6, 'EWR')$sql$,
        '23505', 'uq_dim_service_zone_service_zone_name');
    PERFORM pg_temp.expect_rejected('second vendor with an existing code',
        $sql$INSERT INTO dw.dim_vendor VALUES (1, 'Duplicate')$sql$,
        '23505', 'pk_dim_vendor');
    PERFORM pg_temp.expect_rejected('zone in an unknown borough',
        $sql$INSERT INTO dw.dim_zone VALUES (266, 'Test zone', 9, 2, true)$sql$,
        '23503', 'fk_dim_zone_borough_id');
    PERFORM pg_temp.expect_rejected('zone in an unknown service zone',
        $sql$INSERT INTO dw.dim_zone VALUES (266, 'Test zone', 6, 6, true)$sql$,
        '23503', 'fk_dim_zone_service_zone_id');
    PERFORM pg_temp.expect_rejected('zone without a borough',
        $sql$INSERT INTO dw.dim_zone VALUES (266, 'Test zone', NULL, 2, true)$sql$,
        '23502', 'borough_id');

    INSERT INTO dw.dim_zone VALUES (266, 'Corona', 6, 2, true);
    PERFORM pg_temp.assert_true(
        'a zone name may repeat',
        (SELECT count(*) = 3 FROM dw.dim_zone WHERE zone_name = 'Corona')
    );
END;
$test$;

SELECT format('constraints_test.sql: %s checks passed', count(*)) FROM test_check;

ROLLBACK;
