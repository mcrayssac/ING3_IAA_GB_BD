-- Checks that insertion.sql, run again after replay_prepare.sql, added the missing members,
-- changed no existing member, and left the trip rows unchanged.

DO $test$
BEGIN
    PERFORM pg_temp.assert_same_rows(
        'the removed day is added again',
        $expected$VALUES (20260715, date '2026-07-15', '2026-07', 3, 'Wednesday', false)$expected$,
        $actual$
        SELECT date_key, full_date, year_month, iso_day_of_week::integer, day_name, is_weekend
        FROM dw.dim_date
        WHERE date_key = 20260715
        $actual$
    );
    PERFORM pg_temp.assert_same_rows(
        'the removed zone is added again with its levels',
        $expected$
        VALUES (200, 'Riverdale/North Riverdale/Fieldston', 'Bronx', 'Boro Zone', true)
        $expected$,
        $actual$
        SELECT z.location_id, z.zone_name, b.borough_name, s.service_zone_name, z.is_geographic
        FROM dw.dim_zone AS z
        JOIN dw.dim_borough AS b ON b.borough_id = z.borough_id
        JOIN dw.dim_service_zone AS s ON s.service_zone_id = z.service_zone_id
        WHERE z.location_id = 200
        $actual$
    );
    PERFORM pg_temp.assert_true(
        'an existing member keeps its value',
        (SELECT vendor_name = 'Renamed before the replay' FROM dw.dim_vendor WHERE vendor_id = 1)
    );
    PERFORM pg_temp.assert_true(
        'every dimension holds its expected number of members',
        (SELECT count(*) = 92 FROM dw.dim_date)
            AND (SELECT count(*) = 265 FROM dw.dim_zone)
            AND (SELECT count(*) = 8 FROM dw.dim_borough)
            AND (SELECT count(*) = 5 FROM dw.dim_service_zone)
            AND (SELECT count(*) = 4 FROM dw.dim_vendor)
            AND (SELECT count(*) = 7 FROM dw.dim_ratecode)
            AND (SELECT count(*) = 7 FROM dw.dim_payment_type)
            AND (SELECT count(*) = 2 FROM dw.dim_store_and_fwd)
    );
    PERFORM pg_temp.assert_same_rows(
        'trip rows are unchanged',
        $expected$SELECT * FROM public.fact_trip_before_replay$expected$,
        $actual$SELECT * FROM dw.fact_trip$actual$
    );
END;
$test$;

SELECT format('replay_verify.sql: %s checks passed', count(*)) FROM test_check;
