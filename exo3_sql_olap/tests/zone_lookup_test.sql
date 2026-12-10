-- Compares dim_zone and its levels with every row of the staged taxi_zone_lookup.csv, which
-- run_tests.sh loads into public.zone_lookup after checking its SHA-256.

DO $test$
BEGIN
    PERFORM pg_temp.assert_true(
        'the staged lookup holds 265 rows',
        (SELECT count(*) = 265 FROM public.zone_lookup)
    );
    PERFORM pg_temp.assert_same_rows(
        'dim_zone and its levels equal the staged lookup',
        $expected$SELECT location_id, borough, zone, service_zone FROM public.zone_lookup$expected$,
        $actual$
        SELECT z.location_id, b.borough_name, z.zone_name, s.service_zone_name
        FROM dw.dim_zone AS z
        JOIN dw.dim_borough AS b ON b.borough_id = z.borough_id
        JOIN dw.dim_service_zone AS s ON s.service_zone_id = z.service_zone_id
        $actual$
    );
END;
$test$;

SELECT format('zone_lookup_test.sql: %s checks passed', count(*)) FROM test_check;
