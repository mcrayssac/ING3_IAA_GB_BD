-- Compares the dimension members with the Dimensions section of docs/dimensional-model.md and
-- with taxi_zone_lookup.csv of reference snapshot 20260919T204934Z. Read-only.

DO $test$
BEGIN
    PERFORM pg_temp.assert_same_rows(
        'boroughs and their identifiers',
        $expected$
        VALUES
            (1, 'Bronx'), (2, 'Brooklyn'), (3, 'EWR'), (4, 'Manhattan'), (5, 'N/A'),
            (6, 'Queens'), (7, 'Staten Island'), (8, 'Unknown')
        $expected$,
        $actual$SELECT borough_id, borough_name FROM dw.dim_borough$actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'service zones and their identifiers',
        $expected$
        VALUES (1, 'Airports'), (2, 'Boro Zone'), (3, 'EWR'), (4, 'N/A'), (5, 'Yellow Zone')
        $expected$,
        $actual$SELECT service_zone_id, service_zone_name FROM dw.dim_service_zone$actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'vendor labels of the dictionary',
        $expected$
        VALUES
            (1, 'Creative Mobile Technologies, LLC'),
            (2, 'Curb Mobility, LLC'),
            (6, 'Myle Technologies Inc'),
            (7, 'Helix')
        $expected$,
        $actual$SELECT vendor_id, vendor_name FROM dw.dim_vendor$actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'rate code labels of the dictionary',
        $expected$
        VALUES
            (1, 'Standard rate'),
            (2, 'JFK'),
            (3, 'Newark'),
            (4, 'Nassau or Westchester'),
            (5, 'Negotiated fare'),
            (6, 'Group ride'),
            (99, 'Null/unknown')
        $expected$,
        $actual$SELECT ratecode_id, ratecode_name FROM dw.dim_ratecode$actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'payment type labels of the dictionary',
        $expected$
        VALUES
            (0, 'Flex Fare trip'),
            (1, 'Credit card'),
            (2, 'Cash'),
            (3, 'No charge'),
            (4, 'Dispute'),
            (5, 'Unknown'),
            (6, 'Voided trip')
        $expected$,
        $actual$SELECT payment_type, payment_type_name FROM dw.dim_payment_type$actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'store-and-forward labels of the dictionary',
        $expected$
        VALUES ('Y', 'store and forward trip'), ('N', 'not a store and forward trip')
        $expected$,
        $actual$SELECT store_and_fwd_flag, store_and_fwd_name FROM dw.dim_store_and_fwd$actual$
    );

    PERFORM pg_temp.assert_true(
        'dim_zone holds the 265 lookup rows, keys 1 to 265',
        (
            SELECT count(*) = 265 AND min(location_id) = 1 AND max(location_id) = 265
            FROM dw.dim_zone
        )
    );

    PERFORM pg_temp.assert_same_rows(
        'zones 1, 132, 138, 264, and 265 keep their lookup text',
        $expected$
        VALUES
            (1, 'Newark Airport', 'EWR', 'EWR', true),
            (132, 'JFK Airport', 'Queens', 'Airports', true),
            (138, 'LaGuardia Airport', 'Queens', 'Airports', true),
            (264, 'N/A', 'Unknown', 'N/A', false),
            (265, 'Outside of NYC', 'N/A', 'N/A', false)
        $expected$,
        $actual$
        SELECT z.location_id, z.zone_name, b.borough_name, s.service_zone_name, z.is_geographic
        FROM dw.dim_zone AS z
        JOIN dw.dim_borough AS b ON b.borough_id = z.borough_id
        JOIN dw.dim_service_zone AS s ON s.service_zone_id = z.service_zone_id
        WHERE z.location_id IN (1, 132, 138, 264, 265)
        $actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'only zones 264 and 265 are not geographic',
        $expected$VALUES (264), (265)$expected$,
        $actual$SELECT location_id FROM dw.dim_zone WHERE NOT is_geographic$actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'zones per borough',
        $expected$
        VALUES
            ('Bronx', 43), ('Brooklyn', 61), ('EWR', 1), ('Manhattan', 69), ('N/A', 1),
            ('Queens', 69), ('Staten Island', 20), ('Unknown', 1)
        $expected$,
        $actual$
        SELECT b.borough_name, count(*)
        FROM dw.dim_zone AS z
        JOIN dw.dim_borough AS b ON b.borough_id = z.borough_id
        GROUP BY b.borough_name
        $actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'zones per service zone',
        $expected$
        VALUES ('Airports', 2), ('Boro Zone', 205), ('EWR', 1), ('N/A', 2), ('Yellow Zone', 55)
        $expected$,
        $actual$
        SELECT s.service_zone_name, count(*)
        FROM dw.dim_zone AS z
        JOIN dw.dim_service_zone AS s ON s.service_zone_id = z.service_zone_id
        GROUP BY s.service_zone_name
        $actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'Manhattan holds 14 Boro Zone and 55 Yellow Zone zones',
        $expected$VALUES ('Boro Zone', 14), ('Yellow Zone', 55)$expected$,
        $actual$
        SELECT s.service_zone_name, count(*)
        FROM dw.dim_zone AS z
        JOIN dw.dim_borough AS b ON b.borough_id = z.borough_id
        JOIN dw.dim_service_zone AS s ON s.service_zone_id = z.service_zone_id
        WHERE b.borough_name = 'Manhattan'
        GROUP BY s.service_zone_name
        $actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'Boro Zone spans five boroughs',
        $expected$
        VALUES ('Bronx'), ('Brooklyn'), ('Manhattan'), ('Queens'), ('Staten Island')
        $expected$,
        $actual$
        SELECT DISTINCT b.borough_name
        FROM dw.dim_zone AS z
        JOIN dw.dim_borough AS b ON b.borough_id = z.borough_id
        JOIN dw.dim_service_zone AS s ON s.service_zone_id = z.service_zone_id
        WHERE s.service_zone_name = 'Boro Zone'
        $actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'zone names are not unique',
        $expected$
        VALUES
            (56, 'Corona'), (57, 'Corona'),
            (103, 'Governor''s Island/Ellis Island/Liberty Island'),
            (104, 'Governor''s Island/Ellis Island/Liberty Island'),
            (105, 'Governor''s Island/Ellis Island/Liberty Island')
        $expected$,
        $actual$
        SELECT location_id, zone_name
        FROM dw.dim_zone
        WHERE zone_name IN (
            SELECT zone_name FROM dw.dim_zone GROUP BY zone_name HAVING count(*) > 1
        )
        $actual$
    );

    PERFORM pg_temp.assert_true(
        'dim_date holds the 92 days from 2026-05-01 to 2026-07-31',
        (
            SELECT count(*) = 92
                AND min(full_date) = date '2026-05-01'
                AND max(full_date) = date '2026-07-31'
                AND min(date_key) = 20260501
                AND max(date_key) = 20260731
            FROM dw.dim_date
        )
    );

    PERFORM pg_temp.assert_same_rows(
        'days per month of the calendar',
        $expected$VALUES ('2026-05', 31), ('2026-06', 30), ('2026-07', 31)$expected$,
        $actual$SELECT year_month, count(*) FROM dw.dim_date GROUP BY year_month$actual$
    );

    PERFORM pg_temp.assert_true(
        'the calendar holds 26 weekend days',
        (SELECT count(*) = 26 FROM dw.dim_date WHERE is_weekend)
    );

    PERFORM pg_temp.assert_same_rows(
        'ISO days and English names of known dates',
        $expected$
        VALUES
            (20260501, 5, 'Friday', false),
            (20260531, 7, 'Sunday', true),
            (20260601, 1, 'Monday', false),
            (20260715, 3, 'Wednesday', false),
            (20260731, 5, 'Friday', false)
        $expected$,
        $actual$
        SELECT date_key, iso_day_of_week::integer, day_name, is_weekend
        FROM dw.dim_date
        WHERE date_key IN (20260501, 20260531, 20260601, 20260715, 20260731)
        $actual$
    );
END;
$test$;

SELECT format('reference_data_test.sql: %s checks passed', count(*)) FROM test_check;
