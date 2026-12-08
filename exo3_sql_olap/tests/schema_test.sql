-- Compares the catalog of the schema dw with the logical schema of docs/dimensional-model.md:
-- tables, column order, types, nullability, named constraints, and indexes.

DO $test$
BEGIN
    PERFORM pg_temp.assert_same_rows(
        'tables and columns of dw follow the logical schema',
        $expected$
        VALUES
            ('dim_borough', 1, 'borough_id', 'smallint', true),
            ('dim_borough', 2, 'borough_name', 'text', true),
            ('dim_service_zone', 1, 'service_zone_id', 'smallint', true),
            ('dim_service_zone', 2, 'service_zone_name', 'text', true),
            ('dim_date', 1, 'date_key', 'integer', true),
            ('dim_date', 2, 'full_date', 'date', true),
            ('dim_date', 3, 'year_month', 'text', true),
            ('dim_date', 4, 'iso_day_of_week', 'smallint', true),
            ('dim_date', 5, 'day_name', 'text', true),
            ('dim_date', 6, 'is_weekend', 'boolean', true),
            ('dim_zone', 1, 'location_id', 'integer', true),
            ('dim_zone', 2, 'zone_name', 'text', true),
            ('dim_zone', 3, 'borough_id', 'smallint', true),
            ('dim_zone', 4, 'service_zone_id', 'smallint', true),
            ('dim_zone', 5, 'is_geographic', 'boolean', true),
            ('dim_vendor', 1, 'vendor_id', 'integer', true),
            ('dim_vendor', 2, 'vendor_name', 'text', true),
            ('dim_ratecode', 1, 'ratecode_id', 'bigint', true),
            ('dim_ratecode', 2, 'ratecode_name', 'text', true),
            ('dim_payment_type', 1, 'payment_type', 'bigint', true),
            ('dim_payment_type', 2, 'payment_type_name', 'text', true),
            ('dim_store_and_fwd', 1, 'store_and_fwd_flag', 'text', true),
            ('dim_store_and_fwd', 2, 'store_and_fwd_name', 'text', true),
            ('fact_trip', 1, 'trip_id', 'bigint', true),
            ('fact_trip', 2, 'vendor_id', 'integer', false),
            ('fact_trip', 3, 'vendor_id_unrecognized', 'integer', false),
            ('fact_trip', 4, 'tpep_pickup_datetime', 'timestamp without time zone', false),
            ('fact_trip', 5, 'pickup_date_key', 'integer', false),
            ('fact_trip', 6, 'pickup_hour', 'smallint', false),
            ('fact_trip', 7, 'tpep_dropoff_datetime', 'timestamp without time zone', false),
            ('fact_trip', 8, 'passenger_count', 'bigint', false),
            ('fact_trip', 9, 'trip_distance', 'double precision', false),
            ('fact_trip', 10, 'ratecode_id', 'bigint', false),
            ('fact_trip', 11, 'ratecode_id_unrecognized', 'bigint', false),
            ('fact_trip', 12, 'store_and_fwd_flag', 'text', false),
            ('fact_trip', 13, 'store_and_fwd_flag_unrecognized', 'text', false),
            ('fact_trip', 14, 'pu_location_id', 'integer', false),
            ('fact_trip', 15, 'pu_location_id_unrecognized', 'integer', false),
            ('fact_trip', 16, 'do_location_id', 'integer', false),
            ('fact_trip', 17, 'do_location_id_unrecognized', 'integer', false),
            ('fact_trip', 18, 'payment_type', 'bigint', false),
            ('fact_trip', 19, 'payment_type_unrecognized', 'bigint', false),
            ('fact_trip', 20, 'fare_amount', 'numeric(12,2)', false),
            ('fact_trip', 21, 'extra', 'numeric(12,2)', false),
            ('fact_trip', 22, 'mta_tax', 'numeric(12,2)', false),
            ('fact_trip', 23, 'tip_amount', 'numeric(12,2)', false),
            ('fact_trip', 24, 'tolls_amount', 'numeric(12,2)', false),
            ('fact_trip', 25, 'improvement_surcharge', 'numeric(12,2)', false),
            ('fact_trip', 26, 'total_amount', 'numeric(12,2)', false),
            ('fact_trip', 27, 'congestion_surcharge', 'numeric(12,2)', false),
            ('fact_trip', 28, 'airport_fee', 'numeric(12,2)', false),
            ('fact_trip', 29, 'cbd_congestion_fee', 'numeric(12,2)', false),
            ('fact_trip', 30, 'request_source', 'text', false),
            ('fact_trip', 31, 'trip_duration_seconds', 'double precision', false),
            ('fact_trip', 32, 'quality_flags', 'text[]', true),
            ('fact_trip', 33, 'source_month', 'text', true)
        $expected$,
        $actual$
        SELECT
            c.relname::text,
            row_number() OVER (PARTITION BY c.relname ORDER BY a.attnum)::integer,
            a.attname::text,
            format_type(a.atttypid, a.atttypmod),
            a.attnotnull
        FROM pg_attribute AS a
        JOIN pg_class AS c ON c.oid = a.attrelid
        JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = 'dw' AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
        $actual$
    );

    PERFORM pg_temp.assert_true(
        'trip_id is an identity generated always by PostgreSQL',
        (
            SELECT a.attidentity = 'a'
            FROM pg_attribute AS a
            WHERE a.attrelid = 'dw.fact_trip'::regclass AND a.attname = 'trip_id'
        )
    );

    PERFORM pg_temp.assert_same_rows(
        'named primary key, unique, foreign key, and check constraints',
        $expected$
        VALUES
            ('dim_borough', 'pk_dim_borough', 'p', 'borough_id', NULL, NULL),
            ('dim_borough', 'uq_dim_borough_borough_name', 'u', 'borough_name', NULL, NULL),
            ('dim_service_zone', 'pk_dim_service_zone', 'p', 'service_zone_id', NULL, NULL),
            ('dim_service_zone', 'uq_dim_service_zone_service_zone_name', 'u', 'service_zone_name',
                NULL, NULL),
            ('dim_date', 'pk_dim_date', 'p', 'date_key', NULL, NULL),
            ('dim_date', 'uq_dim_date_full_date', 'u', 'full_date', NULL, NULL),
            ('dim_date', 'ck_dim_date_date_key_value', 'c', NULL, NULL, NULL),
            ('dim_date', 'ck_dim_date_year_month_value', 'c', NULL, NULL, NULL),
            ('dim_date', 'ck_dim_date_iso_day_of_week_range', 'c', NULL, NULL, NULL),
            ('dim_date', 'ck_dim_date_iso_day_of_week_value', 'c', NULL, NULL, NULL),
            ('dim_date', 'ck_dim_date_day_name_value', 'c', NULL, NULL, NULL),
            ('dim_date', 'ck_dim_date_is_weekend_value', 'c', NULL, NULL, NULL),
            ('dim_zone', 'pk_dim_zone', 'p', 'location_id', NULL, NULL),
            ('dim_zone', 'fk_dim_zone_borough_id', 'f', 'borough_id', 'dim_borough', 'borough_id'),
            ('dim_zone', 'fk_dim_zone_service_zone_id', 'f', 'service_zone_id', 'dim_service_zone',
                'service_zone_id'),
            ('dim_vendor', 'pk_dim_vendor', 'p', 'vendor_id', NULL, NULL),
            ('dim_ratecode', 'pk_dim_ratecode', 'p', 'ratecode_id', NULL, NULL),
            ('dim_payment_type', 'pk_dim_payment_type', 'p', 'payment_type', NULL, NULL),
            ('dim_store_and_fwd', 'pk_dim_store_and_fwd', 'p', 'store_and_fwd_flag', NULL, NULL),
            ('fact_trip', 'pk_fact_trip', 'p', 'trip_id', NULL, NULL),
            ('fact_trip', 'fk_fact_trip_vendor_id', 'f', 'vendor_id', 'dim_vendor', 'vendor_id'),
            ('fact_trip', 'fk_fact_trip_pickup_date_key', 'f', 'pickup_date_key', 'dim_date',
                'date_key'),
            ('fact_trip', 'fk_fact_trip_ratecode_id', 'f', 'ratecode_id', 'dim_ratecode',
                'ratecode_id'),
            ('fact_trip', 'fk_fact_trip_store_and_fwd_flag', 'f', 'store_and_fwd_flag',
                'dim_store_and_fwd', 'store_and_fwd_flag'),
            ('fact_trip', 'fk_fact_trip_pu_location_id', 'f', 'pu_location_id', 'dim_zone',
                'location_id'),
            ('fact_trip', 'fk_fact_trip_do_location_id', 'f', 'do_location_id', 'dim_zone',
                'location_id'),
            ('fact_trip', 'fk_fact_trip_payment_type', 'f', 'payment_type', 'dim_payment_type',
                'payment_type'),
            ('fact_trip', 'ck_fact_trip_pickup_hour_range', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_pickup_hour_value', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_pickup_date_key_value', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_passenger_count_range', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_trip_distance_range', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_trip_duration_seconds_range', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_quality_flags_elements', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_source_month_format', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_vendor_id_pair', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_vendor_id_flag', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_ratecode_id_pair', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_ratecode_id_flag', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_store_and_fwd_flag_pair', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_store_and_fwd_flag_flag', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_pu_location_id_pair', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_pu_location_id_flag', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_do_location_id_pair', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_do_location_id_flag', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_payment_type_pair', 'c', NULL, NULL, NULL),
            ('fact_trip', 'ck_fact_trip_payment_type_flag', 'c', NULL, NULL, NULL)
        $expected$,
        $actual$
        SELECT
            c.relname::text,
            k.conname::text,
            k.contype::text,
            CASE WHEN k.contype <> 'c' THEN (
                SELECT string_agg(a.attname, ',' ORDER BY key.position)
                FROM unnest(k.conkey) WITH ORDINALITY AS key (attnum, position)
                JOIN pg_attribute AS a ON a.attrelid = k.conrelid AND a.attnum = key.attnum
            ) END,
            referenced.relname::text,
            (
                SELECT string_agg(a.attname, ',' ORDER BY key.position)
                FROM unnest(k.confkey) WITH ORDINALITY AS key (attnum, position)
                JOIN pg_attribute AS a ON a.attrelid = k.confrelid AND a.attnum = key.attnum
            )
        FROM pg_constraint AS k
        JOIN pg_class AS c ON c.oid = k.conrelid
        JOIN pg_namespace AS n ON n.oid = c.relnamespace
        LEFT JOIN pg_class AS referenced ON referenced.oid = k.confrelid
        WHERE n.nspname = 'dw' AND k.contype <> 'n'
        $actual$
    );

    PERFORM pg_temp.assert_same_rows(
        'the only index outside the constraints is the source_month index of fact_trip',
        $expected$
        VALUES (
            'ix_fact_trip_source_month',
            'CREATE INDEX ix_fact_trip_source_month ON dw.fact_trip USING btree (source_month)'
        )
        $expected$,
        $actual$
        SELECT ic.relname::text, pg_get_indexdef(i.indexrelid)
        FROM pg_index AS i
        JOIN pg_class AS ic ON ic.oid = i.indexrelid
        JOIN pg_class AS c ON c.oid = i.indrelid
        JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = 'dw'
            AND NOT EXISTS (SELECT 1 FROM pg_constraint AS k WHERE k.conindid = i.indexrelid)
        $actual$
    );
END;
$test$;

SELECT format('schema_test.sql: %s checks passed', count(*)) FROM test_check;
