-- Creates the snowflake warehouse of docs/dimensional-model.md in the schema dw.
-- Run it before insertion.sql. A second run changes nothing, and no statement drops or
-- empties a table, so the script is safe on a loaded warehouse.

BEGIN;

CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_borough (
    borough_id smallint NOT NULL,
    borough_name text NOT NULL,
    CONSTRAINT pk_dim_borough PRIMARY KEY (borough_id),
    CONSTRAINT uq_dim_borough_borough_name UNIQUE (borough_name)
);

CREATE TABLE IF NOT EXISTS dw.dim_service_zone (
    service_zone_id smallint NOT NULL,
    service_zone_name text NOT NULL,
    CONSTRAINT pk_dim_service_zone PRIMARY KEY (service_zone_id),
    CONSTRAINT uq_dim_service_zone_service_zone_name UNIQUE (service_zone_name)
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key integer NOT NULL,
    full_date date NOT NULL,
    year_month text NOT NULL,
    iso_day_of_week smallint NOT NULL,
    day_name text NOT NULL,
    is_weekend boolean NOT NULL,
    CONSTRAINT pk_dim_date PRIMARY KEY (date_key),
    CONSTRAINT uq_dim_date_full_date UNIQUE (full_date),
    CONSTRAINT ck_dim_date_date_key_value CHECK (
        date_key = extract(year FROM full_date) * 10000
            + extract(month FROM full_date) * 100
            + extract(day FROM full_date)
    ),
    CONSTRAINT ck_dim_date_year_month_value CHECK (
        year_month = extract(year FROM full_date)::integer::text
            || '-' || lpad(extract(month FROM full_date)::integer::text, 2, '0')
    ),
    CONSTRAINT ck_dim_date_iso_day_of_week_range CHECK (iso_day_of_week BETWEEN 1 AND 7),
    CONSTRAINT ck_dim_date_iso_day_of_week_value CHECK (
        iso_day_of_week = extract(isodow FROM full_date)
    ),
    CONSTRAINT ck_dim_date_day_name_value CHECK (
        day_name = (ARRAY['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday',
            'Sunday'])[iso_day_of_week]
    ),
    CONSTRAINT ck_dim_date_is_weekend_value CHECK (is_weekend = (iso_day_of_week IN (6, 7)))
);

CREATE TABLE IF NOT EXISTS dw.dim_zone (
    location_id integer NOT NULL,
    zone_name text NOT NULL,
    borough_id smallint NOT NULL,
    service_zone_id smallint NOT NULL,
    is_geographic boolean NOT NULL,
    CONSTRAINT pk_dim_zone PRIMARY KEY (location_id),
    CONSTRAINT fk_dim_zone_borough_id FOREIGN KEY (borough_id)
        REFERENCES dw.dim_borough (borough_id),
    CONSTRAINT fk_dim_zone_service_zone_id FOREIGN KEY (service_zone_id)
        REFERENCES dw.dim_service_zone (service_zone_id)
);

CREATE TABLE IF NOT EXISTS dw.dim_vendor (
    vendor_id integer NOT NULL,
    vendor_name text NOT NULL,
    CONSTRAINT pk_dim_vendor PRIMARY KEY (vendor_id)
);

CREATE TABLE IF NOT EXISTS dw.dim_ratecode (
    ratecode_id bigint NOT NULL,
    ratecode_name text NOT NULL,
    CONSTRAINT pk_dim_ratecode PRIMARY KEY (ratecode_id)
);

CREATE TABLE IF NOT EXISTS dw.dim_payment_type (
    payment_type bigint NOT NULL,
    payment_type_name text NOT NULL,
    CONSTRAINT pk_dim_payment_type PRIMARY KEY (payment_type)
);

CREATE TABLE IF NOT EXISTS dw.dim_store_and_fwd (
    store_and_fwd_flag text NOT NULL,
    store_and_fwd_name text NOT NULL,
    CONSTRAINT pk_dim_store_and_fwd PRIMARY KEY (store_and_fwd_flag)
);

-- Each coded column has an _unrecognized companion without a foreign key. The _pair check
-- allows at most one of the two to hold a value. The _flag check ties the companion to the
-- contract flag that governs it.
CREATE TABLE IF NOT EXISTS dw.fact_trip (
    trip_id bigint GENERATED ALWAYS AS IDENTITY,
    vendor_id integer,
    vendor_id_unrecognized integer,
    tpep_pickup_datetime timestamp,
    pickup_date_key integer,
    pickup_hour smallint,
    tpep_dropoff_datetime timestamp,
    passenger_count bigint,
    trip_distance double precision,
    ratecode_id bigint,
    ratecode_id_unrecognized bigint,
    store_and_fwd_flag text,
    store_and_fwd_flag_unrecognized text,
    pu_location_id integer,
    pu_location_id_unrecognized integer,
    do_location_id integer,
    do_location_id_unrecognized integer,
    payment_type bigint,
    payment_type_unrecognized bigint,
    fare_amount numeric(12, 2),
    extra numeric(12, 2),
    mta_tax numeric(12, 2),
    tip_amount numeric(12, 2),
    tolls_amount numeric(12, 2),
    improvement_surcharge numeric(12, 2),
    total_amount numeric(12, 2),
    congestion_surcharge numeric(12, 2),
    airport_fee numeric(12, 2),
    cbd_congestion_fee numeric(12, 2),
    request_source text,
    trip_duration_seconds double precision,
    quality_flags text[] NOT NULL,
    source_month text NOT NULL,
    CONSTRAINT pk_fact_trip PRIMARY KEY (trip_id),
    CONSTRAINT fk_fact_trip_vendor_id FOREIGN KEY (vendor_id)
        REFERENCES dw.dim_vendor (vendor_id),
    CONSTRAINT fk_fact_trip_pickup_date_key FOREIGN KEY (pickup_date_key)
        REFERENCES dw.dim_date (date_key),
    CONSTRAINT fk_fact_trip_ratecode_id FOREIGN KEY (ratecode_id)
        REFERENCES dw.dim_ratecode (ratecode_id),
    CONSTRAINT fk_fact_trip_store_and_fwd_flag FOREIGN KEY (store_and_fwd_flag)
        REFERENCES dw.dim_store_and_fwd (store_and_fwd_flag),
    CONSTRAINT fk_fact_trip_pu_location_id FOREIGN KEY (pu_location_id)
        REFERENCES dw.dim_zone (location_id),
    CONSTRAINT fk_fact_trip_do_location_id FOREIGN KEY (do_location_id)
        REFERENCES dw.dim_zone (location_id),
    CONSTRAINT fk_fact_trip_payment_type FOREIGN KEY (payment_type)
        REFERENCES dw.dim_payment_type (payment_type),
    CONSTRAINT ck_fact_trip_pickup_hour_range CHECK (pickup_hour BETWEEN 0 AND 23),
    CONSTRAINT ck_fact_trip_pickup_hour_value CHECK (
        (pickup_hour IS NULL) = (tpep_pickup_datetime IS NULL)
        AND (pickup_hour IS NULL OR pickup_hour = extract(hour FROM tpep_pickup_datetime))
    ),
    CONSTRAINT ck_fact_trip_pickup_date_key_value CHECK (
        pickup_date_key IS NULL
        OR (
            tpep_pickup_datetime IS NOT NULL
            AND pickup_date_key = extract(year FROM tpep_pickup_datetime) * 10000
                + extract(month FROM tpep_pickup_datetime) * 100
                + extract(day FROM tpep_pickup_datetime)
        )
    ),
    CONSTRAINT ck_fact_trip_passenger_count_range CHECK (passenger_count >= 0),
    -- NaN sorts above every number in PostgreSQL, so >= 0 alone would accept it.
    CONSTRAINT ck_fact_trip_trip_distance_range CHECK (
        trip_distance >= 0 AND trip_distance < 'Infinity'
    ),
    CONSTRAINT ck_fact_trip_trip_duration_seconds_range CHECK (
        trip_duration_seconds >= 0 AND trip_duration_seconds < 'Infinity'
    ),
    -- NULL <> ALL (quality_flags) is never false, so array_position finds NULL elements.
    CONSTRAINT ck_fact_trip_quality_flags_elements CHECK (
        array_position(quality_flags, NULL) IS NULL
    ),
    CONSTRAINT ck_fact_trip_source_month_format CHECK (
        source_month ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'
    ),
    CONSTRAINT ck_fact_trip_vendor_id_pair CHECK (
        num_nonnulls(vendor_id, vendor_id_unrecognized) <= 1
    ),
    CONSTRAINT ck_fact_trip_vendor_id_flag CHECK (
        (vendor_id_unrecognized IS NOT NULL)
            = (quality_flags @> ARRAY['unrecognized_code:VendorID'])
    ),
    CONSTRAINT ck_fact_trip_ratecode_id_pair CHECK (
        num_nonnulls(ratecode_id, ratecode_id_unrecognized) <= 1
    ),
    CONSTRAINT ck_fact_trip_ratecode_id_flag CHECK (
        (ratecode_id_unrecognized IS NOT NULL)
            = (quality_flags @> ARRAY['unrecognized_code:RatecodeID'])
    ),
    CONSTRAINT ck_fact_trip_store_and_fwd_flag_pair CHECK (
        num_nonnulls(store_and_fwd_flag, store_and_fwd_flag_unrecognized) <= 1
    ),
    CONSTRAINT ck_fact_trip_store_and_fwd_flag_flag CHECK (
        (store_and_fwd_flag_unrecognized IS NOT NULL)
            = (quality_flags @> ARRAY['unrecognized_code:store_and_fwd_flag'])
    ),
    CONSTRAINT ck_fact_trip_pu_location_id_pair CHECK (
        num_nonnulls(pu_location_id, pu_location_id_unrecognized) <= 1
    ),
    CONSTRAINT ck_fact_trip_pu_location_id_flag CHECK (
        (pu_location_id_unrecognized IS NOT NULL)
            = (quality_flags @> ARRAY['unrecognized_zone:PULocationID'])
    ),
    CONSTRAINT ck_fact_trip_do_location_id_pair CHECK (
        num_nonnulls(do_location_id, do_location_id_unrecognized) <= 1
    ),
    CONSTRAINT ck_fact_trip_do_location_id_flag CHECK (
        (do_location_id_unrecognized IS NOT NULL)
            = (quality_flags @> ARRAY['unrecognized_zone:DOLocationID'])
    ),
    CONSTRAINT ck_fact_trip_payment_type_pair CHECK (
        num_nonnulls(payment_type, payment_type_unrecognized) <= 1
    ),
    CONSTRAINT ck_fact_trip_payment_type_flag CHECK (
        (payment_type_unrecognized IS NOT NULL)
            = (quality_flags @> ARRAY['unrecognized_code:payment_type'])
    )
);

-- Branch 2 replaces a month by deleting the rows of its source_month before inserting them again.
CREATE INDEX IF NOT EXISTS ix_fact_trip_source_month ON dw.fact_trip (source_month);

COMMIT;
