-- Prepares a loaded warehouse before insertion.sql runs again: one trip row, a day and a zone
-- removed, and one renamed member. replay_verify.sql checks the result.

BEGIN;

INSERT INTO dw.fact_trip (
    vendor_id, tpep_pickup_datetime, pickup_date_key, pickup_hour, tpep_dropoff_datetime,
    ratecode_id, store_and_fwd_flag, pu_location_id, do_location_id, payment_type,
    total_amount, trip_duration_seconds, quality_flags, source_month
)
VALUES (
    2, '2026-05-01 00:27:19', 20260501, 0, '2026-05-01 00:50:08',
    2, 'N', 132, 170, 1,
    100.65, 1369, '{}', '2026-05'
);

CREATE TABLE public.fact_trip_before_replay AS SELECT * FROM dw.fact_trip;

DELETE FROM dw.dim_date WHERE date_key = 20260715;
DELETE FROM dw.dim_zone WHERE location_id = 200;
UPDATE dw.dim_vendor SET vendor_name = 'Renamed before the replay' WHERE vendor_id = 1;

COMMIT;
