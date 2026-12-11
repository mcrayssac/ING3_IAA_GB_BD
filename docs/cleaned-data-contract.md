# Cleaned Data Contract

This contract defines the validated yellow taxi row shared by both branches of the
`exo2_data_ingestion` Spark job. It fixes the published columns, the checks applied to
each source row, and the fate of rows that fail them. This is **version 1**, the output
of roadmap task M3.1. It covers the May, June, and July 2026 files.

[![Cleaning contract flow. The three monthly yellow taxi files and the pinned reference snapshot feed one shared validation made of month-level checks, field checks, and a row decision. Accepted rows go to cleaned Parquet partitioned by source month and to the PostgreSQL warehouse. Rejected rows go to quarantine with their reasons. Rows read equal accepted rows plus rejected rows.](diagrams/m3-1-cleaning-contract.svg)](diagrams/m3-1-cleaning-contract.svg)

[Editable Excalidraw source](diagrams/m3-1-cleaning-contract.excalidraw).

M3.2 implements the validation once. M3.3 writes the accepted rows as cleaned Parquet, and
M4.3 loads the same accepted rows into PostgreSQL. Neither branch reads the output of the
other. The exploration in `exo4_dashboard` and the training in `exo5_ml_prediction_service`
read the cleaned Parquet through [interface I9](architecture.md#interfaces).

## Inputs and Month-Level Blocks

The job reads the unchanged monthly files from `nyc_raw/` and the zone lookup of reference
snapshot `20260919T204934Z`. The [source catalog](data-sources.md) records their checksums
and the TLC dictionary that gives each field its meaning.

Two source schemas are accepted:

| Variant | Months | Columns |
|---|---|---|
| A | 2026-05 | The 20 columns [common to all three files](data-sources.md#verified-local-downloads--m22) |
| B | 2026-06, 2026-07 | The columns of variant A, then `request_source` (string) |

Each listed month must match its own variant. A June or July file without `request_source`
is therefore blocked, and so is a May file with it.

Some failures make a whole month unreliable. The month is then blocked before either branch
writes, and it stays blocked until the cause is fixed or this contract is updated. A month
is blocked in these cases:

- The set of column names and the Spark type of each column differ from the variant that the
    table lists for the month. The types are those of the
    [source catalog](data-sources.md#verified-local-downloads--m22).
    Names are compared with their case, although Spark resolves names without case by default,
    so a file with `airport_fee` in place of `Airport_fee` is blocked.
- The zone lookup is missing, or its SHA-256 differs from
    `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed`.
- A `LocationID` occurs more than once in the lookup, which could multiply trips and receipts.

A blocked schema is reviewed against the TLC dictionary before the month runs again. If the
meaning of every published field is unchanged, for example when `total_amount` includes no new
fee, the review records the schema as a new variant in the table above. A column added after
version 1 stays in the raw file and enters neither version 1 output. Otherwise the change
requires a new contract version. A NULL inside an existing column is not a schema change.

## Published Row

Types are Spark logical types. Every field may be NULL except `quality_flags` and
`source_month`, which never are. This guarantees values, not schema nullability: Spark reads
every Parquet column back as nullable, and `source_month` exists only in the partition path.
Names follow the TLC dictionary, so `Airport_fee` is the only renamed field.
Rows and grouped names follow the published column order.

| Source field | Published field | Type | Unit or domain | Rule |
|---|---|---|---|---|
| `VendorID` | Same name | int | Documented codes 1, 2, 6, 7 | Kept, flagged when undocumented |
| `tpep_pickup_datetime`, `tpep_dropoff_datetime` | Same names | timestamp_ntz | New York wall clock, microseconds | Kept, never converted |
| `passenger_count` | Same name | long | Passengers, 0 or more | NULL when negative |
| `trip_distance` | Same name | double | Miles, 0 or more | NULL when negative or nonfinite |
| `RatecodeID` | Same name | long | Documented codes 1 to 6, 99 | Kept, flagged when undocumented |
| `store_and_fwd_flag` | Same name | string | Documented values `Y`, `N` | Kept, flagged when undocumented |
| `PULocationID`, `DOLocationID` | Same names | int | `LocationID` of the lookup | Kept, flagged when unmatched |
| `payment_type` | Same name | long | Documented codes 0 to 6 | Kept, flagged when undocumented |
| `fare_amount`, `extra`, `mta_tax` | Same names | decimal(12,2) | US dollars, signed | [Money rule](#money) |
| `tip_amount` | Same name | decimal(12,2) | US dollars, signed | Money rule, cash tips excluded by TLC |
| `tolls_amount`, `improvement_surcharge` | Same names | decimal(12,2) | US dollars, signed | Money rule |
| `total_amount` | Same name | decimal(12,2) | US dollars, signed | Money rule, reported total, cash tips excluded by TLC |
| `congestion_surcharge` | Same name | decimal(12,2) | US dollars, signed | Money rule |
| `Airport_fee` | `airport_fee` | decimal(12,2) | US dollars, signed | Money rule, renamed |
| `cbd_congestion_fee` | Same name | decimal(12,2) | US dollars, signed | Money rule |
| `request_source` | Same name | string | Open vocabulary | Kept, NULL for every variant A row |
| Derived | `trip_duration_seconds` | double | Elapsed seconds, 0 or more | [Duration rule](#time-and-duration) |
| Derived | `quality_flags` | array\<string\>, never NULL | [Flag identifiers](#quality-flags) | Sorted in code-point order, distinct, may be empty |
| Source filename | `source_month` | string, never NULL | `YYYY-MM` | Partition column |

## Field Rules

Each check affects only its own field. An unusable value never discards the rest of the
trip, and the original value remains in the raw file.

### Missing Values and Zeros

A value that the source did not supply is published as NULL. It is never replaced by a zero,
an "unknown" code, or a value deduced from other fields. A recorded zero is a value and stays
zero. Flex Fare trips (`payment_type` = 0) are a quarter of the rows and have no
`passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, or
`airport_fee`. They are kept with these five NULLs.

Strings are preserved exactly, without trimming or case folding. An empty string is a value,
so an empty `store_and_fwd_flag` is an unrecognized code.

### Money

The source stores amounts as doubles, which cannot represent most cents exactly. An amount is
cent-representable when the shortest decimal text that reads back as the same double has at
most two fractional digits. Within the range of the type, it then converts exactly to
`decimal(12,2)` with its sign. An amount such as 12.345 is published as NULL with a `subcent`
flag, because rounding it would invent a charge that the source did not report. A NaN or
infinite amount is published as NULL with a `nonfinite` flag.

The type holds absolute amounts up to 9,999,999,999.99. A finite amount beyond that range is
published as NULL with an `out_of_range` flag. If it also has a fraction of a cent, it carries
both flags. The largest absolute amount in the three files is 7,053.50.

`total_amount` is the total reported by the source. It is neither rebuilt from its components
when it is missing nor corrected when their sum differs. Such differences occur in 18% of the
rows with all nine components, and their cause is not established. A valid total remains usable
when a component is not. A negative amount is kept, and it does not prove a refund by itself.

### Distance and Passenger Count

A negative or nonfinite distance and a negative passenger count are published as NULL with a
flag. The `negative` flag covers finite values only, so minus infinity is `nonfinite`.

Large positive values are kept, because TLC gives no maximum. A distance above 1,000 miles
receives a review flag. This marker comes from profiling, is not a TLC limit, and never nulls a
value or rejects a row. Version 1 has no marker for `passenger_count`, whose largest value in
the three files is 9.

### Codes and Zones

`VendorID`, `RatecodeID`, `payment_type`, and `store_and_fwd_flag` are compared with the
[dictionary codes](data-sources.md#yellow-taxi-dictionary). A documented code is valid even
when it means "unknown", as `RatecodeID` 99 does. An undocumented code keeps its value and
receives a flag. `request_source` has no documented list, so its codes are kept without a
meaning and never flagged.

Pickup and drop-off zones are checked independently against the
[zone lookup](data-sources.md#taxi-zone-lookup). An unmatched key keeps its value and receives
a flag. A missing key stays NULL, which marks it as not supplied. Zones 264 (Unknown) and 265
(Outside of NYC) are official rows of the lookup. They match like any other zone and never
replace a missing or unmatched key. They are not geographic zones and have no zone boundary.

### Time and Duration

The source timestamps are New York wall-clock times without an offset. They are published as
recorded. The `America/New_York` time zone serves only to find the instant behind each one and
measure the time elapsed between them.

A time in the repeated autumn hour, from 01:00 inclusive to 02:00 exclusive, matches two
instants. A time in the skipped spring hour, from 02:00 inclusive to 03:00 exclusive, matches
none. The Java rules of `America/New_York` give these times two valid offsets and no valid
offset. The recorded value is kept with a flag. No offset is chosen and the time is not shifted,
although Spark's `convert_timezone` silently resolves both cases. May, June, and July 2026
contain no clock change.

`trip_duration_seconds` follows these rules:

- It is NULL when an endpoint is missing, ambiguous, or nonexistent.
- It is NULL when both instants are unique and the drop-off precedes the pickup. The
    `dropoff_before_pickup` flag gives the reason, and the endpoints are never swapped.
- It is zero when both endpoints are the same unique instant.
- Otherwise it is the elapsed time, even across a clock change.

A missing pickup is never inferred from the drop-off or the source month. A pickup outside the
source month is kept and flagged, and the trip stays in the partition of its file.

## Quality Flags

A flag records what the published values alone would not explain. A NULL source value raises
none, so a source field that is NULL without its own flag was not supplied. A missing endpoint
also leaves the duration NULL without a flag. Zeros and negative amounts carry no flag. Flags use
published field names, and their identifiers are stable.

| Flag | Raised when | Effect |
|---|---|---|
| `nonfinite:<field>` | One of the ten amounts or `trip_distance` is NaN or infinite | Field NULL |
| `subcent:<field>` | One of the ten amounts is finite and not cent-representable | Field NULL |
| `out_of_range:<field>` | One of the ten amounts is finite and its absolute value exceeds 9,999,999,999.99 | Field NULL |
| `negative:trip_distance`, `negative:passenger_count` | The measurement is below zero | Field NULL |
| `unrecognized_code:<field>` | `VendorID` is not 1, 2, 6, or 7, `RatecodeID` is not 1 to 6 or 99, `payment_type` is not 0 to 6, or `store_and_fwd_flag` is not `Y` or `N` | Value kept |
| `unrecognized_zone:PULocationID`, `unrecognized_zone:DOLocationID` | The key is not in the lookup | Value kept |
| `dropoff_before_pickup` | Both instants are unique and the drop-off comes first | Timestamps kept, duration NULL |
| `ambiguous_local_time:tpep_pickup_datetime`, `ambiguous_local_time:tpep_dropoff_datetime` | The time falls in the repeated autumn hour | Timestamp kept, duration NULL |
| `nonexistent_local_time:tpep_pickup_datetime`, `nonexistent_local_time:tpep_dropoff_datetime` | The time falls in the skipped spring hour | Timestamp kept, duration NULL |
| `pickup_outside_source_month` | The pickup wall-clock month differs from `source_month` | Informative, partition unchanged |
| `above_review_marker:trip_distance` | The published distance is above 1,000 miles | Informative, value kept |
| `no_usable_trip_information` | The row is rejected | Quarantine only |

## Row Outcome

The row decision comes after the field checks. A row is accepted when at least one of these
remains:

- a non-null pickup or drop-off timestamp
- a pickup or drop-off zone key present in the lookup, including 264 and 265
- a non-null `trip_distance` or `passenger_count`
- a non-null monetary amount

One is enough, because a partial trip still supports some indicators. A row holding only a
`total_amount` of 18.50 counts in receipts, although it cannot be placed on a date or in a zone.
`source_month`, `VendorID`, `request_source`, `RatecodeID`, `payment_type`, and
`store_and_fwd_flag` do not qualify, since they describe a record without showing that a trip
took place.

Any other row is rejected and kept in quarantine, outside both business outputs. A quarantined
row holds the source columns with their source values and types, `source_month`, and
`rejection_reasons` (array\<string\>, never NULL). The reasons are every flag raised on the row
plus `no_usable_trip_information`, sorted in code-point order and distinct like `quality_flags`.
M3.2 writes the quarantine.

For each source month, rows read equal rows accepted plus rows rejected. A rejected row counts
once, whatever its number of reasons, and a flag never removes a row. The validation summary of
each month holds these three counts, the count of each flag, and the coverage of each field by
`payment_type`. It also records the contract version, the lookup snapshot, and the source schema
variant, which separates a column absent from the May file from a NULL in an existing column.
Its key is `nyc_metadata/tlc/validation/v1/source_month=YYYY-MM/summary.json`, and the
[validation guide](../exo2_data_ingestion/README.md#validation-summary) describes its format.

## Layout and Replay

```text
s3a://nyc-taxi/nyc_cleaned/yellow_tripdata/source_month=YYYY-MM/
s3a://nyc-taxi/nyc_quarantine/yellow_tripdata/source_month=YYYY-MM/
```

`source_month` comes from the source filename, so each partition corresponds to exactly one raw
file. Replaying a month replaces its quarantine partition, including when the new run rejects no
row. With `--publish-cleaned`, it also replaces the cleaned partition. Other months do not change.
M4.3 defines how the warehouse reloads a month.

A verified cleaned partition has a publication receipt at
`nyc_metadata/tlc/cleaned/v1/source_month=YYYY-MM/publication.json`. A cleaned month is usable
only when this receipt and the validation summary both exist and agree, and when the receipt
lists exactly the stored files. The
[validation guide](../exo2_data_ingestion/README.md#reading-a-cleaned-month) details these checks.

Identical source rows are all kept. The source has no trip identifier that would prove that
they are duplicates, so a replay never deduplicates on field values.

## Rules for Consumers

- An indicator that depends on an incomplete field reports its coverage, the share of eligible
    trips with a usable value. A sum over such a field is labeled as incomplete. The five fields
    missing on Flex Fare trips stay NULL.
- The mean recorded duration includes zeros and is reported with their count. A mean restricted
    to positive durations is a different indicator.
- Speed is not published. It needs a usable distance and a strictly positive duration, and is
    NULL otherwise.
- Means of reported distances and passenger counts include zeros. A price per mile or per
    passenger needs a strictly positive denominator.
- `fare_amount`, `tip_amount`, and `total_amount` are distinct measures. The last two exclude
    cash tips.
- A breakdown by code counts missing, documented, and unrecognized codes separately.
- A zone-to-zone flow needs both keys matched in the lookup. A trip with one matched key still
    counts for that zone.
- Maps and distances between zones leave out zones 264 and 265. A breakdown by zone shows them
    apart from the geographic zones.
- Activity by month uses the pickup timestamp, not `source_month`.

The [prediction specification](prediction-specification.md) of M6.1 defines the prediction
target, the inputs known at pickup, and the exclusions that apply only to its training,
validation, and test datasets.

## Worked Examples

Examples without the word "synthetic" quote rows of the pinned files. In synthetic examples, the
fields that are not listed hold ordinary valid values unless stated otherwise.

| Case | Source row | Published result | Flags | Outcome |
|---|---|---|---|---|
| May file | 2026-05-01 00:27:19 to 00:50:08, zones 132 to 170, total 100.65, no `request_source` column | `request_source` NULL, duration 1,369, total 100.65 | None | Accepted |
| Flex Fare | June, `payment_type` 0, 2026-06-01 00:07:30 to 00:21:58, `request_source` `HV0003`, total 24.94 | Five fields NULL, duration 868, `HV0003` kept | None | Accepted |
| Official unknown zone | June, zones 264 to 233, total 22.31 | `PULocationID` 264 | None | Accepted |
| Unmatched zone, synthetic | Zones 132 (JFK Airport) to 999 | `DOLocationID` 999, counts in JFK departures and receipts but in no zone-to-zone flow | `unrecognized_zone:DOLocationID` | Accepted |
| Negative total | June, zones 132 to 91, `payment_type` 4, total -50.90 | `total_amount` -50.90 | None | Accepted |
| Month boundary | May file, 2026-05-31 23:58:52 to 2026-06-01 00:30:29 | Duration 1,897, `source_month` 2026-05 | None | Accepted |
| Pickup outside the file month | June file, 2026-05-31 23:46:19 to 23:52:24 | Duration 365, `source_month` 2026-06, counts in May activity | `pickup_outside_source_month` | Accepted |
| Inverted timestamps | June, Flex Fare, 2026-06-04 09:54:00 to 09:36:13, total 28.67 | Both timestamps kept, duration NULL, total 28.67 | `dropoff_before_pickup` | Accepted |
| Equal timestamps | July, both 2026-07-01 00:36:59, 9.62 miles, total 57.54 | Duration 0, distance 9.62, no speed | None | Accepted |
| Very long distance | May, 5,071.01 miles in 3,533 seconds, total 100.65 | Distance 5,071.01 | `above_review_marker:trip_distance` | Accepted |
| Across a clock change, synthetic | March file, 2026-03-08 01:55 to 03:05 | Duration 600 | None | Accepted |
| Skipped hour, synthetic | March file, 2026-03-08 02:30 to 03:05 | Both timestamps kept, duration NULL | `nonexistent_local_time:tpep_pickup_datetime` | Accepted |
| Repeated hour, synthetic | November file, 2026-11-01 00:50 to 01:30 | Both timestamps kept, duration NULL | `ambiguous_local_time:tpep_dropoff_datetime` | Accepted |
| Fraction of a cent, synthetic | `tip_amount` 12.345, total 40.00 | `tip_amount` NULL, total 40.00 | `subcent:tip_amount` | Accepted |
| Documented unknown code | July, `RatecodeID` 99, total 24.00 | `RatecodeID` 99 | None | Accepted |
| Missing code | `RatecodeID` NULL, as on every Flex Fare row | `RatecodeID` NULL | None | Accepted |
| Undocumented code, synthetic | `RatecodeID` 42 | `RatecodeID` 42 | `unrecognized_code:RatecodeID` | Accepted |
| Two flags, synthetic | Distance -2.5, drop-off zone 999, total 18.50 | Distance NULL, `DOLocationID` 999, total 18.50 | `negative:trip_distance`, `unrecognized_zone:DOLocationID` | Accepted |
| No trip information, synthetic | `VendorID` 2, every other field NULL | Nothing in either output | `no_usable_trip_information` | Rejected once |
| Several reasons, synthetic | `VendorID` 2, distance -1, drop-off zone 999, every other field NULL | Nothing in either output | `negative:trip_distance`, `no_usable_trip_information`, `unrecognized_zone:DOLocationID` | Rejected once |

## Measured Baseline

A full read-only profile of the three pinned files on **2026-12-06** gave these row counts. They
describe these files and guarantee nothing about other TLC releases. Counts can overlap.

| Measure | 2026-05 | 2026-06 | 2026-07 | Total |
|---|---:|---:|---:|---:|
| Rows | 4,090,836 | 3,837,248 | 3,530,109 | 11,458,193 |
| Flex Fare rows, each with the five NULLs | 955,371 | 1,013,500 | 969,727 | 2,938,598 |
| `request_source` NULL | Column absent | 2,824,068 | 2,560,692 | 5,384,760 |
| `request_source` NULL on a Flex Fare row | Column absent | 320 | 310 | 630 |
| Drop-off before pickup | 0 | 1 | 1 | 2 |
| Equal timestamps | 52,063 | 49,806 | 42,315 | 144,184 |
| Pickup outside the file month | 14 | 17 | 46 | 77 |
| `trip_distance` = 0 | 113,031 | 128,106 | 128,322 | 369,459 |
| `trip_distance` above 1,000 miles | 64 | 67 | 61 | 192 |
| `passenger_count` = 0 | 12,533 | 10,416 | 8,602 | 31,551 |
| Negative `total_amount` | 14,877 | 14,312 | 14,699 | 43,888 |
| Nine components present, sum different from `total_amount` | 551,811 | 508,817 | 507,150 | 1,567,778 |
| `RatecodeID` = 99 | 140,897 | 1,090 | 53,756 | 195,743 |
| Pickup zone 264 | 4,734 | 4,175 | 3,828 | 12,737 |
| Pickup zone 265 | 1,752 | 2,394 | 2,372 | 6,518 |

Flex Fare rows are 25.65% of the total. Apart from their five fields and `request_source`, no
field contains a NULL. No distance or passenger count is negative, no number is nonfinite, and
every amount is cent-representable. All codes are documented and all zone keys are in the lookup.
`payment_type` 5 occurs on two June rows, and 6 never occurs. The observed `request_source` codes
are `A`, `CC`, `EH0004`, and `HV0003`, plus `EH0010` in July.

Applied to these counts, version 1 should reject 0 rows and raise `dropoff_before_pickup` on 2
rows, `pickup_outside_source_month` on 77, and `above_review_marker:trip_distance` on 192. No other
flag is expected. These numbers are deduced from the profile and are not a Spark result. The M3.2
run of 7 December 2026 then gave the same numbers, as the
[validation evidence](data-sources.md#verified-shared-validation--m32) records.

## Versioning

A new contract version is required when a published type, unit, meaning, or guarantee changes.
Accepting a reviewed source variant that leaves the published row unchanged updates this document
and keeps the version.

Adding a flag identifier also keeps the version, because existing flags and published values keep
their meaning. Changing the condition of an existing flag changes a guarantee and requires a new
version. This includes moving the 1,000-mile review marker.

Making the replacement of a cleaned partition depend on `--publish-cleaned` and on a
publication receipt also kept version 1. The published row did not change, and no cleaned
partition had been written before M3.3.
