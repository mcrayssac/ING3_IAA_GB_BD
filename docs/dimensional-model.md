# Dimensional Model

This document defines the business questions of the PostgreSQL warehouse and the dimensional
model that answers them. It is the output of roadmap task M4.1. It implements version 1 of the
[cleaned data contract](cleaned-data-contract.md). It fixes the tables, columns, keys, reference
members, and constraint intents that M4.2 writes in `creation.sql` and `insertion.sql`.

[![Snowflake model of the dw schema. The fact table fact_trip holds one row per accepted trip of contract version 1, with its measures, its degenerate attributes, and an unrecognized companion column for each coded column. It references dim_date through pickup_date_key, dim_zone twice through pu_location_id and do_location_id, and dim_vendor, dim_ratecode, dim_payment_type, and dim_store_and_fwd. dim_zone references dim_borough and dim_service_zone. insertion.sql fills every dimension. Branch 2 writes fact_trip rows only, and a replay replaces the rows of one source month.](diagrams/m4-1-dimensional-model.svg)](diagrams/m4-1-dimensional-model.svg)

[Editable Excalidraw source](diagrams/m4-1-dimensional-model.excalidraw).

The warehouse is the schema `dw` of the database `nyc_taxi`, as
[interface I6](architecture.md#interfaces) states. M4.2 creates its tables and reference rows.
M4.3 loads the accepted rows of branch 2 into it. M4.4 stores the query of each business
question in `exo3_sql_olap/`. The dashboard of exercise 4 uses it as its datamart, with
read-only access ([D6](architecture.md#decisions)).

## From Trip Records to a Warehouse

The TLC file is organized for recording trips: one flat row per trip, holding codes whose
meaning sits in the dictionary and zone keys whose names sit in a separate lookup. Analysis asks
the opposite: it groups many trips by when, where, how the passenger paid, and which vendor
reported the trip. The model therefore keeps the measures of each trip in one fact table. It
moves the descriptions into dimensions that each question joins and groups by.

## Business Questions

Each question names its measures, the attributes that set its grain, the trips it counts, and
the contract rule it applies. M4.4 answers every question with one query and its expected
result. Every question is also a candidate indicator for the dashboard selection of M5.1. In
the formulas, `f` is `dw.fact_trip`.

In the "Grouped by" column, a comma or "and" joins the attributes of one grouping, and "then"
starts another grouping. The query returns each grouping as its own rows, for example with
`GROUPING SETS`, and computes the measures of the question for each one, unless the measures name
their grouping. A grouping by a code, a zone, or the borough or service zone of a zone keeps every
eligible trip, with missing and unrecognized values as separate groups. A grouping by `dim_date` or
`pickup_hour` keeps the trips that have a value for it, and counts the others beside the result. A
share divides by the eligible trips of its grouping, within the same month when the grouping holds
a month. A question that names its own denominator uses that one instead.

A grouping by a `dim_date` attribute returns a row for every value that `dim_date` holds. When the
grouping also holds a code, each code group with eligible trips returns a row for every month. BQ2
returns every combination of weekday and hour from 0 to 23. In these groupings, a group without
trips is not left out, and its counts and sums are zero. In any grouping, a mean or percentile over
no trip is NULL, and so is a ratio whose denominator is zero. A sum over a group that has trips but
no value is NULL, with coverage 0, because a missing amount is never read as zero.

The coverage of a field is the share of the eligible trips of a group that hold a value:
`count(<field>)::numeric / count(*)`. For a coded field, the value sits in the key column or in its
`_unrecognized` column, so the expression is
`count(coalesce(<col>, <col>_unrecognized))::numeric / count(*)`. For one `source_month` and one
exact payment code, as grouped in BQ12, it equals the `nonNull` count of that code in
`coverageByPaymentType` of the month's
[validation summary](../exo2_data_ingestion/README.md#validation-summary), divided by the row count
of that code. No coverage of another grouping has a counterpart in the summary. A field is
incomplete in a group when its coverage there is below 1. A question that sums or averages a field
reports its coverage beside the result, and labels the sum as incomplete when the field is
incomplete. A breakdown by code shows missing, documented, and unrecognized values as separate
groups, using the predicates of the [join policy](#join-policy).

| ID | Question | Measures | Grouped by | Eligible trips | Contract rule |
|---|---|---|---|---|---|
| BQ1 | How many trips start on each day and in each month of the study period? | Trips, `count(*)` | `dim_date.full_date`, then `dim_date.year_month` | `pickup_date_key` is not NULL. Trips without a date key are counted beside the result | Activity by month uses the pickup timestamp, not `source_month` |
| BQ2 | On average, how many trips start in each hour of each day of the week? | Trips divided by the number of `dim_date` days with the same `iso_day_of_week`, both restricted to days whose `year_month` is a `source_month` of `fact_trip` | `dim_date.iso_day_of_week`, `day_name`, `is_weekend`, and `f.pickup_hour` | `pickup_date_key` is not NULL, and the `year_month` of its day is a `source_month` of `fact_trip`. Two separate counts stand beside the result: the trips without a date key, and the trips whose date key lies on a day outside those months. The trips of the result plus these two counts equal all trips of `fact_trip` | Same as BQ1 |
| BQ3 | How many trips start and end in each zone, borough, and service zone? | Trips and their share of all trips, for each role | Pickup `dim_zone.location_id`, then pickup `dim_borough.borough_name`, then pickup `dim_service_zone.service_zone_name`, then the same three attributes of the drop-off zone | Every trip. Missing and unrecognized keys form two separate groups for each role | A trip with one matched key counts for that zone. Zones 264 and 265 are shown apart through `is_geographic` |
| BQ4 | Which zone-to-zone and borough-to-borough flows carry the most trips? | Trips, mean `trip_distance`, and mean `total_amount`, each mean with its coverage, for every flow, ordered by trips descending. Beside each mean `trip_distance`, the number of trips carrying `above_review_marker:trip_distance` | Pickup and drop-off `dim_zone.location_id`, then pickup and drop-off `dim_borough.borough_name`. `zone_name` only labels the zones, because it is not unique: two zones are named `Corona` | Both zone keys matched. Flows that involve 264 or 265 keep their trips and mean `total_amount`, have no mean `trip_distance`, and are shown apart through `is_geographic`. Maps leave them out | A flow needs both keys matched in the lookup |
| BQ5 | How many trips start or end at JFK, LaGuardia, and Newark, and what airport fees do they report? | Trips, and `sum(airport_fee)` and mean `total_amount`, each with its coverage | Airport zone and role, then airport zone, role, and `dim_ratecode.ratecode_name`, then one total over all eligible trips, each counted once | The pickup or drop-off zone has the service zone `Airports` or `EWR`. A trip counts once in each role whose zone is an airport, so a trip between two airports, or inside one, counts in a pickup row and in a drop-off row. Pickup and drop-off rows overlap and are never added together | `airport_fee` is the fee recorded on the trip, and the [dictionary](data-sources.md#yellow-taxi-dictionary) defines it for pickups at LaGuardia and JFK only. A drop-off row reports the fees of the trips that end there and does not attribute them to the drop-off. A sum whose coverage is below 1 is labeled incomplete. Rate codes count missing, documented, and unrecognized values apart |
| BQ6 | What do passengers pay per month, per pickup hour, and per pickup borough, and how does the total split into its components? | `sum()` of each of the ten amounts, each with its coverage | `dim_date.year_month`, then `f.pickup_hour`, then pickup `dim_borough.borough_name` | Every trip, under the grouping rules above | `total_amount` is the reported total and excludes cash tips. It is never rebuilt from its components. A sum whose coverage is below 1 is labeled incomplete. Negative amounts are included |
| BQ7 | How do trips and receipts split by payment type, including Flex Fare? | Trips and their share, and `sum(total_amount)` with its coverage | `dim_payment_type.payment_type_name`, then `payment_type_name` and `dim_date.year_month` | Every trip, under the grouping rules above | A breakdown by code counts missing, documented, and unrecognized codes apart. Flex Fare (0) and Unknown (5) are documented codes |
| BQ8 | How much do passengers who pay by card tip, by pickup hour and pickup borough? | Card trips, usable trips, and the coverage, usable trips divided by card trips. Tip rate `sum(tip_amount) / sum(fare_amount)` over the usable trips of the group. Share of trips with `tip_amount > 0`, the usable trips with such a tip divided by the usable trips of the same group | `f.pickup_hour`, then pickup `dim_borough.borough_name` | Card trips, `payment_type` = 1, under the grouping rules above. A card trip is usable when `tip_amount` is not NULL and `fare_amount > 0` | `tip_amount` excludes cash tips, so tipping is measured on card trips only. The rate has a strictly positive denominator |
| BQ9 | How do vendors compare in trips, receipts, buffered records, and flagged records? | Trips, `sum(total_amount)` with its coverage, the coverage of `store_and_fwd_flag`, and trips with `cardinality(quality_flags) > 0` | `dim_vendor.vendor_name`, then `vendor_name` and `dim_date.year_month`, then `vendor_name` and `dim_store_and_fwd.store_and_fwd_name` | Every trip, under the grouping rules above | A breakdown by code counts three cases, for vendors and for store-and-forward values. `store_and_fwd_flag` is missing on Flex Fare trips and reports its coverage |
| BQ10 | How do trips, fares, and distances vary by rate code? | Trips, mean `fare_amount`, and mean `trip_distance` including zeros, each mean with its coverage. Beside the mean `trip_distance`, the number of trips carrying `above_review_marker:trip_distance` | `dim_ratecode.ratecode_name` | Every trip. No trip is removed, and distances above the review marker stay in the mean | Code 99 (`Null/unknown`) is a documented code. It stays apart from a missing `RatecodeID`, which every Flex Fare trip has |
| BQ11 | How are distance, duration, speed, and passenger count distributed? | Mean, median, and 90th percentile of `trip_distance` and `trip_duration_seconds`, percentiles with `percentile_cont`, means including zeros, each with its coverage and the count of zeros. Mean and median of the per-trip speed `trip_distance * 3600 / trip_duration_seconds`, in miles per hour, both on the same usable trips, the median with `percentile_cont`. Fare per mile `sum(fare_amount) / sum(trip_distance)`. Mean `passenger_count` including zeros, its coverage, and the count of trips whose value equals 0, which is distinct from the count of trips whose value is missing (NULL). Trips with `above_review_marker:trip_distance` | `dim_date.year_month`, then pickup `dim_borough.borough_name` | Every trip, under the grouping rules above. Each measure aggregates the trips where its fields are usable, and its coverage divides their number by all trips of the group. Distances above the review marker are usable and stay in every measure. Speed needs `trip_distance` not NULL and `trip_duration_seconds > 0`. Fare per mile needs `trip_distance > 0` and `fare_amount` not NULL | Means include zeros and report their count. Speed needs a usable distance and a strictly positive duration. A price per mile needs a strictly positive denominator |
| BQ12 | Among the accepted trips of each source file, which flags occur and which fields are incomplete? | Accepted trips only, in every count. Per `source_month`, flagged trips, which are the trips with at least one flag, and trips with a pickup but no date key. Per flag identifier, flag occurrences through `unnest(quality_flags)`, one per flag, so a trip with two flags is one flagged trip and two occurrences. Per payment code, the coverage of each published field that may be NULL. Per `request_source` code, trips | `f.source_month`, then `f.source_month` and flag identifier, then `f.source_month` and the exact payment code `coalesce(payment_type, payment_type_unrecognized)`, as in the validation summary, then `f.source_month` and `request_source` | Every trip of `fact_trip`, which holds no rejected row. Rejected rows stay in the quarantine, and only the validation summary counts them. Its `flags` counts list all 47 identifiers and include rejected rows. They equal the flag occurrences of BQ12 only for a month without rejected rows, where an identifier that BQ12 does not return counts as 0. The coverage of `request_source` and its codes use only the months whose schema variant has a `request_source` column, `2026-06` and `2026-07` | Incomplete fields report their coverage. File quality groups by `source_month`, unlike activity. A NULL `request_source` in `2026-05` means that the column is absent |

Each [rule for consumers](cleaned-data-contract.md#rules-for-consumers) of the contract is
honored as follows.

| Contract rule | Model element | Questions |
|---|---|---|
| Coverage of incomplete fields, and sums labeled incomplete | Every contract field that may be NULL stays nullable | BQ4 to BQ12 |
| The mean duration includes zeros and reports their count | `trip_duration_seconds` stored as published | BQ11 |
| Speed needs a usable distance and a strictly positive duration | Speed is not stored. Queries compute it | BQ11 |
| Means include zeros, and a price per mile or per passenger needs a positive denominator | Measures stored as published | BQ4, BQ10, BQ11 |
| `fare_amount`, `tip_amount`, and `total_amount` are distinct, and the last two exclude cash tips | Ten separate amount columns | BQ6, BQ8 |
| A breakdown by code counts missing, documented, and unrecognized codes apart | Key column and `_unrecognized` column | BQ3, BQ5, BQ6, BQ7, BQ8, BQ9, BQ10, BQ11, BQ12 |
| A zone-to-zone flow needs both keys matched, and a trip with one matched key counts for that zone | Pickup and drop-off roles of `dim_zone` | BQ3, BQ4 |
| Maps and distances between zones leave out zones 264 and 265, and a breakdown by zone shows them apart | `dim_zone.is_geographic` | BQ3, BQ4 |
| Activity by month uses the pickup timestamp | `pickup_date_key` from the pickup wall clock | BQ1, BQ2, BQ6, BQ7, BQ9, BQ11 |

## Model Choice

Exercise 3 asks to turn the trip table, which is oriented toward OLTP, into a star, snowflake,
or constellation model for OLAP, and to justify the choice in the final report. It also asks
`creation.sql` to create the snowflake tables, "tables en flocons", with their constraints.

| Criterion | Star | Snowflake, chosen | Constellation |
|---|---|---|---|
| Joins of a borough or service-zone question | Fact to `dim_zone` | Fact to `dim_zone`, then to `dim_borough` or `dim_service_zone` | As in the star or the snowflake, for each fact table |
| Redundancy in the dimensions | Each borough and service-zone name repeated on its zone rows | Each name stored once | As its dimensions, plus trip measures repeated at a second grain |
| Dimension sizes against 11,458,193 facts | 265 zones, 92 days, and at most 7 members per code dimension | The same, plus 8 boroughs and 5 service zones | The same |
| Wording of exercise 3 | Allowed, but `creation.sql` asks for snowflake tables | Matches "tables en flocons" | Allowed, but needs a second fact table |
| Load work in M4.3 | Fact table only | Fact table only | A second fact table to load and replace per month |

The following justification can be reused in the final report of M8.2. The model is a
snowflake. Its center is one fact table at trip grain, because every business question counts or
sums trips. Codes and zone keys become dimensions that carry the meaning that the business
supplies through the TLC dictionary and the zone lookup. The zone lookup is the only reference
data with a hierarchy, and the model normalizes it: each borough and each service zone is stored
once and referenced by its zones. Service zones do not nest in boroughs: Manhattan has zones in
both `Boro Zone` and `Yellow Zone`, and `Boro Zone` covers five boroughs. Both levels are
therefore separate tables referenced by the zone dimension. A star would repeat these names on
every zone row and would match the exercise less closely. A constellation would add a second fact
table, while contract version 1 describes one business process, the trip. The snowflake costs one
more join for a borough or service-zone question, on tables of 8 and 5 rows. M4.3 still loads
only the fact table.

## Fact Table

`dw.fact_trip` holds one row per accepted row of contract version 1. The trip is therefore the
grain of the fact table, and every question aggregates trips. The three months hold 11,458,193
rows: 4,090,836 in `2026-05`, 3,837,248 in `2026-06`, and 3,530,109 in `2026-07`. The M3.2 run of
**7 December 2026** accepted all of them, as the
[validation evidence](data-sources.md#verified-shared-validation--m32) records.

`trip_id` is a `bigint` identity generated by PostgreSQL. It addresses one row, because the
source has no trip identifier and identical rows are all kept. It has no business meaning. It
changes when a month is replaced, and nothing deduplicates on it or on field values.

| Measure | Columns | Additivity |
|---|---|---|
| Trip count | `count(*)` | Additive across every dimension |
| Amounts | `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `total_amount`, `congestion_surcharge`, `airport_fee`, `cbd_congestion_fee` | Additive. A sum skips NULL values and reports its coverage |
| Trip measurements | `trip_distance`, `trip_duration_seconds`, `passenger_count` | Additive. Their means include zeros |
| Ratios | Means, shares, coverage, tip rate, speed, and fare per mile | Non-additive. Queries compute them, and no table stores them |

No measure is semi-additive. Every measure belongs to one trip, and the model holds no balance
or periodic snapshot.

The degenerate attributes are `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `pickup_hour`,
`request_source`, `quality_flags`, `source_month`, and the six `_unrecognized` columns. A
time-of-day dimension at hour grain would hold no attribute other than the hour. The hour
therefore stays on the fact as `pickup_hour`.

## Dimensions

`insertion.sql` fills every dimension before any load. Branch 2 inserts no dimension member.
Every member comes from the dictionary, the zone lookup, or the calendar, so all members are
known before loading. A value outside them goes to an `_unrecognized` column. Branch 2 thus
writes trip rows only, in line with [I7](architecture.md#interfaces) and
[D4](architecture.md#decisions).

| Dimension | Grain and natural key | Surrogate key | Used as | Rows | Source | Questions |
|---|---|---|---|---|---|---|
| `dim_date` | One calendar day, `full_date` | `date_key`, the date as `YYYYMMDD` | Pickup date | 92 | Generated by `insertion.sql` | BQ1, BQ2, BQ6, BQ7, BQ9, BQ11 |
| `dim_zone` | One TLC zone, `location_id` | None | Pickup zone and drop-off zone | 265 | Zone lookup | BQ3 to BQ6, BQ8, BQ11 |
| `dim_borough` | One borough name | `borough_id` | Level of `dim_zone` | 8 | Distinct `Borough` values of the lookup | BQ3, BQ4, BQ6, BQ8, BQ11 |
| `dim_service_zone` | One service-zone name | `service_zone_id` | Level of `dim_zone` | 5 | Distinct `service_zone` values of the lookup | BQ3, BQ5 |
| `dim_vendor` | One `VendorID` code | None | Vendor | 4 | Dictionary | BQ9 |
| `dim_ratecode` | One `RatecodeID` code | None | Rate code | 7 | Dictionary | BQ5, BQ10 |
| `dim_payment_type` | One `payment_type` code | None | Payment type | 7 | Dictionary | BQ7, BQ8, BQ12 |
| `dim_store_and_fwd` | One `store_and_fwd_flag` value | None | Store-and-forward value | 2 | Dictionary | BQ9 |

### Code Members

The labels are copied from the dictionary PDF of reference snapshot `20260919T204934Z`. Its
SHA-256 is `b9e9f0ecfa6bd9cc847283379173fd764fe1ab76d2fa143329f541cb1f479993`, and a download
with this checksum was read on **7 December 2026**. Each label fills the `_name` column of its
dimension.

| Dimension | Code | Label |
|---|---|---|
| `dim_vendor` | 1 | `Creative Mobile Technologies, LLC` |
| `dim_vendor` | 2 | `Curb Mobility, LLC` |
| `dim_vendor` | 6 | `Myle Technologies Inc` |
| `dim_vendor` | 7 | `Helix` |
| `dim_ratecode` | 1 | `Standard rate` |
| `dim_ratecode` | 2 | `JFK` |
| `dim_ratecode` | 3 | `Newark` |
| `dim_ratecode` | 4 | `Nassau or Westchester` |
| `dim_ratecode` | 5 | `Negotiated fare` |
| `dim_ratecode` | 6 | `Group ride` |
| `dim_ratecode` | 99 | `Null/unknown` |
| `dim_payment_type` | 0 | `Flex Fare trip` |
| `dim_payment_type` | 1 | `Credit card` |
| `dim_payment_type` | 2 | `Cash` |
| `dim_payment_type` | 3 | `No charge` |
| `dim_payment_type` | 4 | `Dispute` |
| `dim_payment_type` | 5 | `Unknown` |
| `dim_payment_type` | 6 | `Voided trip` |
| `dim_store_and_fwd` | `Y` | `store and forward trip` |
| `dim_store_and_fwd` | `N` | `not a store and forward trip` |

### Zone Members

The 265 rows of `taxi_zone_lookup.csv` from snapshot `20260919T204934Z` fill `dim_zone`, with
`LocationID` as `location_id` and `Zone` as `zone_name`. Text is kept exactly, and `N/A` stays
literal text. It is the lookup that M3.2 validates against ([I4](architecture.md#interfaces)),
so a matched zone means the same in the lake and in the warehouse. Its SHA-256, recorded in the
[reference snapshot](data-sources.md#reference-snapshot), is
`1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed`. The CSV is not in Git, and
M4.2 decides how `insertion.sql` embeds its rows. A download with this checksum was read on
**7 December 2026** and gave the facts below.

| Table | Identifier | Name |
|---|---:|---|
| `dim_borough` | 1 | `Bronx` |
| `dim_borough` | 2 | `Brooklyn` |
| `dim_borough` | 3 | `EWR` |
| `dim_borough` | 4 | `Manhattan` |
| `dim_borough` | 5 | `N/A` |
| `dim_borough` | 6 | `Queens` |
| `dim_borough` | 7 | `Staten Island` |
| `dim_borough` | 8 | `Unknown` |
| `dim_service_zone` | 1 | `Airports` |
| `dim_service_zone` | 2 | `Boro Zone` |
| `dim_service_zone` | 3 | `EWR` |
| `dim_service_zone` | 4 | `N/A` |
| `dim_service_zone` | 5 | `Yellow Zone` |

Identifiers follow the code-point order of the names. Queries join on them and filter on names.

- Service zones do not nest in boroughs. Manhattan holds 14 `Boro Zone` zones and 55
    `Yellow Zone` zones, and `Boro Zone` spans five boroughs.
- `zone_name` is not unique. `Corona` names 2 zones, and
    `Governor's Island/Ellis Island/Liberty Island` names 3. `location_id` is the only natural
    key.
- The airports are zone 1, `Newark Airport`, in borough and service zone `EWR`, and zones 132,
    `JFK Airport`, and 138, `LaGuardia Airport`, in borough `Queens` and service zone
    `Airports`.
- `is_geographic` is false for zones 264 and 265 and true for the other 263 zones.
- The CSV has quoted fields and CRLF line ends.

### Calendar

`dim_date` holds every day from 2026-05-01 to 2026-07-31, the 92 days of the study period.
`insertion.sql` generates it, so it does not depend on trip values. `day_name` holds English
names from `Monday` to `Sunday`, and `is_weekend` is true for ISO days 6 and 7. Adding a month to
`TAXI_MONTHS` requires extending `dim_date` in `insertion.sql`, which then runs again on a loaded
warehouse, before branch 2 loads that month. The replay of M4.3 then reloads every month already
loaded, because some of their pickups can fall on the new days: 38 pickups of the July file fall
between 2026-08-01 and 2026-08-05, as the [date and time policy](#date-and-time-policy)
measures. M4.2 owns this script.

## Join Policy

Six fact columns hold a code or a zone key: `vendor_id`, `ratecode_id`, `store_and_fwd_flag`,
`pu_location_id`, `do_location_id`, and `payment_type`. Each one references its dimension. Each
one has a companion column named `<column>_unrecognized`, of the same type and without a foreign
key. A supplied source value lands in exactly one of the two columns.

| Case | Key column | `_unrecognized` column | Flag in `quality_flags` |
|---|---|---|---|
| Missing, the source supplied no value | NULL | NULL | None |
| Documented code or matched zone | Source value, a dimension member | NULL | None |
| Undocumented code or unmatched zone | NULL | Source value | `unrecognized_code:<field>` or `unrecognized_zone:<field>` |

M4.3 chooses the column from the flag that the contract already raised, so it repeats no rule.
Flags keep the published field names of the contract, such as `unrecognized_code:VendorID` and
`unrecognized_zone:PULocationID`, while the columns use lowercase names. The
[column mapping](#column-mapping) gives the flag that governs each pair.

The dimensions hold the documented codes and the 265 lookup rows only. No member stands for a
missing or unrecognized value. No value is therefore replaced by an "unknown" code, as the
[contract](cleaned-data-contract.md#missing-values-and-zeros) requires. `RatecodeID` 99 and
`payment_type` 5 are dictionary members reported by the source, not substitutes for NULL. Every
original value stays readable: in the key column when it is documented, and in the
`_unrecognized` column otherwise. As the contract states, an empty string is a value, so an
empty `store_and_fwd_flag` is an unrecognized code. It therefore goes to
`store_and_fwd_flag_unrecognized`.

These predicates separate the three cases, for `RatecodeID` and for the pickup zone.

| Case | `RatecodeID` | Pickup zone |
|---|---|---|
| Missing | `f.ratecode_id IS NULL AND f.ratecode_id_unrecognized IS NULL` | `f.pu_location_id IS NULL AND f.pu_location_id_unrecognized IS NULL` |
| Documented or matched | `f.ratecode_id IS NOT NULL` | `f.pu_location_id IS NOT NULL` |
| Unrecognized | `f.ratecode_id_unrecognized IS NOT NULL` | `f.pu_location_id_unrecognized IS NOT NULL` |

A breakdown by code left joins the dimension on the key column and labels the two groups without
a member `(missing)` and `(unrecognized)`, which no dictionary label or lookup name uses. Its
groups then add up to all eligible trips.

Zones 264 and 265 are ordinary members of `dim_zone`, with their literal text. Their `Borough`,
`Zone`, and `service_zone` are `Unknown`, `N/A`, and `N/A` for 264, and `N/A`,
`Outside of NYC`, and `N/A` for 265. They match like any other zone, so their trips use the key
column. Their `is_geographic` value is false. A breakdown by zone shows them apart from the
geographic zones, and maps and distances between zones leave them out. They never replace a
missing or unmatched key.
Zone 1, `Newark Airport`, is a geographic zone.

## Date and Time Policy

- `tpep_pickup_datetime` drives every time axis, as the contract requires for activity by month.
    It is stored as `timestamp` without time zone, which holds the New York wall clock as
    published. No step converts it to another time zone.
- `pickup_date_key` is the pickup wall-clock date written as the integer `YYYYMMDD`, such as
    20260531. It references `dim_date.date_key`. It is NULL when the pickup is NULL or when its
    date is outside the calendar.
- `pickup_hour` is the wall-clock hour of the pickup, from 0 to 23. It is NULL only when the
    pickup is NULL, so a pickup outside the calendar keeps its hour.
- `tpep_dropoff_datetime` is stored in the same way and has no key, because no question groups
    by drop-off time. Inverted and equal timestamps stay as published, with the
    `trip_duration_seconds` that the contract sets, NULL or 0.
- A time in a repeated or skipped hour receives its keys like any other time, because no value
    is shifted. Its flag records the problem: `ambiguous_local_time:tpep_pickup_datetime` or
    `ambiguous_local_time:tpep_dropoff_datetime` for a repeated hour, and
    `nonexistent_local_time:tpep_pickup_datetime` or
    `nonexistent_local_time:tpep_dropoff_datetime` for a skipped hour. May, June, and July 2026
    contain no clock change.

The calendar range does not depend on trip values. While every source month lies inside the
calendar, a pickup outside the calendar is also outside its file month. It therefore carries
`pickup_outside_source_month`. Its timestamp separates it from a missing pickup: the timestamp
is present, while the date key is NULL.

On **7 December 2026**, a read-only DuckDB 2.0.1 query read the three raw files of `data/raw/`,
whose SHA-256 values equal the
[trip pins](../exo1_data_retrieval/src/main/resources/tlc-trip-pins.json). M3.2 rejected no row
of these files, so their rows are the accepted rows. The query cast each pickup to its date
without a time zone conversion. It found no NULL pickup and 68 pickups outside the calendar: 13
in the May file, 16 in the June file, and 39 in the July file, and 13 + 16 + 39 = 68. By date, 4
fall between 2008-12-30 and 2009-01-01, 26 between 2026-04-16 and 2026-04-30, and 38 between
2026-08-01 and 2026-08-05, all 38 in the July file, and 4 + 26 + 38 = 68. The other 9 of the 77
pickups outside their file month fall inside the calendar and keep their date key, and
68 + 9 = 77.

## Quality Flags and Request Source

`quality_flags` is a `text[]` column of `fact_trip`, never NULL, with the identifiers and the
order that the contract publishes. An empty array means that the row has no flag. Queries read it
with `unnest`, `cardinality`, and the containment operator `@>`. A junk dimension was rejected,
because flag combinations form an open set and branch 2 would have to insert members. A bridge
table was rejected, because it needs the key of each trip before the insert, while PostgreSQL
generates that key. The [measured baseline](cleaned-data-contract.md#measured-baseline) predicts
271 flags in the three files, 2 + 77 + 192: 2 `dropoff_before_pickup`, 77
`pickup_outside_source_month`, and 192 `above_review_marker:trip_distance`. The M3.2 run counted
the same flags.

`request_source` is a nullable `text` column of `fact_trip`, a degenerate attribute. Its
vocabulary is open and has no documented meaning. No reference data therefore exists for
`insertion.sql`, and a dimension would need members inserted by branch 2. The contract
[binds each month to its own variant](cleaned-data-contract.md#inputs-and-month-level-blocks).
Variant A, for `2026-05`, has no `request_source` column, so its NULL means that the column is
absent. A NULL in `2026-06` or `2026-07`, the months of variant B, means that the value was not
supplied. `source_month` separates the two cases, and BQ12 computes the coverage of
`request_source` only over the months whose schema variant has a `request_source` column. M4.4
lists `2026-06` and `2026-07` in the BQ12 query, and adds a later month whose schema variant has
that column.

## Month Replacement

`source_month` is a `text` column of `fact_trip`, never NULL, in `YYYY-MM` form, copied from the
contract. Every fact row belongs to exactly one source month, which is one raw file and one
validation summary. Replacing the rows of one `source_month` therefore replaces one month
without changing the others. The pickup date cannot play this role, because 77 pickups fall
outside their file month. Dimensions do not depend on the month and stay unchanged. No row is
deduplicated or merged on its trip values, because the source has no trip identifier that would
prove that identical rows are duplicates.

M4.3 replaces a month with `DELETE FROM dw.fact_trip WHERE source_month = ?`, then appends the
accepted rows of that month and checks that their count equals `rows.accepted` of its validation
summary. This runs before the summary is written. A reader queries a month only when its summary
is the same before and after the queries, and when, in one snapshot, `fact_trip` counts
`rows.accepted` rows of the month, none without the key of a date that `dim_date` holds. The
[warehouse load](../exo2_data_ingestion/README.md#branch-2-warehouse-load) gives this rule and
describes the steps, their failure cases, and their limits.

## Logical Schema

Every table lives in the schema `dw`. Identifiers are lowercase and unquoted. A column without
NOT NULL accepts NULL. FK means a foreign key to the primary key of the named table.

### Fact Table Columns

| Column | Type | Constraint intent | Serves |
|---|---|---|---|
| `trip_id` | bigint | PK, identity generated by PostgreSQL | Row address |
| `vendor_id` | integer | FK `dim_vendor` | BQ9 |
| `vendor_id_unrecognized` | integer | | BQ9 |
| `tpep_pickup_datetime` | timestamp | | BQ12, date and hour keys |
| `pickup_date_key` | integer | FK `dim_date` | BQ1, BQ2, BQ6, BQ7, BQ9, BQ11, BQ12 |
| `pickup_hour` | smallint | CHECK between 0 and 23 | BQ2, BQ6, BQ8 |
| `tpep_dropoff_datetime` | timestamp | | Published timestamp, inverted trips |
| `passenger_count` | bigint | CHECK `>= 0` | BQ11 |
| `trip_distance` | double precision | CHECK `>= 0 AND < 'Infinity'` | BQ4, BQ10, BQ11 |
| `ratecode_id` | bigint | FK `dim_ratecode` | BQ5, BQ10 |
| `ratecode_id_unrecognized` | bigint | | BQ5, BQ10 |
| `store_and_fwd_flag` | text | FK `dim_store_and_fwd` | BQ9 |
| `store_and_fwd_flag_unrecognized` | text | | BQ9 |
| `pu_location_id` | integer | FK `dim_zone` | BQ3 to BQ6, BQ8, BQ11 |
| `pu_location_id_unrecognized` | integer | | BQ3, BQ6, BQ8, BQ11 |
| `do_location_id` | integer | FK `dim_zone` | BQ3 to BQ5 |
| `do_location_id_unrecognized` | integer | | BQ3 |
| `payment_type` | bigint | FK `dim_payment_type` | BQ7, BQ8, BQ12 |
| `payment_type_unrecognized` | bigint | | BQ7, BQ12 |
| `fare_amount` | numeric(12,2) | | BQ6, BQ8, BQ10, BQ11 |
| `extra` | numeric(12,2) | | BQ6 |
| `mta_tax` | numeric(12,2) | | BQ6 |
| `tip_amount` | numeric(12,2) | | BQ6, BQ8 |
| `tolls_amount` | numeric(12,2) | | BQ6 |
| `improvement_surcharge` | numeric(12,2) | | BQ6 |
| `total_amount` | numeric(12,2) | | BQ4 to BQ7, BQ9 |
| `congestion_surcharge` | numeric(12,2) | | BQ6 |
| `airport_fee` | numeric(12,2) | | BQ5, BQ6 |
| `cbd_congestion_fee` | numeric(12,2) | | BQ6 |
| `request_source` | text | | BQ12 |
| `trip_duration_seconds` | double precision | CHECK `>= 0 AND < 'Infinity'` | BQ11 |
| `quality_flags` | text[] | NOT NULL, CHECK `array_position(quality_flags, NULL) IS NULL` | BQ4, BQ9 to BQ12 |
| `source_month` | text | NOT NULL, CHECK `YYYY-MM` form | BQ2, BQ12, month replacement |

Every nullable column also serves BQ12, which reports the coverage of each published field that
may be NULL.

The CHECK on the two doubles is written `>= 0 AND < 'Infinity'` because PostgreSQL orders NaN
above every number, so `>= 0` alone accepts NaN. The CHECK on `quality_flags` uses
`array_position`, because `NULL <> ALL (quality_flags)` is never false, so a CHECK written with
it accepts a NULL element. The table also carries these row-level CHECK intents.

- For each of the six pairs, at most one of the key column and its `_unrecognized` column is not
    NULL, for example `num_nonnulls(vendor_id, vendor_id_unrecognized) <= 1`.
- For each pair, the `_unrecognized` column is not NULL if and only if `quality_flags` contains
    the flag of the pair, for example
    `(vendor_id_unrecognized IS NOT NULL) = (quality_flags @> '{unrecognized_code:VendorID}')`.
- `pickup_hour` equals the hour of `tpep_pickup_datetime`, and both are NULL together.
- `pickup_date_key` is NULL, or `tpep_pickup_datetime` is not NULL and `pickup_date_key` equals
    the `YYYYMMDD` integer of its date. A comparison with a NULL pickup is NULL, which a CHECK
    accepts.
- `source_month` matches `^[0-9]{4}-(0[1-9]|1[0-2])$`.

The checks on `pickup_hour` and `pickup_date_key` detect a shift of the pickup wall clock during
the JDBC write. Such a shift changes the stored timestamp but not the keys that Spark computed
before the write.

### Dimension Tables

| Table | Column | Type | Constraint intent | Serves |
|---|---|---|---|---|
| `dim_date` | `date_key` | integer | PK, `YYYYMMDD` of `full_date` | Pickup date join |
| `dim_date` | `full_date` | date | NOT NULL, UNIQUE | BQ1 |
| `dim_date` | `year_month` | text | NOT NULL, `YYYY-MM` of `full_date` | BQ1, BQ2, BQ6, BQ7, BQ9, BQ11 |
| `dim_date` | `iso_day_of_week` | smallint | NOT NULL, CHECK between 1 and 7, 1 is Monday | BQ2 |
| `dim_date` | `day_name` | text | NOT NULL | BQ2 |
| `dim_date` | `is_weekend` | boolean | NOT NULL | BQ2 |
| `dim_zone` | `location_id` | integer | PK | BQ3, BQ4 |
| `dim_zone` | `zone_name` | text | NOT NULL | BQ3, BQ4, BQ5 |
| `dim_zone` | `borough_id` | smallint | NOT NULL, FK `dim_borough` | BQ3, BQ4, BQ6, BQ8, BQ11 |
| `dim_zone` | `service_zone_id` | smallint | NOT NULL, FK `dim_service_zone` | BQ3, BQ5 |
| `dim_zone` | `is_geographic` | boolean | NOT NULL | BQ3, BQ4 |
| `dim_borough` | `borough_id` | smallint | PK | Zone level join |
| `dim_borough` | `borough_name` | text | NOT NULL, UNIQUE | BQ3, BQ4, BQ6, BQ8, BQ11 |
| `dim_service_zone` | `service_zone_id` | smallint | PK | Zone level join |
| `dim_service_zone` | `service_zone_name` | text | NOT NULL, UNIQUE | BQ3, BQ5 |
| `dim_vendor` | `vendor_id` | integer | PK | BQ9 |
| `dim_vendor` | `vendor_name` | text | NOT NULL | BQ9 |
| `dim_ratecode` | `ratecode_id` | bigint | PK | BQ5, BQ10 |
| `dim_ratecode` | `ratecode_name` | text | NOT NULL | BQ5, BQ10 |
| `dim_payment_type` | `payment_type` | bigint | PK | BQ7, BQ8, BQ12 |
| `dim_payment_type` | `payment_type_name` | text | NOT NULL | BQ7, BQ12 |
| `dim_store_and_fwd` | `store_and_fwd_flag` | text | PK | BQ9 |
| `dim_store_and_fwd` | `store_and_fwd_name` | text | NOT NULL | BQ9 |

Key columns keep the contract type of their source field, so no value is narrowed or converted.

## Column Mapping

Every published column of the contract is kept in `dw.fact_trip`, and none is dropped. A pair
receives its source value in the key column, unless `quality_flags` holds the flag in the last
column, which sends it to the `_unrecognized` column. Flags keep the published field names.

| Contract field | Contract type | `dw.fact_trip` columns | PostgreSQL type | Governing flag |
|---|---|---|---|---|
| `VendorID` | int | `vendor_id`, `vendor_id_unrecognized` | integer | `unrecognized_code:VendorID` |
| `tpep_pickup_datetime` | timestamp_ntz | `tpep_pickup_datetime`, which also gives `pickup_date_key` and `pickup_hour` | timestamp | |
| `tpep_dropoff_datetime` | timestamp_ntz | `tpep_dropoff_datetime` | timestamp | |
| `passenger_count` | long | `passenger_count` | bigint | |
| `trip_distance` | double | `trip_distance` | double precision | |
| `RatecodeID` | long | `ratecode_id`, `ratecode_id_unrecognized` | bigint | `unrecognized_code:RatecodeID` |
| `store_and_fwd_flag` | string | `store_and_fwd_flag`, `store_and_fwd_flag_unrecognized` | text | `unrecognized_code:store_and_fwd_flag` |
| `PULocationID` | int | `pu_location_id`, `pu_location_id_unrecognized` | integer | `unrecognized_zone:PULocationID` |
| `DOLocationID` | int | `do_location_id`, `do_location_id_unrecognized` | integer | `unrecognized_zone:DOLocationID` |
| `payment_type` | long | `payment_type`, `payment_type_unrecognized` | bigint | `unrecognized_code:payment_type` |
| `fare_amount` | decimal(12,2) | `fare_amount` | numeric(12,2) | |
| `extra` | decimal(12,2) | `extra` | numeric(12,2) | |
| `mta_tax` | decimal(12,2) | `mta_tax` | numeric(12,2) | |
| `tip_amount` | decimal(12,2) | `tip_amount` | numeric(12,2) | |
| `tolls_amount` | decimal(12,2) | `tolls_amount` | numeric(12,2) | |
| `improvement_surcharge` | decimal(12,2) | `improvement_surcharge` | numeric(12,2) | |
| `total_amount` | decimal(12,2) | `total_amount` | numeric(12,2) | |
| `congestion_surcharge` | decimal(12,2) | `congestion_surcharge` | numeric(12,2) | |
| `airport_fee` | decimal(12,2) | `airport_fee` | numeric(12,2) | |
| `cbd_congestion_fee` | decimal(12,2) | `cbd_congestion_fee` | numeric(12,2) | |
| `request_source` | string | `request_source` | text | |
| `trip_duration_seconds` | double | `trip_duration_seconds` | double precision | |
| `quality_flags` | array\<string\> | `quality_flags`, in the published order | text[] | |
| `source_month` | string | `source_month` | text | |

`trip_id`, `pickup_date_key`, and `pickup_hour` are the only columns whose values the contract
does not publish. Each `_unrecognized` column holds the value of its published field.

## Worked Examples

Each example of the [contract](cleaned-data-contract.md#worked-examples) gives the fact row
below. Real examples quote rows of the pinned files. The key values that the contract does not
quote were read from these files on **7 December 2026**, with the query of the
[date and time policy](#date-and-time-policy). Each real example matched one row, except two:
the documented unknown code matches 51 July rows, and the missing code matches the 2,938,598
Flex Fare rows of the [measured baseline](cleaned-data-contract.md#measured-baseline). In
synthetic examples, a field that is not listed holds an ordinary documented value, so its key
column is set and its `_unrecognized` column is NULL. The last example comes from the date and
time policy. `trip_id` is not shown, because PostgreSQL assigns it.

The keys are listed in the order `vendor_id`, `ratecode_id`, `store_and_fwd_flag`,
`pu_location_id`, `do_location_id`, `payment_type`.

| Case | Keys | `_unrecognized` | `pickup_date_key` | `pickup_hour` | `quality_flags` |
|---|---|---|---|---|---|
| May file | 2, 2, `N`, 132, 170, 1 | All NULL | 20260501 | 0 | `{}` |
| Flex Fare | 1, NULL, NULL, 255, 79, 0 | All NULL | 20260601 | 0 | `{}` |
| Official unknown zone | 2, 1, `N`, 264, 233, 1 | All NULL | 20260601 | 5 | `{}` |
| Unmatched zone, synthetic | Ordinary, except `pu_location_id` 132 and `do_location_id` NULL | `do_location_id_unrecognized` 999 | From the pickup | From the pickup | `{unrecognized_zone:DOLocationID}` |
| Negative total | 2, 1, `N`, 132, 91, 4 | All NULL | 20260601 | 0 | `{}` |
| Month boundary | 1, 2, `N`, 132, 230, 1 | All NULL | 20260531 | 23 | `{}` |
| Pickup outside the file month | 2, 1, `N`, 163, 239, 1 | All NULL | 20260531 | 23 | `{pickup_outside_source_month}` |
| Inverted timestamps | 6, NULL, NULL, 71, 29, 0 | All NULL | 20260604 | 9 | `{dropoff_before_pickup}` |
| Equal timestamps | 7, 1, `N`, 140, 106, 1 | All NULL | 20260701 | 0 | `{}` |
| Very long distance | 2, 2, `N`, 132, 230, 1 | All NULL | 20260503 | 13 | `{above_review_marker:trip_distance}` |
| Across a clock change, synthetic | Ordinary | All NULL | 20260308 | 1 | `{}` |
| Skipped hour, synthetic | Ordinary | All NULL | 20260308 | 2 | `{nonexistent_local_time:tpep_pickup_datetime}` |
| Repeated hour, synthetic | Ordinary | All NULL | 20261101 | 0 | `{ambiguous_local_time:tpep_dropoff_datetime}` |
| Fraction of a cent, synthetic | Ordinary | All NULL | From the pickup | From the pickup | `{subcent:tip_amount}` |
| Documented unknown code | From the row, with `ratecode_id` 99 | All NULL | From the July pickup | From the pickup | `{}` |
| Missing code | As on a Flex Fare row, with `ratecode_id` NULL | All NULL | From the pickup | From the pickup | `{}` on 2,938,413 rows, `{above_review_marker:trip_distance}` on 183, and `{dropoff_before_pickup}` on 2, such as the inverted-timestamps row |
| Undocumented code, synthetic | Ordinary, except `ratecode_id` NULL | `ratecode_id_unrecognized` 42 | From the pickup | From the pickup | `{unrecognized_code:RatecodeID}` |
| Two flags, synthetic | Ordinary, except `do_location_id` NULL | `do_location_id_unrecognized` 999 | From the pickup | From the pickup | `{negative:trip_distance,unrecognized_zone:DOLocationID}` |
| No trip information, synthetic | No fact row | | | | |
| Several reasons, synthetic | No fact row | | | | |
| Pickup outside the calendar, July file, 2026-08-05 20:54:00 to 21:04:08 | 2, 1, `N`, 237, 48, 1 | All NULL | NULL, outside the calendar | 20 | `{pickup_outside_source_month}` |

The March and November examples lie outside the study period. Their rows load only after the
contract accepts their month and `dim_date` covers it, as the [calendar](#calendar) requires, so
they receive the date key of their pickup. They raise no `pickup_outside_source_month` flag,
because each pickup lies in its own file month. Arrays use the PostgreSQL text form.

## Handoffs

M4.2 consumes the following.

- `creation.sql` creates the nine tables of the [logical schema](#logical-schema) in the schema
    `dw`, with the names, types, and constraint intents given there.
- `insertion.sql` inserts the members of the [dimensions](#dimensions): the dictionary labels of
    the four code dimensions, the 8 boroughs and 5 service zones with their identifiers, the 265
    zones of snapshot `20260919T204934Z`, and the 92 calendar days.
- `insertion.sql` can run again on a loaded warehouse. It adds the missing members and changes
    no existing member or key.
- Physical design, such as indexes and partitioning, belongs to M4.2. A choice that changes a
    key of the logical schema changes this model first. A partition on `source_month` is one,
    because PostgreSQL requires the partition column in every unique key of a partitioned table.
- A month added to `TAXI_MONTHS` first requires the extension of `dim_date` in
    `insertion.sql`, as the [calendar](#calendar) states.

M4.3 consumes the following.

- Branch 2 inserts rows into `fact_trip` only. It never creates, alters, or drops a table (I7,
    D4), and never truncates `fact_trip`, because a truncate also removes the other months.
    Replaying a month removes the rows of its `source_month`, then inserts them again. M4.3 owns
    that mechanism.
- `trip_id` is left out of the insert.
- Columns are renamed to lowercase, as the [column mapping](#column-mapping) gives.
- Wall-clock values are identical after the JDBC load, with no shift caused by the time zone of
    the JVM or of the session.
- `pickup_date_key` is set only for a date that `dw.dim_date` holds, read from the warehouse, so
    `insertion.sql` stays the only source of the calendar.
- After the load, no row of the month has a NULL `pickup_date_key` while `dw.dim_date` holds the
    date of its pickup. A CHECK cannot read another table, so the load verifies it.
- After `dim_date` is extended, every month already loaded is replayed, so the check above holds
    again.
- The row count of each `source_month` equals `rows.accepted` in the
    [validation summary](../exo2_data_ingestion/README.md#validation-summary) of that month, at
    `nyc_metadata/tlc/validation/v1/source_month=YYYY-MM/summary.json`. The
    [fact table](#fact-table) gives the counts of the M3.2 run.

M4.3 loads the `accepted` view that the
[validation guide](../exo2_data_ingestion/README.md#accepted-rows-for-the-two-branches)
describes, inside the `persisted` block of the M3.2 job and in the same Spark job as M3.3. It
never reads `nyc_cleaned/` and does not wait for M3.3, as the
[roadmap](roadmap.md#sequencing-and-completion) states. It also fills each key or
`_unrecognized` column from the flags of the [join policy](#join-policy). It computes
`pickup_date_key` and `pickup_hour` as the [date and time policy](#date-and-time-policy) states.

M4.4 writes one query per business question in `exo3_sql_olap/`, with its expected result. The
queries use the predicates of the [join policy](#join-policy) and the eligible trips of each
question. The [worked examples](#worked-examples) give expected rows. The counts of this
document give expected totals: in BQ1, 11,458,193 - 68 = 11,458,125 trips with a date key and 68
without, and in BQ12, 271 flag occurrences on 271 flagged trips, because no trip of the three files
carries two flags.

These reference values were measured on the three pinned files on **8 December 2026**. BQ5 has
945,874 eligible trips counted once. Adding its pickup and drop-off roles would give 986,817,
because 40,943 trips have an airport at both ends, and 945,874 + 40,943 = 986,817. For BQ11, the
per-trip speed over all usable trips of the three files has a mean of 17.87 and a median of 9.00
miles per hour.

M5.1 selects the dashboard indicators among BQ1 to BQ12. M5.1 records an indicator outside these
questions as a new business question in this document before M5.3 builds it. M8.2 reuses the
justification of the [model choice](#model-choice).

## Versioning

This model implements version 1 of the cleaned data contract. Any new contract version requires a
review of this model before M4.3 loads rows under it. M4.3 owns this review. A new schema variant
that leaves the published row unchanged keeps version 1 and changes nothing here. A new flag
identifier also keeps version 1 and changes nothing here, because `quality_flags` accepts any
identifier. A new reference snapshot changes the members of the dimensions and requires the same
review, owned by M4.2.

## Decisions

| ID | Decision | Rationale | Implemented by |
|---|---|---|---|
| DM1 | The warehouse is a snowflake with one fact table | The assignment asks for snowflake tables, and the zone lookup holds the only hierarchy | M4.2 |
| DM2 | One fact row per accepted row of contract version 1 | Every question counts or sums trips, and M4.3 loads exactly these rows | M4.2, M4.3 |
| DM3 | `trip_id` is a PostgreSQL identity without business meaning | The source has no trip identifier, and identical rows are all kept | M4.2 |
| DM4 | Code and zone dimensions use the source codes as keys, with the contract types: `integer` for `VendorID` and the zones, `bigint` for `RatecodeID` and `payment_type` | M4.3 converts no key. A key and its `_unrecognized` column share one type, so `coalesce(<col>, <col>_unrecognized)` works for coverage and for BQ12. An undocumented code always fits its column, whatever its size | M4.2, M4.3 |
| DM5 | Borough and service zone have their own tables with surrogate keys, both referenced by `dim_zone` | Each name is stored once, and service zones do not nest in boroughs | M4.2 |
| DM6 | Only `insertion.sql` fills the dimensions | Every member is known before loading, and branch 2 stays the writer of trip rows only | M4.2 |
| DM7 | Each coded column has an `_unrecognized` companion without a foreign key | Missing, documented, and unrecognized values stay distinct without an invented member | M4.2, M4.3 |
| DM8 | Zones 264 and 265 are ordinary members with `is_geographic` false | The contract treats them as official rows that are not geographic | M4.2 |
| DM9 | The pickup wall clock gives `pickup_date_key` and `pickup_hour` | The contract computes activity from the pickup timestamp and never converts it | M4.3 |
| DM10 | `dim_date` covers 2026-05-01 to 2026-07-31, and a pickup outside it has a NULL date key | The calendar matches the study period and does not depend on trip values | M4.2, M4.3 |
| DM11 | No time-of-day dimension, and `pickup_hour` stays on the fact | An hour-grain dimension would have no attribute besides the hour | M4.2 |
| DM12 | `quality_flags` is a `text[]` column of the fact | Flag combinations form an open set, and a bridge needs trip keys before the insert | M4.2 |
| DM13 | `request_source` is a degenerate attribute | Its vocabulary is open and has no reference data | M4.2 |
| DM14 | `source_month` scopes the replacement of a month | It maps each row to one raw file, while 77 pickups fall outside their file month | M4.3 |
| DM15 | Column names are lowercase | PostgreSQL folds unquoted identifiers to lowercase, so queries need no quotes | M4.2, M4.3 |
