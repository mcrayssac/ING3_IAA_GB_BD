# Warehouse Scripts

M4.2 creates and fills the PostgreSQL warehouse of the
[dimensional model](../docs/dimensional-model.md). `creation.sql` creates the schema `dw` of
the database `nyc_taxi`, its nine tables, and their constraints. `insertion.sql` inserts the
members of every dimension. Both scripts run before branch 2 of exercise 2, which then inserts
trip rows into `dw.fact_trip` only ([I6, I7](../docs/architecture.md#interfaces),
[D4](../docs/architecture.md#decisions)). Neither script reads trip data or inserts a fact row.

M4.4 adds one read-only query per business question in `queries/`, the
[analytical queries](#analytical-queries) that the dashboard reads through I8.

## Workflow

[![M4.2 workflow. With the postgres service of Docker Compose running, creation.sql creates the schema dw of database nyc_taxi with nine tables, named primary key, unique, foreign key, and check constraints, and an index on the source_month column of fact_trip, following the logical schema of M4.1. insertion.sql then adds the 8 boroughs, the 5 service zones, the 265 zones of reference snapshot 20260919T204934Z, the 20 dictionary codes, and the 92 calendar days, without changing existing members. run_tests.sh runs both scripts twice on a disposable database and checks the schema, the reference data, the constraints, the zone lookup, and a replay on a loaded warehouse. Branch 2 of M4.3 then inserts trip rows only.](../docs/diagrams/m4-2-warehouse-scripts.svg)](../docs/diagrams/m4-2-warehouse-scripts.svg)

[Editable Excalidraw source](../docs/diagrams/m4-2-warehouse-scripts.excalidraw).

## Prerequisites and Run

Create `.env` from `.env.example` and set `PG_PASSWORD`, as the [setup](../README.md#setup)
describes. From the repository root, start PostgreSQL, then run the two scripts in order:

```bash
docker compose up -d postgres
docker compose exec -T postgres sh -c 'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < exo3_sql_olap/creation.sql
docker compose exec -T postgres sh -c 'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < exo3_sql_olap/insertion.sql
```

Compose passes `PG_DATABASE` and `PG_USER` of `.env` to the container as `POSTGRES_DB` and
`POSTGRES_USER`, and `psql` connects through the socket of the container. No PostgreSQL
client is needed on the host. Any other client runs the same scripts with the connection
values of the [configuration table](../docs/architecture.md#configuration): `PG_HOST`,
`PG_PORT`, `PG_DATABASE`, `PG_USER`, and `PG_PASSWORD`. The schema name is fixed to `dw`, so
`PG_SCHEMA` keeps its value `dw` for exercises 2 and 4.

Each script is one transaction of plain PostgreSQL SQL. With `ON_ERROR_STOP=1`, an error
stops `psql` with a nonzero status and leaves the warehouse unchanged.

## What the Scripts Create

`creation.sql` creates the tables, columns, types, and nullability of the
[logical schema](../docs/dimensional-model.md#logical-schema), in the order given there.
`dw.fact_trip.trip_id` is an identity generated always, so a writer cannot supply it. Every
primary key, unique, foreign key, and check constraint has a name that states its table and
rule.

| Prefix | Constraint | Examples |
|---|---|---|
| `pk_` | Primary key of each table | `pk_fact_trip`, `pk_dim_zone` |
| `uq_` | Unique natural key or name | `uq_dim_date_full_date`, `uq_dim_borough_borough_name` |
| `fk_` | Foreign key, named after its column | `fk_fact_trip_pu_location_id`, `fk_dim_zone_borough_id` |
| `ck_` | Check, named after its column and rule | `ck_fact_trip_trip_distance_range`, `ck_fact_trip_vendor_id_flag` |

The checks of `dw.fact_trip` implement every constraint intent of the model:

- `_range`: `pickup_hour` between 0 and 23, and `passenger_count`, `trip_distance`, and
    `trip_duration_seconds` at least 0. The two doubles must also be below `'Infinity'`,
    which rejects NaN.
- `ck_fact_trip_pickup_hour_value` and `ck_fact_trip_pickup_date_key_value`: the hour and
    the `YYYYMMDD` date key equal those of `tpep_pickup_datetime`, and a NULL pickup has
    neither.
- `ck_fact_trip_quality_flags_elements`: no NULL element in `quality_flags`.
- `ck_fact_trip_source_month_format`: `source_month` matches `^[0-9]{4}-(0[1-9]|1[0-2])$`.
- For each of the six coded columns, `_pair` allows at most one of the key column and its
    `_unrecognized` column, and `_flag` requires a value in the `_unrecognized` column exactly
    when `quality_flags` holds the flag of the
    [column mapping](../docs/dimensional-model.md#column-mapping).

The checks of `dw.dim_date` tie `date_key`, `year_month`, `iso_day_of_week`, `day_name`, and
`is_weekend` to `full_date`. Every check uses `extract` and arithmetic on dates and
timestamps without time zone, so it does not depend on the time zone, date style, or locale
of the session.

`insertion.sql` inserts the members of the [dimensions](../docs/dimensional-model.md#dimensions):

| Table | Members | Source |
|---|---:|---|
| `dim_borough` | 8 | Zone lookup, identifiers of the model |
| `dim_service_zone` | 5 | Zone lookup, identifiers of the model |
| `dim_zone` | 265 | `taxi_zone_lookup.csv` of snapshot `20260919T204934Z` |
| `dim_vendor` | 4 | Dictionary |
| `dim_ratecode` | 7 | Dictionary |
| `dim_payment_type` | 7 | Dictionary |
| `dim_store_and_fwd` | 2 | Dictionary |
| `dim_date` | 92 | Generated from 2026-05-01 to 2026-07-31 |

The zone rows are copied from the lookup in source order, with their text unchanged. The
script header records the source URL and the SHA-256 of the lookup and of the dictionary.

## Rerun and Calendar Extension

Both scripts can run again on a loaded warehouse. `creation.sql` creates only the objects that
are absent, and no statement drops or empties a table. A second run prints one notice per
existing object, such as `relation "dim_date" already exists, skipping`. `insertion.sql` adds
the missing members with `ON CONFLICT DO NOTHING`, changes no existing member or key, and
never touches `dw.fact_trip`.

A month added to `TAXI_MONTHS` first requires a calendar that covers it. Extend the bounds of
`dim_date` in `insertion.sql` and run the script again before branch 2 loads that month. M4.3
then replays every month already loaded, as the [calendar](../docs/dimensional-model.md#calendar)
requires. A new reference snapshot changes the members and requires the review that the
[versioning rules](../docs/dimensional-model.md#versioning) assign to M4.2.

## Analytical Queries

[![M4.4 workflow. Twelve query files, bq01 to bq12, answer the business questions BQ1 to BQ12 of the dimensional model. Each file is one read-only SELECT or WITH statement on the tables of schema dw of nyc_taxi, which M4.3 loaded, and returns a grouping column, the labels (missing) and (unrecognized), counts, sums with their coverage, and rows in a total order. A consumer such as the M5.3 dashboard reads the validation summary of each month, runs the I7 check of each month and then the query files in one REPEATABLE READ, READ ONLY transaction, and reads the summaries again. run_tests.sh runs each file on a fixture of 13 trips in a disposable database, and check_results.sh runs them on nyc_taxi in one read-only transaction against the reference values of the load.](../docs/diagrams/m4-4-analytical-queries.svg)](../docs/diagrams/m4-4-analytical-queries.svg)

[Editable Excalidraw source](../docs/diagrams/m4-4-analytical-queries.excalidraw).

M4.4 answers each [business question](../docs/dimensional-model.md#business-questions) of M4.1
with one file in `queries/`. The files only read the tables of the schema `dw`. They are the
analytical queries of [I8](../docs/architecture.md#interfaces), which the dashboard of M5.3
reads. The header comment of each file states its question, its groupings, and its columns in
order.

| File | Question | Groupings | Measures |
|---|---|---|---|
| `bq01_daily_monthly_trips.sql` | BQ1, trips per day and per month | `day`, `month`, `without_date_key` | `trips` |
| `bq02_weekday_hour_trips.sql` | BQ2, mean trips per weekday and hour | `weekday_hour`, `without_date_key`, `outside_source_months` | `trips`, `days`, `trips_per_day` |
| `bq03_zone_trips.sql` | BQ3, pickups and drop-offs per zone, borough, and service zone | `pickup_zone`, `pickup_borough`, `pickup_service_zone`, `dropoff_zone`, `dropoff_borough`, `dropoff_service_zone` | `trips`, `trips_share` |
| `bq04_zone_borough_flows.sql` | BQ4, zone and borough flows | `zone_flow`, `borough_flow` | `trips`, `trip_distance_mean`, `above_review_marker_trips`, `total_amount_mean`, coverages |
| `bq05_airport_trips.sql` | BQ5, airport trips and fees | `airport_role`, `airport_role_ratecode`, `total` | `trips`, `airport_fee_sum`, `total_amount_mean`, coverages |
| `bq06_amount_components.sql` | BQ6, amounts and their components | `month`, `without_date_key`, `pickup_hour`, `without_pickup_hour`, `pickup_borough` | `trips`, then `_sum`, `_coverage`, and `_incomplete` of the ten amounts |
| `bq07_payment_types.sql` | BQ7, payment types | `payment_type`, `payment_type_month`, `without_date_key` | `trips`, `trips_share`, `total_amount_sum`, coverage |
| `bq08_card_tips.sql` | BQ8, card tips | `pickup_hour`, `without_pickup_hour`, `pickup_borough` | `card_trips`, `usable_trips`, `tip_rate`, `tipped_share`, coverage |
| `bq09_vendors.sql` | BQ9, vendors | `vendor`, `vendor_month`, `without_date_key`, `vendor_store_and_fwd` | `trips`, `total_amount_sum`, `flagged_trips`, coverages |
| `bq10_rate_codes.sql` | BQ10, rate codes | One grouping, without a `grouping` column | `trips`, `fare_amount_mean`, `trip_distance_mean`, `above_review_marker_trips`, coverages |
| `bq11_trip_distributions.sql` | BQ11, distributions of distance, duration, speed, fare per mile, and passengers | `month`, `without_date_key`, `pickup_borough` | Means, medians, 90th percentiles, zero counts, coverages |
| `bq12_file_quality.sql` | BQ12, flags and field coverage of each source file | `source_month`, `source_month_flag`, `source_month_payment_type`, `source_month_request_source` | `trips`, `flagged_trips`, `flag_occurrences`, coverage of 22 fields |

### Query Conventions

- Each file is one `SELECT` or `WITH` statement of plain PostgreSQL SQL that ends with `;`,
    without `psql` commands, variables, settings, or writes. It names every table with the
    schema `dw`, and `dw.fact_trip` has the alias `f`.
- When a file returns several groupings, its first column, `grouping`, names the grouping of
    each row.
- Codes and zones follow the [join policy](../docs/dimensional-model.md#join-policy). A trip
    whose key and `_unrecognized` column are both NULL falls in the group `(missing)`. A trip
    with a value in the `_unrecognized` column falls in the group `(unrecognized)` of that
    value, and the code column shows `coalesce(<key>, <key>_unrecognized)`.
- A file returns the groups that hold trips, and also every member of a fixed set that its
    question names: each day and month of `dw.dim_date` in BQ1, each month in BQ6 and BQ11,
    the 7 x 24 weekday hours in BQ2, and each month of a payment type or vendor in BQ7 and BQ9.
    Trips are counted with `count(f.trip_id)`, so such a group has 0 trips and sums of 0. A sum
    is NULL when its group has trips but none of them holds a value.
- `<field>_coverage` is the fraction of the trips of the group whose value the measure can
    use, and `<measure>_incomplete` is true when that fraction is below 1. A mean or a rate
    uses only the trips that it covers. Shares are fractions of the trips of the grouping. No
    value is rounded.
- Months come from `year_month` of `dw.dim_date` through `pickup_date_key`, except in BQ12,
    which groups by `source_month`. The rows `without_date_key`, `without_pickup_hour`, and
    `outside_source_months` count the trips that the grouping before them leaves out, and
    hold only that count.
- Every trip of `dw.fact_trip` counts. `total_amount` is the reported total, negative amounts
    included, and no trip is excluded as an outlier.
- BQ12 holds the only month literal, `('2026-06', '2026-07')`, the months whose schema variant
    has `request_source`. Its `request_source` rows and coverage cover those months only.
- The final `ORDER BY` of each file is total. Codes sort by value, with an unrecognized code
    among the documented ones and `(missing)` last. Zones and boroughs sort documented members
    first, then `(unrecognized)`, then `(missing)`. BQ4 sorts each grouping by trips
    descending, then by its keys. Text keys compare with `COLLATE "C"`.
- No file calls `now()` or `to_char`, so the results do not depend on the time zone, date
    style, locale, or search path of the session.

### Reading Rule

The files do not check which months are complete. A reader applies the
[warehouse rule](../exo2_data_ingestion/README.md#branch-2-warehouse-load) of I7 around them. It
reads the validation summary of each month. Then, in one `REPEATABLE READ, READ ONLY`
transaction, it checks that `dw.fact_trip` holds `rows.accepted` rows of each month and none
without the key of a date that `dw.dim_date` holds, and runs the queries. It reads the
summaries again and keeps the results only when they did not change.

With `.env` in place and the warehouse loaded, run one file from the repository root:

```bash
{ echo 'BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY;'; cat exo3_sql_olap/queries/bq07_payment_types.sql; echo 'ROLLBACK;'; } \
    | docker compose exec -T postgres sh -c 'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

`tests/check_results.sh` applies the whole rule to the twelve files, as
[Tests and Verified Platform](#tests-and-verified-platform) describes.

### Expected Results

The warehouse that M4.3 loaded holds 11,458,193 trips. `check_results.sh` asserts the values of
the second column. The third column gives other values that the same files returned on
**11 December 2026**. `tests/queries_test.sql` holds the expected rows of every file for a
fixture of 13 trips, computed by hand.

| Question | Asserted | Other values |
|---|---|---|
| BQ1 | 11,458,125 trips with a date key over the days and over the months, 68 without, and one row for each of the 92 days and 3 months | 4,090,823, 3,837,239, and 3,530,063 trips in May, June, and July |
| BQ2 | 168 weekday and hour rows, 68 trips without a date key, 0 outside the source months, 11,458,193 in all | |
| BQ3 | Each grouping adds up to 11,458,193 trips and its shares to 1. Pickup zones 264 and 265 have 12,737 and 6,518 trips, and no key is missing | No group `(unrecognized)` |
| BQ4 | Each grouping adds up to 11,458,193 trips, in descending order, and flows with zone 264 or 265 have no mean distance | Zone 237 to zone 236 leads with 73,211 trips, and Manhattan to Manhattan has 9,286,347 |
| BQ5 | 945,874 trips with an airport, 986,817 over both roles, and 40,943 with an airport at both ends. The rate code rows of each airport and role add up to its trips | `airport_fee_sum` 1,456,003.25 with a coverage of 0.9649, so `airport_fee_incomplete` is true, and `total_amount_mean` 77.41 |
| BQ6 | `total_amount` is 347,859,833.11 over the hours and over the boroughs. The three files report 124,709,721.43, 117,093,902.13, and 106,056,209.55. The months hold the total minus the trips without a date key | The months hold 124,709,160.83, 117,093,650.68, and 106,054,738.04, and the 68 trips without a date key 2,283.56 |
| BQ7 | 2,938,598 Flex Fare trips, 2 of code 5, none of code 6, and 68 without a date key. 11,458,193 trips and 347,859,833.11, with shares adding up to 1 in each month | Flex Fare 0.2565 of the trips and 94,767,851.47. Credit card 7,342,917 trips and 224,288,579.50, cash 1,076,359, no charge 34,082, dispute 66,235, and code 5 0.00 |
| BQ8 | The hours and the boroughs each hold the 7,342,917 card trips of BQ7, and the usable trips have a tip and a fare above 0 | 7,341,148 usable trips |
| BQ9 | 11,458,193 trips, 347,859,833.11, and 271 flagged trips | Curb Mobility 9,276,780 trips, 285,400,527.03, and 270 flagged trips. Creative Mobile Technologies 2,014,294 and 57,788,028.09. Helix 143,314 and 3,918,635.73. Myle 23,805, 752,642.26, and 1 flagged trip |
| BQ10 | 195,743 trips of code 99, 2,938,598 without a rate code, and 192 above the review marker | |
| BQ11 | Over the boroughs, 369,459 zero distances, 31,551 zero passenger counts, 192 trips above the review marker, and a mean speed of 17.87 mph. A median speed of 9.00 mph over every usable trip | |
| BQ12 | The values of the next two tables, the trips of each file equal to `rows.accepted`, and the trips and coverage of each file and payment code equal to `coverageByPaymentType` of its summary | |

| BQ12 by file | 2026-05 | 2026-06 | 2026-07 |
|---|---:|---:|---:|
| Trips | 4,090,836 | 3,837,248 | 3,530,109 |
| Flagged trips | 78 | 85 | 108 |
| Trips without a date key | 13 | 16 | 39 |
| `above_review_marker:trip_distance` | 64 | 67 | 61 |
| `dropoff_before_pickup` | - | 1 | 1 |
| `pickup_outside_source_month` | 14 | 17 | 46 |

| `request_source` | 2026-06 | 2026-07 |
|---|---:|---:|
| NULL | 2,824,068 | 2,560,692 |
| `HV0003` | 927,698 | 739,048 |
| `A` | 76,711 | 223,309 |
| `EH0004` | 8,107 | 6,409 |
| `CC` | 664 | 642 |
| `EH0010` | - | 9 |

A dash marks a group without trips, for which BQ12 returns no row. The flag occurrences of
each file equal the `flags` counts of its summary, 271 in all, on 271 flagged trips. The file
of 2026-05 has no `request_source`, so BQ12 returns no `request_source` row for it.

## Decisions

| Decision | Rationale |
|---|---|
| Every table is qualified with the schema `dw`, which `creation.sql` creates | I6 fixes the schema, and plain SQL reads no environment variable. |
| The scripts run through `psql` inside the `postgres` container | No client is needed on the host, and Compose passes the `.env` values to the container. |
| Each script is one transaction of plain PostgreSQL SQL, without `psql` commands | A failed run changes nothing, and any client can run the scripts. |
| Every key and check constraint is named with a `pk_`, `uq_`, `fk_`, or `ck_` prefix | Errors of branch 2 and the tests identify the violated rule. |
| One index, on `dw.fact_trip (source_month)`, and no partition | M4.3 replaces a month by its `source_month` among 11,458,193 rows. A partition would change the primary key, which the model must allow first. The query plans of M4.4 need no other index. |
| The 265 zones are literal rows whose level identifiers are resolved by name | The lookup is not in Git, so the script stays self-contained. A name missing from a level table fails the NOT NULL constraint instead of dropping a zone. |
| Borough and service-zone identifiers are written explicitly | They follow the model, whatever the collation of the database. |
| Day names come from an array indexed by the ISO day | The calendar does not depend on the locale of the server. |
| Each query first aggregates `dw.fact_trip` on its own columns, then joins the dimensions to the groups | One pass over 11,458,193 rows yields a few thousand groups. Joining first sorted every row, and BQ4 took 31 seconds instead of 3. |
| The query files use no index besides `source_month` | Every file reads the whole fact table with a sequential scan, in parallel except in BQ5. Sorts and hash aggregates spill to disk with the default `work_mem`, most of all for the percentiles of BQ11, and an index avoids neither. |
| A query returns only the groups that hold trips, except the fixed sets that its question names | A dashboard can draw days, months, and weekday hours without gaps and does not receive thousands of empty zone pairs. |
| At borough and service-zone level, all unrecognized zones form one group `(unrecognized)` without a source value | An unrecognized zone has no borough or service zone, so its codes cannot be split further. |
| BQ4 keeps `trip_distance_coverage` when `trip_distance_mean` is NULL | Zones 264 and 265 are not geographic, so their mean distance has no meaning, but the share of reported distances still describes the flow. |
| The rows `without_date_key`, `without_pickup_hour`, and `outside_source_months` hold only their trip count | They close the total of a grouping, and the groupings over every trip already hold their amounts. |
| BQ10 has no `grouping` column | It returns one grouping, and the column is required only when a file returns several. |
| Codes sort by value, with `(missing)` last, and zones sort documented, unrecognized, then missing | The order follows the dictionary and puts the groups outside it at the end. |
| BQ12 reports a NULL `request_source_coverage` for 2026-05 | The May file has no `request_source` column, and a coverage of 0 would describe an empty column. |
| BQ5 identifies an airport zone by its service zone, `Airports` or `EWR` | The zone lookup names JFK and LaGuardia under `Airports` and Newark under `EWR`, so no zone identifier is written in the query. |
| Text sort keys use `COLLATE "C"` | The order then does not depend on the collation of the database. |

## Tests and Verified Platform

With the `postgres` service running, from the repository root:

```bash
./exo3_sql_olap/tests/run_tests.sh
```

The script creates a database named `m42_test_<UTC time>_<pid>` and drops it on exit, also
after a failure or an interruption. It never opens `nyc_taxi`. It exits with a nonzero status
at the first failed check.

1. It runs `creation.sql` and `insertion.sql` twice and requires identical `pg_dump` output of
    the schema `dw`, structure and rows, after each pass.
2. `schema_test.sql` compares the catalog with the logical schema: 56 columns with their
    order, types, and nullability, the identity of `trip_id`, 47 named constraints with
    their columns and referenced tables, and the only index outside the constraints.
3. `reference_data_test.sql` compares every code label, the borough and service-zone
    identifiers, the special zones 1, 132, 138, 264, and 265, the zone counts per level,
    and the calendar with the model.
4. `constraints_test.sql` inserts, in a transaction that is rolled back, the 26 fact rows of
    the worked examples and of the other accepted cases, and checks their stored values.
    It then requires 65 invalid statements to fail with the expected SQLSTATE and the
    expected constraint or column. PostgreSQL evaluates NOT NULL first, then checks in
    name order, then foreign keys, and each case violates its expected constraint and none
    evaluated before it.
5. `queries_test.sql` receives the files of `queries/` in a temporary table and inserts 13
    trips in a transaction that is rolled back. It runs each file through a cursor, which
    accepts one statement only, in a subtransaction set to read only, and requires a write to
    fail there. It compares the rows of every file with results computed by hand, then checks
    their order, their columns and types, and the text rules of the
    [query conventions](#query-conventions), and that `EXPLAIN` shows tables of `dw` only.
    It runs the files again after it changes the collation of the text columns, the
    `search_path`, the time zone, the date style, and the locale settings, and requires the
    same rows in the same order. On an empty fact table, it requires the fixed groups with 0
    trips and sums of 0.
6. When the lookup of snapshot `20260919T204934Z` is staged at
    `data/reference/tlc/20260919T204934Z/taxi_zone_lookup.csv`, the script checks its SHA-256,
    loads it, and compares its 265 rows with `dim_zone` and its levels in both directions.
    Otherwise it reports that the comparison is skipped.
7. `replay_prepare.sql` loads one trip, removes one day and one zone, and renames one vendor.
    After `insertion.sql` runs again, `replay_verify.sql` requires the day and the zone to
    return, the vendor to keep its new name, and the trip row to stay unchanged.

On **8 December 2026**, the script passed with **123 checks**: 4 schema checks, 18 reference
data checks, 94 constraint checks, 2 zone lookup checks, and 5 replay checks. The staged
lookup matched its SHA-256, and no row differed in either direction. Seven deliberate defects,
each applied alone to a script and then reverted, made the run fail at the expected check: a NaN
accepted by `trip_distance`, a renamed check, a NULL flag accepted by an `<> ALL` check, a
changed vendor label, zone 265 marked geographic, a zone insert without `ON CONFLICT`, and a
renamed index. SIGINT sent to the process group of a run, as Ctrl-C does, stopped it with
status 130, and SIGTERM with status 143. No disposable database remained after these runs.

The same day, both scripts ran twice on `nyc_taxi`, which held no schema `dw` before. The
schema and reference data checks then passed on it, and `dw.fact_trip` held no row. The
password of `.env` also opened a TCP session to the existing PostgreSQL volume.

On **11 December 2026**, with the query files, the script passed with **286 checks**: 4 schema
checks, 18 reference data checks, 94 constraint checks, 163 query checks, 2 zone lookup checks,
and 5 replay checks. Ten deliberate defects, each applied alone to a query file and then
reverted, made the run fail at the expected check: the days of BQ1 counted with `count(*)`, the
group `(unrecognized)` removed from BQ7, the total of BQ6 rebuilt from its components, the
total of BQ5 taken from the role rows, May added to the `request_source` months of BQ12, a
sum of BQ7 replaced by 0 when NULL, card trips of BQ8 with a fare of 0 counted as usable,
`COLLATE "C"` removed from the flag order of BQ12, the days of BQ2 counted over the whole
calendar, and every flow of BQ4 marked geographic. The missing collation changed the order only
under another collation, and the run failed at the check of the changed session.

With the `postgres` and `rustfs` services running and the warehouse loaded, from the
repository root:

```bash
./exo3_sql_olap/tests/check_results.sh
```

The script reads the validation summary of each month from RustFS, at `RUSTFS_ENDPOINT` or
`http://localhost:9000`, and sends one transaction to `nyc_taxi`:
`BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY`, the summaries and the query files as
transaction settings, `results_test.sql`, then `ROLLBACK`. `results_test.sql` applies the
[reading rule](#reading-rule) to each month, runs the twelve files through a cursor, and
compares their rows with the [expected results](#expected-results) and with the summaries. The
script then reads the summaries again and requires the same bytes. It creates no object and
exits with a nonzero status when a check fails.

On **11 December 2026**, `check_results.sh` passed with **30 checks**: 3 checks of the reading
rule and 27 checks of the results. The summaries of the three months did not change, and the
run took about 121 seconds. A cursor runs without parallel workers, so each file took 2.7 to
39.9 seconds there. Run on its own with `EXPLAIN (ANALYZE, BUFFERS)`, each file took 1.9 to
37.1 seconds, with two parallel workers except BQ5. BQ11 is the slowest, because its
percentiles sort on disk with the default `work_mem` of 4 MB, up to about 950 MB.

On 8 December 2026, the verified platform was macOS 27.2.1 ARM64 with Docker Engine 29.4.3,
Docker Compose 5.1.3, and PostgreSQL 18.7 from the `postgres:18-alpine` image, with its `psql`
and `pg_dump`. On 11 December 2026, it was the same, except for Docker Engine 29.10.1 and
Docker Compose 5.8.1. Other PostgreSQL versions and other clients were not tested.
