# Warehouse Scripts

M4.2 creates and fills the PostgreSQL warehouse of the
[dimensional model](../docs/dimensional-model.md). `creation.sql` creates the schema `dw` of
the database `nyc_taxi`, its nine tables, and their constraints. `insertion.sql` inserts the
members of every dimension. Both scripts run before branch 2 of exercise 2, which then inserts
trip rows into `dw.fact_trip` only ([I6, I7](../docs/architecture.md#interfaces),
[D4](../docs/architecture.md#decisions)). Neither script reads trip data or inserts a fact row.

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

## Decisions

| Decision | Rationale |
|---|---|
| Every table is qualified with the schema `dw`, which `creation.sql` creates | I6 fixes the schema, and plain SQL reads no environment variable. |
| The scripts run through `psql` inside the `postgres` container | No client is needed on the host, and Compose passes the `.env` values to the container. |
| Each script is one transaction of plain PostgreSQL SQL, without `psql` commands | A failed run changes nothing, and any client can run the scripts. |
| Every key and check constraint is named with a `pk_`, `uq_`, `fk_`, or `ck_` prefix | Errors of branch 2 and the tests identify the violated rule. |
| One index, on `dw.fact_trip (source_month)`, and no partition | M4.3 replaces a month by its `source_month` among 11,458,193 rows. A partition would change the primary key, which the model must allow first. Other indexes wait for the query plans of M4.4. |
| The 265 zones are literal rows whose level identifiers are resolved by name | The lookup is not in Git, so the script stays self-contained. A name missing from a level table fails the NOT NULL constraint instead of dropping a zone. |
| Borough and service-zone identifiers are written explicitly | They follow the model, whatever the collation of the database. |
| Day names come from an array indexed by the ISO day | The calendar does not depend on the locale of the server. |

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
5. When the lookup of snapshot `20260919T204934Z` is staged at
    `data/reference/tlc/20260919T204934Z/taxi_zone_lookup.csv`, the script checks its SHA-256,
    loads it, and compares its 265 rows with `dim_zone` and its levels in both directions.
    Otherwise it reports that the comparison is skipped.
6. `replay_prepare.sql` loads one trip, removes one day and one zone, and renames one vendor.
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

The verified platform was macOS 27.2.1 ARM64 with Docker Engine 29.4.3, Docker Compose 5.1.3,
and PostgreSQL 18.7 from the `postgres:18-alpine` image, with its `psql` and `pg_dump`.
Other PostgreSQL versions and other clients were not tested.
