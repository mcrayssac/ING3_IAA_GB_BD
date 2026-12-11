# Shared Trip Validation, Cleaned Parquet, and Warehouse Load

The `validate` command checks the raw May to July 2026 trip files once, against
version 1 of the [cleaned data contract](../docs/cleaned-data-contract.md). For each
month, it reads the raw object from RustFS, decides the fate of every row, replaces
the quarantine partition of the month, and writes a validation summary last (M3.2).

With `--publish-cleaned`, the same run also writes the accepted rows as cleaned
Parquet and certifies them with a publication receipt (M3.3). Without this flag,
nothing under `nyc_cleaned/` changes. Programs that read the cleaned files must first
[check the markers and the stored files](#reading-a-cleaned-month).

With `--load-warehouse`, the same run also replaces the rows of each month in the
`dw.fact_trip` table of PostgreSQL, before the markers are written (M4.3). Without
this flag, the command opens no PostgreSQL connection. The two flags combine, and both
branches read the same validated rows in the same Spark job. Programs that query the
warehouse must first [check the month](#branch-2-warehouse-load).

The command never reads `data/raw/`, never changes raw or reference objects, warehouse
tables, or dimension members, and removes no duplicate row.

## Workflow

This diagram follows a run without `--publish-cleaned`:

[![M3.2 workflow. sbt validate, runMain Validate, or spark-submit parses the configuration and reads the zone lookup once. For each month, the raw object is identified by size and SHA-256, its schema is checked, and every row is adjudicated once. Inside one persisted evaluation, the summary is computed, the rejected rows are staged and read back, the old summary is withdrawn, the quarantine partition is replaced and verified, and the new summary is written last. A blocked month changes no object. The start and end of each month are logged, and a final report lists every requested month, also after an interruption. The accepted rows reach the cleaned Parquet writer of M3.3 only with --publish-cleaned, and the PostgreSQL loader of M4.3 only with --load-warehouse.](../docs/diagrams/m3-2-shared-validation.svg)](../docs/diagrams/m3-2-shared-validation.svg)

[Editable Excalidraw source](../docs/diagrams/m3-2-shared-validation.excalidraw).

With the flag, the same run also publishes the accepted rows:

[![M3.3 workflow. One validation per month feeds two outputs. Every run stages the rejected rows outside the quarantine dataset, withdraws summary.json, replaces the quarantine partition, and writes summary.json. Only with --publish-cleaned, the run also stages the accepted rows outside the cleaned dataset, withdraws publication.json after summary.json, replaces the cleaned partition, and writes publication.json once both partitions are verified. summary.json is withdrawn first and written last. A reader uses the month only when both markers exist and agree on the contract, the inputs, and the rows, and when the stored files are exactly those that publication.json lists.](../docs/diagrams/m3-3-cleaned-publication.svg)](../docs/diagrams/m3-3-cleaned-publication.svg)

[Editable Excalidraw source](../docs/diagrams/m3-3-cleaned-publication.excalidraw).

With `--load-warehouse`, the same run also loads the accepted rows into the warehouse,
with or without `--publish-cleaned`:

[![M4.3 workflow. validate --load-warehouse first reads dw.dim_date once per run, and an unreadable or empty calendar blocks every month. Each month is validated once, and every branch shares the result. Every run stages the rejected rows, withdraws summary.json, replaces the quarantine partition, and writes summary.json last. Only with --publish-cleaned, the run also stages the accepted rows, withdraws publication.json after summary.json, replaces the cleaned partition, and writes publication.json before summary.json. Only with --load-warehouse, after the partitions are read back and before both markers, FactTrip maps the accepted rows to the 32 columns of dw.fact_trip, the driver deletes the rows of the source month, the executors append the new rows through Spark JDBC, and the driver checks the row count and the calendar keys. A failed or interrupted load leaves the month without publication.json and summary.json, with rows absent or partial, until a replay with the same flags. A dashboard queries a month only when summary.json is the same before and after the read, and when one snapshot of dw.fact_trip shows rows.accepted rows of that month, none missing its date key.](../docs/diagrams/m4-3-warehouse-ingestion.svg)](../docs/diagrams/m4-3-warehouse-ingestion.svg)

[Editable Excalidraw source](../docs/diagrams/m4-3-warehouse-ingestion.excalidraw).

## Prerequisites and Run

Select JDK 21 through `JAVA_HOME` using the [toolchain guide](../docs/scala-toolchain.md).
RustFS must hold the trip files and the reference snapshot published by
[`upload`](../exo1_data_retrieval/docs/publication.md). With `docker compose up -d rustfs`
running at the repository root, use Bash or Zsh:

```bash
cd exo2_data_ingestion
sbt shutdown
export TAXI_MONTHS='2026-05,2026-06,2026-07'
export SPARK_MASTER='local[2]'
export S3_ENDPOINT='http://localhost:9000'
export S3_BUCKET='nyc-taxi'
sbt --batch 'validate; shutdown'
```

These exports repeat the defaults and can be omitted. Other supported commands:

```bash
sbt --batch 'validate 2026-06; shutdown'
sbt --batch 'validate --publish-cleaned; shutdown'
sbt --batch 'validate 2026-05,2026-07 --publish-cleaned; shutdown'
sbt --batch 'validate --help; shutdown'
sbt --batch 'runMain nyctaxi.cli.Validate 2026-06 --publish-cleaned; shutdown'
```

`--load-warehouse` also needs the `postgres` service, with the tables and dimension
members of [`creation.sql` and `insertion.sql`](../exo3_sql_olap/README.md), and the
password of `.env`. The first line below reads it without printing it:

```bash
export PG_PASSWORD="$(sed -n 's/^PG_PASSWORD=//p' ../.env)"
sbt --batch 'validate --load-warehouse; shutdown'
sbt --batch 'validate 2026-06 --publish-cleaned --load-warehouse; shutdown'
```

Both forms launch `nyctaxi.cli.Validate`, the main class that `spark-submit` also
uses. An optional comma-separated month list overrides `TAXI_MONTHS`. The
`--publish-cleaned` and `--load-warehouse` flags go before or after the months, in any
order, and have no environment variable. Any other argument is rejected with exit
status 2.

| Setting | Default | Constraint |
|---|---|---|
| `TAXI_MONTHS` | `2026-05,2026-06,2026-07` | Nonempty subset without duplicates |
| `SPARK_MASTER` | `local[2]` | `local`, `local[N]`, `local[*]`, or `spark://host:port` under `spark-submit` |
| `S3_ENDPOINT` | `http://localhost:9000` | HTTP(S) origin without embedded credentials |
| `S3_BUCKET` | `nyc-taxi` | Valid bucket name |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | `rustfsadmin` | Nonempty, never printed or recorded |
| `PG_HOST` | `localhost` | Host name or IPv4 address |
| `PG_PORT` | `5432` | 1 to 65535 |
| `PG_DATABASE` | `nyc_taxi` | Letters, digits, and underscores |
| `PG_USER` | `nyc_taxi` | Nonempty |
| `PG_PASSWORD` | None | Nonempty, never printed or recorded |
| `PG_SCHEMA` | `dw` | Lowercase unquoted identifier |

The `PG_*` settings are read only with `--load-warehouse`, so a run without the flag
needs no `PG_PASSWORD`. The JDBC URL is
`jdbc:postgresql://${PG_HOST}:${PG_PORT}/${PG_DATABASE}` and holds no credential. The
user and the password travel as connection properties, and the password is replaced by
`[redacted]` in every printed message.

The application reads process environment variables and does not load `.env`.
Restart the sbt server after environment or JDK changes. The sbt launches fork a
JVM with a 2 GB heap. They do not ship the application classes to a cluster, so a
`spark://` master is rejected outside `spark-submit`, with exit status 2.

A line is printed when a month starts and as soon as it ends, so the log of a run
that was killed still shows every finished month. The run closes with a report of
every requested month and a total:

```text
2026-06: STARTED
2026-06: OK read 3837248, accepted 3837248, rejected 0, summary nyc_metadata/tlc/validation/v1/source_month=2026-06/summary.json
Report:
2026-06: OK read 3837248, accepted 3837248, rejected 0, summary nyc_metadata/tlc/validation/v1/source_month=2026-06/summary.json
Summary: 1/1 months validated
```

With `--publish-cleaned`, the `OK` line of a month ends with the keys of both markers,
`, summary <summary key>, publication <receipt key>`. With `--load-warehouse`, it then
ends with the number of rows that `dw.fact_trip` holds for the month after the load,
`, fact_trip rows <count>`.

| Status in the report | Meaning |
|---|---|
| `OK` | The month is validated and its summary is written. With `--publish-cleaned`, its cleaned partition and its receipt are written too. With `--load-warehouse`, its warehouse rows are loaded and checked before the markers |
| `BLOCKED` | A month-level rule of the contract, the zone lookup, or the warehouse calendar was refused. No object and no warehouse row changed |
| `FAILED` | Any other error, described on the line |
| `INTERRUPTED` | The month was running when Ctrl-C arrived. The line gives the state of its summary |
| `NOT STARTED` | Ctrl-C arrived before this month, and this run changed nothing for it |

Exit codes are 0 when every month is `OK`, 1 when a month is blocked or failed, 2 for
invalid arguments or configuration, and 130 when an interruption left a month
unfinished. Through sbt, any nonzero child status ends the command with sbt
status 1, and the log gives the original code. After a failed command, run
`sbt shutdown` separately. Spark logs go to stderr, which sbt labels `[error]`.
A `MemoryStore` or `BlockManager` warning about cache space only says that a part
of the month moved to disk.

## What Happens to a Month

The zone lookup is read once per run. With `--load-warehouse`, the run then checks that
the rows come from version 1 of the contract, that `dw.fact_trip` exists, and reads the
dates of `dw.dim_date` once. Months are then processed one at a time and fail
independently. The first part changes no object:

- The raw object `nyc_raw/yellow_tripdata_YYYY-MM.parquet` is read once to record its
    size and SHA-256.
- The schema is compared with the variant that the contract lists for this month.
    June or July without `request_source` does not match, and neither does May with it.
- Every row is adjudicated, and the result is persisted in memory with overflow to
    disk. The summary and every output read this single evaluation.
- The summary is computed, which checks that rows read equal rows accepted plus rows
    rejected.

The outputs are then written in the order of the third diagram. Steps 2, 4, and 6 and
the receipt of step 7 run only with `--publish-cleaned`. The warehouse load of step 7
runs only with `--load-warehouse`.

1. Staging files left by a stopped run are removed. The rejected rows are written to
    `nyc_quarantine/_staging_YYYY-MM/`, then read back in full to check their columns
    and their number.
2. The accepted rows are staged and checked in the same way, under
    `nyc_cleaned/_staging_YYYY-MM/`.
3. The previous summary is deleted. From here, the month has no valid result until
    step 8.
4. The previous publication receipt is deleted. From here, the cleaned partition is
    not certified until step 7.
5. The files of the public quarantine partition are deleted and the staged files take
    their place. Other months are not touched.
6. The cleaned partition is replaced in the same way.
7. The quarantine partition is read back, and with `--publish-cleaned` the cleaned
    partition too. Each must hold exactly the moved files and the expected number of
    rows. With `--load-warehouse`, the rows of the month in `dw.fact_trip` are then
    replaced and checked, as the [warehouse load](#branch-2-warehouse-load) describes.
    With `--publish-cleaned`, the new receipt is written last.
8. The new summary is written.

A missing raw object, a missing lookup, a lookup with another SHA-256, a repeated
`LocationID`, or an unexpected schema blocks the month before any row is adjudicated.
A lookup problem blocks every requested month. With `--load-warehouse`, so does a
warehouse that cannot be reached, a missing `dw.fact_trip`, an empty `dw.dim_date`, or
another contract version, before any month starts. A blocked month changes no object
and no warehouse row, so its earlier partitions, markers, and warehouse rows stay as
they were. The `BLOCKED` line names the cause. For a schema, it lists each column that
is missing or was not reviewed:

```text
2026-06: BLOCKED 2026-06 differs from schema variant B: request_source string missing
2026-05: BLOCKED 2026-05 differs from schema variant A: request_source string not reviewed
```

## Replay, Failure, and Interruption

When no other run is writing the month, running the command again is always safe and is
the way to recover. A replay replaces the outputs of the requested months only, including
when an output has no row left. What a stopped run leaves depends on the last step it
completed:

| The run stopped | Summary | Receipt and cleaned partition | Recovery |
|---|---|---|---|
| Before step 3 | Unchanged | Unchanged | None needed |
| After step 3, with the receipt still in place | None | Unchanged | Any successful run of the month |
| After step 4, before the new receipt | None | No receipt, and the partition can be empty or partial | A run with `--publish-cleaned` |
| After step 7, before the new summary | None | New and verified | Any successful run of the month |

With `--load-warehouse`, the load of step 7 deletes the rows of the month in
`dw.fact_trip` before it appends the new ones. A run that stops during the load or its
check leaves the month without summary, and without receipt when it also had
`--publish-cleaned`. Its warehouse rows can be absent, partial, or duplicated, or lack
date keys, and the rows of other months are not touched. A run without
`--load-warehouse` restores the summary only and leaves these rows as they are. The
[warehouse rule](#branch-2-warehouse-load) then refuses the month while its rows are
absent, partial, or duplicated, or while a row lacks the key of a date that
`dw.dim_date` holds. It accepts the month when its rows are complete with their keys,
as after a run that stopped once its check had passed. A replay with `--load-warehouse`
restores the month in every case.

- After step 3, the quarantine partition can be empty or partial. Its readers must
    check that the summary exists.
- A run without `--publish-cleaned` never goes beyond the second row. It restores a
    missing summary but never a missing receipt.
- Validating a published month again without the flag leaves its cleaned files and its
    receipt unchanged. They stay valid, because the raw object and the lookup did not
    change.
- A summary with zero rejected rows means that the month was validated and that no
    row was rejected. A missing summary means that there is no valid result.
- A run that stops while it stages or replaces a partition can leave staging files.
    The next run of the month removes those of the quarantine. Those under
    `nyc_cleaned/_staging_YYYY-MM/` stay until the next run with `--publish-cleaned`.
    An interrupted publication can also leave a pending multipart upload there. Object
    listings do not show it, and the next run with `--publish-cleaned` removes it too.
    An absent staging directory does not prove that the month is valid. Only the summary
    does, and a cleaned month also needs the [reader rule](#reading-a-cleaned-month).
- The first Ctrl-C cancels the running Spark job, starts no other month, prints the
    report, and exits with status 130. A second Ctrl-C stops the JVM at once, without
    a report.
- S3A never retries and the AWS SDK retries a request once. A longer storage error
    fails the month. On a cluster, Spark also retries failed tasks.
- Only one run may write a given month at a time. No lock enforces this. When two runs
    with `--publish-cleaned` write a month together, one or both can end `FAILED`, and
    the month can be left without markers. Both can also end `OK` with markers that
    agree, while the receipt lists files that are no longer stored. The fourth check of
    the [reader rule](#reading-a-cleaned-month) reveals this case. One single replay
    with `--publish-cleaned` restores the month. The source catalog describes the
    [observed cases](../docs/data-sources.md#interruption-storage-failure-and-simultaneous-runs).

After an interruption, the command reads the summary of the running month again. The
`INTERRUPTED` line then says what to do. A replay keeps the `--publish-cleaned` and
`--load-warehouse` flags of the interrupted run:

| Message | Action |
|---|---|
| `previous result unchanged` | None. The earlier markers and partitions did not change. A month that had no receipt still has none |
| `new result complete` | None. Ctrl-C arrived just after the new summary was written |
| `no summary, no valid result, replay the month` | Replay. The summary was withdrawn or never existed |
| `state unknown, replay the month` | Replay. The storage failed or did not answer within five seconds |

This is the output of a replay of June and May, interrupted during May:

```text
2026-06: STARTED
2026-06: OK read 3837248, accepted 3837248, rejected 0, summary nyc_metadata/tlc/validation/v1/source_month=2026-06/summary.json
2026-05: STARTED
2026-05: INTERRUPTED previous result unchanged, summary nyc_metadata/tlc/validation/v1/source_month=2026-05/summary.json
Report:
2026-06: OK read 3837248, accepted 3837248, rejected 0, summary nyc_metadata/tlc/validation/v1/source_month=2026-06/summary.json
2026-05: INTERRUPTED previous result unchanged, summary nyc_metadata/tlc/validation/v1/source_month=2026-05/summary.json
Summary: 1/2 months validated
```

The raw checksum is recorded and not compared with the
[trip pins](../exo1_data_retrieval/src/main/resources/tlc-trip-pins.json) of the
other module. [Interface I3](../docs/architecture.md#interfaces) guarantees that
accepted raw objects never change. Each limit is tagged `LIMIT:` in the
[sources](src/main/scala/nyctaxi/).

## Output Layout

| Objects | Key inside the bucket |
|---|---|
| Rejected rows | `nyc_quarantine/yellow_tripdata/source_month=YYYY-MM/part-*.parquet` |
| Validation summary | `nyc_metadata/tlc/validation/v1/source_month=YYYY-MM/summary.json` |
| Quarantine staging, which a failed run can leave behind | `nyc_quarantine/_staging_YYYY-MM/` |

These objects are written only with `--publish-cleaned`:

| Objects | Key inside the bucket |
|---|---|
| Accepted rows | `nyc_cleaned/yellow_tripdata/source_month=YYYY-MM/part-*.parquet` |
| Publication receipt | `nyc_metadata/tlc/cleaned/v1/source_month=YYYY-MM/publication.json` |
| Cleaned staging, which a failed run can leave behind | `nyc_cleaned/_staging_YYYY-MM/` |

In both datasets, the `source_month` column comes from the partition path and is not
repeated in the files. Reading the dataset root returns it once, as a string in last
position. A month without rows holds one Parquet file with the schema and no row, so
reading the dataset works even when nothing was rejected.

A cleaned file holds the other 23
[published columns](../docs/cleaned-data-contract.md#published-row), in the order of
the contract. Every accepted row is written, identical rows included. Any filter that
applies only to training belongs to M6.1.

A quarantine file holds the source columns with their source names, types, and values,
then `rejection_reasons`. A rejected May row has 20 source columns and no
`request_source`, so a reader of several quarantine months merges the schemas:

```scala
spark.read.option("mergeSchema", "true").parquet("s3a://nyc-taxi/nyc_quarantine/yellow_tripdata/")
```

May rows then show a NULL `request_source`. The `schemaVariant` of the summary tells
that the column was absent from the file.

## Reading a Cleaned Month

A cleaned month is usable only when these four checks pass:

1. Its `summary.json` and its `publication.json` both exist.
2. They agree on `contractVersion`, `source.sha256`, and `reference.lookupSha256`.
3. `rows.accepted` of the summary equals `cleaned.rows` of the receipt.
4. The files stored under the cleaned partition of the month are exactly the
    `cleaned.objects` of the receipt, with the same keys and sizes.

For the fourth check, list `nyc_cleaned/yellow_tripdata/source_month=YYYY-MM/` and compare
each key and size with the `key` and `bytes` values of the receipt. This check detects two
runs that wrote the month at the same time and left markers that agree over other files.
[One writer per month at a time](#replay-failure-and-interruption) stays the supported use.

A summary alone never certifies a cleaned partition, because a run without
`--publish-cleaned` writes a summary and no receipt.

The checks hold only at the moment they run. A replay of the month, even by a single
writer, removes the old files before it moves the new ones, so a listing of the partition
during that time can be empty or partial. A reader therefore reads exactly the files that
the receipt lists, never the partition directory. It takes the marker keys and the
partition prefix from the requested month, never from the receipt, and refuses a receipt
that lists a file twice. After reading, it runs the checks again and requires the same
receipt. If a listed file is missing, the read fails. If the receipt changed, the reader
discards what it read. This Python example uses PyArrow only:

```python
import json

import pyarrow.fs as pafs
import pyarrow.parquet as pq

BUCKET = "nyc-taxi"
s3 = pafs.S3FileSystem(access_key="rustfsadmin", secret_key="rustfsadmin",
                       endpoint_override="localhost:9000", scheme="http", region="us-east-1")


def marker(key):
    with s3.open_input_stream(f"{BUCKET}/{key}") as stream:
        return json.loads(stream.read())


def inputs(doc):
    return doc["contractVersion"], doc["source"]["sha256"], doc["reference"]["lookupSha256"]


def certified(month):
    """Applies the four checks to the requested month and returns its receipt.

    A missing marker raises FileNotFoundError. Markers of another month or partition, a file
    listed twice, and any other failed check raise ValueError.
    """
    summary = marker(f"nyc_metadata/tlc/validation/v1/source_month={month}/summary.json")
    receipt = marker(f"nyc_metadata/tlc/cleaned/v1/source_month={month}/publication.json")
    prefix = f"nyc_cleaned/yellow_tripdata/source_month={month}/"
    if (summary["sourceMonth"] != month or receipt["sourceMonth"] != month
            or receipt["cleaned"]["partitionKey"] != prefix):
        raise ValueError(f"the markers of {month} describe another month or partition")
    keys = [o["key"] for o in receipt["cleaned"]["objects"]]
    if len(set(keys)) != len(keys):
        raise ValueError(f"the receipt of {month} lists a file twice")
    listed = {f"{BUCKET}/{o['key']}": o["bytes"] for o in receipt["cleaned"]["objects"]}
    selector = pafs.FileSelector(f"{BUCKET}/{prefix}", recursive=True)
    stored = {i.path: i.size for i in s3.get_file_info(selector) if i.type == pafs.FileType.File}
    if (inputs(summary) != inputs(receipt) or summary["rows"]["accepted"] != receipt["cleaned"]["rows"]
            or stored != listed):
        raise ValueError(f"{month} is not usable")
    return receipt


def read_month(month):
    """Reads exactly the listed files, then requires the same receipt.

    source_month comes from the paths.
    """
    receipt = certified(month)
    table = pq.read_table([f"{BUCKET}/{o['key']}" for o in receipt["cleaned"]["objects"]], filesystem=s3)
    if certified(month) != receipt:
        raise ValueError(f"{month} changed while it was read")
    return table
```

A Spark reader passes the listed files as `s3a://nyc-taxi/<key>` paths, and keeps
`source_month` through the dataset root:

```scala
spark.read.option("basePath", "s3a://nyc-taxi/nyc_cleaned/yellow_tripdata/").parquet(files: _*)
```

Building this `DataFrame` reads no row. Spark reads the files only when an action consumes
the data. The reader therefore keeps the receipt that it checked first and takes `files`
from it. It runs the action, then runs the checks again and requires the same receipt as
the first one, not merely a valid one. Until then, it neither uses nor publishes the
result, and a result written elsewhere stays staged until this second check passes.

In both cases, the result has the 24 published columns, with `source_month` last. PyArrow
returns it as a dictionary-encoded string. The
[rules for consumers](../docs/cleaned-data-contract.md#rules-for-consumers) explain how
to use them.

## Validation Summary

The summary is JSON in format version 1. Here is an excerpt of the 2026-06 summary
written on 7 December 2026:

```json
{
    "formatVersion" : 1,
    "contractVersion" : 1,
    "sourceMonth" : "2026-06",
    "source" : {
        "key" : "nyc_raw/yellow_tripdata_2026-06.parquet",
        "bytes" : 65465637,
        "sha256" : "f340c62a18885c56176433c9db28e97d0a8a14e6e49869276ad8afb20ebf088b",
        "schemaVariant" : "B"
    },
    "rows" : {
        "read" : 3837248,
        "accepted" : 3837248,
        "rejected" : 0
    }
}
```

| Field | Content |
|---|---|
| `source` | Raw object key, size, SHA-256, and schema variant |
| `reference` | Snapshot ID, lookup key, and lookup SHA-256 |
| `rows` | Rows read, accepted, and rejected |
| `flags` | Rows carrying each of the 47 [flag identifiers](../docs/cleaned-data-contract.md#quality-flags), zeros and rejected rows included |
| `coverageByPaymentType` | For each exact `payment_type` among accepted rows, the row count, the non-null count of each published field, and the zone keys found in the lookup |
| `quarantine` | Partition key, row count, and the key and size of each file |
| `runtime` | Spark, Scala, and Java versions, Spark master, and endpoint seen by the driver |
| `completedAt` | UTC completion time |

Coverage uses counts rather than percentages, so a consumer can add months before
computing a share. A missing `payment_type` is a JSON `null`. `nonNull` counts keys
that are present and `matchedZones` counts keys that the lookup knows.

## Publication Receipt

The receipt is also JSON in format version 1. Here is an excerpt of the 2026-06 receipt
written on 8 December 2026:

```json
{
    "formatVersion" : 1,
    "contractVersion" : 1,
    "sourceMonth" : "2026-06",
    "rows" : {
        "accepted" : 3837248
    },
    "cleaned" : {
        "partitionKey" : "nyc_cleaned/yellow_tripdata/source_month=2026-06/",
        "rows" : 3837248
    }
}
```

The full receipt has `source` and `reference` before `rows`, then `runtime` and
`completedAt` after `cleaned`. These four fields have the same content as in the
summary of the same run. `cleaned` also has an `objects` list with the key and size of
each file.

## Accepted Rows for the Two Branches

[`MonthValidation.adjudicate`](src/main/scala/nyctaxi/validation/MonthValidation.scala)
returns an [`AdjudicatedMonth`](src/main/scala/nyctaxi/validation/AdjudicatedMonth.scala).
Its `accepted` view holds exactly the 24
[published columns](../docs/cleaned-data-contract.md#published-row), in order and with
their types. Its `rejected` view feeds the quarantine. Code that runs inside
`persisted` reads the same evaluation as the summary, and the cache is released
afterwards.

Inside this block, [`MonthOutputs`](src/main/scala/nyctaxi/validation/MonthOutputs.scala)
stages the rejected view. With `--publish-cleaned`, it also stages the accepted view as
cleaned Parquet. With `--load-warehouse`, the same accepted view is loaded into
PostgreSQL, in the same block and the same Spark job. Neither branch repeats a rule or
reads the output of the other.

## Branch 2 Warehouse Load

With `--load-warehouse`, [`PostgresWarehouse`](src/main/scala/nyctaxi/warehouse/Warehouse.scala)
writes into the tables that [`creation.sql`](../exo3_sql_olap/creation.sql) creates and
[`insertion.sql`](../exo3_sql_olap/insertion.sql) fills. It never creates, alters, or
empties a table, and never adds a dimension member. Before the first month, the run
reads the dates of `dw.dim_date` once. Then, for each month that is not blocked, after
the public partitions are read back:

1. [`FactTrip.from`](src/main/scala/nyctaxi/warehouse/FactTrip.scala) maps the accepted
    rows to the 32 columns of `dw.fact_trip` other than `trip_id`, which PostgreSQL
    generates. It follows the [column mapping](../docs/dimensional-model.md#column-mapping)
    and the [join policy](../docs/dimensional-model.md#join-policy). A code or a zone goes
    to its `_unrecognized` column when the contract raised its flag, and to its key column
    otherwise. `pickup_date_key` and `pickup_hour` come from the pickup wall clock, and the
    date key is NULL for a date outside `dw.dim_date`. No row is added, removed, or
    merged.
2. The driver runs `DELETE FROM dw.fact_trip WHERE source_month = ?` for the month.
    Other months are not touched.
3. The executors append the rows through Spark JDBC, with 4 connections and batches of
    10,000 rows. Timestamps travel as text, so PostgreSQL stores the wall clock as
    published, whatever the time zone of the JVM or of the Spark session.
4. The driver counts the rows of the month, which must equal `rows.accepted` of the
    summary. Every pickup whose date is in `dw.dim_date` must also have its date key.

The receipt and the summary are written only after these four steps. Any failure,
such as a missing dimension member that violates a foreign key, ends the month
`FAILED`. Its line gives the cause, and never the password.

A program that queries the warehouse, such as the M5.2 dashboard, reads a month only
when these three checks pass. They depend on the state of the warehouse, never on the
history of the runs:

1. Its `summary.json` exists. The reader keeps it.
2. In a read-only `REPEATABLE READ` transaction, the query below runs first and returns
    `rows.accepted` of the summary and 0. The queries of the month then run in the same
    transaction. PostgreSQL takes the snapshot at the first query, not at `BEGIN`, so
    the check and the queries read the same rows.
3. After the transaction, the reader reads the summary again and requires the same
    content, `completedAt` included. Otherwise, it discards the result.

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY;
SELECT count(trip_id) AS trips,
    count(*) FILTER (
        WHERE pickup_date_key IS NULL
            AND tpep_pickup_datetime::date IN (SELECT full_date FROM dw.dim_date)
    ) AS trips_without_date_key
FROM dw.fact_trip
WHERE source_month = '2026-06';
-- queries of the month, in the same transaction
COMMIT;
```

The query uses the predicate of the check that ends the load. A single statement that
computes both the check and the result of the month can replace the transaction. As for
a [cleaned month](#reading-a-cleaned-month), a run of the month that withdraws or
rewrites the summary between the two readings makes them differ.

- A count other than `rows.accepted` means that the rows of the month are absent,
    partial, being loaded, or duplicated.
- A nonzero `trips_without_date_key` means that some date keys are stale, because
    `dw.dim_date` was extended during or after the load.
- In both cases, the month needs a replay with `--load-warehouse`. After an extension of
    `dw.dim_date`, a month already loaded fails the check as soon as one of its pickups
    falls on a new day, until its replay. The
    [calendar extension](../exo3_sql_olap/README.md#rerun-and-calendar-extension)
    therefore replays every month already loaded.

The month keeps the `source_month` of its file, even for the 77 pickups outside it, as
the [dimensional model](../docs/dimensional-model.md#month-replacement) explains.

The limits of the load are tagged `LIMIT:` in the source:

- Only one run may write a month at a time, and no lock enforces it.
- The deletion and the inserts are separate transactions, so a failure between them
    leaves the month empty or partial until a replay.
- A Spark task run again after its transaction committed inserts its rows twice. The
    count then fails the month, and a replay removes the duplicates.
- No socket timeout is set, and a running JDBC call ignores Ctrl-C. The run stops after
    the call returns. A server that stops answering holds the run until a second Ctrl-C.

## Cluster Profile

The same main class runs through `spark-submit` in client mode inside the Compose
network. The containers already provide `SPARK_MASTER=spark://spark-master:7077`
and `S3_ENDPOINT=http://rustfs:9000`. From the repository root:

```bash
docker compose up -d
(cd exo2_data_ingestion && sbt --batch 'package; shutdown')
cp -L exo2_data_ingestion/target/out/jvm/scala-2.13.18/exo2_data_ingestion/exo2_data_ingestion_2.13-0.1.0-SNAPSHOT.jar /tmp/exo2.jar
docker compose cp /tmp/exo2.jar spark-master:/tmp/exo2.jar
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --deploy-mode client \
    --class nyctaxi.cli.Validate /tmp/exo2.jar
docker compose exec -T -u root spark-master rm -f /tmp/exo2.jar
```

Arguments go after the jar, as in `/tmp/exo2.jar 2026-06 --publish-cleaned`. The driver
in `spark-master` reads the lookup, hashes the raw objects, moves the staged files, and
writes the markers. The executors read the raw Parquet ranges, evaluate the rules, hold
the persisted month, and write the staged files. `spark-submit` ships the application
jar to them.

The containers also provide the `PG_*` settings of `.env`, with `PG_HOST=postgres`.
With `--load-warehouse`, the driver and the executors also need the PostgreSQL JDBC
driver. The `--packages` option replaces the `spark.jars.packages` value of
`spark-defaults.conf`, so it lists the S3A package again:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --deploy-mode client \
    --packages org.apache.spark:spark-hadoop-cloud_2.13:4.2.0,org.postgresql:postgresql:42.7.15 \
    --class nyctaxi.cli.Validate /tmp/exo2.jar --publish-cleaned --load-warehouse
```

The driver deletes and counts the rows of each month. The executors open their own
connections and insert the rows.

Each worker offers 2 cores and 2 GB, and each executor uses Spark's default 1 GB
heap. A part of each month goes to the worker disk. In the observed M3.2 run, the
cached blocks of one worker reached about 630 MB, in addition to 757 MB of temporary
jar copies. Both disappear at the end of the application. The
[direct retrieval guide](../exo1_data_retrieval/docs/direct-retrieval.md#cluster-profile)
describes the jars downloaded on the first run and the copies that stay in
`/opt/spark/work`.

## Tests and Verified Platform

Ordinary tests need no Docker, network, or TLC data:

```bash
sbt --batch 'compile; testFull; shutdown'
```

They run each rule on generated rows, encode the 20 worked examples of the
contract, and execute the whole flow with and without `--publish-cleaned` on a
temporary local directory. Failures and interruptions are injected through a test
file system between the publication steps. They also map the worked examples of the
[dimensional model](../docs/dimensional-model.md#worked-examples) to fact rows, and run
the flow with `--load-warehouse` against an in-memory warehouse that records the order
of its calls and can fail or be interrupted. Some of these tests emit Spark errors on
purpose.

Three suites run only through an explicit command:

```bash
sbt --batch 'testOnly nyctaxi.validation.ValidationIntegrationSpec; shutdown'
sbt --batch 'testOnly nyctaxi.validation.RealDataBaselineSpec; shutdown'
sbt --batch 'testOnly nyctaxi.warehouse.WarehouseIntegrationSpec; shutdown'
```

The first needs RustFS. It creates unique `m32-test-*` buckets and removes its own
fixtures. It checks every object that a validation or a publication adds, replaces, or
leaves alone. The second needs the three trip files and the zone lookup under
repository-root `data/`, or under `BASELINE_DATA_DIR`. It publishes each month to a
temporary local directory, reads the cleaned files back, compares them with the measured
baseline of the contract, and proves that no amount changed.

The third needs the `postgres` service and `PG_PASSWORD`. Through the `postgres`
maintenance database, it creates a disposable database named `m43_test_<UTC time>_<pid>`,
runs `creation.sql` and `insertion.sql` there unchanged, and drops it at the end, also
after a failure. It never opens `nyc_taxi`. It loads and replays months, checks that
wall-clock values survive the JVM and session time zones of New York and Paris, and
that a foreign key violation fails the load. It runs the check of the
[warehouse rule](#branch-2-warehouse-load) in a read-only `REPEATABLE READ` transaction.
The check refuses a month whose row count is right but whose rows lack their date keys,
and it still counts the rows of a month that another connection deletes during the
transaction. It also checks that the dimensions and the table list end as
`insertion.sql` left them.

On **11 December 2026**, after the [warehouse rule](#branch-2-warehouse-load) changed, all
**180 ordinary tests** and the **8 warehouse integration tests** passed again in a fresh
sbt process, on the platform of 10 December. The check of the rule, run read-only on
`nyc_taxi`, returned the row counts of the 10 December load and no missing date key for
each month, as the [warehouse evidence](../docs/data-sources.md#verified-warehouse-load--m43)
records.

On **10 December 2026**, all **180 ordinary tests** passed in a fresh sbt process,
with the **7 warehouse integration tests**, the **6 RustFS integration tests**, and the
**3 real-data tests**. The 123 checks of the [warehouse scripts](../exo3_sql_olap/README.md)
also passed. The same day, these runs against `nyc-taxi` and `nyc_taxi` passed, in this
order:

- `validate --load-warehouse` with `local[2]` loaded **11,458,193 rows** into
    `dw.fact_trip` in 724 seconds, sbt startup included. Each month held `rows.accepted`
    rows of its summary, 68 rows had no date key, and the dimensions did not change.
- `validate 2026-06 --load-warehouse` replaced the rows of June in 242 seconds. The rows
    of May and July kept their `trip_id` values and their content, and in RustFS only the
    summary and the quarantine file of June changed.
- `spark-submit` on the Compose cluster with `--publish-cleaned --load-warehouse` took
    482 seconds. Both workers ran tasks, the warehouse rows were identical to the host
    run, and both markers of each month agreed.

The [warehouse evidence](../docs/data-sources.md#verified-warehouse-load--m43) lists the
measured values and the checks of each run.

On **8 December 2026**, all **140 ordinary tests** passed in a fresh sbt process, with
the **6 RustFS integration tests** and the **3 real-data tests**. The same day, these
runs against `nyc-taxi` passed, in this order:

- `validate --publish-cleaned` with `local[2]` published **11,458,193 trip rows** in
    122 seconds, sbt startup included.
- `validate 2026-06 --publish-cleaned` replaced the outputs of June in 48 seconds. The
    objects of May and July kept their keys, sizes, ETags, and modification times.
- `validate 2026-06` replaced only the quarantine file and the summary of June, in 41
    seconds. Its cleaned files and its receipt did not change, and both markers still
    agreed.
- `spark-submit` on the Compose cluster published the three months in 83 seconds. Both
    workers ran tasks, and every published row was identical to the host run.

An independent PyArrow reader measured the published files. The
[publication evidence](../docs/data-sources.md#verified-cleaned-publication--m33) lists
its results and the objects changed by each run.

Further trials ran the same day with `local[2]` on a disposable RustFS container that held
the real May and June files. They wrote June only, and no object of May changed:

- Ctrl-C was sent twice while June was being staged. The command reported
    `previous result unchanged` and exited with status 130, 0.13 and 0.35 seconds after the
    signal. The markers and the public files of June did not change.
- The storage was killed twice after both markers of June were withdrawn. The command
    reported June as `FAILED` and exited with status 1. After the restart, `validate 2026-06`
    restored the summary alone, and `validate 2026-06 --publish-cleaned` restored the month.
- Two simultaneous runs of June were observed four times. These trials characterize what
    can happen, and simultaneous runs of one month stay unsupported.

The [details of these trials](../docs/data-sources.md#interruption-storage-failure-and-simultaneous-runs)
are in the source catalog.

These M3.2 runs date from **7 December 2026** and were not repeated:

- Without `--publish-cleaned`, `validate` with `local[2]` took 103 seconds for the three
    months, sbt startup included, and `spark-submit` on the Compose cluster took 68
    seconds. Both workers evaluated rows. The summaries of the two runs differed only in
    runtime fields, completion times, and quarantine filenames.
- In disposable buckets, a `runMain` launch validated June, and SIGINT was sent to
    replays of two months. During the second month, the command printed the output shown
    above and exited with status 130 after 0.14 seconds. During the first one, it reported
    the second as `NOT STARTED`. The same signal sent to the `spark-submit` driver on the
    cluster gave the same report after 0.22 seconds.

The [validation evidence](../docs/data-sources.md#verified-shared-validation--m32) lists
the results and the independent checks of that day.

On 7 and 8 December, the platform was macOS 26.5 ARM64 with JDK 21.0.6 on the host and
JDK 21.0.11 in the Spark containers. It used Scala 2.13.18, sbt 2.0.9, Spark 4.2.0,
Hadoop S3A 3.5.0, RustFS 1.0.0, and Docker Engine 29.7.2. The AWS SDK version recorded
on 7 December was 2.35.4. On 10 December, the host ran macOS 27.2.1 ARM64 with
JDK 21.0.12, and Docker Engine 29.10.1 ran RustFS 1.0.0-rc.6 and PostgreSQL 18.7. The
Spark containers still used JDK 21.0.11, and the load used the PostgreSQL JDBC driver
42.7.15. Scala, sbt, Spark, and Hadoop S3A kept the versions above.

No real month has a rejected row, so a nonempty quarantine was only exercised with
generated rows. The real May and June files hold no identical rows, so only generated rows
prove that duplicates are kept. A month without accepted rows was only exercised by ordinary
tests on a local file system. Ctrl-C after the markers are withdrawn was exercised once on
RustFS, during the review, as the
[source catalog](../docs/data-sources.md#limits) records.

The trials on the disposable container were not repeated on the Spark cluster. Every run
read the same raw file, so wrong rows behind valid markers were not tested. Neither were a
storage that stops answering without closing its connections, Ctrl-C delivered through the
sbt client, HTTPS endpoints, other storage, and other operating systems.

A failed warehouse load was tested on PostgreSQL through a foreign key violation only.
Ctrl-C during a real JDBC insert, a lost executor, two simultaneous loads of one month,
and a PostgreSQL server that stops answering were not tested.
