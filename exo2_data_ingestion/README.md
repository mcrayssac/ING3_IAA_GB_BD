# Shared Trip Validation

M3.2 validates the raw May to July 2026 trip files once, against version 1 of the
[cleaned data contract](../docs/cleaned-data-contract.md). For each month, the
`validate` command reads the raw object from RustFS, decides the fate of every row,
replaces the quarantine partition of the month, and writes a validation summary
last. It never reads `data/raw/`, never changes raw or reference objects, and
removes no duplicate row. The accepted rows stay in memory for the two branches of
M3.3 and M4.3. The command writes nothing to `nyc_cleaned/` or PostgreSQL.

## Workflow

[![M3.2 workflow. sbt validate, runMain Validate, or spark-submit parses the configuration and reads the zone lookup once. For each month, the raw object is identified by size and SHA-256, its schema is checked, and every row is adjudicated once. Inside one persisted evaluation, the summary is computed, the rejected rows are staged and read back, the old summary is withdrawn, the quarantine partition is replaced and verified, and the new summary is written last. A blocked month changes no object. The start and end of each month are logged, and a final report lists every requested month, also after an interruption.](../docs/diagrams/m3-2-shared-validation.svg)](../docs/diagrams/m3-2-shared-validation.svg)

[Editable Excalidraw source](../docs/diagrams/m3-2-shared-validation.excalidraw).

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
sbt --batch 'validate 2026-05,2026-07; shutdown'
sbt --batch 'validate --help; shutdown'
sbt --batch 'runMain nyctaxi.cli.Validate 2026-06; shutdown'
```

Both forms launch `nyctaxi.cli.Validate`, the main class that `spark-submit` also
uses. An optional comma-separated month list overrides `TAXI_MONTHS`. Any other
argument is rejected with exit status 2.

| Setting | Default | Constraint |
|---|---|---|
| `TAXI_MONTHS` | `2026-05,2026-06,2026-07` | Nonempty subset without duplicates |
| `SPARK_MASTER` | `local[2]` | `local`, `local[N]`, `local[*]`, or `spark://host:port` under `spark-submit` |
| `S3_ENDPOINT` | `http://localhost:9000` | HTTP(S) origin without embedded credentials |
| `S3_BUCKET` | `nyc-taxi` | Valid bucket name |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | `rustfsadmin` | Nonempty, never printed or recorded |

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

| Status in the report | Meaning |
|---|---|
| `OK` | The month is validated and its summary is written |
| `BLOCKED` | A month-level rule of the contract failed, and no object changed |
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

The zone lookup is read once per run. Months are then processed one at a time and
fail independently.

1. The raw object `nyc_raw/yellow_tripdata_YYYY-MM.parquet` is read once to record
    its size and SHA-256.
2. The schema is compared with the variant that the contract lists for this month.
    June or July without `request_source` does not match, and neither does May with it.
3. Every row is adjudicated, and the result is persisted in memory with overflow to
    disk. All the next steps read this single evaluation.
4. The summary is computed, which checks that rows read equal rows accepted plus
    rows rejected.
5. Staging files left by a stopped run are removed. The rejected rows are written
    to `nyc_quarantine/_staging_YYYY-MM/`, then read back and counted.
6. The previous summary is deleted. From here, the month has no valid result until
    the last step.
7. The files of the public partition are deleted and the staged files take their
    place. Other months are not touched.
8. The public partition is read back. Its files and its row count must be the
    expected ones.
9. The new summary is written.

A missing raw object, a missing lookup, a lookup with another SHA-256, a repeated
`LocationID`, or an unexpected schema blocks the month before step 3. A lookup
problem blocks every requested month. A blocked month changes no object, so an
earlier quarantine partition and summary stay as they were. The `BLOCKED` line names
the cause. For a schema, it lists each column that is missing or was not reviewed:

```text
2026-06: BLOCKED 2026-06 differs from schema variant B: request_source string missing
2026-05: BLOCKED 2026-05 differs from schema variant A: request_source string not reviewed
```

## Replay, Failure, and Interruption

Running the command again for a month is always safe and is the way to recover.

- A replay replaces the partition and the summary of the requested months only.
    It also replaces them when the new run rejects no row.
- As long as step 6 has not removed the old summary, a failure leaves the previous
    result valid. A later failure leaves the month without a summary, and its
    partition can be empty or partial. Readers must therefore check that the summary
    exists before using a partition.
- A summary with zero rejected rows means that the month was validated and that no
    row was rejected. A missing summary means that there is no valid result.
- A run that stops while it stages or replaces the partition can leave files under
    `nyc_quarantine/_staging_YYYY-MM/`. The next run of the month removes them before
    it stages. A run that stops later leaves none, so an absent staging directory does
    not prove that the month is valid. Only the summary does.
- The first Ctrl-C cancels the running Spark job, starts no other month, prints the
    report, and exits with status 130. A second Ctrl-C stops the JVM at once, without
    a report.
- S3A never retries and the AWS SDK retries a request once. A longer storage error
    fails the month. On a cluster, Spark also retries failed tasks.
- Only one run may write a given month at a time. No lock enforces this.

After an interruption, the command reads the summary of the running month again. The
`INTERRUPTED` line then says what to do:

| Message | Action |
|---|---|
| `previous result unchanged` | None. The earlier summary and partition are still valid |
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

## Quarantine Layout

| Objects | Key inside the bucket |
|---|---|
| Rejected rows | `nyc_quarantine/yellow_tripdata/source_month=YYYY-MM/part-*.parquet` |
| Validation summary | `nyc_metadata/tlc/validation/v1/source_month=YYYY-MM/summary.json` |
| Staging, which a failed run can leave behind | `nyc_quarantine/_staging_YYYY-MM/` |

Each file holds the source columns with their source names, types, and values, then
`rejection_reasons`. A rejected May row has 20 source columns and no
`request_source`. The `source_month` column comes from the partition path and is not
repeated in the files, so reading the dataset root returns it once, as a string in
last position.

A month without rejected rows holds one Parquet file with the schema and no row.
Reading the dataset therefore works even when nothing was rejected. May and the
later months have different source columns, so a reader of several months merges
the schemas:

```scala
spark.read.option("mergeSchema", "true").parquet("s3a://nyc-taxi/nyc_quarantine/yellow_tripdata/")
```

May rows then show a NULL `request_source`. The `schemaVariant` of the summary tells
that the column was absent from the file.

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

## Accepted Rows for the Two Branches

[`MonthValidation.adjudicate`](src/main/scala/nyctaxi/validation/MonthValidation.scala)
returns an [`AdjudicatedMonth`](src/main/scala/nyctaxi/validation/AdjudicatedMonth.scala).
Its `accepted` view holds exactly the 24
[published columns](../docs/cleaned-data-contract.md#published-row), in order and with
their types. Its `rejected` view feeds the quarantine. Code that runs inside
`persisted` reads the same evaluation as the summary, and the cache is released
afterwards.

M3.3 will write the accepted view as cleaned Parquet and M4.3 will load it into
PostgreSQL. Both will run inside this block, in the same Spark job, and neither
will repeat a rule or read the output of the other.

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

Add a month list after the jar to select months. The driver in `spark-master` reads
the lookup, hashes the raw objects, moves the quarantine files, and writes the
summaries. The executors read the raw Parquet ranges, evaluate the rules, and hold
the persisted month. `spark-submit` ships the application jar to them.

Each worker offers 2 cores and 2 GB, and each executor uses Spark's default 1 GB
heap. A part of each month goes to the worker disk. In the observed run, the cached
blocks of one worker reached about 630 MB, in addition to 757 MB of temporary jar
copies. Both disappear at the end of the application. The
[direct retrieval guide](../exo1_data_retrieval/docs/direct-retrieval.md#cluster-profile)
describes the jars downloaded on the first run and the copies that stay in
`/opt/spark/work`.

## Tests and Verified Platform

Ordinary tests need no Docker, network, or TLC data:

```bash
sbt --batch 'compile; testFull; shutdown'
```

They run each rule on generated rows, encode the 20 worked examples of the
contract, and execute the whole flow on a temporary local directory. Failures and
interruptions are injected through a test file system between the publication steps.
Some of these tests emit Spark errors on purpose.

Two suites run only through an explicit command:

```bash
sbt --batch 'testOnly nyctaxi.validation.ValidationIntegrationSpec; shutdown'
sbt --batch 'testOnly nyctaxi.validation.RealDataBaselineSpec; shutdown'
```

The first needs RustFS. It creates unique `m32-test-*` buckets and removes its own
fixtures. The second needs the three trip files and the zone lookup under
repository-root `data/`, or under `BASELINE_DATA_DIR`. It compares each month with
the measured baseline of the contract and proves that no amount changed.

On **7 December 2026**, all **118 ordinary tests** passed twice in fresh sbt
processes, with the **5 RustFS integration tests** and the **3 real-data tests**.
The same day, these runs against `nyc-taxi` passed:

- `validate` with `local[2]` validated **11,458,193 trip rows** in 103 seconds, sbt
    startup included, and rejected none.
- `spark-submit` on the Compose cluster replayed the three months in 68 seconds.
    Both workers evaluated rows. The summaries differed from the local ones only in
    runtime fields, completion times, and quarantine filenames.
- `validate 2026-06` replaced the two objects of June. The objects of May and July
    kept their keys, sizes, ETags, and modification times.

In disposable buckets, a `runMain` launch validated June, and SIGINT was sent to
replays of two months. During the second month, the command printed the output shown
above and exited with status 130 after 0.14 seconds. During the first one, it reported
the second as `NOT STARTED`. The same signal sent to the `spark-submit` driver on the
cluster gave the same report after 0.22 seconds. The
[validation evidence](../docs/data-sources.md#verified-shared-validation--m32) lists
the results and the independent checks.

The verified platform was macOS 26.5 ARM64 with JDK 21.0.6 on the host and
JDK 21.0.11 in the Spark containers. It used Scala 2.13.18, sbt 2.0.9, Spark 4.2.0,
Hadoop S3A 3.5.0, AWS SDK 2.35.4, RustFS 1.0.0, and Docker Engine 29.7.2. No real
month has a rejected row, so a nonempty quarantine was only exercised with generated
rows. Other operating systems, HTTPS endpoints, other storage, Ctrl-C delivered
through the sbt client, and two concurrent runs of one month were not tested.
