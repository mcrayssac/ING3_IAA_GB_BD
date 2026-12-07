# Direct Retrieval into RustFS

M2.4 streams the May to July 2026 trip files from TLC straight into RustFS. It
keeps original bytes and filenames. It reads and writes nothing under `data/`,
takes no `RAW_DIR` lock, and needs no local metadata, so it runs from a fresh
clone. It handles trip files only. The dictionary and zone lookup stay with
[`upload`](publication.md). It performs no cleaning, schema harmonization, or
warehouse loading.

[![M2.4 workflow. sbt retrieveDirect, runMain RetrieveDirect, or spark-submit parses the configuration and ensures the bucket. For each month, the RustFS key is checked before any TLC request. An absent object is streamed from TLC into a conditional create, which is aborted when the size or SHA-256 differs from the pin. A present object is reused. Both paths then re-read the remote SHA-256 and fully decode the object with Spark against the pin. Only a run in which every month passed writes a receipt. A failed month never overwrites an object.](../../docs/diagrams/m2-4-direct-retrieval.svg)](../../docs/diagrams/m2-4-direct-retrieval.svg)

[Editable Excalidraw source](../../docs/diagrams/m2-4-direct-retrieval.excalidraw).

## Prerequisites and Run

Select JDK 21 through `JAVA_HOME` using the [toolchain guide](../../docs/scala-toolchain.md).
Start the project's RustFS service as described in the
[publication guide](publication.md#prerequisites-and-run). The host needs HTTPS
access to the TLC download host. Local staging, reference files, and an earlier
`retrieve` run are not needed.

From the repository root, use Bash or Zsh:

```bash
cd exo1_data_retrieval
sbt shutdown
export TAXI_MONTHS='2026-05,2026-06,2026-07'
export SPARK_MASTER='local[2]'
export S3_ENDPOINT='http://localhost:9000'
export S3_BUCKET='nyc-taxi'
sbt --batch 'retrieveDirect; shutdown'
```

For PowerShell:

```powershell
Set-Location exo1_data_retrieval
sbt shutdown
$env:TAXI_MONTHS = '2026-05,2026-06,2026-07'
$env:SPARK_MASTER = 'local[2]'
$env:S3_ENDPOINT = 'http://localhost:9000'
$env:S3_BUCKET = 'nyc-taxi'
sbt --batch 'retrieveDirect; shutdown'
```

The default access and secret keys are the stack's documented development
credentials. Export `S3_ACCESS_KEY` and `S3_SECRET_KEY` when using different
credentials. The application reads process environment variables and does not
load `.env`. Restart the sbt server after environment or JDK changes.

Commands supported in either shell:

```bash
sbt --batch 'retrieveDirect 2026-05; shutdown'
sbt --batch 'retrieveDirect 2026-06,2026-07; shutdown'
sbt --batch 'retrieveDirect --help; shutdown'
sbt --batch 'runMain nyctaxi.cli.RetrieveDirect; shutdown'
sbt --batch 'runMain nyctaxi.cli.RetrieveDirect --help; shutdown'
```

Both forms launch `nyctaxi.cli.RetrieveDirect`, the main class that
`spark-submit` also uses. An optional comma-separated month list overrides
`TAXI_MONTHS`. Any other argument, including `--refresh` or a directory, is
rejected with exit status 2. `RAW_DIR` is ignored.

| Setting | Default | Constraint |
|---|---|---|
| `TAXI_MONTHS` | `2026-05,2026-06,2026-07` | Nonempty subset without duplicates |
| `SPARK_MASTER` | `local[2]` | Local masters such as `local[2]` or `local[*]`, or `spark://host:port` through `spark-submit` only |
| `S3_ENDPOINT` | `http://localhost:9000` | HTTP(S) origin without embedded credentials |
| `S3_BUCKET` | `nyc-taxi` | Valid bucket name |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | `rustfsadmin` | Nonempty, never recorded in receipts |

Validation messages never repeat a supplied value, so a malformed endpoint
cannot print its embedded credentials. Both launch paths use the selected JDK,
a 2 GB forked JVM, Spark module options, and visible output, as `upload` does.

## Objects and Acceptance

The command creates the bucket if absent. Each month is checked against its pin
in the committed [pin resource](../src/main/resources/tlc-trip-pins.json). A pin
holds the size, SHA-256, decoded row count, Parquet schema, and Spark schema
observed for the accepted M2.2 download. These values identify bytes this project
already decoded. They are not checksums published or authenticated by TLC.

| Objects | Key inside the bucket |
|---|---|
| Original trip files | `nyc_raw/yellow_tripdata_YYYY-MM.parquet` |
| Successful run receipt | `nyc_metadata/tlc/direct-runs/<UTC-timestamp>-<UUID>.json` |

Trip keys are the same as for `upload`, and the direct mode reuses objects that
`upload` wrote. The direct mode writes no sidecar objects. Its receipt carries the
provenance instead.

The command looks up the month's `nyc_raw/` key before any TLC request. A present
object is reused without contacting TLC. An absent object is streamed from the
official URL into a conditional S3A create. Size and SHA-256 are compared with
the pin while the bytes stream, and a mismatch aborts the create before commit.
Upload parts are buffered in memory, at most 24 MiB per stream, so no local file
is written. Every created or reused object then receives an independent remote
size and SHA-256 read and a complete Spark read of every column and row. The
decoded schemas and row count must equal the pin.

Only a fully successful run writes a version 1 receipt. It records the bucket,
endpoint, months, run ID, completion time, and runtime versions. Each object entry
records the key, size, SHA-256, action, verification time, and requested URL. It
also records the pin's size, SHA-256, and row count, and the remote decoding with
both schemas and runtime versions. A `downloaded` entry also records the final URL
and retrieval time of the GET made by this run. A `reused` entry records only the
requested URL.
Transfer details are never derived from object timestamps. The receipt is read
back and checked like every other object.

## Reruns and Recovery

- Repeat the command to verify and reuse existing objects. A present key causes
    no TLC request. A successful rerun adds one receipt without replacing data.
- TLC can replace a month at the same URL. Different bytes then fail the pin
    check, and no object is created. Accepting a new revision requires new pins in
    a separately reviewed change.
- An existing object with different bytes fails its month with a remote size or
    SHA-256 conflict. The command never overwrites or deletes it.
- Retrieval is not a transaction across months. Months fail independently, and
    accepted months remain after a later failure. A failed run writes no receipt.
    A rerun completes only the missing months.
- An object committed but then failing its remote SHA-256 re-read or its Spark
    decoding stays under `nyc_raw/` without a receipt. The command never replaces
    it. Inspect and remove it by hand.
- Two runs racing on one bucket create each key once. The losing run can fail a
    month on the S3 precondition error (HTTP 412). The winner's object stays
    intact, and a rerun verifies and reuses it.
- Connection failures, timeouts, truncated bodies, HTTP 429, and HTTP 5xx receive
    three attempts with one- and two-second backoff. Other HTTP statuses and pin
    mismatches fail at once. An unreachable host is reported only as
    `ConnectException`.
- One five-minute deadline per attempt covers the GET, the upload, and the remote
    re-read of a month. A slower link needs a larger `StoragePolicy.operationTimeout`
    in code. Connections time out after 30 seconds, and response headers must
    arrive within five minutes.
- The first Ctrl-C interrupts the run and aborts the open upload. The command then
    exits with status 130. A second Ctrl-C stops the JVM at once and can leave an
    incomplete multipart upload. Inspect and remove only that upload when no writer
    is active.
- A non-interactive shell starts background jobs with SIGINT ignored. The JVM
    keeps that setting, so `kill -INT` does not stop such a process.
- Access denial and interruption stop the run. Accepted objects are retained.
- A `spark://` master is rejected with exit status 2 unless `spark-submit`
    launched the driver. From sbt or `runMain`, the workers cannot reach the
    driver and lack this application and S3A.

Each limit is tagged `LIMIT:` in [`DirectRunner`](../src/main/scala/nyctaxi/direct/DirectRunner.scala),
[`PinnedDownload`](../src/main/scala/nyctaxi/direct/PinnedDownload.scala),
[`TripPins`](../src/main/scala/nyctaxi/contract/TripPins.scala), and, for the memory
bound, [`ObjectStore`](../src/main/scala/nyctaxi/shared/ObjectStore.scala).

Exit codes are 0 for complete success with a receipt, 1 for a failed or denied
run, 2 for invalid arguments or configuration, and 130 for interruption. Through
sbt, any nonzero child status ends the command with sbt status 1. The
`retrieveDirect` task reports `Direct retrieval failed with exit code N`, and
`runMain` reports `nonzero exit code returned from runner: N`. After a failed
command, run `sbt shutdown` separately. Spark logs can appear under sbt's
`[error]` prefix even for informational output. Use the per-month outcomes,
final summary, and exit status. The first line names the resolved bucket,
endpoint, master, and months. A running sbt server keeps the environment it
started with, so check that line after changing a variable.

## Cluster Profile

The same main class runs through `spark-submit` in client mode inside the Compose
network. The containers already provide `SPARK_MASTER=spark://spark-master:7077`
and `S3_ENDPOINT=http://rustfs:9000`. The application sets its Spark master from
`SPARK_MASTER`, so pass the same value to `--master`. From the repository root:

```bash
docker compose up -d
(cd exo1_data_retrieval && sbt --batch 'package; shutdown')
cp -L exo1_data_retrieval/target/out/jvm/scala-2.13.18/ex01_data_retrieval/ex01_data_retrieval_2.13-0.1.0-SNAPSHOT.jar /tmp/exo1.jar
docker compose cp /tmp/exo1.jar spark-master:/tmp/exo1.jar
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --deploy-mode client \
    --class nyctaxi.cli.RetrieveDirect /tmp/exo1.jar
docker compose exec -T -u root spark-master rm -f /tmp/exo1.jar
```

The packaged jar is a symbolic link into sbt's cache, hence `cp -L`. Add
`-e S3_BUCKET=<bucket>` before `spark-master` to select another bucket, and a
month list after the jar to select months. The container user cannot delete the
copied jar, so the last command runs as root.

The driver in `spark-master` makes the TLC request, the memory-buffered upload,
the remote SHA-256 read, the Parquet footer read, and the receipt. Executors on
the workers decode every row through S3A byte ranges. The driver container
therefore needs internet access.

The mounted `spark-defaults.conf` adds S3A and the AWS SDK through
`spark.jars.packages`. The first run downloads 50 artifacts, about 774 MB, into
`/tmp/.ivy` in `spark-master`, where they occupy 1.5 GB. Spark then copies about
756 MB of jars into each worker's `/opt/spark/work/app-*` directory for every
application. Nothing removes these directories. Delete old ones when no
application is running.

Receipts record the endpoint seen by the driver. Cluster runs record
`http://rustfs:9000`, and host runs record `http://localhost:9000`. Both name the
same storage.

## Tests and Verified Platform

Ordinary tests need no Docker or TLC access:

```bash
sbt --batch 'compile; testFull; shutdown'
```

With RustFS running, explicitly invoke the integration suite:

```bash
sbt --batch 'testOnly nyctaxi.direct.DirectIntegrationSpec; shutdown'
```

It is excluded from ordinary discovery. A local HTTP server stands in for TLC.
The suite creates unique `m24-test-*` buckets and removes its own fixtures. It
covers a memory-buffered multipart upload with a real Spark read, reuse with the
HTTP server stopped, two racing runs, truncated and wrong-digest bodies, and reuse
of an object written by `upload`.

On **5 December 2026**, all **68 ordinary tests** and all **8 RustFS integration
tests** passed, 3 for publication and 5 for direct retrieval. The same day, these
real runs passed:

- A copy of the module without `target/`, with no `data/` directory in it or its
    parents, downloaded all three months into an empty bucket. It verified
    **11,458,193 trip rows**, and independent hashing matched the pins.
- A rerun with the TLC host made unreachable for the JVM reused all three objects
    and added one receipt. A control month in another empty bucket failed with no
    object, which showed the block was effective.
- A run against `nyc-taxi` reused the M2.3 objects. Its only change was one receipt.
- SIGINT during a multipart transfer, sent twice in separate buckets, gave exit
    status 130 with no object and no pending upload. A normal rerun then completed
    the month.
- `spark-submit` on the Compose cluster downloaded all three months into another
    empty bucket, and both workers read `s3a://` byte ranges. A second cluster run
    reused the `nyc-taxi` objects and added one receipt.

The [direct retrieval evidence](../../docs/data-sources.md#verified-direct-retrieval--m24)
lists receipt keys and independent checks.

The verified platform was macOS 26.5 ARM64 with JDK 21.0.6 on the host and
JDK 21.0.11 in the Spark containers. It used Scala 2.13.18, sbt 2.0.9, Spark
4.2.0, Hadoop S3A 3.5.0, AWS SDK 2.35.4, RustFS 1.0.0 in a Linux x86-64
container, and Docker Engine 29.7.2.
Other operating systems, the PowerShell commands, HTTPS storage endpoints, and
storage other than RustFS have not been tested. Ctrl-C delivered through the sbt
client, a real transfer through `runMain`, and cleanup after a deadline expires
were not exercised.

On **7 December 2026**, after the review fixes, all **70 ordinary tests** and all
**8 RustFS integration tests** passed with JDK 21.0.12. From the host,
`SPARK_MASTER=spark://localhost:7077` stopped within seconds with exit status 2.
`spark-submit` on the Compose cluster then verified July in an empty bucket.
