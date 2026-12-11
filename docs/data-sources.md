# TLC Data Sources

M2.1 identifies the inputs for yellow taxi trips in **May, June, and July 2026**.
The [official TLC source page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
lists all three monthly files, the yellow-taxi dictionary, and the zone lookup.
Source checks passed on **2026-09-19**. M2.2 downloaded and fully read the monthly
files on **2026-09-21**. M2.3 published and remotely verified the trip files and
reference snapshot on **2026-09-22**. M2.4 retrieved the trip files directly into
RustFS and verified them against pinned values on **2026-12-05**. Local staging
remains available. **M2.1, M2.2, M2.3, and M2.4 are complete.**

## Monthly Trip Files

The following direct URLs returned HTTP 200 to HTTPS HEAD requests on
2026-09-19 at approximately 20:47 UTC. Sizes are the reported `Content-Length`
values in bytes.

| Month | Official file and download URL | Reported bytes | HTTP status |
|---|---|---:|---|
| 2026-05 | [yellow_tripdata_2026-05.parquet](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-05.parquet) | 69,699,174 | 200 |
| 2026-06 | [yellow_tripdata_2026-06.parquet](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-06.parquet) | 65,465,637 | 200 |
| 2026-07 | [yellow_tripdata_2026-07.parquet](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-07.parquet) | 61,685,033 | 200 |

No monthly file bodies were downloaded during M2.1. Those availability and size
checks alone did not verify Parquet readability, row counts, or column types.
The M2.2 observations below describe the subsequently downloaded files. These
observations are dated because TLC can replace files at the same URLs.
Local staging and raw object names follow
[architecture interfaces I2 and I3](architecture.md#interfaces).

### Verified Local Downloads — M2.2

All three HTTPS GET requests returned HTTP 200 on **2026-09-21**. Original and
final URLs are the monthly URLs above. Actual lengths matched both their GET
`Content-Length` headers and the earlier HEAD observations. Source bytes and
filenames are unchanged under repository-root `data/raw/`.

| Month | Retrieval time on 2026-09-21 (UTC) | Actual bytes | Fully decoded rows | Columns |
|---|---|---:|---:|---:|
| 2026-05 | 20:42:14.463509 | 69,699,174 | 4,090,836 | 20 |
| 2026-06 | 20:42:21.109842 | 65,465,637 | 3,837,248 | 21 |
| 2026-07 | 20:42:24.413242 | 61,685,033 | 3,530,109 | 21 |

SHA-256 checksums, independently recomputed from the accepted files:

```text
9aa5a1609e2bf07d9051b7d530de05b1019e12a560ecb2c59c137c8b3a8b6750  yellow_tripdata_2026-05.parquet
f340c62a18885c56176433c9db28e97d0a8a14e6e49869276ad8afb20ebf088b  yellow_tripdata_2026-06.parquet
3260bb629c2f334055f8a566cbb02c15476b15120c45d7ad0aae46fc4bb06612  yellow_tripdata_2026-07.parquet
```

Each file has a version 1 `<filename>.metadata.json` sidecar containing the
complete Parquet and Spark schemas, provenance, and verification results.
Those sidecars and the data are ignored by Git. This catalog preserves the
accepted observations for collaborators. SHA-256 identifies downloaded bytes,
not an independently authenticated checksum supplied by TLC.

The observed schema groups below preserve source spelling. All Parquet fields
are optional, and Spark marks every field nullable. This does not establish
which fields actually contain null values.

| Source columns | Parquet physical / logical type | Spark type | Months |
|---|---|---|---|
| `VendorID`, `PULocationID`, `DOLocationID` | INT32 | integer | All |
| `tpep_pickup_datetime`, `tpep_dropoff_datetime` | INT64 / TIMESTAMP(MICROS, isAdjustedToUTC=false) | timestamp_ntz | All |
| `passenger_count`, `RatecodeID`, `payment_type` | INT64 | long | All |
| `store_and_fwd_flag` | BINARY / STRING | string | All |
| `trip_distance`, `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `total_amount`, `congestion_surcharge`, `Airport_fee`, `cbd_congestion_fee` | DOUBLE | double | All |
| `request_source` | BINARY / STRING | string | June and July only |

May has no `request_source` column. June and July share the same schema and add
that column after the 20 common fields. The files use `Airport_fee`, whereas
the dictionary summary below uses `airport_fee`. No column was renamed or
added to harmonize these differences. The
[cleaned data contract](cleaned-data-contract.md#published-row) defines their treatment.

Verification used Spark **4.2.0** with `local[2]`, Scala **2.13.18**, JDK
**21.0.12**, and sbt **2.0.9** on macOS ARM64. Every column of every row was
decoded without cleaning or filtering. No RustFS objects were created.
All 16 automated Scala tests passed and passed again from a fresh sbt process.
A fresh application process reused and fully reread all three accepted files.
Independent hashing confirmed unchanged Parquet and sidecar bytes and
modification times after reuse. No partial files or pending markers remained.
The upgrade was checked on **2026-09-22** on macOS **26.5 ARM64** with the same
runtime versions. All **20 tests** passed twice in fresh sbt processes, including
the positional command adapter tests. Both `retrieve` and
`runMain nyctaxi.retrieval.LocalRetrieval` reused and fully decoded the same three
files with `local[2]`. Independent hashes and modification times remained
unchanged for all six Parquet and metadata files. Help, positional precedence,
nonzero error exits, and refusal of files without metadata were also checked.

See the [local retrieval guide](../exo1_data_retrieval/README.md) for execution,
reuse, explicit refresh, and recovery commands. Refreshes require reviewing
new provenance and explicitly updating this catalog.

## Reference Snapshot

Snapshot ID: **`20260919T204934Z`**, a UTC timestamp in `YYYYMMDDTHHMMSSZ` format.
Both original files returned HTTP 200 and finished downloading at
**2026-09-19 20:49:35 UTC**. Their bytes were preserved without conversion.

| Original filename and source URL | Bytes | Reference revision |
|---|---:|---|
| [data_dictionary_trip_records_yellow.pdf](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) | 148,556 | March 18, 2025, printed on page 1 |
| [taxi_zone_lookup.csv](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv) | 12,331 | No embedded revision, identified by retrieval time and checksum |

SHA-256 checksums, recomputed from the staged files:

```text
b9e9f0ecfa6bd9cc847283379173fd764fe1ab76d2fa143329f541cb1f479993  data_dictionary_trip_records_yellow.pdf
1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed  taxi_zone_lookup.csv
```

The directory is relative to the repository root and is ignored by Git:

```text
data/reference/tlc/20260919T204934Z/
```

M2.3 published the exact staged files to the destinations selected during M2.1:

```text
s3a://nyc-taxi/nyc_reference/tlc/20260919T204934Z/data_dictionary_trip_records_yellow.pdf
s3a://nyc-taxi/nyc_reference/tlc/20260919T204934Z/taxi_zone_lookup.csv
```

The catalog is versioned in Git. The PDF and CSV are not included in a clone.
Both RustFS objects were uploaded and verified on 2026-09-22. Retain the staged copies. A fresh download must match the recorded checksum
before it can represent this snapshot. If the source changes, create a new
timestamped snapshot and update the catalog explicitly. Do not overwrite an
existing snapshot with different bytes.

## Verified RustFS Publication — M2.3

On **2026-09-22**, `upload` created the `nyc-taxi` bucket and published all five
source files. Each remote size and independently streamed SHA-256 matched the
local values recorded above. Spark fully decoded each monthly object through
S3A, confirming the same schemas and **4,090,836**, **3,837,248**, and
**3,530,109** rows. No source bytes or schema differences were changed.

Trip objects are at `s3a://nyc-taxi/nyc_raw/<original-filename>`. Reference
objects remain under `s3a://nyc-taxi/nyc_reference/tlc/20260919T204934Z/`.
The [reference descriptor](../exo1_data_retrieval/src/main/resources/tlc-reference-snapshot.json)
records the unchanged M2.1 snapshot in machine-readable form.

The bucket also contains three unchanged trip sidecars under
`nyc_metadata/tlc/trips/<sidecar-sha256>/<filename>.metadata.json` and the
reference descriptor at `nyc_metadata/tlc/references/20260919T204934Z.json`.
These objects keep provenance separate from raw Parquet paths.

The initial and fresh-process verification receipts are:

```text
s3a://nyc-taxi/nyc_metadata/tlc/publications/20260922T123120Z-06f1c87d-29bd-40ef-96bb-e8a61a9818cc.json
s3a://nyc-taxi/nyc_metadata/tlc/publications/20260922T123408Z-fd6ae19e-afa4-4f4d-9ef5-0ae35bf1f8ed.json
```

The first run used `sbt upload`. A fresh `runMain
nyctaxi.publication.RustFsUpload` process reused all five sources and fully
reread all three Parquet objects. An independent Python SigV4 reader recomputed
remote hashes and compared local bytes. Between runs, all nine accepted source
and provenance objects and the first receipt retained their hashes, lengths,
ETags, and last-modified values. Only the second receipt was added. All eight
local source and sidecar files retained their bytes and modification times.

All **31 ordinary Scala tests** passed twice in fresh sbt processes. All
**3 explicit RustFS integration tests** passed before production publication,
covering competing single and multipart writes, aborted-upload cleanup, and
full remote decoding of corrupted column data with a readable footer. The
integration suite removed its disposable buckets and objects.
CLI checks also passed for both help commands with invalid environment values,
invalid-argument exits, positional overrides including a path with spaces, and
sbt server shutdown after failures.

Verified platform: **macOS 26.5 ARM64**, **JDK 21.0.12**, **Scala 2.13.18**,
**sbt 2.0.9**, **Spark 4.2.0**, **Hadoop S3A 3.5.0**, and **AWS SDK 2.35.4**.
The existing RustFS container reports **1.0.0**, Linux x86-64, commit
`d47f54bfb2f39f48bd1adda334bd27e151fe85b8`. Only this project's RustFS service
was started for M2.3. It and the published objects remain available. Other
platforms and storage implementations were not tested.

See the [publication workflow](../exo1_data_retrieval/docs/publication.md) for
commands, immutable-object conflicts, partial-run recovery, and receipt fields.

## Verified Direct Retrieval — M2.4

On **2026-12-05**, `retrieveDirect` streamed all three monthly files from the
official URLs into an empty disposable bucket. It ran from a copy of the module
without `target/` and with no `data/` directory in it or its parents. Each object
matched its pinned size and SHA-256 before commit. Spark then fully decoded
**4,090,836**, **3,837,248**, and **3,530,109** rows through S3A, with the pinned
schemas. No reference file is part of this command.

The [trip pins](../exo1_data_retrieval/src/main/resources/tlc-trip-pins.json) were
generated from the accepted M2.2 sidecars. Their sizes, SHA-256 values, and row
counts equal the values recorded above. They identify bytes this project already
decoded and are not checksums published or authenticated by TLC. On 2026-12-05,
TLC still served the pinned bytes for all three months.

For the next runs, a hosts file passed with `-Djdk.net.hosts.file` made the TLC
host unreachable for the JVM only. A control month in a second empty bucket
failed with no object, which showed the block was effective. With the block, a rerun on the first
bucket reused all three objects and added one receipt. The same block applied to a
default run against `nyc-taxi`, which reused the three M2.3 objects. A run through
`spark-submit` in client mode inside the Compose network downloaded all three
months into another empty bucket. Executors on both workers read `s3a://` byte
ranges of the objects. A second cluster run reused the `nyc-taxi` objects.

The two receipts added to `nyc-taxi` are:

```text
s3a://nyc-taxi/nyc_metadata/tlc/direct-runs/20261205T214723Z-e23f1287-64ae-446e-b0a1-de07445b5371.json
s3a://nyc-taxi/nyc_metadata/tlc/direct-runs/20261205T215750Z-ca5af835-b01c-4c90-8b69-5100782f3c40.json
```

The first came from the host run and records the endpoint `http://localhost:9000`.
The second came from the cluster run and records `http://rustfs:9000`. Both mark
every month as `reused` and carry no final URL or retrieval time.

An independent Python reader using boto3 listed keys, sizes, ETags, and
last-modified values, recomputed SHA-256 from full downloads, and listed pending
multipart uploads. Each `nyc-taxi` run changed the listing by one new receipt
only. The bucket now holds its 11 M2.3 objects and these 2 receipts, with no
pending multipart upload. Every disposable bucket was deleted after its listing
and receipts were saved.

Direct uploads use 8 MiB parts, so their ETags end with `-9`, `-8`, and `-8`. The
M2.3 objects with the same bytes show `-2` for May and single-part ETags for June
and July. An ETag therefore does not identify the content here. Both commands
compare SHA-256 instead.

All **68 ordinary Scala tests** and all **8 explicit RustFS integration tests**
passed, 3 for publication and 5 for direct retrieval. An interrupted transfer
exited with status 130 and left no object or pending multipart upload, and a
normal rerun then completed the month.

The verified platform was **macOS 26.5 ARM64** with host **JDK 21.0.6** and
**JDK 21.0.11** in the Spark containers. It used **Scala 2.13.18**, **sbt 2.0.9**,
**Spark 4.2.0**, **Hadoop S3A 3.5.0**, **AWS SDK 2.35.4**, and **Docker Engine
29.7.2**. The RustFS container reports **1.0.0**, Linux x86-64, commit
`d47f54bfb2f39f48bd1adda334bd27e151fe85b8`. Other platforms and storage
implementations were not tested. See the
[direct retrieval guide](../exo1_data_retrieval/docs/direct-retrieval.md) for
commands, interruption behavior, and the cluster profile.

## Verified Shared Validation — M3.2

On **2026-12-07**, `validate` applied version 1 of the
[cleaned data contract](cleaned-data-contract.md) to the three raw objects of
`nyc-taxi`. It ran with `local[2]` on the host, then through `spark-submit` on the
Compose cluster. Both runs gave the same counts for each month, and they equal the
[measured baseline](cleaned-data-contract.md#measured-baseline) of the contract.

| Result | 2026-05 | 2026-06 | 2026-07 |
|---|---:|---:|---:|
| Schema variant | A | B | B |
| Rows read and accepted | 4,090,836 | 3,837,248 | 3,530,109 |
| Rows rejected | 0 | 0 | 0 |
| `dropoff_before_pickup` | 0 | 1 | 1 |
| `pickup_outside_source_month` | 14 | 17 | 46 |
| `above_review_marker:trip_distance` | 64 | 67 | 61 |
| Every other flag | 0 | 0 | 0 |
| Flex Fare rows, each with the five NULLs | 955,371 | 1,013,500 | 969,727 |

The SHA-256 recorded in each summary equals the value listed above for the same
file. The summaries are:

```text
s3a://nyc-taxi/nyc_metadata/tlc/validation/v1/source_month=2026-05/summary.json
s3a://nyc-taxi/nyc_metadata/tlc/validation/v1/source_month=2026-06/summary.json
s3a://nyc-taxi/nyc_metadata/tlc/validation/v1/source_month=2026-07/summary.json
```

Unlike the exercise 1 receipts, summaries are replaced by each replay. On that date,
those of May and July came from the cluster run and recorded the endpoint
`http://rustfs:9000`. The June summary came from a later `validate 2026-06` on the host
and recorded `http://localhost:9000`. That replay changed only the two June objects.

An independent Python reader using boto3 listed keys, sizes, ETags, last-modified
values, and pending multipart uploads before and after the runs. The 13 earlier
objects did not change, and full downloads of the three raw objects kept their
SHA-256. The bucket gained 6 objects, the three summaries and one quarantine file
per month. A PyArrow reader found no row in these files and the expected source
columns. On that date, no staging data, pending multipart upload, or `nyc_cleaned/`
object existed.

In a disposable bucket, SIGINT stopped replays of two months on the host and on the
cluster. Each run exited with status 130 in less than a second, after a report that
listed both months. The interrupted month kept its previous summary and quarantine file.

All **118 ordinary Scala tests**, all **5 explicit RustFS integration tests**, and
the **3 real-data tests** of the module passed. The real-data tests also compared
each amount before and after its conversion to decimal, and every sum and NULL count
was identical.

The verified platform was **macOS 26.5 ARM64** with host **JDK 21.0.6** and
**JDK 21.0.11** in the Spark containers. It used **Scala 2.13.18**, **sbt 2.0.9**,
**Spark 4.2.0**, **Hadoop S3A 3.5.0**, **AWS SDK 2.35.4**, **RustFS 1.0.0**, and
**Docker Engine 29.7.2**. These months contain no rejected row, so a nonempty
quarantine was only exercised with generated rows. Other platforms and storage
implementations were not tested. See the
[validation guide](../exo2_data_ingestion/README.md) for commands, replay, and the
summary format.

## Verified Cleaned Publication — M3.3

On **2026-12-08**, `validate --publish-cleaned` wrote the accepted rows of the three raw
objects to `nyc_cleaned/` in `nyc-taxi`. It ran with `local[2]` on the host, then through
`spark-submit` on the Compose cluster. An independent Python reader using PyArrow
measured the published files after each of these two runs. Both measures gave the values
below. The row and flag counts equal the
[measured baseline](cleaned-data-contract.md#measured-baseline) of the contract.

| Result | 2026-05 | 2026-06 | 2026-07 |
|---|---:|---:|---:|
| Rows published | 4,090,836 | 3,837,248 | 3,530,109 |
| `dropoff_before_pickup` | 0 | 1 | 1 |
| `pickup_outside_source_month` | 14 | 17 | 46 |
| `above_review_marker:trip_distance` | 64 | 67 | 61 |
| Every other flag | 0 | 0 | 0 |
| `request_source` NULL | Every row | 2,824,068 | 2,560,692 |
| Sum of `total_amount`, in US dollars | 124,709,721.43 | 117,093,902.13 | 106,056,209.55 |

The dataset holds **11,458,193 rows**, and `quality_flags` is never NULL. `total_amount`
has no NULL and equals the raw files exactly, in cents. The other nine amounts match the
raw files in sum and NULL count. Every file has the 23 columns in contract order with the
expected types, and its timestamps are microseconds without a time zone. Read from the
dataset root, `source_month` comes last as a string. Selecting May and July returns no
June row.

Before the runs, the bucket held 19 objects, with no pending multipart upload and no
`nyc_cleaned/` object. Four runs followed in this order, and each exited with status 0:

1. `validate --publish-cleaned` on the host added 6 cleaned files and 3 receipts. It
    replaced the 3 quarantine files and rewrote the 3 summaries. Apart from `runtime`,
    `completedAt`, and the quarantine file list, the summaries equal those of M3.2.
2. `validate 2026-06 --publish-cleaned` on the host replaced the 2 cleaned files and the
    quarantine file of June, and rewrote its 2 markers. The other 23 of the 28 objects
    kept their keys, sizes, ETags, and last-modified values. June held the same rows in
    the same order.
3. `validate 2026-06` on the host replaced only the quarantine file and the summary of
    June. Its cleaned files and its receipt kept their keys, sizes, ETags, and
    last-modified values.
4. `spark-submit` with `--publish-cleaned` on the cluster replaced the cleaned and
    quarantine files of the three months and rewrote the 6 markers. One worker finished
    62 tasks and the other 55. A full-row comparison with the files written on the host
    found identical rows for the three months.

Runs 2 and 3 were each executed twice, because the first pass had no object snapshot
between them. The results above come from the second pass.

After every run, the [two markers](../exo2_data_ingestion/README.md#reading-a-cleaned-month)
of each month agreed, and each receipt listed exactly the stored files with their sizes.
The 13 raw, reference, and exercise 1 metadata objects kept their ETags and last-modified
values throughout.

The same rows take a different number of files on the host and on the cluster:

| Cleaned files | 2026-05 | 2026-06 | 2026-07 |
|---|---:|---:|---:|
| Bytes from the first host run, 2 files per month | 91,909,602 | 86,211,405 | 80,572,478 |
| Bytes from the cluster run, 4 files per month | 90,976,973 | 85,464,946 | 79,951,306 |

The bucket now holds the 12 files of the cluster run, **256,393,225 bytes** in total, and
no staging object, directory marker, or pending multipart upload. The markers of this run
record the endpoint `http://rustfs:9000`. The receipts are:

```text
s3a://nyc-taxi/nyc_metadata/tlc/cleaned/v1/source_month=2026-05/publication.json
s3a://nyc-taxi/nyc_metadata/tlc/cleaned/v1/source_month=2026-06/publication.json
s3a://nyc-taxi/nyc_metadata/tlc/cleaned/v1/source_month=2026-07/publication.json
```

Like summaries, these receipts are replaced by each publication of the month.

All **140 ordinary Scala tests**, all **6 explicit RustFS integration tests**, and the
**3 real-data tests** of the module passed. The real-data tests measure cleaned files
read back from a temporary local directory.

The verified platform was **macOS 26.5 ARM64** with host **JDK 21.0.6** and
**JDK 21.0.11** in the Spark containers. It used **Scala 2.13.18**, **sbt 2.0.9**,
**Spark 4.2.0**, **Hadoop S3A 3.5.0**, **RustFS 1.0.0**, and **Docker Engine 29.7.2**. The
independent reader used **Python 3.14.7**, **PyArrow 26.0.1**, and **boto3 1.44.20**.

### Interruption, Storage Failure, and Simultaneous Runs

The same day, further trials ran on a disposable RustFS 1.0.0 container, separate from
the Compose stack and with its own volume and bucket. It held the real May and June raw
objects and the zone lookup, with the documented SHA-256 values. The application ran with
`local[2]` in a JVM launched directly with `java`, with the options of the sbt launch, so
signals reached it and two processes could run at once.

June was the target of every trial and May the witness. An independent PyArrow reader
compared the cleaned rows with a reference publication through a SHA-256 over the sorted
rows. The 5 objects of May kept their keys, sizes, ETags, and last-modified values after
every trial. The 34 objects of `nyc-taxi` had the same values before and after the
campaign, with no pending multipart upload.

The two modes first passed on this instance, with exit status 0. `validate 2026-06` left
the 2 cleaned files and the receipt of June unchanged. With `--publish-cleaned`, the same
command published the reference rows. Its receipt listed exactly the stored files, and its
row count equaled the summary.

**Ctrl-C.** SIGINT was sent twice while June was being staged, before its summary was
withdrawn. Both runs printed this line and exited with status 130, 0.13 and 0.35 seconds
after the signal:

```text
2026-06: INTERRUPTED previous result unchanged, summary nyc_metadata/tlc/validation/v1/source_month=2026-06/summary.json
```

The two markers and the public files of June did not change. Both trials left one
quarantine file and empty directory markers in staging. The second one also left a pending
multipart upload, which object listings do not show. Another pending upload, created on
purpose, survived 45 idle seconds and a run without `--publish-cleaned`. The next run with
the flag removed it. After each trial, the next `validate 2026-06 --publish-cleaned` exited
with status 0, published the reference rows, and left nothing in staging.

**Storage failure.** The container was killed twice after both June markers were
withdrawn. The first kill came while the old quarantine files were being removed. The
second came while the first new cleaned file was being copied, after the old cleaned files
were gone. Both runs reported June as `FAILED` and exited with status 1, about 0.2 seconds
after the kill. The line gave the storage error and no credential was printed:

```text
Unable to execute HTTP request: The target server failed to respond (SDK Attempt Count: 2)
```

After the restart, June had neither a summary nor a receipt. Its old public files were
intact after the first kill, and its cleaned partition was empty after the second. Staging
held the 2 cleaned files, with the quarantine file after the first kill. In both cases,
`validate 2026-06` restored the summary, wrote no receipt, and touched no cleaned object.
`validate 2026-06 --publish-cleaned` then restored the month. The markers agreed, the rows
equaled the reference, and nothing was left in staging.

**Simultaneous runs.** Two runs of `validate 2026-06 --publish-cleaned` overlapped in four
trials. In the last three, one process was held at an observed step.

| Second run | Status of the two runs | June afterwards |
|---|---|---|
| Started at the same time | One `OK`, one `FAILED` | Markers agree, and the receipt lists the stored files |
| Entered while the first one staged | Both `FAILED` | Old public files, no marker, 2 cleaned files and 1 quarantine file in staging |
| Entered while the first one replaced the partitions | One `OK`, one `FAILED` | Markers agree, and the receipt lists the stored files |
| Ran to its end while the first one was held between its verification and its markers | Both `OK` | Markers agree, but the receipt lists files that are no longer stored |

In the first and third trials, the failed run could not delete the shared staging
directory:

```text
requirement failed: Could not delete nyc_quarantine/_staging_2026-06/
```

In the second trial, one run found that its staging directory "no longer holds the checked
files". The other failed while writing, because the staging commit of a run cancels the
pending uploads of the shared staging directory.

In the fourth trial, the first run was held for 49 seconds. In a normal run, this window
lasts milliseconds. June ended with the files of the second run and both markers of the
first. The markers agreed, so comparing them showed no problem. The quarantine list of the
summary was wrong in the same way as the receipt. Comparing the `objects` of the receipt
with the files stored in the partition detects this case. The two markers alone do not. The
[reader rule](../exo2_data_ingestion/README.md#reading-a-cleaned-month) includes this
comparison.

The cleaned rows equaled the reference in the first, third, and fourth trials. After the
fourth one, a single `validate 2026-06 --publish-cleaned` exited with status 0 and restored
June. The markers agreed, the receipt listed exactly the stored files, the rows equaled the
reference, and nothing was left in staging. These trials show what can happen. They do not
make simultaneous runs of a month supported.

### Limits

- Ctrl-C after the markers are withdrawn was tested once on RustFS, during the review of
    8 December 2026, in a disposable bucket of the Compose RustFS with `local[2]`. SIGINT
    sent just after the June summary was withdrawn ended the run with status 130 after
    0.12 seconds and the line `no summary, no valid result, replay the month`. Neither
    marker remained, and the readers rejected the month. A replay with
    `--publish-cleaned` restored it and left nothing in staging.
- The kills made requests fail at once. A storage that stops answering without closing its
    connections was not tested, so timeouts were not exercised.
- The trials on the disposable container all ran with `local[2]`, never on the Spark
    cluster.
- Every run read the same raw file, so no trial could produce wrong rows behind valid
    markers.
- The real May and June files hold no identical rows. Only generated rows prove that
    duplicates are kept.
- A month without accepted rows was not published to RustFS, and no real month has a
    rejected row.
- HTTPS endpoints, other storage, and other operating systems were not tested.

See the [validation guide](../exo2_data_ingestion/README.md) for commands, replay, and the
receipt format.

## Verified Warehouse Load — M4.3

On **2026-12-10**, `validate --load-warehouse` loaded the accepted rows of the three raw
objects into `dw.fact_trip` of the local `nyc_taxi` database, after `creation.sql` and
`insertion.sql` had run again. SQL queries on PostgreSQL 18.7 measured the table after
each run. The row, flag, and amount values below equal those that PyArrow measured on the
[cleaned files](#verified-cleaned-publication--m33), and the date keys follow the
[date and time policy](dimensional-model.md#date-and-time-policy).

| Result | 2026-05 | 2026-06 | 2026-07 |
|---|---:|---:|---:|
| Rows loaded, equal to `rows.accepted` of the summary | 4,090,836 | 3,837,248 | 3,530,109 |
| Rows without `pickup_date_key` | 13 | 16 | 39 |
| `dropoff_before_pickup` | 0 | 1 | 1 |
| `pickup_outside_source_month` | 14 | 17 | 46 |
| `above_review_marker:trip_distance` | 64 | 67 | 61 |
| `request_source` NULL | Every row | 2,824,068 | 2,560,692 |
| Sum of `total_amount`, in US dollars | 124,709,721.43 | 117,093,902.13 | 106,056,209.55 |

The table holds **11,458,193 rows**: 11,458,125 with a date key and 68 without. The
`unnest(quality_flags)` query of BQ12 counts 271 flag occurrences on 271 flagged trips. No
pickup is NULL, every date key equals the wall-clock date of its pickup, and every
`pickup_hour` equals its wall-clock hour. No row of the three files holds an unrecognized
code or zone, so the six `_unrecognized` columns are NULL everywhere.

Before the runs, `dw.fact_trip` already held 11,458,193 rows, with `trip_id` values from
19,132,690 to 30,590,882, left by an earlier trial load. Three runs followed in this
order, and each exited with status 0:

1. `validate --load-warehouse` on the host, with `local[2]`, took 724 seconds, sbt
    startup included. It replaced the rows of the three months, which received the
    `trip_id` values 30,590,883 to 42,049,075.
2. `validate 2026-06 --load-warehouse` on the host took 242 seconds. June received new
    `trip_id` values and kept its row count. The rows of May and July kept their `trip_id`
    values and the hash of their full rows. In RustFS, only the summary and the quarantine
    file of June changed, and the cleaned files and the receipts kept their ETags.
3. `spark-submit` with `--publish-cleaned --load-warehouse` on the Compose cluster took
    482 seconds. With `--verbose`, it showed that `--packages` replaced the
    `spark.jars.packages` value of `spark-defaults.conf`, and it resolved both packages.
    One worker finished 60 tasks and the other 69. For each month, the hash of the rows
    without `trip_id` equals that of run 2. Both markers of each month agreed, each
    receipt listed exactly the 4 stored files, and each receipt was written about 20
    milliseconds before its summary.

After every run, the nine tables of `dw` and the rows of the eight dimensions kept their
checksums. No log contained the password.

A [test suite](../exo2_data_ingestion/README.md#tests-and-verified-platform) ran the same
load on a disposable database the same day. Spark's default binding of timestamps stored
2026-03-08 02:30, a skipped hour in New York, as 03:30 under a New York JVM time zone, and
2026-03-29 02:30 as 03:30 under a Paris one. Through the load, both values stayed exact.

On **2026-12-11**, the check of the
[warehouse rule](../exo2_data_ingestion/README.md#branch-2-warehouse-load), run on
`nyc_taxi` in a read-only `REPEATABLE READ` transaction ended by `ROLLBACK`, returned
4,090,836, 3,837,248, and 3,530,109 rows for May, June, and July, the counts of the table
above, and for each month 0 rows without the key of a date that `dw.dim_date` holds.

### Warehouse Load Limits

- A failed load was tested only through a foreign key violation on the disposable database
    and through an in-memory warehouse. Ctrl-C during a real JDBC insert was not tested.
- No executor was lost, so the duplicates that a task run again after its commit would
    insert were not observed.
- Two simultaneous runs of one month and a server that stops answering were not tested.
- The load used PostgreSQL 18.7 only.

## Verified Analytical Queries — M4.4

On **2026-12-11**, the twelve [query files](../exo3_sql_olap/README.md#analytical-queries)
ran on the `nyc_taxi` database that M4.3 loaded, on PostgreSQL 18.7, in one
`REPEATABLE READ, READ ONLY` transaction ended by `ROLLBACK`. In the same transaction, the
[warehouse rule](../exo2_data_ingestion/README.md#branch-2-warehouse-load) first returned the
`rows.accepted` count of each summary and no row without the key of a date that `dw.dim_date`
holds. The three summaries had the same bytes before and after the run. The results below
agree with the [load](#verified-warehouse-load--m43) and with the summaries.

| Result | 2026-05 | 2026-06 | 2026-07 | Query |
|---|---:|---:|---:|---|
| Trips with a date key, by pickup month | 4,090,823 | 3,837,239 | 3,530,063 | BQ1 |
| Sum of `total_amount` by pickup month, in US dollars | 124,709,160.83 | 117,093,650.68 | 106,054,738.04 | BQ6 |
| Flagged trips, by source file | 78 | 85 | 108 | BQ12 |
| Trips without a date key, by source file | 13 | 16 | 39 | BQ12 |

The 68 trips without a date key hold 2,283.56 US dollars, so the months hold 347,857,549.55 of
the 347,859,833.11 that the three files report. For each file and payment code, BQ12 returned
the trips and the non-NULL count of every field that `coverageByPaymentType` of the summary
gives, and its flag occurrences equal the `flags` counts. BQ5 counts 945,874 trips at an airport
zone, 40,943 of them with an airport at both ends. BQ7 counts 2,938,598 Flex Fare trips and
7,342,917 card trips, of which BQ8 uses 7,341,148 for the tip rate. BQ10 counts 2,938,598 trips
without a rate code.

| File | Rows | Through a cursor, seconds | With `EXPLAIN (ANALYZE, BUFFERS)`, seconds |
|---|---:|---:|---:|
| `bq01_daily_monthly_trips.sql` | 96 | 2.7 | 4.2 |
| `bq02_weekday_hour_trips.sql` | 170 | 3.7 | 6.1 |
| `bq03_zone_trips.sql` | 549 | 3.4 | 2.9 |
| `bq04_zone_borough_flows.sql` | 46,070 | 3.8 | 2.6 |
| `bq05_airport_trips.sql` | 48 | 3.0 | 2.9 |
| `bq06_amount_components.sql` | 37 | 20.7 | 9.3 |
| `bq07_payment_types.sql` | 25 | 3.0 | 1.9 |
| `bq08_card_tips.sql` | 33 | 3.4 | 3.1 |
| `bq09_vendors.sql` | 26 | 3.8 | 4.3 |
| `bq10_rate_codes.sql` | 8 | 4.2 | 2.4 |
| `bq11_trip_distributions.sql` | 12 | 39.9 | 37.1 |
| `bq12_file_quality.sql` | 38 | 8.9 | 4.8 |

Every plan except that of BQ5 reads `dw.fact_trip` with a parallel sequential scan and two
workers. BQ5 keeps the airport trips during a sequential scan without workers. Through a cursor,
PostgreSQL uses no parallel worker. No new index was created.

### Analytical Query Limits

- The files take no parameter and always read the three months. A dashboard that shows one
    month filters their rows.
- With the default `work_mem` of 4 MB, BQ4, BQ6, BQ8, BQ9, and BQ11 spill to disk, BQ11 up to
    about 950 MB for the sorts of its percentiles. No other memory setting was tested.
- No code or zone of the three files is unrecognized, so the `(unrecognized)` groups were
    tested only on the fixture of `queries_test.sql`.
- The database collation `en_US.utf8` of the Alpine image sorts like `C`. The fixture also
    ran with the ICU collation `und-x-icu` on the text columns. No other PostgreSQL version was
    tested.

## Yellow-Taxi Dictionary

The one-page PDF opens and identifies itself as the yellow-taxi dictionary.
Use its printed revision above, rather than its PDF creation timestamp.
The following is a navigation summary of its field meanings. The original PDF
is the reference for the [cleaned data contract](cleaned-data-contract.md).

| Fields | Meaning |
|---|---|
| `VendorID` | Trip-record provider code |
| `tpep_pickup_datetime`, `tpep_dropoff_datetime` | Meter start and stop timestamps |
| `passenger_count`, `trip_distance` | Passenger count and metered distance in miles |
| `RatecodeID` | Rate category at trip completion |
| `store_and_fwd_flag` | Whether the vehicle buffered the trip before sending it |
| `PULocationID`, `DOLocationID` | Pickup and drop-off taxi-zone identifiers |
| `payment_type` | Payment category |
| `fare_amount` | Metered fare based on time and distance |
| `extra`, `mta_tax` | Other extras and surcharges, and the rate-triggered MTA tax |
| `tip_amount`, `tolls_amount` | Recorded card tips and toll charges. Cash tips are excluded |
| `improvement_surcharge` | Improvement charge applied at meter start |
| `total_amount` | Passenger charge total, excluding cash tips |
| `congestion_surcharge` | New York State congestion charge |
| `airport_fee` | Fee for pickups at LaGuardia or JFK |
| `cbd_congestion_fee` | Congestion Relief Zone charge introduced in January 2025 |

Categorical definitions are in the corresponding rows on page 1:

- `VendorID`: 1 = Creative Mobile Technologies, 2 = Curb Mobility,
    6 = Myle Technologies, 7 = Helix.
- `RatecodeID`: 1 = standard, 2 = JFK, 3 = Newark, 4 = Nassau or Westchester,
    5 = negotiated, 6 = group, 99 = null/unknown.
- `payment_type`: 0 = Flex Fare, 1 = credit card, 2 = cash, 3 = no charge,
    4 = dispute, 5 = unknown, 6 = voided.
- `store_and_fwd_flag`: `Y` = buffered before transmission, `N` = not buffered.

These definitions do not prove which values occur in the selected monthly files.
The [cleaned data contract](cleaned-data-contract.md#field-rules) defines the accepted
values and the handling of missing or invalid data.

## Taxi-Zone Lookup

Observed CSV columns: `LocationID`, `Borough`, `Zone`, `service_zone`.
The staged file parses into **265 rows**, with **265 unique, nonempty
`LocationID` values**, covering integer IDs 1 through 265.

`PULocationID` and `DOLocationID` each reference `LocationID`, using separate
pickup and drop-off joins. `Borough` and `Zone` describe the location, while
`service_zone` records its service-area category. The
[cleaned data contract](cleaned-data-contract.md#codes-and-zones) defines how missing
and unmatched keys are handled. The [dimensional model](dimensional-model.md#join-policy)
defines the warehouse join policy.

Preserve these special rows exactly as supplied:

| LocationID | Borough | Zone | service_zone |
|---|---|---|---|
| 1 | EWR | Newark Airport | EWR |
| 264 | Unknown | N/A | N/A |
| 265 | N/A | Outside of NYC | N/A |

`N/A` above is literal source text. It has not been converted to a null value.
No geographic boundary files are selected in M2.1.

## Reference and Source Identification Verification — M2.1

[![M2.1 workflow. Manual HEAD checks, reference downloads, PDF and CSV inspection, and SHA-256 recomputation produce the source catalog, the staged reference files, the bundled descriptor, and the Month and StorageLayout contract used by M2.2 and M2.3.](diagrams/m2-1-source-identification.svg)](diagrams/m2-1-source-identification.svg)

[Editable Excalidraw source](diagrams/m2-1-source-identification.excalidraw).

- Checked the official page for the five source links and monthly file selection.
- Verified HTTP 200 and reported lengths for all three monthly URLs using HEAD.
- Opened and rendered the original PDF with Poppler, confirming its title and revision.
- Parsed the CSV with Python's standard CSV reader and checked row shape and ID uniqueness.
- Recomputed both SHA-256 checksums and file sizes from the staged bytes.

These M2.1 checks ran on macOS ARM64 on 2026-09-19. NYC rejected the default curl
user-agent for the dictionary download with HTTP 403. Retrying with
`--user-agent 'Mozilla/5.0'` succeeded. M2.1 tested no monthly content, Spark
processing, RustFS access, or warehouse loading. Subsequent M2.2 monthly
download verification is recorded above.

External TLC materials retain their own terms, as described in the root
[license notes](../README.md#license).
