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

Unlike receipts, summaries are replaced by each replay. Those of May and July come
from the cluster run and record the endpoint `http://rustfs:9000`. The June summary
comes from a later `validate 2026-06` on the host and records
`http://localhost:9000`. That replay changed only the two June objects.

An independent Python reader using boto3 listed keys, sizes, ETags, last-modified
values, and pending multipart uploads before and after the runs. The 13 earlier
objects did not change, and full downloads of the three raw objects kept their
SHA-256. The bucket gained 6 objects, the three summaries and one quarantine file
per month. A PyArrow reader found no row in these files and the expected source
columns. No staging data, pending multipart upload, or `nyc_cleaned/` object exists.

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
