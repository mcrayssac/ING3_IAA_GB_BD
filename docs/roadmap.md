# Project Roadmap

[![Detailed project Gantt showing 26 tasks across M1–M8 and illustrative dependency steps 00–10. As of 11 December 2026, M5.1, M5.2, and M6.1 are ready to start, and milestones M1 and M2 with tasks M1.1 to M1.3 and M2.1 to M2.4 are complete, as are tasks M3.1 to M3.3 and M4.1 to M4.4. Optional extensions and three transversal activities remain on the roadmap.](diagrams/roadmap-gantt.svg)](diagrams/roadmap-gantt.svg)

[Editable Excalidraw source](diagrams/roadmap-gantt.excalidraw).

The chart shows the earliest dependency sequence using equal illustrative steps. Each task occupies one step, and the delivery diamond marks completion of M8.3. The task tables below are authoritative for prerequisites.

Overlapping bars identify work that dependencies allow to proceed in parallel. This is not a capacity-balanced schedule for two people, and equal bar lengths do not represent equal effort. Step numbers are neither dates nor duration estimates. Optional tasks remain outside the required delivery path.

T1 and T2 span foundations through completion of final acceptance in M8.1. T3 continues through delivery preparation. These bands describe ongoing activities, rather than additional prerequisites that must finish before every task.

Build a reproducible pipeline using yellow taxi records for **May, June, and July 2026**.

The tasks below provide a basis for allocation between both collaborators. Each task has a stable ID, an expected output, and explicit prerequisites. A prerequisite's accepted output must be available before the dependent task can be completed. Planned dates, effort estimates, and owners remain unset.

As of **11 December 2026**, **M1, M2, M4, and tasks M3.1 to M3.3 are complete**. M2 covers
source identification, local retrieval, RustFS publication, and direct retrieval.
M3.1 defines the cleaned data contract, and M3.2 applies it to the raw files in Spark.
M3.3 publishes the accepted rows as cleaned Parquet.
M4.1 defines the business questions and the dimensional model of the warehouse, M4.2
creates its tables and reference data in PostgreSQL, M4.3 loads the accepted rows into
its fact table, and M4.4 answers the twelve business questions with read-only queries.
M4 covers tasks M4.1 to M4.4.
**M5.1, M5.2, and M6.1 are ready to start** because their prerequisites are complete.
Ready does not mean implementation has begun. Completion and readiness labels in the
Gantt record this status without changing its dependency steps. Other tasks remain
uncompleted.

## Milestones

### M1. Project Foundations — Complete

| ID | Task / expected output | Depends on | Status |
|---|---|---|---|
| M1.1 | Establish development tools and verify Scala, UV, and Marimo setup | None | Complete |
| M1.2 | Define architecture, component responsibilities, and interfaces | None | Complete |
| M1.3 | Prepare and verify RustFS, Spark, and PostgreSQL | M1.1, M1.2 | Complete |

M1.1 is complete. The [Scala toolchain](scala-toolchain.md) and
[Python toolchain](python-toolchain.md) provide pinned terminal workflows and
verified smoke checks, including Marimo execution. Python checks also pass in
fresh environments without changing either lockfile.

M1.2 is complete. The [architecture](architecture.md) defines component
responsibilities, data flow, interfaces, configuration, and design decisions.

M1.3 was verified locally on **21 September 2026**, using Docker Desktop with
Docker Engine **29.7.2** on macOS ARM64 with Linux containers. The tested versions were
PostgreSQL **18.6**, RustFS **1.0.0**, Spark **4.2.0**, Scala **2.13.18**, and
Java **21.0.11** inside the Spark containers.

- PostgreSQL accepted the configured password, rejected an incorrect password,
    and retained a disposable record across a container restart.
- Two Spark workers registered with 2 cores and 2 GB each. The master and both
    workers resolved and connected to RustFS, PostgreSQL, and the Spark master.
- A job on `spark://spark-master:7077` used the mounted `spark-defaults.conf` to
    write and read Parquet through S3A in a temporary `m1-smoke-<unique-id>` bucket.
    It returned **10 rows with a sum of 45**. The test bucket, objects, and database
    fixture were removed afterward.

All five project services were running at the end of verification. A temporary
Compose override changed only this project's RustFS container name to avoid a
collision with an unrelated stopped container. The `rustfs` service name and
network endpoint stayed unchanged. Credentials were kept in an ignored local
`.env` with owner-only permissions.

The production bucket and source objects were outside M1.3 verification.
They were subsequently created and verified in M2.3 on 22 September 2026. Warehouse tables and Spark JDBC integration belong to later tasks.

### M2. Data Retrieval — Exercise 1 — Complete

| ID | Task / expected output | Depends on | Status |
|---|---|---|---|
| M2.1 | Identify the three monthly files, dictionaries, and lookup data | None | Complete |
| M2.2 | Implement local retrieval of the selected Parquet files | M1.1, M2.1 | Complete |
| M2.3 | Upload local trip files and reference snapshots to RustFS and verify availability | M2.2, M1.3 | Complete |
| M2.4 | Automate direct retrieval into RustFS with repeatable execution | M2.3 | Complete |

M2.1 source identification is complete. The [source catalog](data-sources.md)
records successful availability checks for all three monthly files and verified
local snapshots of the dictionary and zone lookup.

**M2.2 is complete.** The [local retrieval command](../exo1_data_retrieval/README.md)
downloaded and fully decoded all three files on **21 September 2026** using
Spark **4.2.0** with `local[2]`, Scala **2.13.18**, JDK **21.0.12**, and sbt
**2.0.9** on macOS ARM64. It verified 4,090,836 May rows, 3,837,248 June rows,
and 3,530,109 July rows. The source catalog records actual bytes, SHA-256,
retrieval times, schemas, and the additional `request_source` column in June
and July. No cleaning or schema harmonization was performed.

The upgrade was verified on **22 September 2026**. All **20 Scala tests** passed
twice in fresh sbt processes, covering HTTP failure, retry, timeout, interruption,
corrupt-column, reuse, refresh, and positional command validation. Both
`retrieve` and `runMain` fully reread the accepted files using `local[2]` without
downloading them again. Independent checksum checks confirmed unchanged
Parquet files and sidecars, including modification times. Existing downloads
without matching metadata require explicit refresh.

**M2.3 is complete.** On **22 September 2026**, the
[publication workflow](../exo1_data_retrieval/docs/publication.md) created
`nyc-taxi` and published the three original trip files and the unchanged M2.1
reference snapshot. Remote SHA-256 checks and full Spark reads passed for
**11,458,193 rows**, with unchanged monthly schemas. Trip sidecars, the reference
descriptor, and immutable publication receipts preserve provenance separately
from raw files.

All **31 ordinary tests** passed twice in fresh sbt processes. All **3 explicit
RustFS tests** passed, including conditional single and multipart creation,
competing writers, abort cleanup, and remote corrupt-column rejection. Both
command entry points verified the real files. Independent hashing confirmed
unchanged local files and remote accepted objects on reuse, with one new receipt.
The [source catalog](data-sources.md#verified-rustfs-publication--m23) records
receipt keys, actual versions, platform, and limitations. RustFS 1.0.0 remains
running for this project. Other project services were not started for M2.3.

**M2.4 is complete.** On **5 December 2026**, the
[direct retrieval command](../exo1_data_retrieval/docs/direct-retrieval.md)
streamed all three trip files from TLC into an empty bucket. It ran from a module
copy without any `data/` directory. Each object matched its pinned size, SHA-256,
schemas, and row count, for **11,458,193 rows**. A rerun with TLC unreachable
reused all three objects and added one receipt. A run against `nyc-taxi` reused
the M2.3 objects, and its only change was one new receipt. An interrupted
transfer exited with status 130 and left no object or pending multipart upload.
`spark-submit` ran the same command on the Compose cluster, where both workers
decoded the objects through S3A.

All **70 ordinary tests** and all **8 explicit RustFS tests** passed. The
[source catalog](data-sources.md#verified-direct-retrieval--m24) records receipt
keys, versions, and limitations. M3.2 also depended on the M3.1 data contract,
which was accepted on **6 December 2026**. All local staging files remain ignored
by Git. Other operating systems have not been tested.

### M3. Data Validation and Cleaning — Exercise 2, Branch 1

| ID | Task / expected output | Depends on |
|---|---|---|
| M3.1 | Define the shared data contract and cleaning rules | M1.2, M2.1 |
| M3.2 | Implement shared validation and cleaning in Spark | M3.1, M2.3 |
| M3.3 | Publish cleaned historical Parquet files for prediction | M3.2 |

**M3.1 is complete.** Version 1 of the [cleaned data contract](cleaned-data-contract.md)
was accepted on **6 December 2026**. It defines the published row, field rules,
quality flags, row outcome, and quarantine, with a measured baseline from a full
read-only profile of the **11,458,193 rows**.

**M3.2 is complete.** The [validation command](../exo2_data_ingestion/README.md), accepted
on **7 December 2026**, applies the contract once per month, writes rejected rows to
quarantine, and publishes a monthly summary. Runs with `local[2]` and on the Compose
cluster accepted all **11,458,193 rows**, rejected none, and raised exactly the flags that
the contract expected. The [source catalog](data-sources.md#verified-shared-validation--m32)
records the results, versions, and limitations.

**M3.3 is complete.** With `--publish-cleaned`, the same command writes the accepted rows
to RustFS as cleaned Parquet for branch 1, and certifies each month with a
[publication receipt](../exo2_data_ingestion/README.md#publication-receipt). It was verified
on **8 December 2026**. Runs with `local[2]` and on the Compose cluster published the same
**11,458,193 rows**, and an independent reader found the expected counts, flags, and
amounts. A replay of June left every object of May and July unchanged. The
[source catalog](data-sources.md#verified-cleaned-publication--m33) records the results,
versions, and limitations.

### M4. Warehouse and SQL Analytics — Exercises 3 and 2, Branch 2

| ID | Task / expected output | Depends on |
|---|---|---|
| M4.1 | Define business questions and the dimensional model | M1.2, M2.1 |
| M4.2 | Create warehouse tables, constraints, and reference data | M4.1, M1.3 |
| M4.3 | Implement warehouse ingestion from the shared validated data | M4.2, M3.2 |
| M4.4 | Implement analytical SQL queries and expected results | M4.3 |

**M4.1 is complete.** The [dimensional model](dimensional-model.md), accepted on
**8 December 2026**, defines twelve business questions and a snowflake model: one fact
table at the grain of an accepted trip, a zone dimension normalized into borough and
service zone, a generated calendar, and four dictionary code dimensions. It fixes the
join policy, the date and time policy, the logical schema, and the column mapping that
M4.2 and M4.3 implement.

**M4.2 is complete.** The [warehouse scripts](../exo3_sql_olap/README.md), accepted on
**8 December 2026**, create the schema `dw` of `nyc_taxi` with its nine tables and named
constraints, and insert the members of every dimension: 8 boroughs, 5 service zones, the
265 zones of the reference snapshot, 20 dictionary codes, and 92 calendar days. Both
scripts can run again on a loaded warehouse without changing an existing member or trip
row. A test run on a disposable database passed **123 checks**, and the local `nyc_taxi`
database holds the schema with an empty fact table.

**M4.3 is complete.** With `--load-warehouse`, the
[validation command](../exo2_data_ingestion/README.md#branch-2-warehouse-load), verified on
**10 December 2026**, maps the accepted rows of each month to `dw.fact_trip` in memory, in the
same Spark job as the quarantine and the cleaned Parquet. It replaces the rows of the
`source_month` and checks their count against the validation summary before the markers are
written. The load of the three months put **11,458,193 rows** into `nyc_taxi`, with 68 rows
without a date key and 271 flags on 271 trips, as the dimensional model predicts. Dimensions and
tables did not change.

**M4.4 is complete.** The [analytical queries](../exo3_sql_olap/README.md#analytical-queries),
verified on **11 December 2026**, answer BQ1 to BQ12 with one read-only SQL file each in
`exo3_sql_olap/queries/`, the interface I8 that M5.3 reads. A test run on a disposable
database passed **163 checks** on the query files, and the full suite **286 checks**. On
`nyc_taxi`, `check_results.sh` ran the twelve files in one `REPEATABLE READ, READ ONLY`
transaction ended by `ROLLBACK`, and **30 checks** matched the reference values of the load:
11,458,125 trips with a date key and 68 without, 271 flags, and the `total_amount` sum of each
file. The validation summaries were the same before and after. No index was added.

### M5. Dashboard — Exercise 4

| ID | Task / expected output | Depends on |
|---|---|---|
| M5.1 | Explore cleaned data in Marimo and select dashboard indicators | M3.3, M4.1 |
| M5.2 | Establish the dashboard's PostgreSQL connection and data access | M4.3 |
| M5.3 | Build charts and filters using the agreed indicators and queries | M5.1, M5.2, M4.4 |

**M5.1 is ready to start**. It explores the cleaned Parquet of M3.3, after the
[four reader checks](../exo2_data_ingestion/README.md#reading-a-cleaned-month), and selects
indicators for the business questions of M4.1.

**M5.2 is ready to start**. It reads `dw` with the connection settings of the
[architecture](architecture.md#configuration), and uses a month only when the
[warehouse rule](../exo2_data_ingestion/README.md#branch-2-warehouse-load) holds.

### M6. Fare Prediction — Exercise 5

| ID | Task / expected output | Depends on |
|---|---|---|
| M6.1 | Define the prediction target, usable features, and evaluation method | M3.1 |
| M6.2 | Train a baseline, compare models, and record evaluation results | M6.1, M3.3 |
| M6.3 | Deliver inference scripts and saved model artifacts | M6.2 |

**M6.1 is ready to start**. Training and inference use Python scripts. The prediction target is the price paid, with features available at inference time.

### M7. Optional Extensions

| ID | Task / expected output | Depends on |
|---|---|---|
| M7.1 | Optionally orchestrate retrieval and both ingestion branches | M2.4, M3.3, M4.3 |
| M7.2 | Optionally build an interactive prediction interface | M6.3 |
| M7.3 | Optionally document metadata and lineage with DataHub | M3.3, M4.3 |

M7.1 covers optional exercise 6 using Airflow or Argo Workflows. M7.2 can use Streamlit. Each extension is independent and remains secondary to the required exercises.

### M8. Final Delivery

| ID | Task / expected output | Depends on |
|---|---|---|
| M8.1 | Reproduce and accept the complete workflow across all three months | M2.4, M3.3, M4.4, M5.3, M6.3 |
| M8.2 | Consolidate the final report, screenshots, results, and limitations | M8.1 |
| M8.3 | Prepare the GitHub, source ZIP, and Teams submission package | M8.2 |

## Transversal Activities

These activities run alongside the milestones rather than forming a final development phase.

### T1. Integration

**Related milestones: M1–M7, consolidated in M8.1.**

Agree on interfaces during foundations and verify connections as their inputs and outputs become available. Check retrieval into shared validation, both ingestion branches, warehouse access from the dashboard, and cleaned Parquet access from prediction. Consolidate these checks during the complete workflow demonstration in M8.1.

### T2. Testing & Quality

**Related milestones: M1–M7, final acceptance in M8.1.**

Establish testing tools during foundations and validate each deliverable within its task. Check ingestion rules, processing behavior, SQL results, dashboard consistency, and training/inference inputs. Evaluate prediction against the assignment target of RMSE below 10, or justify an alternative metric in the report. Complete final acceptance in M8.1.

### T3. Documentation & Reproducibility

**Related milestones: M1–M8.**

Maintain setup instructions, execution commands, code documentation, diagrams, and technical decisions throughout development. Collect evidence and screenshots as each task is completed. Consolidate these materials into the report and submission package in M8.2–M8.3.

## Sequencing and Completion

- Milestone numbers group work. They do not impose complete sequential execution.
- Cleaning can begin after the initial RustFS upload in M2.3. It does not depend on direct retrieval in M2.4.
- Warehouse modeling in M4.1 can begin before cleaning implementation finishes.
- Both ingestion branches use shared validation from M3.2. Warehouse loading requires the schema from M4.2, but does not wait for the Parquet export in M3.3.
- Dashboard and prediction tasks can proceed independently once their respective inputs are available.
- Optional extensions do not block required delivery. Any extension included in the submission must also be verified and documented before delivery.

A task is complete when its expected output exists, relevant checks pass, affected connections work, and necessary documentation is updated. Dependent tasks rely on that accepted output. A milestone is complete when its tasks and relevant transversal activities are satisfied.

For later work allocation, consider parallel opportunities such as development setup and architecture, retrieval automation and cleaning, warehouse modeling and validation, or dashboard and prediction development. Agree on shared interfaces and handoff outputs before dividing the work. These opportunities do not assign either collaborator or assume their availability.
