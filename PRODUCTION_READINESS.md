# Production approval withheld

## Local Iceberg v3 qualification, 17 December 2026

The [recovery test](TESTING.md#iceberg-v3-correctness-recovery-and-load)
killed the Rust writer **1,000 times per engine**. For each engine, 352
interruptions occurred during upload, 344 after the first table committed
and 304 after both tables committed but before journal acknowledgement.
All 2,000 transactions recovered. After each recovery, an independent
model matched both source tables and DuckDB reads of the pinned snapshots.

A separate load test ran alongside fault injection on the same host.
Each engine handled 600 transactions and 600 rollbacks, with 602,400
captured changes. The target was 1,000 changes/s and p95 below 5 seconds.

| Local source | Elapsed | Changes/s | p95 from commit through verification |
|---|---:|---:|---:|
| MySQL | 396.94 s | 1,518 | 773 ms |
| PostgreSQL | 452.49 s | 1,331 | 1,170 ms |

These runs used the release writer, embedded Debezium, a SQL catalog and
emulated S3. Each transaction changed about 1,000 rows across two tables
with 501 live rows each. Small transactions, larger tables, sustained
backlogs and managed infrastructure can give very different results.
Neither test establishes day-long reliability or AWS cost per change.

## Managed Iceberg v3 validation, 17 December 2026

The [AWS test](AWS_TEST_RESULTS.md) matched all 28 independent DuckDB
comparisons on RDS MySQL and Aurora PostgreSQL. A four-client burst
drained in 4.448 s and 5.125 s respectively. Both sources exposed a
partial group when the writer stopped between commits. Use pinned reads
for consistent joins. The live test used DuckDB. The earlier Athena probe
does not establish Athena compatibility with these v3 tables.

## AWS-first worker, 2026-12-16

See the [local test guide](TESTING.md) for the original local baseline
and the [sandbox runbook](deploy/sandbox/README.md) for repeat testing.

| Gate | Evidence | Decision |
|---|---|---|
| Local database capture | scripts/cloud-check.sh passed 32 checks, including real MySQL and PostgreSQL snapshots with concurrent DML, restart and lost replies | Pass for fixtures |
| Recovery | Fresh publication processes, interrupted multi-table write, stale intake and publisher rejection, journal and SQL catalog restore | Partial. Glue stale-write probe passed, managed failover unverified |
| Correctness | Typed readback, composite keys, nullable DDL and 22,000-row synthetic test | Partial. More source encodings, empty and interrupted snapshot cases remain |
| Deployment | Both local images passed packaged integration. CloudFormation templates linted offline | Partial. Sandbox IAM and private connectivity exercised. Production deployment, alarms and hosted CI remain open |
| Maintenance | Short mixed load runs and repeated metadata expiration | Offline reclamation passed a local versioned-bucket test. Managed cleanup and a 24-hour soak remain open |
| Operations | Local source guards and tested JDBC restart | Partial. Managed source continuity, secret rotation, full disaster recovery and rollback still open |

## Legacy Rust and SQLite evidence

Evidence from local runs on 2026-12-16

| Gate | Evidence | Remaining limit |
|---|---|---|
| Rust checks | Locked build, rustfmt, Clippy with warnings denied and 26 Rust tests passed. The ignored crash child ran separately. | Local cargo-audit 0.23.0 reported no vulnerability findings after upgrading SQLx to 0.9.1 and libsqlite3-sys to 0.40.0. Maintenance warnings remain for chrono and paste. Hosted CI has not run. |
| File integrity and atomicity | tests/crash_recovery.py passed 22 interruption cases. tests/full_volume.sh forced ENOSPC. tests/readonly.py verified read-only restart and recovery. | No live remount or power cut. |
| Independent readback | DuckDB and PyIceberg read append history. DuckDB verified keyed state, soft deletes, key reuse, historical reads and schema evolution. | Limited to supported flat types and unpartitioned v2. |
| Source capture | tests/live.py --transactions passed 14 checks on each real source, including atomic snapshot and streaming publication, redelivery, disconnect, restore, subsequent DML, server identity and missing history checks. | The guard ran in the fixture. No automated production failover or end-to-end exactly-once claim. |
| Transaction protocol | tests/source_positions.py passed ordered multi-table synthetic transactions, stale/duplicate rejection, interruptions and damage detection. | The serial adapter was tested independently with live sources. tests/handoff.py passed four process exits. Large snapshots and GTID failover are unsupported. |
| Maintenance | tests/compaction.py verified append and keyed rewrites, metadata expiration, 8 process exits, retained reads and resumption. | Small tables, no physical reclamation. |
| Operations | Logging, batching, recovery, authenticated endpoints and stopped backup tests passed. | No source backlog alerts or installed system service test. |
| Packaging | Optimized Linux binary, checksum validation, inventories and tests/upgrade.py passed. The service file passed systemd-analyze verify with the executable path substituted for the local build. | Non-root container and transient user service tests passed. Installed system service and rollback remain open. |
| Performance | Two mixed runs and a 60-second overload test matched expected state. See PERFORMANCE.md. | Latency growth unresolved. No completed 24-hour soak, longer stability run or 2× production workload evidence. |
| Upstream parity | See FEATURE_PARITY.md. | Audit and differential tests incomplete. |

The upgrade fixture used previous local executable SHA-256 `45949c0144459d6c30859913131b66a2a1b78d1905198b07115e78a43806503d` and release `10204cb80608b4d0599e826fecebbf442c385d6d64d5783ff0d360216b86ea40`. Neither a tagged upgrade matrix nor general downgrade compatibility follows from this one test.


The serial handoff release in target/ice1-stream has SHA-256 `8a06003e32cb53054eb1e6cbbc35516d005e4ec0c1733edd945412d7fe095e57`. tests/upgrade.py verified ordered replay, schema evolution and retained reads using a warehouse created by the previous `10204cb8` release. Enabling the new stream policy requires a separate warehouse.

The soak binary has SHA-256 `27c822fbd2fc4636da25baae6345a6b08a5d0abe0dee17597e0115227a1831dc`. It classifies successful HTTP 202 responses at debug level. Upgrade and transient service tests passed on this build.

## Local batching follow-up

With a preloaded PostgreSQL journal, SQL catalog and Moto S3, 12 synthetic
two-table transfers took 1.389 s serially and 0.110 s with a limit of 32
for MySQL-shaped input. Catalog commits fell from 24 to 2. Both connector
formats passed interrupted publication, conflicting retry rejection and
pinned DuckDB and PyIceberg reads. Timings exclude intake and readback.
See [worker instructions](cloud/README.md#batched-publication-and-consistent-joins).

Before rollout, adapt the managed audit to count individual receipts inside
groups, repeat on Glue with real source traffic and measure end-to-end lag,
request counts, bytes rewritten and cost under sustained load. Verify all
joining consumers pin snapshots. The original AWS results predate this code.

## Local queue and concurrent publication checks

In a single comparison, inserting 300 fragments starting at 19,700 pending
took 360 ms before the indexed capacity check and 116 ms after. Starting
empty took 103 ms and 122 ms respectively. The 20,000 cap, duplicate
replay at capacity and non-contiguous positions passed.

| Synthetic input | Batch limit | Groups for 1,024 transfers | Transfers/s |
|---|---:|---:|---:|
| MySQL | 32 | 32 | 159.4 |
| MySQL | 128 | 9 | 423.0 |
| PostgreSQL | 32 | 32 | 158.4 |
| PostgreSQL | 128 | 9 | 433.9 |

Both readers checked every group and each queue drained. See the
[measurement scope](cloud/README.md#queue-and-concurrency-regression-checks).
A separate 60-second single-table test with metadata expiration processed
67,400 changes in 100-change groups. Publication p95 was 105.4 ms.
Peak process RSS reached 479,516 KiB including the in-process object store.
These short runs leave long-term memory and storage growth unresolved.

## Rust Iceberg v3 and direct JDBC intake, 17 December 2026

These results supersede the local writer measurements above. The managed v3 results at the top supersede earlier AWS observations.

- Rust builds the v3 snapshots for both the CLI and cloud worker. The
  packaged publisher uses Python for journal transport and table
  loading. Rust assembles transactions and commits catalog pointers. Java runs Debezium only.
- Both packaged local rehearsals reached sequence 39, rejected four invalid
  retries each and returned matching DuckDB digests. The journal, catalog
  and object store were local. The snapshot gate pauses publication while
  JDBC can continue staging. This fixture cannot establish that the source
  update overlaps the actual database snapshot.
- Separate real-connector runs killed capture after JDBC commit and before
  acknowledgement. Both replayed the committed END and recovered. A
  1,000-row source update reached the journal in 950 ms on PostgreSQL
  and 421 ms on MySQL in one run. These times exclude publication.
- With 1,024 synthetic two-table transfers and a 128-transaction maximum,
  the worker achieved 678 transfers/s on MySQL-shaped input and 592 on
  PostgreSQL-shaped input. The benchmark includes verification after each
  publication and bypasses the source connector.
- DuckDB and PyIceberg read Rust v3 tables independently. Physical lineage
  checks covered compaction, retained rows, updates and key reuse.

The managed run above covered Glue conditional updates and DuckDB.
Verify any additional readers against actual v3 tables. Measure storage requests and costs as file counts grow.
The service visits each live manifest to prune files. Test memory, latency
and sustained throughput before scaling beyond the bounded small-table workload.

## Native row processing and cache

The cloud writer now processes CDC changes in Rust, including composite
keys, type validation, Parquet reads and v3 row lineage. The worker reuses
one native process for its catalog. The cache test killed that process,
recovered from published files, rejected a stale catalog commit, checked
invalid transactions left the pointer unchanged and verified key reuse.

A local benchmark used the release binary from the worker image with
PostgreSQL and Moto S3. It alternated 20 cold and 20 warm updates on
the same 1,000-row table. Cold samples include process startup.

| Publication | Median | p95 | Immutable files fetched by Rust |
|---|---:|---:|---:|
| Cold | 37.34 ms | 46.83 ms | 3 |
| Warm | 29.89 ms | 33.24 ms | 0 |

The three files were the manifest list, manifest and Parquet data file.
Catalog operations, metadata refreshes and object writes still occur.
These local timings do not establish managed throughput or AWS savings.
See [benchmark instructions](cloud/README.md#additional-checks).

The release binary also passed these local checks.

- Both containerized source rehearsals reached sequence 39 with matching
  final DuckDB digests. Each rejected four invalid retries. For 12 commits
  and four rollbacks, the measured drain took 1.555 s on MySQL and
  1.549 s on PostgreSQL. This run used one transaction per publication.
- After a native process restart, a key move and a delete in a 22,000-row
  table fetched 2 of 22 Parquet files. Manifest reads are separate.
- With a maximum of 128 transactions per publication, 1,024 synthetic
  transfers completed at 787 transfers/s for MySQL-shaped input and
  727 transfers/s for PostgreSQL-shaped input. This benchmark includes
  journal ingestion and dual-reader checks and excludes database capture.
- A single-table 60-second mixed load with metadata expiration processed
  149,500 row changes in 100-change groups. Median publication time was
  36.4 ms and p95 was 52.1 ms. The Python test process including Moto
  reached 498,304 KiB peak RSS. Long-run memory growth, native process
  memory and managed object storage cost remain unverified.

## Native S3 and catalog publication, 17 December 2026

Rust now uploads immutable files concurrently and performs the conditional
catalog write. The Python caller uses the receipt without reloading the
table after each successful commit. The measurements below supersede
the previous cache and mixed-load timings. All services were local.

| Release worker, 1,000 rows | Median | p95 |
|---|---:|---:|
| Cold update including process startup | 13.43 ms | 14.72 ms |
| Warm update | 5.73 ms | 5.98 ms |

The alternating test recorded 20 samples per condition. An independent
Moto request check observed zero GETs and four create-only PUTs during
one warm update with a loaded table. Loading the table first still
requires catalog and metadata reads. Each update creates new objects.

The 60-second mixed load processed 529,400 changes in groups of 100
with expiration enabled. Publication including a fresh table load took
9.3 ms median and 14.0 ms p95. DuckDB reconciled with the source model.
The observed native high-water mark was 38,096 KiB. The Python fixture,
including Moto retaining objects in memory, peaked at 721,752 KiB.
Packaged connector tests ran concurrently. This synthetic load excludes
source capture and does not establish sustained AWS throughput or cost.

The loopback test denied a Parquet upload and verified the original
pointer remained readable. It also inspected Glue column definitions
and the version sent on update, simulated a concurrent modification,
and killed the native process after a successful catalog swap before
the reply. Reloading and replaying recovered the committed sequence
without a duplicate snapshot. Managed Glue, reader compatibility,
orphan cleanup and long-run costs remain open.

Both packaged local rehearsals reached 39 receipts per table, rejected
four invalid retries apiece and produced identical final DuckDB digests.
The 12-commit burst drained in 1.049 s for MySQL and 1.039 s for
PostgreSQL. During interrupted publication the two table pointers
advanced 1.617 s and 1.944 s apart respectively. Readers needing a
consistent view must use pinned reads.

Two runs of the synthetic 128-transaction batching test varied from
580 to 796 transfers/s for MySQL-shaped input and 688 to 842 for
PostgreSQL-shaped input. No consistent throughput improvement was
established for this two-table workload.

## Native transaction assembly and idle participants, 17 December 2026

The Rust writer now selects complete journal transactions and enforces
snapshot cuts and replay cursors. Python still fetches journal pages,
encodes batch digests and acknowledges individual table commits. The group
publication boundary remains visible through pinned reads only.

Local Moto request counters measured the following release-worker writes.

| Workload | Catalog commits | S3 PUTs |
|---|---:|---:|
| 12 ready transactions touching two tables, limit 1 | 24 | 96 |
| Same 12 transactions, limit 32 or 128 | 2 | 8 |
| One changed and one unchanged table with existing snapshots | 2 | 5 |

The sparse test stopped after the idle table committed, pinned the prior
group, restarted and counted all writes through recovery. The unchanged
table issued only a metadata PUT. The initial empty snapshot and a later
insert were verified separately. The burst used the existing opt-in
batching feature. The default remains one transaction per publication.

Two concurrent-producer tests at limit 128 measured 757–803 transfers/s
on MySQL-shaped input and 621–658 on PostgreSQL-shaped input. Both used
1,024 transactions, local PostgreSQL and independent readback. The
packaged rehearsals also ran during benchmarking. Throughput remains
variable. These figures exclude real capture and AWS request latency.

Boundary tests included incomplete and empty transactions, PostgreSQL
LSNs, replay with a changed batch limit, a 10,000-row group and rejection
of a single transaction with 10,001 rows. An oversized source transaction
blocks progress until an operator addresses it. The worker never splits
a streaming transaction across commits.

The final packaged run reached 39 receipts per table for both sources
with matching DuckDB digests and four invalid retries rejected per source.
The four-session burst drained in 0.527 s on MySQL and 1.035 s on
PostgreSQL. At the injected interruption, catalog updates were 1.704 s
apart on MySQL and 1.477 s apart on PostgreSQL. Direct latest-table
joins can still see a partial group during this gap.

## Native group publication and offline reclamation, 17 December 2026

Rust now prepares all pending participants before uploading files and
publishes each table conditionally in route order. Python supplies one
batch and a canonical digest. Rust computes new participant digests from
the group digest and source name. Replay checks the group digest, source
and cursor so a partial group from the previous writer can resume. Finish
partial groups before downgrading. Standalone digests are unchanged.

The tests rejected a bad row in the second target with zero PUTs. A
separate test moved the second catalog pointer after both tables were
loaded. The first commit succeeded, the second conflicted and readers
pinned the prior group. A fresh retry preserved the first metadata pointer
and the concurrent property on the second table. The separate catalog
updates still do not guarantee atomic visibility to unpinned readers.

A disposable versioned Moto bucket exercised the cleanup CLI. The test
simulated 31-day-old objects and shortened metadata history only in the
fixture. It deleted one orphan, then 11 expired objects including Parquet,
Avro and metadata JSON, with no delete markers. DuckDB read all remaining
snapshots through the current and previous metadata locations. A stale
plan and multiple versions were rejected. Cleanup requires exclusive
offline access, a reviewed plan and a version deletion role. No managed
cleanup was attempted. See the [maintenance procedure](cloud/README.md#offline-storage-cleanup).

### Local results with the native publication loop

- Both packaged connectors reached 39 receipts per table, rejected four
  invalid retries per source and produced matching final DuckDB digests.
  The 12-commit burst drained in 0.526 s for MySQL and 1.032 s for
  PostgreSQL. Metadata timestamps now measure preparation. The audit
  labels reflect that change. They cannot measure catalog visibility.
- The 120-second release test applied 1,037,900 synthetic changes to a
  1,000-key table with expiration and periodic DuckDB reconciliation.
  Throughput was 8,648 changes/s. Median publication latency per 100 rows
  was 9.4 ms and p95 was 14.4 ms. The native process peaked at 39,140 KiB.
  Python including Moto reached 1,107,812 KiB as the fixture retained
  objects. Connector rehearsals ran concurrently for part of this test.
- A separate local producer test with a 128-transaction limit processed
  1,024 two-table transfers at 902/s for MySQL-shaped events and 916/s
  for PostgreSQL-shaped events. The 12-transfer burst used 96 PUTs at
  limit 1 and eight at limit 32. These synthetic measurements exclude
  capture. Neither test establishes sustained production throughput,
  managed object costs or a long-run memory bound.
