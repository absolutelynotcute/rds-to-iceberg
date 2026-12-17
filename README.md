# RDS to Iceberg

**Direct CDC replication from Amazon RDS for MySQL and Amazon Aurora PostgreSQL into Apache Iceberg v3 tables on Amazon S3, registered in AWS Glue — built for fast, zero-ETL consumption by DuckDB, Amazon Athena, and DuckDB-based clients, with no Kafka and no Spark.**

Debezium Embedded Engine captures the initial snapshot and follows the MySQL binlog or PostgreSQL logical replication stream into a durable PostgreSQL journal. A native Rust writer (`ice1-v3`) validates complete source transactions, preserves Iceberg v3 row lineage, writes copy-on-write Parquet files and Avro manifests directly to S3, and publishes conditional catalog pointers to AWS Glue.

[Architecture](#architecture) · [Quickstart](#quickstart-local) · [Deploy on AWS](#deploy-on-aws) · [Correctness & Recovery](#correctness-and-recovery) · [Benchmarks](#verified-results) · [Maintenance](#table-maintenance) · [Documentation](#documentation)

---

## Why RDS to Iceberg

- **No Kafka, no Spark, no JVM query engine.** Run two small containers per source (Debezium capture + Rust Iceberg writer) close to your database.
- **Native Apache Iceberg v3 with row lineage.** Preserves `_row_id` across updates, assigns fresh IDs on key reuse, tracks `_last_updated_sequence_number`, and supports multi-file manifests with key-range pruning and compaction.
- **Transactional, crash-safe publication.** Every multi-table transaction is validated end-to-end before the first S3 upload. Interrupted commits resume deterministically without duplicating or losing changes, and conditional Glue/SQL updates fence stale writers.
- **Built for DuckDB, Athena, and DuckDB clients.** Writes clean copy-on-write ZSTD Parquet files with Iceberg v3 metadata and Glue table pointers, so DuckDB, Amazon Athena, and embedded/BI DuckDB clients read current table state directly without merge-on-read overhead. Every test suite independently verifies output with **DuckDB** and **PyIceberg**.

> **Verified status:** [28/28 source-to-Iceberg DuckDB comparisons matched on AWS](AWS_TEST_RESULTS.md) · [1,000/1,000 local writer crash recoveries passed per engine](PRODUCTION_READINESS.md)

---

## Architecture

```mermaid
flowchart LR
    M["RDS MySQL 8.4<br/>row-based binlog"] --> D["Debezium Embedded<br/>(Java)"]
    P["Aurora PostgreSQL 17<br/>pgoutput logical slot"] --> D
    D -->|JDBC chunk + NOTIFY| J[("PostgreSQL<br/>journal")]
    J -->|LISTEN + paged JSONB| W["Rust Iceberg v3 Writer<br/>(ice1-v3)"]
    W -->|1. Immutable Parquet & Avro| S[("Amazon S3")]
    W -->|2. Conditional CAS pointer| G["AWS Glue / SQL Catalog"]
    G -->|Snapshot metadata| Q["DuckDB / Athena / PyIceberg"]
    S -->|Parquet data| Q
```

### How changes reach S3

1. **Capture durably.** Debezium streams schema-free JSON payloads directly to the PostgreSQL journal over JDBC (`ice1_ingest_v1`), committing each chunk before marking offsets processed and signaling the writer via `LISTEN`/`NOTIFY`.
2. **Validate complete transactions.** The Rust writer waits for the `END` marker, verifies transaction IDs, monotonic PostgreSQL LSNs, event ordering, and counts, and stages all affected tables in memory before issuing the first upload. An invalid row in a later table leaves earlier tables untouched.
3. **Rewrite only touched key ranges.** Using Iceberg manifest lower/upper bounds, the writer fetches only the Parquet files overlapping modified keys, preserves Iceberg v3 `_row_id` across updates, assigns fresh IDs when deleted keys are reused, and carries untouched files forward without re-reading them.
4. **Publish conditionally.** After all immutable data and metadata objects land in S3 (`If-None-Match: *`), Rust updates AWS Glue using the observed `VersionId` (or PostgreSQL SQL catalog with expected prior pointer). A stale writer cannot silently overwrite a newer commit.

The AWS worker exposes no HTTP ingestion port. Java runs the embedded Debezium connector, Python orchestrates lifecycle/guards/catalog metadata, and [Rust](src/publication.rs) owns transaction assembly, file pruning, row lineage, S3 uploads, and conditional catalog commits.

---

## Quickstart (Local)

Run the full end-to-end pipeline on Linux with **no AWS account**. The local suite spins up disposable MySQL 8.4 and PostgreSQL 17 instances, real Debezium connectors, a PostgreSQL journal and SQL catalog, and a local Moto S3 emulator, then verifies every table independently with DuckDB.

**Prerequisites:** Docker, a current stable Rust toolchain, JDK 25, `uv`, `curl`, `tar`, and `sha256sum` (allow several GB for container images and pinned dependencies on the first run).

```sh
git clone https://github.com/absolutelynotcute/rds-to-iceberg.git
cd rds-to-iceberg
scripts/cloud-check.sh
```

Look for passing snapshot, update, compaction, reclaim, and crash-recovery checks for both MySQL and PostgreSQL.

---

## Deploy on AWS

### Option A: Disposable EC2 Sandbox

Estimate the cost of an isolated end-to-end AWS validation run (requires internet access, no AWS credentials, creates no resources):

```sh
scripts/aws-sandbox.sh plan --region us-west-2
```

To execute the paid test in an isolated account, follow the [sandbox guide](deploy/sandbox/README.md#execute-once-after-approval). The runner provisions fresh RDS MySQL and Aurora PostgreSQL instances, replicates changes to S3 and Glue, compares DuckDB reads against the sources, and tears down all resources (`verify-clean` confirms zero leftovers).

### Option B: Continuous Replication on ECS Fargate

Run one long-lived [ECS Fargate service](deploy/aws/worker.yaml) per source database. Because Debezium tails the replication stream continuously, a long-lived task is required rather than time-limited Lambda invocations.

| Component | Recommended Starting Configuration |
|---|---|
| **Worker task** | **1 vCPU / 4 GiB RAM per source** (`writer` 2 GiB + `capture` 2 GiB). Two sources require two tasks (2 vCPUs / 8 GiB total). |
| **PostgreSQL journal** | Durable external PostgreSQL with automated backups and PITR. Keep offsets, MySQL schema history, and journal state isolated per source generation. |
| **Source database** | **MySQL:** `binlog_format=ROW`, `binlog_row_image=FULL`. **Aurora PG:** `wal_level=logical` with a dedicated replication slot and publication. |
| **Storage & catalog** | Versioned S3 bucket with TLS-only bucket policy, AWS Glue database, and fresh destination tables owned by a single writer. |
| **Operations** | Private subnets, ECR images pinned by digest, least-privilege IAM roles ([roles.yaml](deploy/aws/roles.yaml)), Secrets Manager, CloudWatch alarms, and SNS alerts. |

**Rollout steps:**

1. **Prepare the source.** Follow the [AWS deployment guide](deploy/aws/README.md#source-and-task-preparation) to build and push both images, configure TLS/secrets, and map keyed tables to fresh destinations.
2. **Initialize once.** Deploy [worker.yaml](deploy/aws/worker.yaml) with `Desired=0`. Run the writer once with `initialize`, inspect `status` to confirm generation and routes, then set `Desired=1`.
3. **Verify initial snapshot & CDC.** Wait for `ice1.snapshot` to report `complete` on all tables, then compare ordered keys and values in DuckDB after an update, delete, and rollback.
4. **Load-test peak bursts.** Monitor `OldestPending`, `Pending`, `CommitTime`, and `RetainedWAL` CloudWatch alarms; tune `ICE1_BATCH_TRANSACTIONS` (1–128) and journal sizing per the [sizing guide](deploy/aws/README.md#size-the-worker-and-journal).

**Upgrading an existing journal:** Apply the updated `ice1_ingest_v1` function definition from [cloud/intake.sql](cloud/intake.sql) to the journal database. Updating the worker image alone does not install the fix for intake slowing as published history grows. Do not reinitialize the generation.

> Note: The Fargate CloudFormation templates are validated with `cfn-lint` offline; live task replacement, managed failover, and long-running production soak tests remain tracked in the [production checklist](PRODUCTION_READINESS.md).

---

## Correctness and Recovery

### Multi-table crash recovery

Suppose an application updates `orders` and `ledger` in a single database transaction, and the replication worker crashes **between** the two Iceberg commits:

- On both MySQL and PostgreSQL, we killed the writer at that exact point. DuckDB observed `orders` at checkpoint 4 and `ledger` at checkpoint 3.
- On restart, the writer reloads catalog pointers, verifies the first table’s committed group digest and cursor, and completes only the missing commit on `ledger` — bringing both tables to checkpoint 4 without re-applying the transfer.

### Consistent cross-table joins

Because Glue commits each table independently, a naive join of latest snapshots during an active commit can observe half a transaction. Use the [pinned-read helper](cloud/README.md#batched-publication-and-consistent-joins) to select the latest complete publication group across all tables in a generation:

```python
import publisher

catalog = publisher.catalog()
tables = {name: catalog.load_table(dest) for name, dest in routes.items()}
sequence, scans = publisher.consistent_scans(tables, generation)

orders = scans["orders"].to_arrow()
ledger = scans["ledger"].to_arrow()
```

For **DuckDB** and DuckDB-based clients, query each table directly at its pinned snapshot (or read the latest Glue table pointer from **Amazon Athena**):

```sql
SELECT o.id, o.amount, l.amount AS ledger_amount
FROM iceberg_scan($orders_metadata, snapshot_from_id = $orders_snapshot_id) o
JOIN iceberg_scan($ledger_metadata, snapshot_from_id = $ledger_snapshot_id) l
  ON o.id = l.id;
```

---

## Verified Results

### AWS managed validation (us-west-2)

Four concurrent clients committed 12 two-table transfers and rolled back 4 on private RDS MySQL 8.4 (`db.t4g.micro`) and Aurora PostgreSQL 17 (`db.t4g.medium`) instances, writing to S3 and AWS Glue from a `t3.medium` host ([full report](AWS_TEST_RESULTS.md)):

| Source Engine | DuckDB Comparisons | Checkpoints / Table | Catch-up Time |
|---|---:|---:|---:|
| **RDS MySQL 8.4** | 14 / 14 matched | 39 | **4.45 s** |
| **Aurora PostgreSQL 17** | 14 / 14 matched | 39 | **5.13 s** |

*(Down from ~47 s per engine in the earlier prototype. This is a small correctness and recovery workload; benchmark with your own schema and burst shape before sizing.)*

### Engineering benchmarks & regression suites

**Local journal-to-Iceberg benchmark.** With 300 transactions/s scheduled for 90 seconds, the release writer acknowledged **27,000 two-table transactions in 90.20 seconds** (299.32 tx/s including drain). DuckDB verified all 1,010,000 rows across two 24-column tables. Intake-to-acknowledgement p95 was **285.6 ms**, above the 250 ms target.

This test used synthetic journal input, PostgreSQL, a SQL catalog and Moto S3. It excludes Debezium capture and does not establish AWS capacity. See the [workload and results](cloud/README.md#journal-profile-and-follow-up-release-trace) and [adaptive batching settings](cloud/README.md#batched-publication-and-consistent-joins).

| Capability | Measured Evidence |
|---|---|
| **Sustained local writer throughput** | Two-minute release run applied **1,037,900 changes** to a 1,000-key table: **9.4 ms median**, **14.4 ms p95** per 100 changes ([details](PRODUCTION_READINESS.md#local-results-with-the-native-publication-loop)). |
| **Key-range file pruning** | [22,000-row cold-restart test](cloud/range_check.py) modifying two key ranges fetches **2 of 22** Parquet files. |
| **Transaction batching** | Burst of 12 two-table transactions drops from **96 S3 PUTs** (serial) to **8 S3 PUTs** (grouped) ([batch_check.py](cloud/batch_check.py)). |
| **Compaction & v3 row lineage** | [lineage_check.py](cloud/lineage_check.py) verifies multi-file manifest compaction, exact `_row_id` / `_last_updated_sequence_number` preservation, and 1-file sparse updates after compaction. |
| **Safe physical reclamation** | [reclaim_check.py](cloud/reclaim_check.py) verifies two-phase plan hashes, S3 version-ID/ETag checks, stale-plan rejection, and full readback of retained snapshots. |

---

## Table Maintenance

Maintenance commands run offline via `cloud/service.py` with capture and publication stopped:

| Command | Purpose |
|---|---|
| `service.py status` | Inspect `ice1.*` sequence, cursor, owner, and snapshot state across all routed tables. |
| `service.py compact --source <table>` | Rewrite fragmented Parquet files and manifests into disjoint sorted key-range files in a single manifest while preserving Iceberg v3 `_row_id` and `_last_updated_sequence_number`. |
| `service.py add-column --add <table> <col> <type>` | Add a nullable column with `NULL` default while preserving all existing Iceberg field IDs. |
| `service.py expire-metadata` | Drop snapshot references older than 30 days (retaining at least 100 snapshots, named refs, and `ice1.previous`). |
| `service.py reclaim --source <table> [--apply-plan <hash>]` | Two-phase dry-run and exact-version deletion of unreferenced objects older than 30 days. |
| `service.py compact-journal` | Replace old published journal payloads (>30 days below lowest cursor) with verifiable SHA-256 receipts in set-based SQL batches. |
| `service.py takeover --successor <owner>` | Fence the current owner and transfer write ownership cleanly across journal and catalog. |

---

## Scope and Current Limits

RDS to Iceberg is a strong fit when your tables have explicit primary keys, a single ordered capture stream per source, and a workload that fits copy-on-write latency budgets.

- **Table layout:** Unpartitioned Iceberg v3 tables with explicit primary keys (`int`, `text`, `boolean`, `uint64`) and [typed scalar columns](cloud/README.md#limits) (`int`, `text`, `boolean`, `bytes`, `date`, `utc`, `json`, `uint64`, `decimal(p,s)`).
- **Transaction & rewrite bounds:** Up to 10,000 events and 16 MiB per streaming transaction; up to 20,000 rows per input file for CDC, with 256 MiB of staged output per group. Offline compaction still has a 20,000-row aggregate limit.
- **Operations:** Additive nullable schema evolution, table compaction, and physical reclamation are currently offline commands. Automated failover, partitioned tables, and Iceberg v3 deletion vectors for large tables remain on the [roadmap](ROADMAP.md).
- **Standalone local CLI:** The repository also includes a separate SQLite + local-filesystem CLI (`ice1`) documented in [LOCAL_CLI.md](LOCAL_CLI.md).

---

## Documentation

| Document | Contents |
|---|---|
| [cloud/README.md](cloud/README.md) | Cloud worker architecture, configuration, batched publication, consistent joins, and offline maintenance. |
| [deploy/aws/README.md](deploy/aws/README.md) | AWS IAM, S3, Glue, Secrets Manager, ECS Fargate deployment, and sizing guide. |
| [deploy/sandbox/README.md](deploy/sandbox/README.md) | Disposable EC2 + RDS/Aurora sandbox cost estimator and validation runner. |
| [AWS_TEST_RESULTS.md](AWS_TEST_RESULTS.md) | Full AWS validation methodology, logs, and DuckDB comparison results. |
| [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md) | Completed verifications and open production readiness gates. |
| [DELIVERY_GUARANTEES.md](DELIVERY_GUARANTEES.md) | Consistency model, failure modes, and fencing semantics. |
| [OPERATIONS.md](OPERATIONS.md) & [RECOVERY.md](RECOVERY.md) | Runbooks, backups, and disaster recovery procedures. |

---

## Inspiration & Contributing

[Debezium Server Iceberg](https://github.com/memiiso/debezium-server-iceberg) inspired the direct database-to-Iceberg architecture, and [Why We Didn’t Rewrite Debezium in Rust](https://blog.dataengineerthings.org/why-we-didnt-rewrite-debezium-in-rust-66c35ae9dce8) framed the boundary between Java and Rust: keep Debezium’s battle-tested database connectors, and build transaction recovery, key-range pruning, v3 row lineage, and conditional catalog commits in Rust.

Contributions are welcome — the best bug report or PR starts with a minimal reproducible case: source engine and version, schema, SQL transaction, interruption point, and expected rows after restart (using synthetic data with no credentials). For performance changes, include batch size, file count, S3 request counts, and an independent DuckDB readback.
