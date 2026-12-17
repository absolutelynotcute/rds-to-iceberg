# RDS to Iceberg

**Replicate Amazon RDS for MySQL and Amazon Aurora PostgreSQL into Apache Iceberg v3 tables on S3, registered in AWS Glue.**

The worker takes an initial copy of a table, then follows the MySQL binlog or PostgreSQL write-ahead log. Inserts, updates and deletes become queryable table state. Debezium captures the changes. Rust writes Iceberg.

**On AWS**, run capture and publication as long-lived containers close to your databases. We [tested this on EC2](AWS_TEST_RESULTS.md) with private RDS and Aurora sources, S3 and Glue. **On a laptop**, run the same capture and write path with local databases, an S3 emulator and a SQL catalog. Neither setup needs Kafka or Spark. Local runs need no AWS account.

[Run on AWS](#run-on-aws) · [Run locally](#run-the-pipeline-locally) · [Explore the architecture](cloud/README.md) · [AWS test results](AWS_TEST_RESULTS.md) · [Production checklist](PRODUCTION_READINESS.md)

**Validation** · [28/28 source-to-Iceberg comparisons matched on AWS](AWS_TEST_RESULTS.md) · [1,000/1,000 local writer recoveries passed per engine](PRODUCTION_READINESS.md)

## Tested on AWS

In a [managed test in Oregon](AWS_TEST_RESULTS.md), four clients committed 12 transfers and rolled back four. We measured how long both Iceberg tables took to catch up after the clients finished writing.

| Source | DuckDB comparisons | Checkpoints per table | Catch-up time |
|---|---:|---:|---:|
| RDS MySQL 8.4 | 14/14 matched | 39 | 4.45 s |
| Aurora PostgreSQL 17 | 14/14 matched | 39 | 5.13 s |

We checked the format version in S3 for all four tables. The same burst took about 47 seconds per engine in the previous implementation. This is a small recovery and correctness test. Use your own workload to estimate latency at scale.

## Run on AWS

### Try it with disposable databases

From the repository root on x86-64 Linux with `uv` installed, estimate the cost of the [EC2 sandbox](deploy/sandbox/README.md). This command needs internet access but no credentials and creates no resources.

```sh
scripts/aws-sandbox.sh plan --region us-west-2
```

To run the paid test, follow the [sandbox prerequisites and launch command](deploy/sandbox/README.md#execute-once-after-approval) in an isolated account. The runner creates fresh databases, replicates changes, compares DuckDB reads with the sources and tears down the environment. Keep the manifest and confirm clearance with `verify-clean`.

The [tested configuration](AWS_TEST_RESULTS.md) used one `t3.medium` EC2 host with 20 GiB of encrypted gp3 storage. It ran MySQL (`db.t4g.micro`) and Aurora PostgreSQL (`db.t4g.medium`) **one at a time**. The journal lived on the host. This short test did not cover host loss or establish sustained capacity.

### Run continuously with ECS Fargate

Use one long-lived [ECS service](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/ecs_services.html) per source. Debezium follows the source log continuously, so a [time-limited Lambda invocation](https://docs.aws.amazon.com/lambda/latest/dg/configuration-timeout.html) would require a different restart design. We validated the [Fargate template](deploy/aws/worker.yaml) offline. Live replacement, managed failover and long-running recovery remain open [production checks](PRODUCTION_READINESS.md).

| Resource | Starting configuration |
|---|---|
| Worker compute | **1 vCPU and 4 GiB per source** shared by capture and writer, each limited to 2 GiB. Running both sources continuously requires two tasks totaling 2 vCPUs and 8 GiB. |
| PostgreSQL journal | Durable storage outside the tasks, with backups and point-in-time recovery. Keep connector offsets, schema history and journal state separate per source. Size this database in addition to worker compute. |
| Source databases | MySQL row-based binlogs with full row images, or Aurora PostgreSQL logical replication with a dedicated slot and publication. Retain logs through outages and catch-up. |
| Storage and catalog | A versioned S3 bucket, Glue database and fresh destination tables with a single writer. |
| Network and operations | Private subnets with access to both databases and AWS APIs, ECR images, IAM roles, Secrets Manager, CloudWatch and an SNS alert topic. No inbound worker port is required. |

1. **Prepare one source.** Follow the [deployment guide](deploy/aws/README.md#source-and-task-preparation) to build both images, configure TLS and secrets, and map a small, nonempty keyed table to a fresh destination.
2. **Initialize once.** Create the worker stack with `Desired=0`. Run the writer alone with `initialize`, then `status`. Check the generation and table mapping before setting `Desired=1`.
3. **Verify the first copy.** Wait for `ice1.snapshot` to report `complete` on every table. Pause test writes, let pending fragments drain and compare ordered keys and values through DuckDB. Repeat after a committed update, a delete and a rollback.
4. **Test the expected peak.** Replay representative transaction sizes and key distributions. Track oldest pending age, commit time, CPU, memory and retained source logs. After a burst, the queue should drain within your recovery target. Follow the [sizing guide](deploy/aws/README.md#size-the-worker-and-journal) if it keeps growing.

## The test that drives the design

An application updates `orders` and `ledger` in a single database transaction. What happens if replication dies between the two Iceberg commits?

We stopped the writer at that exact point on both engines. DuckDB saw `orders` at checkpoint 4 and `ledger` at 3. After restart, both reached 4 and matched the source. Each table records the source position and a digest of the publication group. On restart, the writer checks the first receipt and finishes the missing commit without applying the transfer twice.

**A join of the latest snapshots can still see half a transfer.** The [pinned-read helper](cloud/README.md#batched-publication-and-consistent-joins) selects the last complete group across both tables. Use it when the join must balance during recovery.

## How changes reach S3

```mermaid
flowchart LR
    M["RDS MySQL<br/>binlog"] --> D["Debezium<br/>Embedded Engine"]
    P["Aurora PostgreSQL<br/>logical replication"] --> D
    D -->|JDBC| J[("PostgreSQL<br/>journal")]
    J --> W["Rust<br/>Iceberg v3 writer"]
    W -->|1. Upload immutable files| S[("Amazon S3")]
    W -->|2. Commit table pointer| G["AWS Glue"]
    G -->|Locate snapshot| Q["DuckDB"]
    S -->|Read files| Q
```

1. **Capture durably.** Debezium sends batches directly to a PostgreSQL journal over JDBC. It acknowledges a batch after the journal commits. A source transaction can span multiple batches.
2. **Validate the whole transaction.** Rust waits for the end marker, checks event order and counts, then prepares every affected table before the first upload. A bad row in the second table leaves the first untouched.
3. **Write only what changed.** The writer uses key bounds to skip unrelated Parquet files. It preserves Iceberg v3 row IDs across updates and assigns a fresh ID when a deleted key is reused. An unchanged table with a snapshot needs only a metadata receipt.
4. **Publish conditionally.** After each table’s files reach S3, Rust updates Glue using the version it observed. A stale writer cannot silently replace a newer pointer.

The AWS worker has no HTTP ingestion endpoint. Java runs the embedded connectors. Python runs the service, fetches journal pages, loads table metadata and acknowledges native commits. The [Rust implementation](src/publication.rs) owns the publication loop.

## Run the pipeline locally

On Linux, install Docker, a current stable Rust toolchain, JDK 25, `uv`, `curl`, `tar` and `sha256sum`. Allow several GB for images and build artifacts. The first run downloads pinned dependencies.

```sh
git clone https://github.com/absolutelynotcute/rds-to-iceberg.git
cd rds-to-iceberg
scripts/cloud-check.sh
```

The suite starts disposable MySQL 8.4 and PostgreSQL 17 sources, real Debezium connectors, a PostgreSQL journal and SQL catalog, and a local S3 emulator. DuckDB opens the Iceberg files independently. Look for the final snapshot, update and restart checks for **both** databases.

## What we measure

| Question | Evidence |
|---|---|
| Can the writer recover without losing or duplicating changes? | [Crash and replay tests](cloud/batch_check.py) interrupt multi-table commits, change the batch limit and add more transactions before retrying. |
| Can a sparse update stay cheap? | [A 22,000-row fixture](cloud/range_check.py) changes two key ranges after a cold restart. It fetches 2 of 22 Parquet files. Manifest reads are counted separately. |
| How much does batching save? | In a local burst of 12 transactions touching two tables, separate commits made **96 S3 PUTs**. One group made **8**. Batching is opt-in and changes checkpoint granularity. |
| Can old files be removed safely? | [Offline cleanup tests](cloud/reclaim_check.py) exercise versioned objects, stale plans, ambiguous versions and readback of retained snapshots. |

A two-minute local release run applied **1,037,900 changes** to a 1,000-key table. Publication latency was **9.4 ms median** and **14.4 ms p95** per 100 changes. This test used local storage and excluded source capture. See the [measurement details](PRODUCTION_READINESS.md#local-results-with-the-native-publication-loop) before sizing a deployment.

## Is this a fit?

Try it if you have explicit primary keys, one ordered capture stream per source and a workload where copy-on-write fits your latency budget. The cloud writer currently supports unpartitioned v3 tables and a [defined set of scalar types](cloud/README.md#limits). A streaming transaction must fit within 10,000 changes and 16 MiB. Schema additions require an offline step.

We are testing managed recovery, sustained throughput and the cost of maintaining table history. Large-table scaling, automated failover and long-running production operation remain open. The [standalone local CLI](LOCAL_CLI.md) uses a separate SQLite and filesystem architecture.

## Inspiration

[Debezium Server Iceberg](https://github.com/memiiso/debezium-server-iceberg) inspired the direct path from database changes to Iceberg. [Why We Didn’t Rewrite Debezium in Rust](https://blog.dataengineerthings.org/why-we-didnt-rewrite-debezium-in-rust-66c35ae9dce8) helped frame where Rust belongs in this project. We kept Debezium’s database connectors and focused our Rust work on transaction recovery, file selection, row lineage and catalog commits.

## Contributing

A useful contribution starts with a reproducible failure. Share the source engine and version, a small schema, the SQL transaction, where you interrupted the pipeline and the rows you expected after restart. Use synthetic data and remove credentials. For performance changes, include the batch size, file count, S3 requests and an independent readback.
