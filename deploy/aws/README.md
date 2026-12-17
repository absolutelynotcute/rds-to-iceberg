# Isolated AWS validation plan

The Fargate deployment has been checked offline. The [managed test](../../AWS_TEST_RESULTS.md) used EC2. Never run against a shared database. Confirm the account, region,
budget, time limit, failover permissions and cleanup owner before use.
Keep all resources in one region. Run local checks first.

## Storage test

Use a clean shell with an approved AWS profile and an explicit 12-digit
ACCOUNT, REGION, unique STACK and DB starting with ice1_. From project root:

```sh
set -eu
test "$(aws sts get-caller-identity --query Account --output text)" = "$ACCOUNT"
aws cloudformation deploy --region "$REGION" --stack-name "$STACK" \
  --template-file deploy/aws/storage.yaml --parameter-overrides DatabaseName="$DB"
uv run --project cloud --frozen python cloud/aws_check.py --account "$ACCOUNT" \
  --stack "$STACK" --region "$REGION" --sandbox-write
```

The check creates a unique Glue table, commits an Iceberg snapshot, retries
the same delivery and queries Athena. Record the query ID, metadata pointer
and distinct object versions. This only checks the storage plane. The
workgroup caps bytes scanned per query. It cannot cap total charges.

## Source and task preparation

1. Prepare dedicated RDS MySQL 8.4 and Aurora PostgreSQL 17 sandboxes if
   supported by the selected region. Record exact minor versions, parameter
   groups and failover topology. Local tests cover upstream engines only.
   Enable backups, ROW, FULL and explicit binlog retention exceeding outage
   plus catch-up time. Record SHOW BINARY LOGS, @@server_uuid and GTID mode.
   Reject a changed identity until lineage can be proven.
2. Use the Aurora writer endpoint. Enable logical replication, verify
   wal_level, slot capacity, a dedicated publication and pgoutput slot,
   replica identities and permissions including the system identifier
   query. Validate actual permissions before starting ingestion. Record
   retained WAL and ensure the slot belongs to this generation.
3. Supply an independent durable PostgreSQL journal with PITR, encryption,
   verified TLS and separate users for the connector and writer. Configure
   JDBC state per cloud/live_check.py with private addresses, unique table
   names and sslmode=verify-full. Use dedicated replication credentials.
   Supply a verified RDS CA bundle to the clients, including the JVM trust
   store. The images include a checksum-pinned [global RDS CA bundle](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html)
   at /opt/rds.pem. The capture image imports those CAs into its JVM.
   Update the checksum and rebuild both images when rotating the bundle.
4. Build with docker build -t ice1-cloud:local -f cloud/Dockerfile . and docker build
   -t ice1-capture:local deploy/capture. Publish to authorized private ECR
   repositories and record immutable image digests. Provide existing
   private subnets, ECS cluster name, execution and task roles, a security
   group with no ingress, egress to the databases and routes to S3, Glue,
   ECR, Logs, Secrets Manager and any required KMS endpoints. Avoid public IPs.
   The optional roles.yaml creates sandbox roles using CAPABILITY_IAM.
   Supply a dedicated bucket name, matching Database name, and lists of
   repository and secret ARNs. Scope each stack to one source generation
   and keep the log group under /ice1/Database/Generation. Add narrowly
   scoped KMS permissions separately for customer-managed encryption keys.
   Restrict execution permissions to image pulls, the log group and the
   three named secrets. Restrict writer access to its table prefix and
   Glue database, tables and catalog parents. No bucket-wide delete access.
5. Use capture.properties.example as a template. Keep only the section for the chosen engine and the common settings. Store the complete connector properties as the capture secret, guard
   SQLAlchemy URI as the source secret and journal URI as the journal
   secret. Use separate secrets per source. Follow cloud/README.md and
   deploy/capture/start.sh. Configure schema-enabled JSON, no tombstones,
   verified database TLS and ordered transaction metadata. The guard and
   capture must resolve the same writer. Rotate by replacing stopped tasks.
6. Create one worker stack per source. Supply an approved SNS alert topic and nonsecret parameter values
   and secret ARNs via the AWS CLI parameter file. Keep Desired at 0.
   Run the writer image alone with initialize once from a trusted private
   runner using the same task role, environment and namespace. Use unique
   table names. Check status, then set Desired to 1 via a stack update.
   Do not use a two-container task for initialization.

Set `WORKER` to a new stack name and `PARAMETERS` to the absolute path of a
private CloudFormation parameter file. Use the [template parameters](worker.yaml)
as the checklist. Supply secret ARNs only. For example, a MySQL source with
an integer primary key and amount column uses these entries within the array.
Replace the database name with the Glue database you created.

```json
[
  {"ParameterKey":"Desired","ParameterValue":"0"},
  {"ParameterKey":"Connector","ParameterValue":"mysql"},
  {"ParameterKey":"Routes","ParameterValue":"{\"orders\":\"ice1_sandbox.orders\"}"},
  {"ParameterKey":"Schemas","ParameterValue":"{\"orders\":{\"keys\":[\"id\"],\"fields\":{\"id\":\"int\",\"amount\":\"int\"}}}"}
]
```

```sh
aws cloudformation create-stack --region "$REGION" --stack-name "$WORKER" \
  --template-body file://deploy/aws/worker.yaml --parameters "file://$PARAMETERS"
aws cloudformation wait stack-create-complete --region "$REGION" --stack-name "$WORKER"
```

On a trusted private runner with the task role and the writer image's
environment injected, run the following inside the writer image. Override
its default entrypoint with a shell for this snippet, or pass each command
name separately to the default entrypoint. Keep capture stopped.

```sh
set -eu
cd /opt/ice1
.venv/bin/python service.py initialize
.venv/bin/python service.py status
```

Confirm the expected source tables, owner and generation. Change only
`Desired` to `1` in the parameter file and return to the deployment shell.

```sh
aws cloudformation update-stack --region "$REGION" --stack-name "$WORKER" \
  --use-previous-template --parameters "file://$PARAMETERS"
aws cloudformation wait stack-update-complete --region "$REGION" --stack-name "$WORKER"
```

## Size the worker and journal

The template uses a [supported Fargate size](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-cpu-memory-error.html) of 1 vCPU and 4 GiB per source.
Treat this as a trial allocation. No sustained Fargate rate or minimum journal instance class has been measured.

* **Measure two phases.** Record the initial copy separately from steady replication. During a representative peak, record source changes per second, published changes per second and the dashboard's oldest pending age. At a constant rate, estimated drain time in seconds is backlog in changes divided by (published changes/s minus incoming changes/s). A zero or negative difference means the backlog cannot drain at that load. Pending fragments and row changes are different units.
* **Size the journal from growth.** Measure database size before and after a representative day, including indexes. On a dedicated journal, run `SELECT pg_database_size(current_database());` at both points. Multiply daily growth by days between maintenance runs, then budget separately for the initial copy, accumulated receipt identities, WAL, maintenance workspace and outage headroom. Monitor free space and write latency. Draining the queue does not reclaim disk. Review the [offline compaction rules](../../cloud/README.md#limits) before assuming any savings.
* **Find the bottleneck.** If CPU is saturated while lag grows, trial a larger task CPU allocation. If a container reaches its memory limit, adjust that container's `Memory` and the task total together. Keep one active task per source. With spare CPU, check journal write latency, retained source logs, S3 requests and Glue commit times before buying more compute.
* **Adaptive file sizing.** For concentrated updates on a single integer or text key, optionally add `"adaptive_sizing":true` alongside `keys` and `fields` in `Schemas` before initialization. Off by default. Review [split and consolidation limits](../../cloud/README.md#adaptive-file-sizing) and compare the write metrics against your own workload.
* **Metadata compression.** Before initialization, optionally add `"metadata_codec":"gzip"` alongside `keys` and `fields` in each selected table's `Schemas` entry. Defaults to `none`; changing the stack later does not migrate existing tables. Verify all readers and recovery tools first. See [local results and compatibility limits](../../cloud/README.md#optional-table-metadata-compression).
* **Batching.** Set `BatchTransactions` (1–128) and `BatchWindowMs` (0–10000) on the worker stack. Defaults of 1 and 0 add no delay. For example, 32 and 100 allow up to 100 ms to collect more complete transactions when the journal runs dry.
* **Adaptive batching.** With those settings, set `BatchTargetMs` to `250` to adjust the wait within the 100 ms cap using journal age, commit duration and write amplification. The target is advisory, measured from journal intake. A nonzero target requires `BatchTransactions` above 1 and positive `BatchWindowMs`. Default `0` preserves the fixed window.
  With adaptive batching and `BatchTransactions` above 32, the normal limit is 32. At half the target age the worker drains up to 64 transactions, and at the target up to 128, never exceeding `BatchTransactions` for new groups. Interrupted groups retain their recorded boundary.
* **Check hard limits.** Streaming transactions are limited to 10,000 events or 16 MiB, whichever comes first. CDC accepts up to 20,000 rows per input file and stages up to 256 MiB per group. Offline compaction still has a 20,000-row aggregate limit. Larger tasks do not lift these [writer limits](../../cloud/README.md#limits).
* **Compare cost at equal load.** Include the journal, network, logs, requests and retained object versions in the cost per million published changes. Measure idle cost separately. The EC2 sandbox estimate covers a disposable test only.

## Acceptance and teardown

Repeat cloud/live_check.py's orders workload in each sandbox with writes
during snapshot, and verify ordered rows with DuckDB after each drain. Kill
a task during staging and after a catalog commit. Compare cursor, sequence,
counts, values, keys and metadata pointers. Exercise denied writes, expired
credentials, a full journal, lost source history and restore to a new
generation. When separately authorized, force RDS Multi-AZ failover and
Aurora writer promotion under load. Verify continuity, slot state and log
retention before resuming. Measure downtime and time to catch up. Stop on
any unexplained divergence. Check that alarms actually reach the on-call
destination. Repeat during a 24-hour soak. These are open acceptance gates.

For backup and rollback, pause application writes, drain to a measured cut,
stop capture and writer, record catalog pointers and object versions,
journal backup, connector state and image digests. Restore all components
in isolation. Verify source history is still available before restart.
If it is gone, rebuild from a fresh snapshot with new destinations, compare
at a quiescent cut and switch readers together. Preserve the prior generation
until rollback expires.

Stop workers first, confirm zero tasks and release only test-owned slots
and publications. Delete worker stacks before the storage stack. Remove
only sandbox tables after collecting evidence. Storage deletion retains
the versioned bucket. Inventory and remove all approved test object
versions, delete markers and the bucket separately. Verify removal of
sandbox databases, journal, secrets, logs and images against the inventory.
No automated data deletion is included.

Budget for 24 hours per active task at 1 vCPU and 4 GiB, plus the three
database deployments, backups, network endpoints or NAT, logging,
catalog calls, S3 requests and versioned storage, and Athena scans.
Two tasks running for a day consume 48 vCPU-hours and 192 GiB-hours.
Use the selected region's rates and measured change volume before launch.

References include [Debezium JDBC state](https://debezium.io/documentation/reference/stable/configuration/storage.html),
[RDS binlog retention](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/mysql-stored-proc-configuring.html),
[Aurora slots](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/AuroraPostgreSQL.Replication.Logical-monitoring.html),
[ECS task networking](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/fargate-task-networking.html)
and [Athena Iceberg compatibility](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg.html).

## Interpreting the alarms

Worker metrics come from CloudWatch Logs and need no metric publishing
credentials in the worker. Verify the SNS subscription before enabling
the service. The supplied initial thresholds are sandbox defaults.
Tune them using source throughput, free storage, retention and the
acceptable recovery time.

| Alarm | First action |
|---|---|
| Heartbeat missing for three minutes | Check task exits, JDBC availability, guard failures and log delivery. Do not initialize a replacement generation automatically. |
| Over 15,000 pending fragments or oldest over 120 seconds | Check the oldest incomplete transaction, catalog latency, journal capacity and producer retries before the 20,000 fragment limit. |
| Publication longer than 30 seconds | Inspect catalog conflicts, S3 throttling, key skew and file counts. Verify the pointer before retrying. |
| Retained WAL over 10 GiB | Check slot ownership, consumer lag, storage headroom and source write rate. Preserve slots required for recovery. |
| Memory over 85 percent | Inspect batch shape, pending snapshot and matching key range. Test a larger task in isolation before changing the deployment. |

Correlate source-side alarms separately. A fresh publisher heartbeat does
not prove that the source is advancing. Establish a source heartbeat
and test for a stalled connector before enabling production traffic.
