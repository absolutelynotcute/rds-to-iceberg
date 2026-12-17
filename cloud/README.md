# RDS to Iceberg · Cloud worker

Run `scripts/cloud-check.sh` from the project root on Linux with Docker,
Rust, JDK 25, curl, sha256sum, tar and uv. The script downloads the pinned
Debezium archive into the user cache. An existing archive can be passed as
the first argument. First use needs network access. Allow several GB for
images, packages and scratch. Trust the local host. The test
databases bind ephemeral loopback ports, with disposable credentials.
Do not expose these fixtures. Nothing requires an AWS account.

The test starts independent PostgreSQL 17 and MySQL 8.4 sources,
Debezium Embedded Engine 3.2.4.Final, a separate PostgreSQL journal/catalog,
and Moto S3. The test destroys only its temporary fixtures. DuckDB 1.5.5
reads the actual Iceberg metadata and data objects. It does not reuse
the publisher's scan. See [test scope](../PRODUCTION_READINESS.md).

## Which program runs where

The local CLI and cloud worker write Iceberg v3. Use a fresh namespace
and generation. Neither writer upgrades v2 in place. The CLI uses SQLite
and equality deletes. The cloud worker uses copy-on-write files.
Keep their control databases and warehouses separate.

Python forwards ordered PostgreSQL JSONB pages to one Rust `ice1-v3`
process per catalog. Rust validates transaction IDs, row order, event
counts and PostgreSQL LSNs. It selects complete transactions, snapshot
cuts and recovery boundaries. Python hashes the canonical batch and submits
one group with all participant metadata. Rust routes events, checks committed
participants against the group digest and stages all pending tables before
the first upload. Invalid input in a later table leaves earlier tables untouched.
The staged Parquet and Avro payload limit is 256 MiB per group. Budget extra
memory for input rows, metadata, caches and compression buffers.
Rust validates scalar values and keys, selects files from Iceberg
bounds, reads Parquet and applies changes. It writes Parquet, manifests,
manifest lists and table metadata directly to S3. The Rust writer issues
concurrent create-only uploads and waits for all of them before updating
Glue with the observed version or PostgreSQL with the expected prior
pointer. After each commit Python accepts the metadata and location and
acknowledges the receipt before Rust advances to the next participant.
A crash or catalog failure can still leave a partially committed group.
Parquet and Avro bytes stay in Rust. PyIceberg 0.12.0 loads the catalog
and supports pinned reads. Build locally with
`cargo build --locked --bin ice1-v3` from the repository root.
Set `ICE1_V3_BIN` to override the local debug binary path.

The Rust process caches up to 32 MiB of immutable file contents across
tables, with a maximum of 2,048 entries and 4 MiB per entry. It reads
larger files on demand up to 256 MiB per object. File paths must be
unique and immutable under the table’s data or metadata prefix.
Catalog state and publication receipts remain authoritative after a
restart. The cache holds no catalog pointers. An interrupted transfer
discards the process. Reload the catalog before retrying a failed commit.

Java runs only in the Debezium capture container. The adapter submits
up to 500 envelopes or 4 MiB per JDBC transaction using the PostgreSQL
offset connection settings. Each call checks the registered source and
owner under the generation lock. It commits the complete chunk before
marking any member processed. Large source transactions may span chunks.
Publication waits for END and verifies the event count. A database error
stops capture. Restart after checking capacity and the durable frontier.
Debezium owns its offsets and MySQL schema history in distinct JDBC tables
in that same durable database. The service rereads fragments from the
minimum published cursor. One PostgreSQL database per source generation
is the simplest isolation strategy. Use distinct slots, replication IDs,
logical source names, history and offset tables for each generation.
A journal commit acknowledges staging only. The Iceberg table properties
store publication sequence, cursor, generation, owner and digest alongside
the new snapshot. A recovery attempt checks previously advanced tables
first. Every table receives a marker for each publication group.

| Interruption | Action |
|---|---|
| Journal commit, lost acknowledgement | Repeated identity and content return success. A conflict stops intake. |
| Incomplete transaction | Leave ordered fragments in PostgreSQL and wait for the missing suffix. |
| Catalog timeout | Stop and reload all table pointers. Never advance based on a timeout or an uploaded file. |
| Some tables published | Reconstruct the transaction from the slowest table. Verify receipts before finishing the others. Athena can see partial changes until then. |
| Ownership change | Stop capture, allocate a fresh owner and run takeover on the frozen route set. Each table gets a fresh metadata pointer. Old pending commits must conflict. |
| Lost source position or incompatible DDL | Preserve the journal and logs. Restore continuity or start a fresh generation. Never reset offsets in place. |

The worker assumes one ordered producer and one source schema, with unique
unqualified table names. The journal rejects a retired intake owner. A separate
connector could still modify its own JDBC state. Do not run overlapping capture tasks.
The SQL catalog exercise cannot establish Glue behavior. There is no
end-to-end exactly-once claim.

## Sandbox configuration

Run `uv run --frozen python service.py --help` from this directory.
Configure the worker with environment variables. For example:

```sh
export ICE1_CONNECTOR=postgresql
export ICE1_GENERATION=orders_20261216_01
export ICE1_OWNER=writer_0001
export ICE1_ROUTES='{"orders":"ice1_sandbox.orders"}'
export ICE1_SCHEMAS='{"orders":{"keys":["id"],"fields":{"id":"int","amount":"int"}}}'
export ICE1_WAREHOUSE=s3://YOUR_SANDBOX_BUCKET/tables
```

Supply ICE1_JOURNAL_URI privately as a PostgreSQL SQLAlchemy URL using
postgresql+psycopg2 and verified TLS. Configure ICE1_SERVER_ID with the
actual cluster system identifier or MySQL server UUID, ICE1_SLOT for
PostgreSQL and ICE1_SOURCE_URI for the independent guard, using
postgresql+psycopg2 with sslmode=verify-full or mysql+pymysql with
ssl_ca and ssl_check_hostname=true. The images include the RDS CA bundle at `/opt/rds.pem`.
Set AWS_DEFAULT_REGION and leave ICE1_SQL_URI and ICE1_S3_ENDPOINT unset
for managed Glue and S3. The disposable fixture uses ICE1_SQL_URI for a
local PostgreSQL catalog and ICE1_S3_ENDPOINT for loopback Moto with dummy
credentials. The Glue protocol test uses the same loopback endpoint and
injects a version because Moto lacks managed Glue concurrency semantics.

If a write fails or the receipt is lost, reload the table and verify the
sequence and digest before replaying. Failed uploads and losing writers
can leave unreferenced objects. Reclamation is a separate offline operation.

Create the catalog namespace first. Run initialize once with a fresh set
of table names, then serve. Match `ice1.generation`, `ice1.owner` and
`ice1.server` in the connector properties to the worker generation,
owner and server ID. The connector uses the same journal database
and schema as the worker. Its SQL role needs EXECUTE on ice1_ingest_v1,
SELECT on the generation, progress and fragment tables, row locking
privileges for the generation and progress tables, INSERT on fragments
and USAGE on the fragment sequence. Configure offset and history grants
separately. Use a trusted capture role. The function runs as the caller.

The worker opens no intake socket. The health command checks the
publisher heartbeat. Use status to compare sequences and cursors.
Keep route membership and source generation immutable. Stop both
processes before takeover --successor NEW_UNIQUE_OWNER. Resume with
the new owner after all tables agree. Back up PostgreSQL with PITR
and retain Iceberg metadata plus its referenced objects. Verify the
journal contains each published frontier before restoring. The frontiers
alone cannot recreate lost source offsets or missing fragments.

Supported explicit field names map to int (signed 64-bit), text, boolean,
bytes (base64), date (epoch days), utc (zoned ISO timestamp to microseconds),
json (validated text), uint64 (decimal string), decimal(p,s) (string).
Configure Debezium accordingly. The live tests use integer columns.
Use a nonempty array of key fields. Reject missing or unavailable values.
For a planned additive nullable column with NULL default, pause application
writes, drain, stop capture and publication, apply the source DDL, run
`add-column --add orders extra int`, verify field IDs and resume. Only
int, text and boolean additions are implemented. Any other schema
transition needs a new generation or a reviewed migration.

## Limits

This is a small-table prototype. A fragment is limited to 1 MB and a
streaming transaction to 16 MiB or 10,000 events. Initial copies publish
in chunks of up to 1,000 rows. Keep the new namespace isolated until all
tables show ice1.snapshot complete and the source comparison passes. Intake applies pressure
at 20,000 pending fragments. The journal retains an identity for every receipt.
Snapshots require a nonempty stream with a last marker. Integer and text leading keys allow file pruning using manifest bounds.
Other leading key types still require a full scan. The selected physical files may contain at most 20,000 rows together.
Only this worker’s unpartitioned data-manifest layout is supported. Prohibit other
writers. Maintenance is offline. Take a restorable backup first.
Run `compact --source <table>` to rewrite fragmented Parquet files and manifests
into disjoint sorted key-range files in a single manifest while preserving Iceberg v3
row IDs and sequence numbers.
Run compact-journal only when all participants are stopped and a full
restore to the current cut is possible. It replaces payloads older than
30 days strictly below the lowest published cursor with a canonical digest,
source coordinates and transaction count. It preserves retry checks but
removes the ability to rebuild older snapshots from those payloads alone.
The receipt index still grows with accepted changes.
The expire-metadata command keeps at
least 100 recent snapshots and at least 30 days of history, protecting
named heads. Do not use it with branches or third-party retention needs.
It never removes physical objects. Use isolated data for all tests.

## Offline storage cleanup

Use this only for a table prefix used exclusively by this worker with versioned objects.
Stop capture, publication, maintenance and readers. Complete any interrupted
group first. Verify a restorable backup and confirm that no external table,
reader, restore point or archive depends on files outside the retained
history. The worker cannot discover external references or lock out other
clients. Never schedule cleanup concurrently with publication.

With the service environment configured, use a source name from ICE1_ROUTES.
The first command only previews candidates.

```sh
uv run --frozen python service.py reclaim --source orders
```

The report contains the table head, up to 1,000 key, ETag and byte-count
tuples, their combined size and a plan hash. Review the entire report.
Only UUID-named writer files under data/ and metadata/ older than 30 days
are eligible. Age refers to object creation or modification, not the time
since its last reference. Rust retains the current metadata, its direct
metadata log, and every snapshot, manifest list, manifest and referenced
file reachable through those metadata versions. Older metadata beyond
this window may become unreadable. Snapshot expiration can therefore take
many more commits to yield physical savings.

The second command permanently deletes exact versions. Use a separate
maintenance identity with scoped version listing and version deletion
rights. The deployed writer role has neither. Never grant it routine
deletion access. The example assumes PLAN contains the reviewed hash.

```sh
uv run --frozen python service.py reclaim --source orders --apply-plan "$PLAN"
```

The worker recomputes the plan, checks the catalog pointer, requires a
single matching version per candidate and checks the pointer again before
deleting. A stale plan, delete marker, unversioned object or ambiguous
history stops the operation. Deletes are independent. After interruption,
preview again and review a new plan. Both passes read retained metadata
and manifests. Apply also lists versions for each candidate. Measure
request costs and runtime before using this on large histories. The
native worker watchdog is 120 seconds per request.

## Additional checks

For the packaged pair on Linux, only
disposable local credentials are used. Docker host networking is needed
for these containers to reach the local test services.

```sh
docker build -t ice1-cloud:local -f cloud/Dockerfile .
docker build -t ice1-capture:embedded deploy/capture
uv run --project cloud --frozen python cloud/container_check.py
uv run --project cloud --frozen python cloud/store_check.py
uv run --project cloud --frozen python cloud/reclaim_check.py
uv run --project cloud --frozen python cloud/cache_check.py --benchmark
uv run --project cloud --frozen python cloud/load_check.py --expire
cloud/.venv/bin/cfn-lint deploy/aws/*.yaml
sha256sum -c cloud/validation.sha256
```

The cache benchmark alternates 20 cold and 20 warm updates to a
1,000-row table. Cold samples include starting the native process.
The read count covers the files requested by Rust. Catalog refreshes
and table metadata reads are separate. The load check runs for one
minute by default. The max_rss_kib counter covers Python and the local
object store in the test process. On Linux, native_peak_kib reports the
writer process high-water mark separately. The test uses an aggressive
metadata expiration schedule only with disposable fixtures. Use a durable
object store with cost monitoring before any long soak. A stopped
connector can retain WAL or lose its required binlog. Watch the oldest
pending fragment, replication slot retention, source lag and database
storage even if publication is idle. PostgreSQL slot presence does not
prove that the next connector offset is recoverable.

When a guard fails, keep the generation stopped. Compare the stored
server identifier and JDBC coordinates with the live writer, determine
whether the required history still exists and fence the old process.
Resume only with matched lineage. Inspect the previous catalog metadata,
journal and offsets if publication fails. Avoid logging raw records,
database URLs or connector exceptions containing data.

## Batched publication and consistent joins

Set `ICE1_BATCH_TRANSACTIONS=32` on the worker to combine up to 32 already
available transactions in journal order. The range is 1–128. The default
of 1 preserves the sandbox audit's one-sequence-per-transaction assumption.
No timer waits for a batch to fill. Snapshot chunks stay separate. A group
stops at a complete transaction before exceeding 10,000 changes or the
16 MiB assembly budget measured in compact JSON bytes. Existing
affected-row limits still apply to the combined key set. Test representative keys before increasing the limit.

Sequence counts publications. A multi-transaction receipt stores ordered
transaction IDs, ending cursors, event counts and digests in
`ice1.transactions`. A partially committed group fixes its replay count
and final journal cursor even after a configuration change. Incomplete
transactions remain in the journal until END arrives. An unchanged table
still commits its group receipt and cursor. It reuses its current snapshot
and writes one metadata object. The first group creates a snapshot even
for an empty table so that readers can pin it. Use `ice1.sequence` for
group progress. Snapshot sequence numbers only advance with new snapshots.

Keep intake serial, routes immutable and schema changes offline. The
worker reuses its committed table metadata
until restart. Stop and restart around external maintenance.

For joins, supply the full configured route map and pin both reads once.

```python
import publisher

catalog = publisher.catalog()
tables = {name: catalog.load_table(dest) for name, dest in routes.items()}
sequence, scans = publisher.consistent_scans(tables, generation)
orders = scans["orders"].to_arrow()
ledger = scans["ledger"].to_arrow()
```

For DuckDB use `iceberg_scan(?, snapshot_from_id = ?)` with each loaded
table's metadata_location and corresponding scan.snapshot_id. The helper
checks generation, participant, completion and shared digest. It uses the
previous snapshot of any table one group ahead. Discard the entire read
on error and reload all tables. Persistent errors require investigation.
Older metadata needs a full successful group under this worker before
pinned reads become available. Direct latest-table joins still risk a
partial view. Retain snapshots for the lifetime of readers.

Run `uv run --project cloud --frozen python cloud/batch_check.py` with
Docker and the DuckDB Iceberg and httpfs extensions installed.

### Queue and concurrency regression checks

Run `uv run --project cloud --frozen python cloud/backlog_check.py` to
exercise the 20,000-fragment intake cap with a disposable PostgreSQL
journal. The indexed lookup rules out a full queue when the highest
position is less than 20,000 ahead of the published cursor. Larger gaps
trigger an exact check because other generations and aborted writes can
consume positions. Replays remain valid at capacity.

The batch check also runs 1,024 two-table transactions per connector
format and batch limit (32 and 128). Timings include journal intake,
publication and both DuckDB and PyIceberg verification after every group.
They exclude Debezium and managed infrastructure. Larger groups
reduce the frequency of verification as well as commits. Check visibility
latency with real traffic before tuning production settings.
