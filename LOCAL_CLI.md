# RDS to Iceberg · Local CLI

For RDS MySQL and Aurora PostgreSQL replication to S3 and Glue, see the [cloud worker](cloud/README.md). This guide covers the standalone SQLite and local filesystem sink.

A standalone Rust sink inspired by https://github.com/memiiso/debezium-server-iceberg. Debezium Server still runs the source connector and manages offsets. Its HTTP client sends events directly to this Rust process; no Kafka, Spark, or JVM in the sink. This is not an in-process Debezium extension.

For real PostgreSQL and MySQL transaction capture, see [Debezium stream setup](DEBEZIUM_STREAM.md). This experimental option durably buffers fragments and publishes on END.

See [delivery guarantees](DELIVERY_GUARANTEES.md) for the opt-in producer transaction protocol, [operations](OPERATIONS.md) for authentication, maintenance and deployment, [ordered delivery recovery](RECOVERY.md) for uncertain commits, and [integration testing](TESTING.md) for PostgreSQL and MySQL fixtures. Review [release gates](PRODUCTION_READINESS.md) before deployment.

## Try it locally

With a current stable Rust toolchain and a C compiler:

```sh
cargo test --locked
cargo run --locked -- --initialize
cargo run --locked -- < examples/orders.ndjson
```

**First run only:** Both modes require `--initialize` for a new warehouse. Verify the mount first. Initialization creates a missing directory or uses an empty one, prints a UUID and exits without ingesting. Save the UUID outside the warehouse. Never put `--initialize` in a service restart command. Use the same warehouse, mode, keys and table rules on subsequent runs. Ordinary startup no longer creates an unordered warehouse implicitly.

Expect three committed rows (snapshot, update, delete) in `cdc.cdc_shop__sales__public__orders`. The final null is a tombstone. Replaying the file appends again. Pass `--warehouse /absolute/path` to use a different directory. Keep the SQLite catalog (`warehouse/catalog.db`) and Iceberg metadata, manifests and Parquet files together at their original absolute path.

Stdin accepts one JSON event per nonblank line. It flushes at the first limit or EOF. Defaults are `--batch-records 1000 --batch-bytes 8388608 --batch-latency-ms 1000`. All three must be positive. These flags are for stdin ingestion only; each HTTP delivery remains one batch.

- The byte limit counts UTF-8 input excluding LF or CRLF, not decoded memory or Parquet size. A line that would overflow a batch starts the next one. An individual line over the limit stops ingestion without truncation. The maximum configurable limit is 1 GiB.
- The timer starts with the first complete record admitted to a batch and does not reset on subsequent input. It limits waiting for more input, not processing or commit time. A bounded reader applies backpressure while the writer is busy.
- Earlier batches stay committed if later input fails. A batch boundary can fall between related events; stdin does not coordinate source transactions or deduplicate retries.

To locate the current Iceberg metadata for a reader, run this query against the SQLite catalog:

```sql
SELECT table_namespace, table_name, metadata_location FROM iceberg_tables;
```

## Current state instead of history

```sh
cargo run --locked -- --warehouse state --key id --initialize
cargo run --locked -- --warehouse state --key id --listen 127.0.0.1:8088
```

`--key id` enables upserts. Use `--key tenant,id` for a composite key. This is the default for all tables unless overridden by `--table-rules`. Keys must be present, non-null integers, booleans or strings, including in the `before` image on deletes. The table remembers the chosen key; changing the key definition is not supported.

**Key changes:** Send a delete, optional null tombstone and create, or an update containing both old and new keys. A non-null update `before` must contain the complete old key in keyed mode. A missing or null `before` means the key is unchanged. A move is processed as two ordered mutations before batch deduplication. Both commit together in one snapshot only if they arrive in the same batch. Append mode retains a single update as one history record. Always supply full after-images. In keyed mode, missing projected columns known from the table schema, earlier images in this batch or the same update’s before-image cause rejection before retain-last (HTTP 422). Use explicit null to clear a field. Key-only deletes remain valid. Keyed tables persist projected field names, including null-only fields, in the Iceberg property `ice1.image-fields-v1`. A nonempty Connect envelope schema must declare exactly the same projected after fields as the row. This checks names only. Columns absent from all evidence, including null-only fields seen exclusively by an older binary, cannot be reconstructed. Append history still accepts sparse images.

**Unavailable values:** The literal string `__debezium_unavailable_value` is reserved. If your connector overrides `unavailable.value.placeholder`, also pass its exact emitted text via `--unavailable-placeholder TEXT` on every run. Both strings are rejected in stored images and key fields. A hard keyed delete ignores unavailable non-key values because only its key is written. A rejected batch returns HTTP 422 or exits stdin ingestion with an error; the batch does not consume a delivery number. Recover the complete source image before retrying. Explicit JSON null is not a marker. Binary markers and partial-row reconstruction are unsupported. See the [Debezium PostgreSQL connector documentation](https://debezium.io/documentation/reference/stable/connectors/postgresql.html).

The last event per key in a batch wins in arrival order, **not** timestamp order. An update or insert replaces the previous row. A delete removes it from the current view, not historical snapshots. This requires a reader supporting Iceberg v3 equality deletes. Both the key deletes and surviving new rows are committed in one snapshot, without scanning or rewriting older Parquet files. The sample ends in a delete, so keyed mode on a fresh warehouse leaves no live rows.

### Retaining deletes

For an included keyed table, set `"keep_deletes": true` in its table rule at initialization and on subsequent runs. The default remains false. This writes the complete projected before-image as a current row with `__op = 'd'` after deleting the previous version by key. A later insert can reuse that key. Filter out `__op = 'd'` for the live view. Supply full before-images on deletes and key moves. Omitted known fields or unavailable values in a retained image stop the batch. Append mode always records deletes in history.

## Table selection and key overrides

Pass `--table-rules examples/table-rules.json` to stdin or HTTP ingestion. For ordered delivery use the same rules at initialization and on every restart. Start with a fresh warehouse. The example allows three exact sources, using `id` for orders, a composite key for order lines, and append-only history for audit events. To exclude just one table and keep all others, use a file like this:

```json
{
  "version": 1,
  "default": "include",
  "tables": [
    {"source":{"name":"shop","db":"sales","schema":"public","table":"scratch"},"include":false}
  ]
}
```

- `default` is `include` or `exclude` for unlisted sources. Each rule requires `include` and a `source` with `table`. Matching is case-sensitive on `name`, `db`, `schema`, and `table`. Missing and null match each other, **not** any value. There are no wildcards. Check actual connector envelopes before enabling an allowlist.
- Included rules inherit `--key` when `key` is omitted. A nonempty array supplies the key in column order; `[]` forces append mode. Excluded rules cannot specify a key. Duplicate sources, unknown fields, malformed keys and configurations explicitly excluding every table are rejected.
- Supported row events excluded by a rule are counted on stderr, not written. Excluded-only deliveries still commit their receipt and advance ordered delivery. Changed excluded content under the same ID conflicts. Unsupported operations are rejected before filtering.
- Rules are persisted as a normalized policy. Rule order and JSON whitespace may change, but adding, removing or changing the effective rules on an existing warehouse is refused. Replay into a new warehouse to change policy; restarting cannot backfill previously excluded events.

### Column rules and offline validation

```sh
cargo run --locked -- --validate-config --table-rules examples/column-rules.json
```

`--validate-config` checks ingestion arguments and parses the same rules as startup. Success prints JSON with the normalized policy and exits zero. Invalid options or rules exit nonzero. It does not create or open a warehouse, bind a port, check an existing policy, or verify that source fields exist. Check the example's exact source identities against your connector before ingesting.

On an included table, `columns.include` keeps only listed source fields; `columns.exclude` drops listed fields and passes through new ones. Choose at most one. `columns.rename` maps source names to destination names in one pass after selection. All lists and mappings must be nonempty when supplied. Names are exact and case-sensitive. Use source names for `key` and `--key`: the example reads `id` but writes and deletes by `order_id`.

Filtering a key, renaming a filtered field, duplicate targets and reserved `__` names in rules are errors. An unexpected source column occupying a rename target fails ingestion even when the mapped field is absent. Projection applies to both images before type inference; an empty selected row fails. Supplying a list does not reconstruct missing fields. For projected tables receipts hash the original unwrapped event too, so changing even a discarded value conflicts on retry. Changing column policy requires a fresh warehouse and replay.

## Connect Debezium Server

```sh
cargo run --locked -- --listen 127.0.0.1:8088
```

Set these properties alongside your existing database connector and durable offset configuration. Keep the original envelope (no unwrap transform). This example is **unordered**. HTTP binds only to loopback. This example omits optional bearer authentication. Set `--bearer-token-file` to require a token on every HTTP endpoint, and configure the sender accordingly. Use a trusted host and an authenticated, rate-limited reverse proxy for nonlocal traffic. Enforce connection and header limits there: the application limits below start after HTTP headers arrive.

| HTTP option | Default | Allowed range | Behavior |
|---|---:|---:|---|
| `--http-max-bytes` | 2097152 | 1–67108864 | Body bytes per delivery, including chunked uploads. Excess returns 413. |
| `--http-max-requests` | 4 | 1–64 | Deliveries admitted from body read through commit. Excess returns 503. |
| `--http-timeout-ms` | 30000 | 1–3600000 | Shared deadline for body receipt (408) and admission to the writer (503). |

These options require `--listen`. Publication remains serialized. The deadline is checked again after decoding, not used to cancel an in-progress commit. A slow commit can exceed the deadline. On 408 or 503 retry the identical delivery with the same ID; on 413 halt and review the limit rather than silently splitting an ordered batch. The byte limit is not a cap on decoded memory.

**Application logs.** Pass `--log-format json --log-level info` before any subcommand for one JSON object per stderr line. The defaults are `text` and `info`. Neither option changes stdout results such as initialization UUIDs, inspection reports or stdin commit counts. Each JSON record has `timestamp_ms` (Unix milliseconds), `level` and `event`, plus event-specific fields such as listener `address`, delivery `status`, excluded `records`, or failed `operation`.

The levels are cumulative: `error` includes fatal operations and ingestion 500s, `warn` adds other unsuccessful HTTP deliveries, `info` adds lifecycle and filter notices, and `debug` adds HTTP 200 deliveries. Use `info` or `debug` to discover the address of a dynamically assigned port. Keep stderr drained; logging is synchronous and is not a durable audit trail.

HTTP delivery logs omit request contents, headers and raw errors. JSON fatal errors identify the operation rather than printing the error chain. For example, an interrupted stdin import reports a failed stdin operation, not a restart position. Default text diagnostics can contain input details; restrict access. CLI parsing errors and panics are outside the application log format.

**Tracing a batch.** Each `POST /events` handler returns a fresh `X-Ice1-Batch-Id` response header, even for rejected requests and replays. Search JSON logs for the matching `batch_id`. Each stdin flush also gets its own ID. Use `--log-format json --log-level debug` to see successful deliveries, stdin batch outcomes and `transaction` events. A matching receipt replay does not start a new publication.

Within a batch, pair `started` with `committed` or `error` by `transaction_id`. A single publish transaction covers table creation, schema updates, file checksums, data pointers and the optional receipt. Transaction errors are logged at `error` level; a missing completion record or an error is not proof of rollback. Check the durable checkpoint before recovery. These generated IDs are for diagnostics only, not source transaction IDs or substitutes for `Idempotency-Key`.

**HTTP probes and counters.** The same loopback listener serves these GET requests without taking a delivery slot or waiting for the writer:

- `/livez` returns 200 `live` when the server can respond. It does not check storage or the source connector.
- `/readyz` returns 200 `ready`, 503 `saturated` when all slots are occupied, or 503 `ingest_failed` after an ingestion 500. A successful nonempty write clears the error; a replay, filtered-only batch or client error does not. The failure flag is in memory and resets on restart. This is an admission signal, not a storage test. Keep a retry path to `/events` available even when readiness fails; blocking all retries can prevent recovery.
- `/stats` returns JSON. `capacity` is the configured slot limit, `in_flight` includes uploads through publication, and `writer_queue_depth` counts requests waiting for the writer lock. `overloaded_total` counts immediate slot rejections, `upload_timeouts_total` counts body deadlines, `admission_timeouts_total` counts expired pre-write deadlines after upload, and `ingest_errors_total` counts ingestion 500s. Counters reset at process start. Gauges are sampled independently and can change during a read.
- `/metrics` serves [Prometheus text 0.0.4](https://prometheus.io/docs/instrumenting/exposition_formats/) on the same listener. The seven `/stats` fields have the prefix `ice1_http_`. The `ice1_commit_duration_seconds` histogram times successful delivery publication transactions, including SQLite pool acquisition and commit, not parsing, staging, schema changes, or end-to-end replication lag. A successful receipt-only publication counts; failed transactions and matching replays do not. Only fixed bucket boundaries (`le`) are labels. All observations are process-local and reset on restart.

The HTTP `/metrics` event counters count input records, not requests or Iceberg rows. A key move counts once; two changes collapsed into one row still count twice. Counters reset on restart.

| Counter | What counts |
| --- | --- |
| `ice1_events_processed_total` | Each top-level array element or single record after JSON parsing, including retries. Requests refused before parsing and malformed JSON have no record count. |
| `ice1_events_committed_total` | Included changes after successful publication, before key deduplication. |
| `ice1_events_ignored_total` | Table exclusions and null tombstones in newly committed batches. |
| `ice1_events_retried_total` | All records in deliveries matching an existing receipt. Attempts without a prior receipt cannot be identified as retries. |
| `ice1_events_rejected_total` | All records in a batch rejected for decoding, admission timeout or delivery conflict. |
| `ice1_events_ingest_errors_total` | Records in deliveries returning an ingestion 500. This can overlap committed records if a storage check fails after commit. Do not infer rollback from this counter. |

Two `/metrics` gauges track publication progress. Failed transactions and matching replays leave both unchanged.

- `ice1_checkpoint_sequence` is the last committed ordered delivery number, initially zero. It is loaded from the validated ledger on restart and omitted in unordered mode. It is not a source offset. Use the offline `checkpoint` command for exact large integers, since monitoring systems can round them.
- `ice1_last_batch_source_lag_seconds` is the writer's wall time just after commit minus the oldest included `source.ts_ms` before key deduplication. It requires synchronized clocks. It is `NaN` after restart until a new commit, for batches without included rows, or when any included timestamp is missing, nonpositive or in the future. This sample stays fixed between commits. It cannot measure undelivered source backlog or distinguish an idle source from a stalled connector.

Each `/metrics` scrape also samples four byte gauges without acquiring the writer mutex. An unavailable or invalid reading is `NaN`, not zero.

| Gauge | Scope |
| --- | --- |
| `ice1_process_resident_memory_bytes` | Writer process resident memory, from Linux `VmRSS`. |
| `ice1_warehouse_filesystem_capacity_bytes` | Total capacity of the filesystem holding the locked warehouse directory. |
| `ice1_warehouse_filesystem_used_bytes` | Allocated space across that filesystem, including other applications. |
| `ice1_warehouse_filesystem_available_bytes` | Space available to an unprivileged writer before subtracting the configured ingestion reserve. |

Reserved blocks can make used plus available less than capacity. The gauges follow the open directory handle, so they do not confirm that the warehouse path still points to the same storage.

Example five-minute p95 publication latency in seconds across scraped instances:

```promql
histogram_quantile(0.95, sum by (le) (rate(ice1_commit_duration_seconds_bucket[5m])))
```

```properties
debezium.sink.type=http
debezium.sink.http.url=http://127.0.0.1:8088/events
debezium.format.value=json
debezium.format.value.schemas.enable=false
debezium.source.tombstones.on.delete=false
```

On versions supporting HTTP batches, enable `debezium.sink.http.batch.enabled=true` to avoid writing a snapshot per event. POST a single JSON envelope or an array. Example from another shell:

```sh
head -n 1 examples/orders.ndjson | curl -f -H 'Content-Type: application/json' --data-binary @- http://127.0.0.1:8088/events
```

## Data and delivery contract

- `source.name`, `db`, `schema`, and `table` form the destination in that order, joined with `__` after a `cdc_` prefix. Only `table` is required. Non-alphanumeric bytes become `_xx` hex escapes. Supply distinct source names for independent databases.
- Accepts bare events or a `payload` wrapper with optional `schema` only. HTTP and stdin reject duplicate JSON names at any depth, including equivalent escaped names. HTTP returns 400 for duplicate names and 422 for mixed or nested envelopes and conflicting row images, without advancing the checkpoint. `r`, `c`, `u` use `after`; `d` requires `before`. Creates and snapshots cannot have a non-null `before`; deletes cannot have a non-null `after`. Stores `__op` and nullable `__source_ts_ms`. Default append mode records deletes as history rows. Tombstones are ignored; truncate, heartbeat, and DDL events are unsupported.
- Flat JSON only. Infer long, double, boolean and string fields from values, not Connect logical types. Reserve `__` names. A null-only non-key field stays absent from the schema until its first concrete value. It then becomes optional; older rows read as null. No in-place schema renames, removals, numeric widening or partitioning.
- HTTP and stdin accept JSON integer tokens from `-9223372036854775808` through `9223372036854775807` as exact Iceberg longs, including unsigned values that fit. Bare `-0` is integer zero. Larger magnitudes anywhere in the envelope cause HTTP 400 for the whole request or a stdin line error before ingestion of that line. Quoted digits stay strings. Fractional and exponent forms are doubles, not exact integers or decimals; do not use them for exact identifiers or monetary values.
- Before writing a batch, the sink checks inferred types and retained schema versions for every affected existing table. Mixed types, incompatible values, changed field IDs, names, types or required flags, and reused IDs stop ingestion. The check assumes the writer owns the table and only adds optional fields. It scans retained schemas on each write. After an addition, the returned schema must match the plan before data files are written.
- Rust Iceberg scan tests cover all four supported scalar types, signed 64-bit boundaries, Unicode and control characters, deferred fields and stable IDs across restarts. They do not establish interoperability with an independent reader or exact decimal handling.
- One writer process per warehouse. HTTP 200 follows commit or a matching committed replay. In Debezium stream mode HTTP 202 confirms a durable inbox write only. Invalid JSON returns 400, unsupported event shapes 422, ingestion failures 500. The local publisher stages immutable files and switches all data snapshot pointers for one HTTP request or stdin batch together in a SQLite transaction. It checks the old metadata pointers before publication. Table creation and additive schema changes commit with the snapshot pointers. Failures may leave unreferenced files. This implementation depends on the pinned SQL catalog layout; do not use it against arbitrary catalogs.

## Retry contract

An HTTP sender can supply a unique `Idempotency-Key` (1–256 ASCII bytes, nonblank) per delivery and reuse it on retries. The catalog stores the ID and a SHA-256 digest of normalized changes plus key configuration in the same transaction as the snapshot pointers. Matching retries return 200 without writing, even after restart. Reusing an ID for different changes returns 409. IDs are warehouse-wide and retained indefinitely. Never set a static ID for a stream.

Without a stable delivery ID (including the basic Debezium configuration above), retries may duplicate history or overwrite newer state with stale images. This is not source-offset-based exactly-once replication. Manual compaction can materialize equality deletes and reduce current file counts. Physical files and receipts still accumulate.

## Ordered local delivery (Linux, one producer)

The following instructions apply to external ordered producers. With `--debezium-stream`, follow the separate [serial connector protocol](DEBEZIUM_STREAM.md). Otherwise use only with a producer that durably numbers batches **before sending**, preserves their contents and order across restarts, and advances its source checkpoint only after HTTP 200. The stock HTTP configuration above does not supply these numbers. Do not derive them from timestamps, use a static header, or assign a new number on retry.

```sh
# One-time provisioning only, after verifying the intended storage is mounted:
WAREHOUSE_ID=$(cargo run --locked -- --warehouse state-ordered --key id --listen 127.0.0.1:8088 --ordered --initialize)
# Save this value in service configuration OUTSIDE the warehouse.
printf '%s\n' "$WAREHOUSE_ID"
# Start/restart (do not include --initialize in the service command):
cargo run --locked -- --warehouse state-ordered --warehouse-id "$WAREHOUSE_ID" --key id --listen 127.0.0.1:8088 --ordered
```

`--warehouse-id` works in both modes. Never derive the expected value from the mounted catalog at each restart. A copied or restored catalog retains the original UUID; pinning cannot distinguish a stale copy at startup.

For a dedicated mount, pass `--require-mount /srv/ice --warehouse /srv/ice/warehouse` during initialization, on every writer start and for offline warehouse commands. Use the canonical absolute mount point and an absolute warehouse path. Before creating directories, the CLI rejects a missing mount, an ordinary directory in its place, or a warehouse path crossing a symlink or nested mount. This checks mount placement, not the volume's identity. Verify the intended volume separately and pin the warehouse UUID after initialization. Offline configuration validation does not probe storage.

Writers require Linux `statx` mount and inode IDs even without `--require-mount`. They pin the warehouse directory and catalog at startup and check their paths on ingestion, including replay and before and after snapshot publication. These checks do not run continuously or make path changes atomic with writes. Never remount or replace storage under a running writer.

If a check fails, the writer refuses further deliveries until restart, even if the original path returns. Stop ingestion and automatic restarts. Preserve both copies, confirm the expected volume and UUID, run `verify`, and reconcile the checkpoint with the producer. A failure after publication can mean the delivery committed without acknowledgment. Restart with `--verify-on-start` and retry the same ordered delivery ID and payload; never reinitialize or skip ahead.

Startup refuses a symlinked catalog or missing identity, stream, receipt or checksum tables. Older catalogs lacking these records are not automatically upgraded. Preserve the original and restore a verified backup or replay into a separately initialized warehouse. Treat interrupted initialization as a failed deployment, not a reason to delete existing files. Ordered startup and `verify` scan receipt IDs for continuity and check that digests are 32-byte blobs. This adds work proportional to receipt count; it cannot detect substitution of a different valid-length digest without the original delivery.

Send `Idempotency-Key: 1`, then `2`, etc., one outstanding batch at a time. Only canonical positive signed 64-bit decimal numbers are accepted. A matching replay is acknowledged without reapplying it. Gaps and conflicting replays return 409. Do not skip an event on 4xx; halt and reconcile. On a timeout, connection loss, 503 or 500 retry the identical request with bounded exponential backoff and alert on persistent failure. `SELECT last_seq FROM ice1_stream` gives the last committed batch number, **not** a database LSN or binlog position. The checkpoint, receipt and table pointers share a SQLite transaction. This cannot detect a producer that omits or reorders source events before numbering them.

Use a dedicated local filesystem with reliable locks and flushes. Startup locks the warehouse directory and checks SQLite. Ordered startup also walks the live manifests and checks file sizes, so startup time grows with file count. These are not content checksums. Never edit the catalog or use another writer. Back up the whole stopped warehouse and coordinated producer state; restore at the same path. On startup failure, check the mount, disk capacity and permissions, preserve the failed copy, and restore a verified backup rather than deleting metadata or resetting delivery counters.

For HTTP shutdown, pause the sender, send SIGTERM or SIGINT and wait for process exit. The listener closes before active requests finish. The writer keeps the warehouse lock while draining, so a refused connection does not mean it is safe to start another writer. If an acknowledgment is lost, retry the identical ordered delivery after restart.

In either ingestion mode, `--shutdown-timeout-ms 5000` allows five seconds from the first observed SIGTERM or SIGINT to admit remaining work. The range is 1–3600000 ms. Omitting it adds no shutdown cutoff. An earlier HTTP request deadline still applies. On expiry, stalled uploads return 408, requests still waiting for the writer return 503, and stdin refuses to start another batch and reports an error. Preserve and reconcile any uncommitted input.

**This is not a forced exit timer.** An admitted write can outlast the cutoff, including while waiting on storage. Allow additional time in the service manager. A forced kill can leave the commit outcome unknown; verify the warehouse and reconcile the checkpoint before resuming.

For stdin, close the input normally to import everything through EOF. On SIGTERM or SIGINT the writer finishes any active publication, stops accepting records from the reader, and drains complete records already queued or batched. It does not wait for a newline or treat a partial line as EOF. If EOF was not accepted, a successful drain exits **1** and reports the committed change count and last processed input line on stderr. A read, validation or commit failure instead reports the error. Preserve the original input: the reader may have read ahead, the line number is not a durable checkpoint, and replaying the entire input can duplicate append history. Reconcile before resuming.

## Local filesystem requirements and free space

**SQLite writer policy.** Startup probes the catalog URL with the SQLite driver's default settings before opening the writer pools. The supported configuration is `journal_mode=DELETE`, `synchronous=FULL` or `EXTRA`, `read_uncommitted=OFF`, `foreign_keys=ON` and `query_only=OFF`. The publisher requests `FULL`. For warehouse identity, stream configuration, checksums and snapshot publication, the writer starts `BEGIN IMMEDIATE` and checks the actual connection before changing any rows. This takes the write reservation earlier, so competing writes can block startup or publication.

The Iceberg library opens its own private pool for catalog operations including namespace initialization and table reads. The vendored iceberg-catalog-sql 0.10.1 builder accepts SQLx pool options. The writer checks each new private connection and rechecks idle connections before reuse. SQLx discards failed connections and can retry until the acquisition timeout. Keep this patch when upgrading until upstream exposes equivalent hooks. These checks do not prove durability under power loss.

WAL is unsupported by this deployment policy. If the writer rejects a journal mode, stop all clients and preserve the catalog with its journal and any WAL or shared-memory files. Investigate offline; do not delete sidecars or force a mode change to bypass the check. Verify the recovered warehouse and reconcile the checkpoint before restarting.

The supported operating environment for this build is Linux on a dedicated local filesystem, tested on x86-64. Keep the whole warehouse on one mount with no nested mounts or symlinks. Run under a dedicated non-root account. The filesystem must support advisory directory locks, exclusive file creation, SQLite locking and journaling, hard links for restore, and durable file and directory sync. Network filesystems, shared writers, and storage that ignores flushes are outside these assumptions. The directory lock cannot protect against a mount being replaced while the writer is running.

For HTTP and stdin ingestion, `--min-free-bytes` sets a positive free-space reserve (default 67108864, 64 MiB). Set it on each writer start, not during initialization. Before new staging the writer checks space available to its account on the locked warehouse filesystem against the reserve plus estimated scalar payload bytes. It rechecks the reserve before each table and before publishing. Exact receipt retries bypass these checks; a conflicting retry is still rejected.

This is an admission check, not a space reservation. It cannot predict Parquet, delete, manifest or SQLite journal overhead, quotas, inode exhaustion or competing writes. Size the reserve for the workload and monitor disk space separately. A failed check stops stdin or returns HTTP 500. Stop new deliveries, investigate capacity and permissions, and retry the identical delivery after restoring headroom. Do not delete warehouse files to reclaim space. Unreferenced staged files may remain after failure.

The tests exercise an excessive reserve, real directory permission denials as a non-root user, and SQLite `SQLITE_FULL` via a database page cap during publication. These are not tests of filesystem-wide exhaustion, a read-only remount, or power loss.

## Offline inspection and integrity

Stop the writer first. These commands take a shared warehouse lock, use a read-only SQLite connection, and return JSON on success. Use the destination name from `tables` without the `cdc.` namespace prefix. Supply `--warehouse-id` before the subcommand to check the expected identity.

```sh
cargo run --locked -- --warehouse warehouse checkpoint
cargo run --locked -- --warehouse warehouse tables
cargo run --locked -- --warehouse warehouse table cdc_shop__sales__public__orders
cargo run --locked -- --warehouse warehouse snapshots cdc_shop__sales__public__orders
cargo run --locked -- --warehouse warehouse verify
```

`checkpoint` reports receipt count and the last ordered delivery number (`null` for unordered mode). Source-aware modes also report boundary coordinates. These cannot reconstruct connector offsets. Snapshot IDs are 64-bit integers; use a lossless JSON parser. `verify` checks SQLite integrity, ordered receipt continuity, and SHA-256 digests for the current metadata, its metadata log, retained snapshot lists, manifests, and referenced live data and delete files. It exits nonzero on failure. It does not enumerate orphans or validate business data against a database.

Default writer startup checks the current metadata digest for every table. Each new batch also rereads and hashes the current metadata of each existing destination before loading it. Add `--verify-on-start` for full verification of an existing warehouse: this reads every referenced file and tracks visited paths in memory. Recording SHA-256 adds one read of each new file.

All new file digests commit with the catalog pointers and receipt. A failed checksum insert rolls back the entire publication. If a legacy warehouse contains visible metadata without a trusted checksum, preserve the warehouse and recover from a verified backup or reconciled source. Never generate a replacement checksum to bypass verification.

**Upgrade caution:** a missing digest fails verification, including for files created before checksum tracking. The tool never trusts existing bytes by silently generating a baseline. Keep the original copy, investigate, and restore a verified backup or rebuild a fresh warehouse from a reconciled source. Checksums detect damage relative to a trusted catalog, not malicious changes to both the catalog and files, or an older consistent backup.

## Offline backup and same-path restore

Stop delivery and the writer cleanly. Record the producer's durable position and retain its replay history separately. Stop all other clients and keep the local directories private and unchanged throughout. The directory lock only coordinates processes using this CLI. Use a new backup directory on a separate trusted local volume with an existing parent. The backup contains all warehouse files, including orphan files and potentially sensitive historical data. No encryption is provided.

```sh
target/debug/ice1 --warehouse "$ROOT" --warehouse-id "$WAREHOUSE_ID" backup "$BACKUP"
# Save the returned sha256, original path, UUID and checkpoint OUTSIDE the backup.
target/debug/ice1 --warehouse-id "$WAREHOUSE_ID" verify-backup "$BACKUP" --sha256 "$SHA256"
```

Backup verifies the stopped source, rejects symbolic links, special files and SQLite journal/WAL sidecars, and copies regular files into numbered objects. Do not remove journal files manually. The manifest records the original paths, sizes, SHA-256 digests, identity and verification report. Only accept a successful exit and independently saved digest. Validation reads the manifest and all objects without opening the original warehouse. It does not run Iceberg against the copy: absolute references would still point at the original. A digest kept beside an untrusted copy is not authentication.

For recovery, stop services and disable automatic restarts. Preserve the failed warehouse separately. Verify the mount and backup, and ensure the original absolute warehouse path is **absent** with its parent present. Never run initialization. Restore refuses other paths and existing directories, even empty ones. It requires local hard-link support, creates a private directory, copies and syncs data before publishing the catalog, then repeats offline verification. It restores bytes and directory structure, not owner, mode or ACL metadata.

Restore creates and syncs `.ice1-restore-incomplete` before copying files. Writer startup and backup refuse a marked directory even if `catalog.db` is present. Restore removes the marker only after verification matches the backup report. **Never delete the marker manually.** After an interruption, preserve the entire marked directory at a separate path, revalidate the pinned backup, and repeat the restore at the absent original path. If the process stopped without reporting success and no marker remains, run offline verification and compare the result with the saved backup report before considering a restart. A missing marker alone does not establish success.

```sh
target/debug/ice1 --warehouse "$ROOT" --warehouse-id "$WAREHOUSE_ID" restore "$BACKUP" --sha256 "$SHA256"
target/debug/ice1 --warehouse "$ROOT" --warehouse-id "$WAREHOUSE_ID" verify
```

Reconcile the restored checkpoint with the producer **before** resuming. The local recovery point is the stopped copy, not the latest source offset. Ordered delivery needs the original numbered batches after that checkpoint. If source history or numbering cannot be reconstructed, halt rather than skipping forward. Use the original configuration and `--verify-on-start`. Allow downtime for full verification, copying and multiple reads of the warehouse; no recovery-time guarantee or live source coordination has been tested.

## Release checks

```sh
cargo test --locked && cargo build --locked && python3 tests/log_output.py && python3 tests/batching.py && python3 tests/recovery.py && python3 tests/backup.py
```

### Independent Iceberg readback

After the locked build, run `tests/interop.py` with `uv` and Python 3.11 or newer. The reader dependencies are test-only. On a connected development host, install the matching DuckDB extension once and populate the Python package cache:

```sh
uv run --no-project --isolated --with duckdb==1.5.5 python3 -c 'import duckdb; duckdb.execute("INSTALL avro; INSTALL httpfs; INSTALL iceberg")'
uv run tests/interop.py
# Repeat with cached packages and the installed extension:
uv run --offline tests/interop.py
uv run --offline tests/crash_recovery.py
```

The crash suite uses Cargo to locate the Rust test executable and explicitly runs its otherwise ignored HTTP writer helper. Only that test build contains the exit hooks. The normal binary creates and recovers disposable ordered warehouses. Each case acknowledges a two-table keyed delivery, then exits without Rust cleanup during the next delivery: before or after the first table's data files, after staging metadata, after updating the checkpoint, between catalog pointer updates, just before SQLite commit, immediately after commit, or just before the HTTP response.

Five more cases interrupt actual writes to data and equality-delete Parquet files, data and delete Avro manifests, and the manifest list. Immediately before the selected write, only the test child lowers its Linux file-size limit to 64 bytes. The suite requires termination by `SIGXFSZ` and a 64-byte fragment with the expected file header. It checks that the fragment remains unchanged and outside the checksum ledger after recovery. This does not fill the filesystem.

On restart the suite checks both tables through DuckDB against expected rows, checks snapshot counts, receipts and the checkpoint, retries the unacknowledged delivery and submits the next sequence. It also checks that replay leaves published pointers and checksums unchanged. Unpublished files can remain after an interrupted write.

The schema cases interrupt planning, staging, each of two pointer updates and commit. The suite checks catalog pointers, current schema fields, checksums, rows and checkpoint against the expected commit boundary, retries and reads the new column through DuckDB.

Seven offline cases interrupt backup object copying, manifest writing, restore object copying, catalog staging, catalog linking, final verification and the return after marker removal. The suite rejects partial backups, checks that marked restores cannot be used for ingestion or backup, and verifies replay and subsequent writes against both restored tables. These 22 cases do not simulate power loss, filesystem-wide exhaustion or Debezium source-offset acknowledgment.

The test creates temporary local warehouses, restarts the binary between batches and reads the SQLite catalog pointer rather than guessing which metadata file was published. [DuckDB](https://duckdb.org/docs/stable/core_extensions/iceberg/overview) 1.5.5 (Iceberg extension `45163a28`) and [PyIceberg](https://py.iceberg.apache.org/api/) 0.12.0 with PyArrow 25.0.1 both matched the expected append history for long, double, boolean and string values, nulls, and an added column. The script reports the installed extension revision because it can change separately from DuckDB.

Only DuckDB was used to verify current keyed rows after composite-key moves, reuse, updates and equality deletes, plus an older metadata version after the final delete. PyIceberg 0.12.0 does not support equality deletes. Do not substitute raw Parquet scans for Iceberg scans. These fixtures do not prove compatibility with other reader versions or reconciliation with a live source.

The recovery test uses a disposable local warehouse, a process kill after an acknowledged write, and an injected SQLite abort during publication. Before cutover, shadow a real source, reconcile row counts and values independently, test lost acknowledgments, disk exhaustion, abrupt power loss, sustained load and backup restore, and establish alerts for lag, rejected batches and disk headroom. Keep an independent replication path until these pass. No automatic compaction or source-offset coordination is implemented.

References: [Debezium HTTP sink](https://debezium.io/documentation/reference/stable/operations/debezium-server.html), [Iceberg writer](https://docs.rs/iceberg/0.10.1/iceberg/writer/), [transactions](https://docs.rs/iceberg/0.10.1/iceberg/transaction/), [SQL catalog](https://docs.rs/iceberg-catalog-sql/0.10.1/iceberg_catalog_sql/).
