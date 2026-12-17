# Serial Debezium Server transactions

Use this experimental mode with one trusted Debezium Server 3.2.4.Final connector, one stable topic prefix and one dedicated warehouse. The connector must deliver one JSON envelope per HTTP request, including BEGIN and END metadata, in source order. The fixture covers PostgreSQL pgoutput and MySQL full row binlogs without GTID. Do not use the mode for multiple concurrent producers, batched HTTP requests, SMT unwrapping, GTID failover or incremental snapshots.

## Setup

Use a fresh warehouse. The name after `--debezium-stream` must equal the connector's topic prefix. Pin the printed UUID outside the warehouse. Example for a local test with a trusted loopback interface:

```sh
ice1 --warehouse /srv/ice1/live --ordered --debezium-stream live --key id --listen 127.0.0.1:8088 --initialize
ice1 --warehouse /srv/ice1/live --warehouse-id "$WAREHOUSE_ID" --ordered --debezium-stream live --key id --listen 127.0.0.1:8088 --verify-on-start
```

Use the same mode flags for maintenance. This option replaces `--source-checkpoints` and the producer-supplied Idempotency-Key. Do not supply either. On shared hosts add `--bearer-token-file` and provide the Authorization header through a trusted sender or local relay as described in OPERATIONS.md. The live test uses an authenticated relay-to-sink connection. Its relay is a test fixture.

Configure the external connector with durable offsets and, for MySQL, persistent schema history. Add these settings to a connector restricted to supported tables. See tests/live.py for the disposable configurations.

```properties
debezium.sink.type=http
debezium.sink.http.url=http://127.0.0.1:8088/events
debezium.sink.http.batch.enabled=false
debezium.format.value=json
debezium.format.value.schemas.enable=true
debezium.source.topic.prefix=live
debezium.source.provide.transaction.metadata=true
debezium.source.tombstones.on.delete=false
```

For MySQL disable separate schema-change messages with `debezium.source.include.schema.changes=false`. The fixture uses `debezium.source.connect.keep.alive.interval.ms=3000`. Ensure the connector includes complete images. Use connector-side table selection for snapshots. Every snapshot row must have an included table and a complete non-null key.

## Acknowledgement and replay

- HTTP 202 acknowledges durable local **staging** in the warehouse SQLite database. It does not mean Iceberg has published rows. The connector may persist its offset at this point. Preserve the inbox with the catalog.
- The final snapshot marker or END causes publication. HTTP 200 acknowledges published data or a matching already published fragment. The snapshot pointers, source boundary, receipt, ordered sequence and removal of staged bodies commit in the same transaction. Prior snapshots remain available.
- Snapshot fragments use projected keys. Streaming fragments use the connector transaction identifier and total order. The digest covers the envelope including source fields after removing the top-level processing clocks ts_ms, ts_us and ts_ns. Changed source metadata can stop a replay. A MySQL restart may resend an empty END. It is accepted only for a matching previously published MySQL transaction.
- PostgreSQL uses the xid and row LSN to validate membership, then records the END LSN. MySQL uses file/position transaction IDs and records the final row event coordinate. This coordinate cannot reconstruct a Kafka Connect offset. Retain the actual connector offset file.
- The inbox accepts at most 10,002 fragments including control markers and 16 MiB of normalized JSON per transaction or initial snapshot. Individual HTTP limits still apply. These limits do not cap decoded memory. A snapshot or transaction exceeding the limits stops delivery and may leave a durable incomplete prefix. Never discard that prefix or advance source offsets manually. Existing fragment hashes remain in SQLite for replay and currently grow without retention.
- Input must be complete and sequential. A missing initial snapshot row cannot generally be inferred from its neighboring rows. A new snapshot at a changed position, an unsupported event, invalid order, mixed source or conflicting retry can stop the stream. The sink cannot detect every missing source transaction, source identity reuse or a reset at capture. No end-to-end exactly-once guarantee is claimed.

## Restart and verification

Stop capture and the sink. Preserve the warehouse, offsets, schema history and the external server identifier. Use `checkpoint` and `verify` with the pinned UUID. Check `pending_fragments` and the latest source boundary. The per-fragment hash chain is verified on startup. The Prometheus gauges `ice1_inbox_pending_fragments` and `ice1_inbox_pending_bytes` include BEGIN and buffered rows. Persistent nonzero counts without progress warrant investigation. HTTP event counters include incoming control messages, whereas committed records count data events.

For a quiet committed boundary, run the read-only source guard with the sink stopped, the appropriate database client in PATH and credentials configured privately. Record PostgreSQL's system_identifier from pg_control_system() or MySQL's @@server_uuid at provisioning. Never derive the expected value from a replacement server during an incident.

```sh
python3 scripts/source_guard.py --ice1 /usr/local/bin/ice1 --warehouse /srv/ice1/live \
  --warehouse-id "$WAREHOUSE_ID" --stream live --server-id "$PINNED_SERVER_ID" --slot debezium
```

Use psql against the original database with permission to inspect the slot and system identifier, or mysql with permission to list binlogs. A successful check confirms the server identity and availability checks at that instant. It does not authenticate connector offset files or prove slot continuity. The guard rejects pending fragments for manual reconciliation and is not automatically invoked by the sink. Do not restart blindly on missing history. Preserve the old environment and reconcile or rebuild in isolation. A hot SQLite journal may first require an isolated writer startup without capture.

Run `uv run tests/live.py /path/to/server.tar.gz --transactions` and `uv run tests/handoff.py` to reproduce verification. See TESTING.md for prerequisites.

For unattended resume, append `--launch /absolute/path/to/start-stack --foreground` to the guard invocation. The guard consumes all following arguments and executes the command directly after verification. Supply a trusted local supervisor that starts the verified warehouse, waits for authenticated readiness and then starts the matching connector with its original offsets. Keep competing writers and launchers stopped throughout. Configure database client credentials privately since the command inherits the environment. Direct connector starts bypass the guard. The check cannot prevent source changes between verification and connection.
