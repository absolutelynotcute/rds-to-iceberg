# Local integration tests

## Iceberg v3 correctness, recovery and load

On a Linux Docker host, run `scripts/cloud-check.sh` first to prepare the
environment and DuckDB extensions. Build the embedded capture image and
release writer once. Run each pair separately using Bash.

```bash
set -eu
docker build -t ice1-capture:embedded deploy/capture
cargo build --release --locked --bin ice1-v3
export ICE1_V3_BIN="$PWD/target/release/ice1-v3"
results=$(mktemp -d)
run_pair() {
  local label=$1 engine
  shift
  for engine in mysql postgresql; do
    cloud/.venv/bin/python -u cloud/qualify.py "$engine" "$@" > "$results/$label-$engine.jsonl"
  done
  cloud/.venv/bin/python cloud/qualification_report.py "$results/$label-"{mysql,postgresql}.jsonl
}
run_pair recovery --cycles 1000 --faults
run_pair load --cycles 600 --width 500
cloud/.venv/bin/python cloud/qualification_report.py --rate "$results/load-"{mysql,postgresql}.jsonl
run_pair soak --seconds 86400 --interval 30
```

Each engine gets its own disposable databases and local object store.
The commands run sequentially, so the two 24-hour tests take two days.
The default seed covers all three crash points in the first three cycles.
The harness kills the Rust process during upload, after the first table
commit or after both commits before acknowledgement. It reloads durable
state and checks which tables advanced before resuming.

Every transaction includes a separate rollback, updates on two tables,
a primary key change and a delete followed by key reuse. A seeded model
predicts every row independently. After each checkpoint, both the source
and DuckDB's pinned Iceberg reads must match that model. Each table has
501 live integer rows. Every 25 cycles the test expires old metadata.
This exercises repeated updates to a small working set. It does not
measure a large snapshot, AWS latency or full host recovery.

The rate check requires at least 1,000 captured changes per second and
p95 below five seconds on each engine. Throughput includes mutations and
validation. Latency runs from source commit return through verification.
The paced soak checks continuity separately. Only compare completed logs.

Run from the repository root as an unprivileged user. Build with `cargo build --locked` and install DuckDB's Iceberg extension as described in README.md. The Python scripts use assertions, so keep Python optimization off.

## WAL and binlog

Use Docker with loopback port publishing, Python 3.11+, uv, tar and Java (tested with OpenJDK 25). Allow space for a 576 MB archive plus extraction, database tmpfs and test warehouses. The archive is verified against the SHA-256 pinned in tests/live.py before extraction.

```sh
curl -fL https://repo.maven.apache.org/maven2/io/debezium/debezium-server-dist/3.2.4.Final/debezium-server-dist-3.2.4.Final.tar.gz -o /tmp/ice1-server.tar.gz
uv run tests/live.py /tmp/ice1-server.tar.gz
```

Append `postgres` or `mysql` to select one source. Tests create their own temporary containers using digest-pinned PostgreSQL 17 and MySQL 8.4 images, disposable credentials and temporary data volumes. The database admin accounts are for these fixtures only. Do not point them at existing databases. The host needs a trusted local environment since the test sink and response relay listen on ephemeral loopback ports without credentials.

The test starts actual Debezium Server connectors with PostgreSQL logical replication (pgoutput) and MySQL full row binlogging. It uses schema-enabled JSON, disables tombstones and MySQL schema change messages, and keeps file offsets and MySQL schema history outside the warehouse. The MySQL fixture sets `connect.keep.alive.interval.ms=3000` because the default did not recover within the 60-second test window.

Each step stops source writes at a SQL commit boundary. DuckDB reads the catalog-selected Iceberg snapshot and compares every selected row to SQL. The sequence covers snapshot, insert, update, delete, additive DDL followed by backfill, stopped-connector catch-up, lost response, server-side stream termination, restore catch-up and subsequent delete. DDL alone does not create a destination column.

For lost responses, the relay withholds the sink's HTTP 200, kills capture and requires redelivery of the same source position and after-image. This verifies keyed convergence for that interruption. A replay may create another physical snapshot. Debezium still owns source offsets. Nothing here establishes exactly-once source transactions, expired-history detection or correctness during concurrent source writes.

Recovery stops both processes at a quiet boundary, saves the warehouse and connector state, preserves the originals, changes the source, restores at the original path, resumes and compares again. It does not restore a destroyed database or recover deleted WAL or binlogs.

## Local storage failures

```sh
sh tests/full_volume.sh
python3 tests/readonly.py
uv run tests/crash_recovery.py
```

The first two tests use Linux Docker and the PostgreSQL fixture image as an isolated runtime for the host debug binary. Only a private 16 MiB tmpfs is exhausted. The read-only test changes mount permissions between runs. A live remount and physical power interruption remain untested. The crash harness checks ordered delivery reconciliation with a pinned UUID and checks for conflicting content after lost responses.

## Ordered boundary protocol and maintenance

```sh
uv run tests/source_positions.py
uv run tests/compaction.py
uv run tests/mixed_load.py target/ice1-release/ice1
```

The position tests use two synthetic producer partitions and check conflict handling, partial deliveries, rotation, restart and checksum damage. The maintenance suite compares retained and current snapshots with DuckDB for append and keyed tables, interrupts both sides of each maintenance commit and resumes streaming. The mixed test needs the release executable from the packaging script. It uses a disposable warehouse on the current filesystem unless a different directory is specified.

The final step of each live fixture invalidates history only inside that temporary database. PostgreSQL drops the test slot and MySQL purges the previous binlog after rotation. The test harness checks availability via SQL and withholds restart. The HTTP sink cannot perform that database-side check, detect a recreated slot or establish whether an offset is recoverable.

## Serial handoff and packaging

```sh
uv run tests/handoff.py
uv run tests/live.py /tmp/ice1-server.tar.gz --transactions
python3 tests/service.py target/ice1-stream/ice1
docker build -t ice1:local-stream .
sh tests/container.sh ice1:local-stream
uv run tests/overload.py target/ice1-stream/ice1 --seconds 60
```

The --transactions option enables real BEGIN and END metadata for the pinned Debezium Server. A test relay adds authentication to the sink connection. It inspects the SQLite catalog before releasing intermediate HTTP acknowledgements and interrupts one final response. Both source types must finish with exactly ten published boundaries and an empty inbox. The fixture calls scripts/source_guard.py's preflight function through a Docker SQL client with good history, changed expected server identity and removed history. The standalone psql/mysql client invocation still requires validation in the deployment environment.

The handoff test exits the Rust process on either side of the inbox transaction, between table pointer updates and before the final HTTP acknowledgement. It verifies replay, hidden partial transactions, inbox gauges, damaged-tail rejection and DuckDB output. The service test requires a running user systemd manager. It uses a randomly named transient unit and a temporary warehouse.

Run `uv run tests/soak.py target/ice1-soak-build/ice1 target/new-soak` with an unused destination. Defaults are 24 hours and a 60-second interval. For a smoke test append `--seconds 4 --interval 1`. Keep the directory intact throughout the run. The harness stops below 5 GiB free. Inspect results.jsonl for a final passed record after offline verification and check the sequence count against the planned 1,440 boundaries. A running record alone proves no final result.
