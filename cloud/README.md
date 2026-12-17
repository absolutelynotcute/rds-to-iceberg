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
Other leading key types still require a full scan. Normal CDC decodes at most two
files concurrently (20,000 rows per input file), validates changes in source
order and writes final images back to their original ranges. Larger groups
revisit earlier files, potentially fetching them again after cache eviction.
New keys outside existing ranges are split at known file boundaries. Uploads
are limited to eight in flight. The 256 MiB staged group cap still applies;
offline compaction still loads at most 20,000 rows in total.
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

## Combined writer comparison

Run `bash scripts/combined-check.sh` from the repository root. Requires the
local integration prerequisites, a synced `cloud` Python environment, cached
Cargo dependencies and Git commit `109b985` available locally. The script
archives the original Rust/Python implementation in a temporary directory,
builds both debug binaries and runs the same `cloud/combined_check.py`
against each. Pass `--bursts 24` for a longer run.

Each case seeds 100,000 two-integer rows in ten files and restarts the writer.
The default trace schedules 12 bursts 180 ms apart, each with eight one-row
transactions spaced 4 ms apart, targeting either 100 keys or the whole table.
The original uses its default one transaction per publication. Both tuned
modes enable adaptive sizing and gzip, with up to 32 transactions per group.
Fixed waits up to 100 ms; adaptive uses that cap with a 250 ms target.

One local run, measuring from just before journal intake through publication
and journal acknowledgement. Bytes count new Moto S3 payloads including
metadata, excluding bootstrap. Each case checked transaction order, an empty
backlog, snapshot count and every final row via DuckDB.

| Keys | Mode | Commits | Objects | Bytes | p95 ms | Over 250 ms / 96 |
|---|---|---:|---:|---:|---:|---:|
| Hot | Original | 96 | 384 | 14,744,707 | 2,970.7 | 92 |
| Hot | Fixed | 12 | 52 | 735,313 | 224.3 | 0 |
| Hot | Adaptive | 13 | 56 | 753,817 | 217.4 | 0 |
| Uniform | Original | 96 | 384 | 14,666,787 | 2,964.6 | 92 |
| Uniform | Fixed | 7 | 99 | 5,142,672 | 594.2 | 92 |
| Uniform | Adaptive | 12 | 124 | 5,706,300 | 260.1 | 13 |

Adaptive traded additional writes for lower uniform-update latency, but
missed the target at p95. The original comparison includes changing the batch
limit; compare fixed with adaptive to isolate the timing policy. These are
synthetic MySQL-shaped events through PostgreSQL, not live Debezium capture,
AWS measurements, a sustained load test or a latency guarantee.

## Wide-table scale and recovery check

From `cloud`, run `.venv/bin/python scale_check.py` with the local debug
writer and the integration prerequisites above. For a short recovery smoke
test append `--rows 10000 --seconds 8`. Peak writer RSS requires Linux `/proc`.

The default run seeded 1,000,000 orders and 10,000 ledger rows (24 columns
each) in 55.68 s. Synthetic MySQL-shaped transactions updated both tables at
8 tx/s for 60 s. Seven of every eight targeted 100 hot keys; the eighth drew
from all orders. The adaptive writer used gzip, adaptive sizing, a 32-transaction
limit, a 100 ms window cap and a 250 ms freshness target.

After 120 acknowledgements the test killed the writer between table commits
and paused publication for two seconds while intake continued. The pinned
reader retained the prior common frontier, replay reproduced the interrupted
group, and DuckDB matched every final value in both tables. Pending fragments
fell from 84 after the pause to 12 at 30.41 s and 8 at 45.68 s. The first
observed empty journal was 45.02 s after fault injection, 0.27 s after the
last arrival, not during sustained intake.

One local PostgreSQL/Moto run: 480 transactions in 234 groups over 60.14 s,
1,962 new objects (96,354,828 Parquet bytes and 13,997,720 metadata bytes,
excluding seed). Intake-to-ack latency including the fault was 367.8 ms p50
and 1,001.6 ms p95; 400/480 exceeded 250 ms. Sampled native peak RSS was
162,728 KiB during seed and 130,072 KiB during streaming. The Python fixture
peaked at 1,059,412 KiB including Moto and verification. This tests recovery
and correctness at one offered rate, not maximum throughput, a comparison
against the original writer, live capture or AWS performance.

### Release throughput without fault injection

From the repository root, with the local prerequisites above:

```sh
cargo build --offline --locked --release --bin ice1-v3 -j 3
export ICE1_V3_BIN="$PWD/target/release/ice1-v3"
cd cloud
for rate in 8 32 100 200 240 300; do
    .venv/bin/python scale_check.py --no-fault --seconds 16 --rate "$rate" || break
done
```

Each run reseeded the two wide tables above. All six drained the journal and
matched DuckDB against the full model. Acknowledged rate includes drain time;
pending counts transactions not acknowledged at the final arrival, including
in-flight work. Latency starts just before journal intake.

| Offered tx/s | Ack tx/s | p95 ms | Pending | Drain s |
|---:|---:|---:|---:|---:|
| 8 | 7.98 | 199.7 | 1 | 0.16 |
| 32 | 31.83 | 223.0 | 3 | 0.12 |
| 100 | 99.49 | 249.3 | 16 | 0.09 |
| 200 | 198.48 | 446.7 | 44 | 0.13 |
| 240 | 228.09 | 1,180.5 | 222 | 0.84 |
| 300 | 231.93 | 4,623.2 | 1,213 | 4.70 |

At 8 tx/s metadata took 3.642 of 6.408 publication seconds. At 300 tx/s
the row/Parquet rewrite path took 14.507 of 20.214 seconds, uploads 2.902,
metadata 1.765 and SQL catalog publication 0.051. Stage timers exclude some
overhead such as IPC; metadata includes manifest planning and cold-merge reads.
The high-load runs suggest roughly 230 tx/s locally, but only rates through
100 tx/s met 250 ms at p95. These short PostgreSQL/Moto trials do not establish
sustained capacity or AWS performance.

### Decoded reuse and parallel encoding

The preceding sweep predates this optimization. During each table rewrite the
writer retains the final two-file window and up to four earlier windows within
an additional estimated 48 MiB decoded-row budget (not an RSS cap). It rereads
other windows after ordered mutation validation. Two independent replacement
files can be encoded concurrently; manifest additions stay in original order.

Rerunning the same local release command at 200 and 300 tx/s gave:

| Offered tx/s | Ack tx/s before → after | p95 ms before → after | Rewrite s before → after | Peak writer MiB before → after |
|---:|---:|---:|---:|---:|
| 200 | 198.48 → 198.29 | 446.7 → 254.1 | 9.873 → 6.759 | 115 → 161 |
| 300 | 231.93 → 297.58 | 4,623.2 → 882.0 | 14.507 → 9.852 | 116 → 158 |

Both runs drained and passed full DuckDB readback. At 300 tx/s drain time
fell from 4.70 to 0.13 s with identical Parquet bytes (556,229,771). Neither
run met the 250 ms p95 target. These two short trials do not locate the new
throughput ceiling. The separate 10,000-row, eight-second fault check also
passed, with an empty journal 2.15 s after fault injection.

### Backlog-aware batching and smaller hot ranges

Using the release setup above, run `scale_check.py --no-fault --seconds 9
--rate 400 --batch-limit 128` and repeat at 500. Nine seconds keeps both
traces below 4,900 transactions. The first two configurations below used
the preceding 1,024-row split threshold; the current threshold is 512.
The 32 and 128 limits both use a 250 ms target and 100 ms window cap.

| Offered tx/s | Batch cap | Split threshold | Ack tx/s | p95 ms | Drain s | Objects |
|---:|---:|---:|---:|---:|---:|---:|
| 400 | 32 | 1,024 | 286.87 | 3,453.9 | 3.55 | 1,738 |
| 400 | 128 | 1,024 | 378.74 | 911.9 | 0.51 | 911 |
| 400 | 128 | 512 | 378.30 | 912.8 | 0.52 | 953 |
| 500 | 32 | 1,024 | 296.11 | 5,990.8 | 6.20 | 2,176 |
| 500 | 128 | 1,024 | 385.87 | 2,717.5 | 2.66 | 1,141 |
| 500 | 128 | 512 | 387.36 | 2,681.2 | 2.62 | 1,202 |

All six local runs drained and matched DuckDB. Larger groups provided most
of the gain. Smaller ranges cut Parquet bytes by less than 1% versus larger
groups alone while adding about 5% more objects. Neither rate met the target
or demonstrated sustained capacity. A separate 800-transaction crash test
with a 128 cap verified replay, the pinned frontier and both final tables.

### Longer release trace: before the intake fix

From `cloud` with the release binary selected as above, run
`.venv/bin/python scale_check.py --no-fault --seconds 90 --rate 300 --batch-limit 128`.
No-fault runs allow 30,000 total transactions; the journal still enforces
its 20,000 pending-fragment limit. Duration and rate define the schedule,
not a hard stop. The serial producer finishes all scheduled transactions.

One local run **did not sustain 300 tx/s**. The 27,000 transactions took
145.01 s to submit and 145.12 s to acknowledge (186.05 tx/s, 1,113 groups).
Interval acknowledgements fell from 298 tx/s at 15 s to 144 at 90 s and
95 in the last interval. Only 40 fragments were pending at 90.53 s; the
producer fell behind schedule, so this does not establish writer capacity.
The 261.1 ms p95 starts at actual intake and excludes schedule slippage.

Writer RSS samples were 132 MiB at 15 s, 152 MiB at 90 s and 165 MiB at
completion (184 MiB peak). Sampled per-group metadata grew from 73,792 to
231,208 bytes; cumulative metadata matched the object inventory at
160,553,250 bytes. The journal drained and DuckDB matched all 1,010,000 rows.
These samples do not establish a long-term memory bound.

### Journal profile and follow-up release trace

From `cloud`, run `.venv/bin/python intake_profile.py` with the disposable
PostgreSQL fixture. It seeds history in batches, runs ANALYZE, times 320
single-transaction receives per depth, and advances a simulated consumer
every 32 transactions. No Iceberg publication is involved. One extra call
per depth is rolled back after collecting nested `auto_explain` plans.
Use `.venv/bin/python backlog_check.py` to test the cap, replay and sequence gaps.

At 27,000 prior transactions the old inbox guard filtered 109,284 rows in a
sequential scan. The new guard probes the latest sequence for this generation
and still checks the exact pending count when sequence gaps could matter.
The local plan used a backward index scan. Median receive time fell from
5.955 to 0.170 ms. Existing databases need the updated `ice1_ingest_v1`
definition from `cloud/intake.sql`; changing the worker alone does not replace it.

Repeating the 90-second command above after the change submitted 27,000
transactions in 90.02 s and acknowledged them in 90.20 s (299.32 tx/s).
All six interval rates were between 298 and 302 tx/s. The journal drained,
DuckDB matched all 1,010,000 rows, and metadata inventory matched 83,903,771
bytes over 729 groups. Writer peak RSS was 172 MiB. At the restored input
rate p95 was 285.6 ms; 3,312 transactions exceeded 250 ms. This is a local
PostgreSQL/Moto run, not a long-duration or live AWS qualification.

## Measuring write amplification

Successful worker publications log `logical_bytes` (one compact UTF-8 JSON
image per event: before for deletes, after otherwise), `parquet_write_bytes`,
`parquet_files_written`, `parquet_read_bytes` (cache misses only), and
`metadata_write_bytes` (Avro manifests, lists and table JSON). The subset
`table_metadata_write_bytes` counts just the encoded table JSON; do not add
it to the metadata total. `write_amplification`
is Parquet bytes written divided by logical bytes, or null without images.
For a longer interval divide summed byte counts, not the average of ratios.
Include metadata in the numerator to measure all output object payloads.
These are not source log bytes, HTTP transfer costs or request counts. Partial
replay counts only pending tables; unsuccessful attempts aren't included.

After building the debug writer, run `uv run --frozen python amplification_check.py`
from `cloud` with the local integration prerequisites. Each case starts with
a cold writer cache after seeding, replays the same seeded random updates,
checks the new object sizes against Moto S3 and verifies every row with DuckDB.
Override `--rows` and `--updates` to vary the workload.

Local example: 100,000 two-integer rows, 32 point updates (927 logical bytes).
Each initial file came from one synthetic publication. Bootstrap writes are
excluded, but bootstrap metadata history affects subsequent commits.

| Initial rows/file | Updates/publication | Parquet files written | Parquet bytes | Metadata bytes | Parquet amplification |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 1 | 32 | 357,636 | 2,785,064 | 385.8× |
| 1,000 | 32 | 27 | 301,621 | 85,340 | 325.4× |
| 10,000 | 1 | 32 | 3,472,543 | 772,281 | 3,746.0× |
| 10,000 | 32 | 9 | 977,641 | 16,150 | 1,054.6× |

Batching reduced metadata writes in both layouts. Smaller files reduced bytes
rewritten here but required more objects. This measures writer payloads, not
reader performance, capture latency or AWS cost.

### Adaptive file sizing

Set `"adaptive_sizing": true` alongside `keys` and `fields` in a table's
`ICE1_SCHEMAS` entry at initialization. Off by default. Only single-column
`int` and `text` keys with range pruning are eligible. Snapshot ingestion and
explicit offline compaction keep their existing layout rules.

* A range splits into two sorted halves on its third sparse rewrite within
  five table snapshots. Sparse means 1 to 25% of the surviving row count in
  distinct changed keys, including deletes. The usual threshold is over
  512 rows; files over 8 MiB can split from 128 rows. Two recent sequence
  numbers live in the Parquet footer, not a separate state store. Splits
  and dense changes reset this history.
* Every eighth streaming snapshot can combine one adjacent pair whose files
  are at least 32 sequence numbers old, totaling at most 8,192 rows and
  8 MiB compressed input. Unknown or overlapping bounds disable merging.
  No current change can be inside the combined range. This work runs within
  the normal conditional commit, not on idle tables or in a separate writer.
  It costs extra reads and staged bytes on that publication. Worker logs
  report `hot_splits` and `cold_merges` per publication.

Run `uv run --frozen python amplification_check.py --compare-sizing --metadata-codec gzip`
from `cloud`. The local comparison starts with 100,000 rows in ten files and
replays 32 individual updates per case. The hot trace targets 100 keys.
With adaptive sizing, hot Parquet output fell from 3,518,129 to 789,636 bytes
(four splits); uniform output was nearly unchanged at 3,472,543 versus
3,469,452 bytes (two splits). More files can increase read request counts.
This is not an AWS cost or query latency benchmark.

### Optional table metadata compression

Set `metadata_codec` to `gzip` alongside `keys` and `fields` in a table's
`ICE1_SCHEMAS` entry before initialization. The default is `none`. The writer
uses the persisted `write.metadata.compression-codec` property thereafter;
changing the environment does not migrate existing tables. Gzip changes only
the table JSON (`.gz.metadata.json`), not Parquet, Avro, snapshot retention,
or the number of catalog commits. Use a compatible writer and cleanup tool
for the entire retained history. Test your readers before enabling it.

Repeat the benchmark above with `--metadata-codec none` and `--metadata-codec gzip`.
In a paired local run with the same 100,000 rows and 32 updates, total metadata
payloads (including Avro) were:

| Initial rows/file | Updates/publication | Plain bytes | Gzip bytes | Reduction |
|---:|---:|---:|---:|---:|
| 1,000 | 1 | 2,786,816 | 937,283 | 66% |
| 1,000 | 32 | 85,361 | 33,438 | 61% |
| 10,000 | 1 | 774,165 | 314,027 | 59% |
| 10,000 | 32 | 16,186 | 10,006 | 38% |

Parquet bytes were unchanged. In the first case table JSON alone fell from
2,238,287 to 388,748 bytes. This saves storage and transfer bytes, not the
CPU or memory needed to build the full history. Local DuckDB and PyIceberg
checks do not qualify Athena or live Glue.

## Batched publication and consistent joins

Set `ICE1_BATCH_TRANSACTIONS=32` on the worker to combine up to 32 already
available transactions in journal order. The range is 1–128. The default
of 1 preserves the sandbox audit's one-sequence-per-transaction assumption.
By default there is no wait. With a limit above one, set `ICE1_BATCH_WINDOW_MS`
(0–10000) to wait for additional transactions after the first complete one
drains the available pages. This is a fixed window capped by the remaining
poll timeout, not a delay per transaction. Full batches return immediately.
Snapshot chunks and interrupted group replay never use the window. A group
stops at a complete transaction before exceeding 10,000 changes or the
16 MiB assembly budget measured in compact JSON bytes. Test representative keys before increasing the limit.

For **adaptive batching**, set `ICE1_BATCH_TARGET_MS` (1–60000) in addition
to a positive window and transaction limit above one. Zero (default) retains
fixed-window behavior. For example, a limit of 32, window of 100 ms and target
of 250 ms let the writer wait up to 100 ms for more complete transactions.
When the journal runs dry it samples the oldest pending fragment's age once
and subtracts that age and a recent publication-time estimate from the target.
It never intentionally waits beyond the remaining budget. An idle writer
starts with at most 5 ms. Groups with multiple transactions or closely spaced
commits grow the window faster when Parquet amplification is at least 10×.
Isolated commits shrink it. Full batches and overdue groups add no wait.

For backlog-aware group sizes set `ICE1_BATCH_TRANSACTIONS=128` with the
adaptive settings above. For limits over 32, the worker samples journal age
before assembly. It normally collects up to 32 transactions. At half the
target age it drains up to 64 and at the target up to 128, without waiting
for extra arrivals. The configured maximum and native staging limits still
apply. Replay uses the recorded boundary even after a configuration change.
Fixed-window workers and limits of 32 or less retain their prior behavior.

`batch_budget_ms` logs the selected extra wait allowance (not elapsed time);
`batch_reserve_ms` is the updated estimate for the next group, including
journal acknowledgement. Timing feedback resets on restart and never enters
the receipt digest. The target is a scheduling goal from journal intake, not
an end-to-end latency guarantee: source capture, incomplete transactions,
backlog, slow catalog commits and retries can still delay visibility.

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
