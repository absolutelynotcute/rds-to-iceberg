# AWS integration results

## 17 December 2026 · Native Iceberg v3 publication

**Passed and cleaned up.** The run took 53 minutes 45 seconds. The
controller verified teardown at 04:27:08 UTC. A second inventory at
04:27:22 UTC found zero residual resources. The planning estimate was
USD 2.802 against a USD 5 budget. Actual charges remain unverified.

We ran Debezium Embedded Engine, a PostgreSQL journal and the Rust writer
against private managed sources in us-west-2. DuckDB followed Glue pointers
to S3. All four final metadata files declared format version 3. Each
`orders` table contained 39 snapshots and each `ledger` table contained 37.
Unchanged tables can reuse a snapshot while advancing their receipt.

| Observation | RDS MySQL 8.4.13 | Aurora PostgreSQL 17.11 |
|---|---:|---:|
| Instance | db.t4g.micro | db.t4g.medium |
| Source and DuckDB comparisons matched | 14/14 | 14/14 |
| Publication receipts per table | 39 | 39 |
| Invalid retries rejected | 4 | 4 |
| Restart after observing the partial commit | 13.03 s | 13.04 s |
| Journal stop, offline changes and recovery | 46.56 s | 46.58 s |
| Four clients, 12 commits and four rollbacks | 0.220 s | 0.147 s |
| Additional time for both tables to catch up | 4.448 s | 5.125 s |

[Source and reader digests](deploy/sandbox/results-v3-2026-12-17.json)
matched at seven checkpoints per source across two tables. The eight
intermediate edge cases also agreed across both engines. The storage
probe checked duplicate replay and rejected a stale Glue update. The
deliberate interruption exposed checkpoint 4 for orders and 3 for ledger
on each engine. After replay, both tables reached 4. Direct joins of
the latest tables can observe a partial transaction.

Compared with the previous run below, burst catch-up was about 10.5×
faster on MySQL and 9.1× faster on Aurora. Recovery after the forced
interruption took longer on both engines. This was one short burst per
engine, with one transaction per publication. The measurements include
polling and network delays. Multiple implementation details changed, so
the difference cannot be attributed to the file format alone. Metadata
preparation now precedes both commits. Those timestamps cannot measure
the visible gap between catalog updates.

## Earlier implementation · 17 December 2026

The controller completed in 57 minutes 31 seconds. Both the controller
and an independent inventory check confirmed zero residual resources.
The four-hour planning allowance was USD 2.802 against USD 5. Actual billing
was unavailable at teardown.

Both sources passed all 14 DuckDB table checks in us-west-2. All eight
intermediate two-table checks agreed across engines too. The deliberate
pause showed the new orders and the previous ledger. A consumer joining
the two latest snapshots can see half a transaction. The tests did not
observe missing or duplicate committed transfers after recovery.

| Observation | MySQL 8.4.13, db.t4g.micro | Aurora PostgreSQL 17.11, db.t4g.medium |
|---|---:|---:|
| Restart after observing partial commit | 8.83 s | 8.86 s |
| Journal kill, source writes, restart and catch-up | 46.60 s | 52.47 s |
| Four client sessions, 12 commits and four rollbacks | 0.215 s | 0.153 s |
| Additional time until both Iceberg tables caught up | 46.672 s | 46.634 s |
| Median interval between completed transfers | 3.824 s | 3.870 s |
| Median gap between table metadata timestamps during transfers | 1.717 s | 1.732 s |
| Receipts per table | 39 | 39 |
| Invalid retries rejected | 4 | 4 |

Each client transferred one unit between two shared rows four times,
rolling back one attempt. The runner verified the expected net transfer
of 12 units, checked full rows and audited the committed metadata chain.
The journal test stopped both workers before killing PostgreSQL, then
reused its volume. Storage loss and in-flight journal failure remain open.

[Redacted results](deploy/sandbox/results-2026-12-17.json) include each
typed digest and all 11 consecutive intervals from sequences 28–39.
Each interval uses the later of the two Iceberg metadata timestamps.
The deliberate pause at sequence 4 includes the DuckDB reads and is
excluded from these intervals. These timestamps approximate publication.
Reader polling and network calls contribute to measured catch-up time.

The consistent spacing on both engines makes publication a priority for
profiling. Measure catalog and S3 operations separately, then compare
bounded groups of complete transactions against the current serial path.
Retain per-transaction retry identities. Consumers requiring consistent
joins need a shared committed snapshot pair. This single short burst
cannot establish steady-state throughput or isolate the cost of Glue.

## 16 December 2026 • initial integration

Both private sources replicated into S3 Iceberg tables in us-west-2.
**Final teardown verified.** The backup controller reported no remaining
resources at 17:36:35 UTC. Independent inventory at 22:30 UTC also returned
empty. Both cleanup paths were enabled, so this run cannot establish
whether Lambda alone would have removed every resource. See the [sandbox guide](deploy/sandbox/README.md) for recovery and independent cleanup instructions.

| Managed gate | RDS MySQL 8.4.13 | Aurora PostgreSQL 17.11 |
|---|---|---|
| Single writer, encrypted storage, verified TLS and runtime identity | Passed, db.t4g.micro, 20 GiB gp3 | Passed, db.t4g.medium |
| Concurrent snapshot and two-table DML | Passed | Passed |
| Writer crash between commits and recovery | Passed, 17.19 s | Passed, 17.17 s |
| Container replacement and key reuse during downtime | Passed, 46.57 s | Passed, 48.74 s |
| Nullable column and subsequent DML | Passed after correcting test | Passed |
| Eight transaction cases, forced capture stop and backlog | Passed on fresh rerun | Passed |
| Final DuckDB readback of both tables | Passed | Passed |
| Commit history, stale owner and conflicting retry | Passed, 27 receipts/table | Passed, 27 receipts/table |
| Athena per-engine comparison | Untested | Untested |
| Final database deletion and inventory | Passed | Passed |

The table reports the fresh MySQL rerun and Aurora. All ten DuckDB
comparisons and eight paired edge checks produced identical counts and
digests across engines. See [redacted evidence](deploy/sandbox/results-2026-12-16.json).

Timings include the remote operation through journal catch-up and exclude
the subsequent DuckDB scan. These are single observations. The initial
snapshot covered 1,002 orders and one ledger row. Final counts were 1,003
and one. At each main checkpoint DuckDB used the exact Iceberg metadata
location from Glue and compared typed, ordered rows via SHA-256 against
source SQL. Intermediate edge checks used PyIceberg and direct row equality.

The tests covered rollback, signed integer limits, repeated updates,
NULL transitions, delete and reinsert, transient rows, savepoint rollback,
a 256-row update and a primary key change. After killing the capture
container, the fixture attempted two invalid writes, committed overlapping
transactions in reverse start order, updated one key ten times and committed
a 1,004-row transaction across both tables. Fresh capture recovered from
the external PostgreSQL journal. An additional MySQL write and restoration
explain the two extra receipts on the first managed generation.

Sequence 4 appeared once in each table's committed metadata history.
The two update timestamps were 7,495 ms apart for MySQL and 7,568 ms
for Aurora. This estimates the window of partial visibility.
The two tables commit independently. Every table rejected a stale owner and a conflicting
same-sequence payload. The separate Glue probe rejected a stale in-flight
commit after ownership transfer and ignored a duplicate after a lost reply.
Athena probe 7c6766d2-ab36-4a03-8cf9-2d2517c6fbdf scanned 224 bytes.
DuckDB replaced Athena for managed source comparisons by user preference.

CloudWatch one-minute samples through 09:53 UTC showed peak Aurora
OldestReplicationSlotLag of 210,976 bytes and MySQL BinLogDiskUsage of
105,428 bytes. The latter measures storage. Peak end-to-end CDC lag was
not instrumented. No failover, throughput certification or long soak was run.

The first sandbox was verified clean twice. The extended sandbox's
scheduled canary passed and Lambda expiry was verified armed for 17:19 UTC
on 16 December. Teardown finished 17 minutes after expiry. Estimated spend including
allowances is USD 3.44 against USD 5. Actual billing is pending.

## Local validation

The original suite passed 32 checks. The expanded rehearsal passed
sequences 3, 4, 5, 6, 14 and 27 for both engines with independent DuckDB
readback. All 19 offline sandbox tests passed. CloudFormation lint covers
both reader modes. [Sandbox runbook](deploy/sandbox/README.md)
