# Local CDC roadmap

## P0 — Integrity

- [x] Reject detectable incomplete keyed replacements before retain-last. Check restart, receipt reuse, explicit null and independent readback.
- [x] Validate the Iceberg private pool at connect and checkout. Exercise two unsafe connections.
- [x] Persist a keyed source field-name contract for omitted and null-only fields. Verify against projected schema-enabled envelopes.
- [x] Stage schema changes with data publication. Crash after each pointer update and compare all visible schemas with the precommit model.
- [x] Reconcile uncertain ordered HTTP deliveries by receipt, UUID, routing policy and file verification.
- [x] Exercise real ENOSPC on an isolated tmpfs and read-only mount restart between writes.
- [ ] Test live read-only remount and power interruption on disposable storage. Do not interrupt the shared development host.

## P1 — Source capture

- [x] Pin local PostgreSQL and MySQL environments and Debezium artifacts. Compare snapshots and streaming DML/DDL with direct SQL at committed boundaries.
- [x] Kill capture before HTTP acknowledgement, observe redelivery, interrupt WAL/binlog connections, restore and resume both sources. Verify fixture SQL detects a dropped slot and purged binlog.
- [x] Persist trusted producer partition, transaction identity, commit position and predecessor with ordered publication. Test synthetic partial, stale and conflicting batches, restart, rotation and corruption.
- [x] Connect serial Debezium transaction messages to the source ledger on PostgreSQL and MySQL. Verify staging before publication, lost acknowledgements, connection loss and stopped restoration.
- [x] Exercise the read-only server identity and position guard with both intact and deliberately removed source history.
- [x] Gate an optional foreground startup command on offline verification and source history checks. Test the launch decision with simulated client responses.
- [ ] Validate the deployed supervisor and database clients end to end, test concurrent snapshot writes and failover, handle large snapshots and GTID sources, and test capture interruption midway through the snapshot.

## P2 through P6

- [ ] Finish the pinned upstream audit and run differential fixtures for each supported feature.
- [x] Verify configurable retained and hard deletes, key moves, key reuse and additive scalar evolution with independent readers.
- [ ] Verify exact decimal, unsigned, temporal and nested types, partition transforms and partition evolution.
- [x] Compact small tables, materialize equality deletes, rewrite manifests and expire snapshots under the writer lock. Check retained and current rows after interruption.
- [ ] Implement safe physical orphan cleanup, retention scheduling, bounded receipt storage and larger-table maintenance.
- [x] Exercise bearer-protected HTTP endpoints and stopped backups with live source catch-up.
- [x] Test bearer-authenticated relay delivery and expose pending inbox messages and bytes.
- [ ] Test authenticated production deployment and source backlog alerts.
- [x] Measure short ordered mixed loads at 50,000 and 250,000 events. Investigate the latency and output growth in PERFORMANCE.md.
- [x] Verify local overload accounting, idempotent retries and final rows with twelve concurrent clients for 60 seconds.
- [ ] Measure sustained overload and 24-hour stability on representative hardware. Obtain peak workload for the 2× capacity gate.
- [x] Build optimized binary, verify checksums, generate dependency inventories and test upgrade from a pre-atomic-schema local binary.
- [x] Run dependency audit, resolve SQLite and RSA findings, build and test a non-root container and exercise transient user service restart using credentials.
- [ ] Run hosted CI and installed system service lifecycle tests. Address chrono and paste maintenance warnings. Exercise additional upgrade versions and rollback.
