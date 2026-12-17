# Local operations

## Access

Use a dedicated non-root account, a private warehouse and a trusted local filesystem. The default server accepts unauthenticated loopback traffic. On a shared host require `--bearer-token-file /path/to/token`. Create a fresh file in a trusted private directory with `(umask 077; openssl rand -hex 32 > bearer)`. Store it outside the warehouse. The token must be exactly 64 hex characters with an optional trailing LF. Group and other permissions and final-component symlinks are refused. Restart to rotate it.

Every HTTP endpoint requires a single `Authorization: Bearer TOKEN` header when enabled. Keep the value out of shell arguments, diagnostics and source control. Configure the sender or a trusted local relay to provide the header. Use a TLS terminator with authentication and size limits for remote access. The sink does not serve TLS. Offline administration relies on filesystem permissions and the warehouse lock.

## Maintenance

Stop the source delivery process and writer. Take a verified backup. Use the original key, rules, ordered mode and warehouse ID. Obtain the destination name from `ice1 --warehouse "$ROOT" tables`. Example for ordered keyed state in Bash:

```bash
base=(ice1 --warehouse "$ROOT" --warehouse-id "$WAREHOUSE_ID" --ordered --key id)
"${base[@]}" --compact "$TABLE"
"${base[@]}" --compact "$TABLE" --apply-compaction
"${base[@]}" --expire-snapshots "$TABLE" --retain-last 20
"${base[@]}" --expire-snapshots "$TABLE" --retain-last 20 --apply-expiration
ice1 --warehouse "$ROOT" --warehouse-id "$WAREHOUSE_ID" verify
```

Review the first report of each pair before applying. Both operations acquire the writer lock, verify retained files and check the previous metadata pointer in SQLite. Neither operation advances delivery receipts. If interrupted, inspect the current snapshot and rerun the plan before applying again.

Compaction scans the current unpartitioned v2 table, applies equality deletes and writes new Parquet files targeting 128 MiB. It compares sorted SHA-256 row digests including nulls and duplicate counts against a scan of the staged snapshot. Both scans use the same Rust reader. Use an independent Iceberg reader to reconcile critical tables. The operation retains history. It skips fewer than two input files and refuses empty rewrites, position deletes, more than 4,096 live files, more than 256 MiB of input files or over one million physical data rows. These limits do not cap decompressed memory. Provide space for an additional full copy and processing overhead. Free-space checks cannot reserve disk capacity.

Expiration changes the snapshot list in current metadata. It requires a linear main branch with no other references. Review all consumers' time travel requirements before applying. No files or checksums are physically removed. Space is not reclaimed. Never manually delete old files based on the current snapshot alone.

## Packaging and upgrades

Build with `sh scripts/package.sh dist` using a new directory. Verify with `(cd dist && sha256sum -c SHA256SUMS)`. Retain a trusted copy of the checksums separately. The package includes Cargo.lock and Cargo dependency inventories. These inventories do not constitute a license audit.

The example `deploy/ice1.service` expects a dedicated ice1 user and group, an installed /usr/local/bin/ice1, a private /var/lib/ice1 directory, a root-only /etc/ice1/bearer file and a root-managed /etc/ice1/warehouse.env containing WAREHOUSE_ID. Initialize once under that service account with the same warehouse, ordered mode and key as the service, plus `--initialize`. Save the UUID before starting the unit. The service expects an ordered producer. The basic Debezium HTTP example does not supply ordered delivery IDs. For the separate stream adapter add --debezium-stream with the source prefix during both initialization and service startup. See DEBEZIUM_STREAM.md.

For an upgrade, stop delivery, stop the writer, record offsets, save connector history and back up the warehouse under the previous binary. Test against disposable fixtures first using `uv run tests/upgrade.py OLD_BINARY NEW_BINARY`. Verify the warehouse with the new binary and start with the pinned identity and `--verify-on-start`. Confirm the checkpoint, replay the last ordered delivery if applicable, reconcile with SQL and monitor readiness before resuming. To roll back, isolate writes and restore the coordinated pre-upgrade backup and producer state. Reconcile later transactions from retained source history. Do not assume an older binary understands newer invariants.

Dockerfile is a multi-stage build example. The runtime uses UID 10001 and needs a writable volume at the original absolute path. HTTP is loopback-only, so use a shared network namespace with the trusted producer. tests/container.sh exercised the built image with a read-only root and disposable writable tmpfs. tests/service.py used a transient systemd user unit with credentials, authenticated HTTP, restart and ordered replay. The installed system unit has not been exercised.
