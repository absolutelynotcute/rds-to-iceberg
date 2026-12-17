# Reconciling an ordered delivery

Pause the producer. Preserve the original HTTP body, delivery number, configuration, connector state and warehouse. If SQLite needs hot journal recovery after a crash, start the normal writer with delivery isolated and the expected UUID, then stop it cleanly. Never remove a journal by hand.

With the writer stopped, provide the original body as a JSON file and the original routing options after the subcommand.

```sh
ice1 --warehouse /var/lib/ice1/warehouse --warehouse-id "$WAREHOUSE_ID" reconcile 42 delivery.json --key id
```

The command verifies SQLite, receipt continuity, retained Iceberg files and the warehouse identity before using the writer's receipt digest rules. It does not write to the warehouse. Pass `--table-rules` and `--unavailable-placeholder` when applicable. The body limit is 64 MiB.

- `delivery.committed=true` means the receipt matches this delivery under the configured projection and mutation rules. A receipt is not a byte-for-byte copy of the HTTP body.
- `delivery.committed=false` means this is the next expected delivery and no receipt exists. Retry the same delivery number and body after restoring a healthy writer.
- A gap, conflicting digest, damaged file, missing identity or configuration mismatch fails the command. Preserve the evidence and investigate before resuming. Never advance the producer on a failed check.

The result covers the local ordered ledger only. For an unordered producer without receipts, use independent source reconciliation. See README.md for stopped backup and restore.
