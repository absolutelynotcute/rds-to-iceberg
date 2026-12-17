# Delivery boundaries

| Input | What commits together | Resumption requirement |
|---|---|---|
| Stdin | Each bounded batch | External record of what committed. Repeating input can append duplicates. |
| Plain HTTP, including the default Debezium Server fixture | One request | Debezium owns source offsets. Redelivery can create duplicate history and stale overwrites. |
| HTTP with Idempotency-Key | The request and receipt | Reuse the same ID and equivalent changes. Distinct IDs do not enforce source order. |
| Ordered HTTP | The request, receipt and global delivery number | A durable producer must retry the same consecutive number. |
| [Serial Debezium stream](DEBEZIUM_STREAM.md) | HTTP 202 stages fragments in SQLite. The final response follows publication of the transaction or snapshot and its ledger entry. | One trusted producer, preserved inbox, Debezium offsets and history. |
| Ordered HTTP with source checkpoints | One declared streaming transaction, partition boundary, receipt and global number | A trusted producer must supply complete transaction and offset metadata and retain unacknowledged deliveries. |

Publication covers all included tables, schema changes and digests via SQLite. A reader resolving pointers in separate transactions can see different catalog versions. Retained files and committed table pointers are different things. A successful fsync cannot by itself validate the underlying device.

## Producer-supplied transaction mode

Use a fresh warehouse. Supply `--ordered --source-checkpoints` at initialization and every writer or maintenance startup, plus the same rules and keys. This mode does not accept bare envelopes or snapshots. Debezium Server's ordinary HTTP sink does not produce this protocol. For individual Debezium messages use the separate --debezium-stream adapter.

Example first HTTP request with `Idempotency-Key: 1` and JSON body

```json
{
  "checkpoint": {
    "partition": "shop",
    "transaction_id": "42:9001",
    "event_count": 1,
    "previous_sequence": 0,
    "offset": {"connector": "postgresql", "lsn": 9001}
  },
  "events": [
    {
      "source": {"name": "shop", "connector": "postgresql", "db": "sales", "schema": "public", "table": "orders"},
      "transaction": {"id": "42:9001", "total_order": 1},
      "op": "c",
      "after": {"id": 7, "amount": 15}
    }
  ]
}
```

Partition is the stable source.name. Use a different identity for every independent log. Transaction IDs must be unique for that partition. The array must contain exactly the declared event count in total_order from 1, before sink filtering. Only c/u/d events qualify. A request must fit the configured HTTP limit. Do not split a transaction. previous_sequence refers to that partition's most recent **global** delivery number, initially zero. The HTTP key itself increments globally across all partitions. Identical delivery retries are checked before advancing the position.

Supply a strictly increasing positive signed 64-bit PostgreSQL commit LSN, or a MySQL coordinate such as `{"connector":"mysql","file":"binlog.000017","pos":814,"gtid":"uuid:42"}`. File prefixes must stay fixed. Ordering compares the numeric suffix then the position. GTID is optional opaque metadata. There is no GTID-set comparison or failover negotiation. The emitter must provide the actual committed boundary. The server cannot detect a producer that misstates the count, omits an entire transaction, fabricates a later position or resets a database log.

The offline checkpoint command reports latest per-partition positions. Verification checks the receipt-bound boundary checksum and sequence chain. Preserve this ledger and the producer's unacknowledged data. Use [reconciliation](RECOVERY.md) after an uncertain commit. On missing history stop capture, preserve the warehouse and offsets, and arrange a new consistent snapshot into an isolated warehouse. Never recreate a slot, reset offsets or skip a missing binlog automatically.

The tests in tests/source_positions.py exercise synthetic producer transactions. tests/live.py --transactions tests real WAL and binlog capture through the serial adapter. The ordinary producer-supplied checkpoint format remains a separate protocol. Neither establishes end-to-end exactly-once delivery.
