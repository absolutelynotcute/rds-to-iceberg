# Local feature comparison

Initial inventory of [upstream at 35f66b1](https://github.com/memiiso/debezium-server-iceberg/tree/35f66b10ce6e084ab93a6f1eeb4355418d6dad73). The full source, tests, examples and documentation audit remains open. Local tests cover this implementation only. No upstream differential suite has run.

| Upstream area | Local implementation and evidence | Gap |
|---|---|---|
| Change consumer and batch wait | External JSON over stdin or HTTP and serialized transaction handoff, src/bridge.rs, tests/live.py --transactions | No embedded engine or adaptive source polling |
| Table mapper and projection | event.rs and rules.rs, mixed_table_rules_and_filtered_retries | Fixed cdc namespace and escaped source path |
| JSON and Struct converters | input.rs and sink.rs, scalar_evolution_readback | Projected keyed field names checked, no Connect logical, nested, variant or geospatial mapping |
| Append and delta writers | sink.rs and publish.rs, tests/interop.py | Unpartitioned v2 only, Parquet and equality deletes. No deletion vectors or configurable partition-by. |
| RetainLastBatchDeduplicator | Arrival order in sink.rs, keyed_changes_and_replay | No timestamp/op policy. Upstream retains first key encounter order and propagates isNewKey. Rust orders surviving mutations by last occurrence. |
| MultiTableTransaction | SQLite schema, pointer and receipt transaction, tests/crash_recovery.py | Plain HTTP can split source transactions. The opt-in stream adapter requires complete serialized transaction controls. |
| Offset backing store and schema history | Ordered transaction ledger, tests/source_positions.py and external offsets in tests/live.py | No Debezium offset backing store or Iceberg schema history service. The live adapter persists transaction coordinates while Debezium retains resume offsets. |
| Events consumer, deployment examples and Python runner | Standalone Rust executable | No verified equivalents |


## Configuration differences from IcebergConfig

- `upsert-keep-deletes` defaults to true upstream. The local writer keeps hard deletes by default and supports per-rule `keep_deletes` for keyed tables with complete images. DuckDB checks retained delete rows, moves and reuse in tests/interop.py.
- `upsert-op-field`, `upsert-dedup-column` and `deduplicator` are not interchangeable with the fixed envelope op and arrival order used here.
- Exact source tuples and per-rule projections replace destination regular expressions, case conversion, prefixes and configurable namespaces. The local namespace is cdc.
- `allow-field-addition` is effectively always enabled for compatible inferred fields. Source required flags, Connect defaults, identifier field annotations, nested variants, geometry CRS and SRID policy are unsupported.
- The Rust binary owns a local SQLite catalog and filesystem. Alternate catalog implementations, write formats, partitioned delta writers and format-v3 deletion vectors remain outside tested behavior.
- Local compaction and metadata expiration are verified by tests/compaction.py. No claim about equivalence to an upstream maintenance implementation follows from these tests.
