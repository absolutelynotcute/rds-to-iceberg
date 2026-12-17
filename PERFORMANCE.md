# Local performance evidence

On 2026-12-16, tests/mixed_load.py drove the optimized Linux build on an AMD Ryzen 5 9600X, 29 GiB reported RAM, and a shared local NVMe filesystem near capacity. The benchmark uses a fresh warehouse per run, a single ordered HTTP client and synchronous responses. Each request targets 500 keys. The first inserts all keys. Later requests rotate deletes over a fifth of the keys, recreate previously deleted keys and update the rest. Live rows contain an integer key, amount and Unicode string. There is no compaction during the test.

| Events | Requests | Events per second during requests | p50 ms | p95 ms | First ten mean ms | Last ten mean ms | Peak child RSS KiB | Writer CPU seconds | Output blocks | Verified bytes |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50,000 | 100 | 31,585 | 15.76 | 20.69 | 16.19 | 17.69 | 57,600 | 0.58 | 38,688 | 8,383,321 |
| 250,000 | 500 | 33,875 | 14.41 | 20.37 | 9.59 | 16.86 | 57,936 | 3.07 | 395,048 | 80,737,270 |

Both runs verified the receipt checkpoint and retained files. Independent DuckDB scans matched all 400 expected live rows. Throughput divides events by summed HTTP response times, excluding producer preparation, setup, shutdown and verification. RSS is the Linux child high-water mark through writer shutdown. Output blocks are from getrusage, not physical device counters. Verified bytes exclude unreferenced files and SQLite.

```sh
uv run tests/mixed_load.py target/ice1-release/ice1
uv run tests/mixed_load.py target/ice1-release/ice1 --batches 500
```

The 500-request run shows latency growth and disproportionate output. The writer copies previous manifest references into each new list. The contribution of that work versus shared host load and storage latency has not been isolated. This workload keeps the live key count nearly constant. It cannot establish behavior with a growing live table, wide rows, concurrent capture, sustained overload or representative production hardware. The 24-hour and 2× capacity gates remain open. Do not extrapolate these samples to size production.

## Local overload and stability

On 16 December 2026, tests/overload.py ran the 8a06003e release for 60.03 seconds. Twelve clients retried against two admission slots. Across 239 distinct deliveries of 256 keyed updates each, the server returned 94,504 HTTP 200 and 317,612 HTTP 503 responses. Retries count toward those totals. The overload counter matched the 503 count, with zero ingest errors and no requests left in flight. Snapshot counts, ledger verification and all 256 final rows passed. Peak child RSS was 57,916 KiB. Sampled RSS rose from 34,824,192 to 51,204,096 bytes. This short run cannot establish a memory bound.

A separate low-rate synthetic 24-hour test began at 06:50 UTC on 16 December with build 27c822fb. It exercises one boundary per minute, duplicate END messages and hourly independent reads. Results are pending. The host and workload still need comparison with the intended deployment.
