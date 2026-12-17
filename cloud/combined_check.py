"""Timed JDBC-shaped journal replay. Run via scripts/combined-check.sh."""

import argparse
import json
import math
import random
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from check import fixture, pub
from journal import Journal
from pipeline import group_delivery


def inventory(s3, prefix):
    # Independent of writer telemetry: the original binary has no byte counters.
    counts = Counter()
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket="ice1-test", Prefix=prefix
    ):
        for obj in page.get("Contents", []):
            counts["objects"] += 1
            field = (
                "parquet_bytes" if obj["Key"].endswith(".parquet") else "metadata_bytes"
            )
            counts[field] += obj["Size"]
    return counts


def run(s3, cat, reader, mode, workload, bursts):
    gen = f"test_{workload}"
    dest = f"cdc.{gen}"
    journal = Journal(cat.engine, gen, {"orders": ["id"]})
    journal.bind("a", {"orders": dest}, "mysql", gen, initialize=True)
    options = {}
    batching = {}
    controller = None
    if mode != "original":
        options = {"metadata_codec": "gzip", "adaptive_sizing": True}
        batching = {"window_ms": 100}
        if mode == "adaptive":
            from pipeline import AdaptiveWindow

            controller = AdaptiveWindow(250, 100)
            batching["adaptive"] = controller
    pub.initialize(cat, dest, gen, "a", **options)
    table = cat.load_table(dest)
    tables = {"orders": table}
    rng = random.Random(42)
    expected = [rng.randrange(1_000_000) for _ in range(100_000)]
    for start in range(0, len(expected), 10000):
        events = [
            {
                "source": {"table": "orders"},
                "op": "r",
                "after": {"id": k, "amount": expected[k]},
            }
            for k in range(start, start + 10000)
        ]
        # Seed identical files directly; streaming starts at the empty journal.
        pub.publish_group(
            tables,
            "a",
            {
                "generation": gen,
                "sequence": start // 10000 + 1,
                "cursor": 0,
                "snapshot": "complete",
                "events": events,
            },
        )
    prefix = table.location().split("/", 3)[3] + "/"
    before = inventory(s3, prefix)
    cat._ice1_writer.close()
    pub.v3.native(cat)
    keys = [
        rng.randrange(100 if workload == "hot" else len(expected))
        for _ in range(8 * bursts)
    ]
    arrival = []
    acknowledged = []
    counters = Counter()
    began = time.monotonic()

    def produce():
        for i, key in enumerate(keys):
            scheduled = began + (i // 8) * 0.180 + (i % 8) * 0.004
            time.sleep(max(0, scheduled - time.monotonic()))
            tx = str(i + 1)
            arrival.append(time.monotonic())
            journal.receive(
                {"status": "BEGIN", "id": tx},
                {
                    "source": {"connector": "mysql", "table": "orders"},
                    "op": "u",
                    "transaction": {"id": tx, "total_order": 1},
                    "after": {"id": key, "amount": 1_000_000 + i},
                },
                {"status": "END", "id": tx, "event_count": 1},
            )

    with ThreadPoolExecutor(max_workers=1) as pool:
        producer = pool.submit(produce)
        while len(acknowledged) < len(keys):
            batch = group_delivery(
                journal, tables, False, 1 if mode == "original" else 32, **batching
            )
            if batch is None:
                producer.result()
                raise AssertionError("stalled publication")
            first = len(acknowledged)
            count = len(batch["events"])
            assert [e["transaction"]["id"] for e in batch["events"]] == [
                str(i + 1) for i in range(first, first + count)
            ]
            start = time.monotonic()
            metrics = pub.publish_group(tables, "a", batch)
            journal.advance(batch["cursor"])
            done = time.monotonic()
            acknowledged.extend([done] * count)
            counters["commits"] += 1
            if metrics:
                counters["hot_splits"] += metrics["hot_splits"]
                counters["cold_merges"] += metrics["cold_merges"]
            if controller:
                controller.observe(
                    count, (done - start) * 1000, metrics["write_amplification"]
                )
        producer.result()
    assert journal.lag()["pending_fragments"] == 0
    assert len(acknowledged) == len(keys)
    for i, key in enumerate(keys):
        expected[key] = 1_000_000 + i
    current = cat.load_table(dest)
    assert len(current.metadata.snapshots) == 10 + counters["commits"]
    result = reader.execute(
        "SELECT id, amount FROM iceberg_scan(?) ORDER BY id",
        [current.metadata_location],
    )
    assert result.fetchall() == list(enumerate(expected))
    writes = inventory(s3, prefix) - before
    latency = sorted(
        (end - start) * 1000 for start, end in zip(arrival, acknowledged, strict=True)
    )
    print(
        json.dumps(
            {
                "mode": mode,
                "workload": workload,
                "transactions": len(keys),
                **counters,
                **writes,
                "total_bytes": writes["parquet_bytes"] + writes["metadata_bytes"],
                "elapsed_ms": round((acknowledged[-1] - began) * 1000),
                "p50_ms": round(latency[math.ceil(len(keys) * 0.50) - 1], 1),
                "p95_ms": round(latency[math.ceil(len(keys) * 0.95) - 1], 1),
                "over_250_ms": sum(ms > 250 for ms in latency),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["original", "fixed", "adaptive"])
    parser.add_argument("--bursts", type=int, default=12)
    args = parser.parse_args()
    if not 1 <= args.bursts <= 100:
        parser.error("choose 1–100 bursts")
    with fixture() as resources:
        resources[1].create_namespace("cdc")
        for workload in ("hot", "uniform"):
            run(*resources, args.mode, workload, args.bursts)
