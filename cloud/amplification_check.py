"""Replay identical random point updates against independent local Iceberg layouts."""

import argparse
import json
import random
from collections import Counter

from check import fixture, pub


def inventory(s3, prefix):
    totals = Counter()
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket="ice1-test", Prefix=prefix
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                totals["parquet_files_written"] += 1
                totals["parquet_write_bytes"] += obj["Size"]
            else:
                totals["metadata_write_bytes"] += obj["Size"]
                if obj["Key"].endswith(".metadata.json"):
                    totals["table_metadata_write_bytes"] += obj["Size"]
    return totals


def measure(
    s3,
    cat,
    reader,
    initial,
    changes,
    file_rows,
    batch_size,
    codec,
    workload="uniform",
    adaptive=False,
):
    name = f"cdc.amp_{file_rows}_{batch_size}_{workload}_{int(adaptive)}"
    pub.initialize(
        cat, name, "amp", "owner", metadata_codec=codec, adaptive_sizing=adaptive
    )
    table = cat.load_table(name)
    seq = 0

    def publish(op, pairs):
        nonlocal seq
        seq += 1
        events = [
            {"source": {"table": "orders"}, "op": op, "after": {"id": k, "amount": v}}
            for k, v in pairs
        ]
        metrics = pub.publish_group(
            {"orders": table},
            "owner",
            {"generation": "amp", "sequence": seq, "events": events},
        )
        expected = sum(
            len(json.dumps(e["after"], separators=(",", ":")).encode()) for e in events
        )
        assert metrics["logical_bytes"] == expected
        assert metrics["write_amplification"] == round(
            metrics["parquet_write_bytes"] / expected, 3
        )
        return metrics

    for start in range(0, len(initial), file_rows):
        publish("r", enumerate(initial[start : start + file_rows], start))
    prefix = table.location().removeprefix("s3://ice1-test/") + "/"
    before = inventory(s3, prefix)
    assert (
        before["parquet_files_written"] == (len(initial) + file_rows - 1) // file_rows
    )
    cat._ice1_writer.close()  # Cold start each scenario; allow reuse between batches.
    totals = Counter()
    for start in range(0, len(changes), batch_size):
        metrics = publish("u", changes[start : start + batch_size])
        del metrics["write_amplification"]
        totals.update(metrics)
    actual = inventory(s3, prefix) - before
    for field in (
        "parquet_files_written",
        "parquet_write_bytes",
        "metadata_write_bytes",
        "table_metadata_write_bytes",
    ):
        assert totals[field] == actual[field] > 0, (field, totals, actual)
    assert totals["parquet_read_bytes"] > 0
    table = cat.load_table(name)
    assert table.metadata_location.endswith(".gz.metadata.json") == (codec == "gzip")
    assert len(table.metadata.snapshots) == seq
    expected = initial.copy()
    for key, amount in changes:
        expected[key] = amount
    result = reader.execute(
        "SELECT id, amount FROM iceberg_scan(?) ORDER BY id", [table.metadata_location]
    )
    for start in range(0, len(expected), 4096):
        assert result.fetchmany(4096) == list(
            enumerate(expected[start : start + 4096], start)
        )
    assert result.fetchone() is None
    print(
        json.dumps(
            {
                "rows": len(initial),
                "updates": len(changes),
                "file_rows": file_rows,
                "batch_size": batch_size,
                "metadata_codec": codec,
                "workload": workload,
                "adaptive_sizing": adaptive,
                **totals,
                "write_amplification": round(
                    totals["parquet_write_bytes"] / totals["logical_bytes"], 3
                ),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--updates", type=int, default=32)
    parser.add_argument("--metadata-codec", choices=("none", "gzip"), default="none")
    parser.add_argument(
        "--compare-sizing",
        action="store_true",
        help="compare fixed and adaptive 10k-row layouts with identical point updates",
    )
    args = parser.parse_args()
    if args.rows < 1 or not 2 <= args.updates <= 10000:
        parser.error("expected positive rows and 2–10000 updates")
    rng = random.Random(42)
    initial = [rng.randrange(1_000_000) for _ in range(args.rows)]
    changes = [(rng.randrange(args.rows), 1_000_000 + i) for i in range(args.updates)]
    with fixture() as resources:
        resources[1].create_namespace("cdc")
        if args.compare_sizing:
            hot = [(k % 100, value) for k, value in changes]
            for workload, trace in (("uniform", changes), ("hot", hot)):
                for adaptive in (False, True):
                    measure(
                        *resources,
                        initial,
                        trace,
                        10000,
                        1,
                        args.metadata_codec,
                        workload,
                        adaptive,
                    )
        else:
            for size in (1000, 10000):
                for batch in (1, args.updates):
                    measure(
                        *resources, initial, changes, size, batch, args.metadata_codec
                    )
