"""Local two-table writer scale test with timed intake and a partial-commit crash."""

import argparse
import math
import random
import resource
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from check import fixture, pub
from combined_check import inventory
from journal import Journal
from load_check import native_peak_kib
from pipeline import AdaptiveWindow, group_delivery
from qualify import GEN, NAMES, OWNER, emit, interrupt, require

FIELDS = {"id": "int", "version": "int", "label": "text"}
FIELDS.update({f"v{i}": "int" for i in range(21)})


def image(key, version):
    return {
        "id": key,
        "version": version,
        "label": f"account-{key:08d}-{version}",
        **{f"v{i}": (key * (17 + i) + version) % 100003 for i in range(21)},
    }


def verify(reader, tables, sizes, expected, sequence):
    frontier, scans = pub.consistent_scans(tables, GEN)
    require(frontier == sequence, "wrong final frontier")
    for name, table in tables.items():
        result = reader.execute(
            "SELECT * FROM iceberg_scan(?, snapshot_from_id=?) ORDER BY id",
            [table.metadata_location, scans[name].snapshot_id],
        )
        require([d[0] for d in result.description] == list(FIELDS), "wrong schema")
        for start in range(0, sizes[name], 2048):
            model = [
                tuple(image(key, expected[name].get(key, 0)).values())
                for key in range(start, min(start + 2048, sizes[name]))
            ]
            require(result.fetchmany(2048) == model, f"{name}: mismatch from {start}")
        require(result.fetchone() is None, "unexpected additional rows")
        emit(verified=name, rows=sizes[name], columns=len(FIELDS))


def run(s3, cat, reader, args):
    cat.create_namespace("cdc")
    sizes = {"orders": args.rows, "ledger": 10000}
    routes = {name: f"cdc.{name}" for name in NAMES}
    journal = Journal(cat.engine, GEN, {name: ["id"] for name in NAMES})
    journal.bind(OWNER, routes, "mysql", GEN, initialize=True)
    for dest in routes.values():
        pub.initialize(
            cat,
            dest,
            GEN,
            OWNER,
            fields=FIELDS,
            metadata_codec="gzip",
            adaptive_sizing=True,
        )

    def load():
        return {name: cat.load_table(dest) for name, dest in routes.items()}

    tables = load()
    sequence = 0
    seed_start = time.monotonic()
    for name, size in sizes.items():
        for start in range(0, size, 10000):
            sequence += 1
            stop = min(start + 10000, size)
            events = [
                {"op": "r", "source": {"table": name}, "after": image(k, 0)}
                for k in range(start, stop)
            ]
            pub.publish_group(
                tables,
                OWNER,
                {
                    "generation": GEN,
                    "sequence": sequence,
                    "cursor": 0,
                    "snapshot": "complete"
                    if name == "ledger" and stop == size
                    else "partial",
                    "events": events,
                },
            )
            if stop % 100000 == 0 or stop == size:
                emit(
                    seed=name,
                    rows=stop,
                    elapsed_s=round(time.monotonic() - seed_start, 2),
                )
    seed_peak = native_peak_kib(cat)
    cat._ice1_writer.close()
    before = inventory(s3, "tables/")
    rng = random.Random(42)
    trace = [
        rng.randrange(args.rows if i % 8 == 0 else 100)
        for i in range(args.seconds * args.rate)
    ]
    arrivals = []
    completed = []
    expected = {name: {} for name in NAMES}
    for tx, key in enumerate(trace, 1):
        for name in NAMES:
            expected[name][key % sizes[name]] = tx
    controller = AdaptiveWindow(250, 100)
    started = time.monotonic()

    def produce():
        for i, key in enumerate(trace):
            time.sleep(max(0, started + i / args.rate - time.monotonic()))
            tx = str(i + 1)
            rows = [
                {
                    "source": {"table": name, "connector": "mysql"},
                    "op": "u",
                    "transaction": {"id": tx, "total_order": pos},
                    "after": image(key % sizes[name], i + 1),
                }
                for pos, name in enumerate(NAMES, 1)
            ]
            arrivals.append(time.monotonic())
            journal.receive(
                {"status": "BEGIN", "id": tx},
                *rows,
                {"status": "END", "id": tx, "event_count": 2},
            )

    fault = None
    caught_up = None
    peak = groups = max_pending = 0
    largest_group = 0
    stages = dict.fromkeys(("rewrite_us", "metadata_us", "upload_us", "catalog_us"), 0)
    publish_s = 0.0
    next_report = started + 15
    last_report = started
    last_count = metadata_bytes = 0
    with ThreadPoolExecutor(max_workers=1) as pool:
        producer = pool.submit(produce)
        while len(completed) < len(trace):
            batch = group_delivery(
                journal,
                tables,
                False,
                args.batch_limit,
                window_ms=100,
                adaptive=controller,
            )
            if not batch:
                producer.result()
                raise AssertionError("journal stalled")
            count = len(batch["events"]) // 2
            largest_group = max(largest_group, count)
            ids = [e["transaction"]["id"] for e in batch["events"]]
            require(
                ids == [str(len(completed) + 1 + i // 2) for i in range(count * 2)],
                "transaction gap",
            )
            if (
                not args.no_fault
                and fault is None
                and len(completed) >= len(trace) // 4
            ):
                fault = time.monotonic()
                peak = native_peak_kib(cat)
                interrupt(cat, tables, batch, "orders")
                time.sleep(2)
                tables = load()
                require(
                    [int(t.properties["ice1.sequence"]) for t in tables.values()]
                    == [sequence + 1, sequence],
                    "missed partial commit",
                )
                require(
                    pub.consistent_scans(tables, GEN)[0] == sequence,
                    "partial group visible to pinned reader",
                )
                pending = journal.lag()["pending_fragments"]
                max_pending = max(max_pending, pending)
                emit(fault="after orders", pending_fragments=pending)
                controller = AdaptiveWindow(250, 100)
                replay = group_delivery(journal, tables, False, 32, adaptive=controller)
                require(replay == batch, "changed replay boundary")
                batch = replay
            start = time.monotonic()
            metrics = pub.publish_group(tables, OWNER, batch)
            publish_s += time.monotonic() - start
            metadata_bytes += metrics["metadata_write_bytes"]
            for key in stages:
                stages[key] += metrics.get(key, 0)
            journal.advance(batch["cursor"])
            done = time.monotonic()
            controller.observe(
                count, (done - start) * 1000, metrics["write_amplification"]
            )
            sequence += 1
            groups += 1
            completed.extend([done] * count)
            lag = journal.lag()
            max_pending = max(max_pending, lag["pending_fragments"])
            if fault and caught_up is None and not lag["pending_fragments"]:
                caught_up = done - fault
            if done >= next_report or len(completed) == len(trace):
                status = Path(f"/proc/{cat._ice1_writer.child.pid}/status")
                rss = (
                    next(
                        (
                            int(line.split()[1])
                            for line in status.read_text().splitlines()
                            if line.startswith("VmRSS:")
                        ),
                        None,
                    )
                    if status.exists()
                    else None
                )
                emit(
                    elapsed_s=round(done - started, 2),
                    acknowledged=len(completed),
                    interval_tx_s=round(
                        (len(completed) - last_count) / (done - last_report), 2
                    ),
                    writer_rss_kib=rss,
                    groups=groups,
                    cumulative_metadata_bytes=metadata_bytes,
                    group_metadata_bytes=metrics["metadata_write_bytes"],
                    **lag,
                )
                last_count, last_report = len(completed), done
                next_report = done + 15
        producer.result()
    if not args.no_fault:
        require(fault is not None and caught_up is not None, "recovery not exercised")
    require(journal.lag()["pending_fragments"] == 0, "backlog remains")
    peak = max(peak, native_peak_kib(cat))
    writes = inventory(s3, "tables/") - before
    if args.no_fault:
        require(
            metadata_bytes == writes["metadata_bytes"], "metadata inventory mismatch"
        )
    require(writes["objects"] > 0, "missing object inventory")
    latencies = sorted((b - a) * 1000 for a, b in zip(arrivals, completed, strict=True))
    verify(reader, load(), sizes, expected, sequence)
    emit(
        transactions=len(trace),
        groups=groups,
        batch_limit=args.batch_limit,
        largest_group=largest_group,
        rate=args.rate,
        input_s=round(arrivals[-1] - started, 2),
        elapsed_s=round(completed[-1] - started, 2),
        drain_s=round(completed[-1] - arrivals[-1], 2),
        fault_to_empty_s=round(caught_up, 2) if caught_up is not None else None,
        acknowledged_per_s=round(len(trace) / (completed[-1] - started), 2),
        pending_at_last_arrival=sum(t > arrivals[-1] for t in completed),
        publish_s=round(publish_s, 3),
        stage_s={k.removesuffix("_us"): round(v / 1e6, 3) for k, v in stages.items()},
        max_sampled_pending_fragments=max_pending,
        p50_ms=round(latencies[math.ceil(len(trace) * 0.50) - 1], 1),
        p95_ms=round(latencies[math.ceil(len(trace) * 0.95) - 1], 1),
        over_250_ms=sum(ms > 250 for ms in latencies),
        seed_peak_kib=seed_peak,
        writer_peak_kib=peak,
        fixture_peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        **writes,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1000000)
    parser.add_argument("--rate", type=int, default=8)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--batch-limit", type=int, default=32)
    parser.add_argument(
        "--no-fault", action="store_true", help="measure uninterrupted throughput"
    )
    args = parser.parse_args()
    max_transactions = 30000 if args.no_fault else 4900
    if not (
        10000 <= args.rows <= 1000000
        and 2 <= args.batch_limit <= 128
        and 1 <= args.rate <= 500
        and 8 <= args.seconds <= 600
        and 64 <= args.rate * args.seconds <= max_transactions
    ):
        parser.error(
            f"expected 10k–1M rows, batch limit 2–128, 1–500 tx/s, 8–600 seconds and 64–{max_transactions} transactions"
        )
    with fixture() as resources:
        run(*resources, args)
