"""Count object reads across warm publication, process loss and failed commits."""

import argparse
import statistics
import time

from pyiceberg.exceptions import CommitFailedException

from check import fixture, pub
from lineage_check import lineage


def run():
    with fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        name = "cdc.cache"
        pub.initialize(cat, name, "cache", "a")
        table = cat.load_table(name)

        def publish(seq, events, target=table):
            batch = {"generation": "cache", "sequence": seq, "events": events}
            pub.publish(target, "a", batch)
            return cat._ice1_writer.reads

        def update(n):
            return [{"op": "u", "after": {"id": 1, "amount": n}}]

        publish(1, [{"op": "r", "after": {"id": k, "amount": 0}} for k in (1, 2, 3)])
        original = cat._ice1_writer.child
        assert publish(2, update(2)) == 0
        assert cat._ice1_writer.child is original
        stale = cat.load_table(name)
        original.kill()
        original.wait(timeout=5)
        cold = publish(3, update(3))
        assert cold == 3 and cat._ice1_writer.parquet_reads == 1, cold
        assert cat._ice1_writer.child is not original
        try:
            publish(3, update(333), stale)
        except CommitFailedException:
            pass
        else:
            raise AssertionError("stale worker committed")
        assert publish(4, update(4)) == 0
        assert lineage(table) == {1: (0, 4), 2: (1, 1), 3: (2, 1)}
        assert reader.execute(
            "SELECT * FROM iceberg_scan(?) ORDER BY id", [table.metadata_location]
        ).fetchall() == [(1, 4), (2, 0), (3, 0)]
        before = table.metadata_location
        for bad in [
            [{"op": "d", "before": {"id": 42}}],
            [{"op": "c", "after": {"id": 1, "amount": 99}}],
            [{"op": "u", "before": {"id": 2}, "after": {"id": 3, "amount": 10}}],
            [{"op": "u", "after": {"id": None, "amount": 99}}],
            [*update(99), {"op": "d", "before": {"id": 42}}],
        ]:
            try:
                publish(5, bad)
            except ValueError:
                assert cat.load_table(name).metadata_location == before
            else:
                raise AssertionError("invalid group committed")
        publish(5, [{"op": "d", "before": {"id": i}} for i in (1, 2, 3)])
        assert reader.execute(
            "SELECT count(*) FROM iceberg_scan(?)", [table.metadata_location]
        ).fetchone() == (0,)
        publish(6, [{"op": "c", "after": {"id": 1, "amount": 6}}])
        assert lineage(table)[1][0] >= 12
        print(
            "PASS immutable input reads: 3 cold, 0 warm. Worker restart, stale CAS, rollback and key reuse verified."
        )


def benchmark():
    """Alternate process-cold and warm updates on the same 1,000-row table."""
    with fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        name = "cdc.rate"
        pub.initialize(cat, name, "rate", "a")
        table = cat.load_table(name)
        pub.publish(
            table,
            "a",
            {
                "sequence": 1,
                "generation": "rate",
                "events": [
                    {"op": "r", "after": {"id": i, "amount": 0}} for i in range(1000)
                ],
            },
        )
        results = {"cold": [], "warm": []}
        for n in range(2, 42):
            mode = "cold" if n % 2 == 0 else "warm"
            if mode == "cold":
                cat._ice1_writer.close()
            start = time.monotonic()
            pub.publish(
                table,
                "a",
                {
                    "sequence": n,
                    "generation": "rate",
                    "events": [{"op": "u", "after": {"id": 5, "amount": n}}],
                },
            )
            results[mode].append((time.monotonic() - start) * 1000)
            assert cat._ice1_writer.reads == (3 if mode == "cold" else 0)
        assert reader.execute(
            "select count(*),sum(amount) from iceberg_scan(?)",
            [table.metadata_location],
        ).fetchone() == (1000, 41)
        for mode, ms in results.items():
            print(
                mode,
                "p50 ms",
                round(statistics.median(ms), 2),
                "p95 ms",
                round(sorted(ms)[18], 2),
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--benchmark", action="store_true")
    if parser.parse_args().benchmark:
        benchmark()
    else:
        run()
