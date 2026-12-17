"""Compare identical serial and grouped bursts using PostgreSQL and local Moto S3."""

import json
import time
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import patch

from moto.s3.responses import S3Response

from check import fixture, pub
from journal import Journal
from pipeline import group_delivery


def run(cat, reader, limit, pg):
    gen = f"test{limit}_{int(pg)}"
    names = ("orders", "ledger")
    journal = Journal(cat.engine, gen, {n: ["id"] for n in names})
    routes = {n: f"cdc.{gen}_{n}" for n in names}
    journal.bind("a", routes, "postgresql" if pg else "mysql", gen, initialize=True)
    for dest in routes.values():
        pub.initialize(cat, dest, gen, "a")

    def load():
        return {n: cat.load_table(dest) for n, dest in routes.items()}

    def row(i, pos):
        source = {
            "table": names[pos],
            "connector": "postgresql" if pg else "mysql",
            "snapshot": "last" if pos else "first",
            "txId": i,
            "lsn": i * 10,
        }
        return {
            "source": source,
            "op": "u" if i else "r",
            "transaction": {"id": f"{i}:{i * 10}", "total_order": pos + 1},
            "after": {"id": 1, "amount": i if pos else 100 - i},
        }

    def receive(i, finish=True):
        txid = f"{i}:{i * 10}"
        journal.receive({"status": "BEGIN", "id": txid})
        for pos in range(2):
            journal.receive(row(i, pos))
        if finish:
            journal.receive({"status": "END", "id": txid, "event_count": 2})

    def read(tables):
        _, scans = pub.consistent_scans(tables, gen)
        independent = [
            reader.execute(
                "SELECT amount FROM iceberg_scan(?, snapshot_from_id = ?)",
                [tables[n].metadata_location, scans[n].snapshot_id],
            ).fetchone()[0]
            for n in names
        ]
        actual = [scans[n].to_arrow().to_pylist()[0]["amount"] for n in names]
        assert actual == independent
        return actual

    tables = load()
    for pos in range(2):
        journal.receive(row(0, pos))

    def ready():
        return group_delivery(journal, tables, pg, limit, 0)

    pub.publish_group(tables, "a", ready())
    for i in range(1, 13):
        receive(i)
    receive(13, False)
    start = time.monotonic()
    commits = 0
    writes = []
    put = S3Response.put_object

    def count_put(request):
        writes.append(request.parse_key_name())
        return put(request)

    with patch.object(S3Response, "put_object", count_put):
        while batch := ready():
            pub.publish_group(tables, "a", batch)
            commits += 2
    assert len(writes) == 4 * commits, writes
    elapsed = time.monotonic() - start
    assert commits == (24 if limit == 1 else 2)
    assert read(load()) == [88, 12]
    print(
        f"limit={limit} commits={commits} puts={len(writes)} seconds={elapsed:.3f}",
        flush=True,
    )
    if limit == 1:
        return
    journal.receive({"status": "END", "id": "13:130", "event_count": 2})
    receive(14)
    batch = ready()
    assert len(batch["transactions"]) == 2
    original = pub.v3.accept

    def crash(*args, **kwargs):
        original(*args, **kwargs)
        raise InterruptedError

    with patch.object(pub.v3, "accept", crash):
        try:
            pub.publish_group(tables, "a", batch)
        except InterruptedError:
            pass
        else:
            raise AssertionError
    tables = load()
    assert [t.properties["ice1.sequence"] for t in tables.values()] == ["3", "2"]
    assert read(tables) == [88, 12]
    receive(15)
    journal = Journal(cat.engine, gen, journal.keys)
    journal.bind("a", routes, "postgresql" if pg else "mysql", gen)
    replay = group_delivery(journal, tables, pg, 1, 0)
    assert replay == batch

    bad = deepcopy(replay)
    bad["events"][-1]["after"]["amount"] = 999
    try:
        pub.publish_group(tables, "a", bad)
    except ValueError as exc:
        assert "conflicting delivery" in str(exc)
    else:
        raise AssertionError("accepted conflicting retry")
    assert read(load()) == [88, 12]
    pub.publish_group(tables, "a", replay)
    assert read(load()) == [86, 14]
    pub.publish_group(tables, "a", ready())
    assert read(load()) == [85, 15]
    print("PASS pinned read and restart with changed limit and additional writes")

    # Overlap intake and publication. Check every cursor against both readers.
    journal.published = int(tables["orders"].properties["ice1.cursor"])
    count = 1024

    def produce():
        for i in range(16, 16 + count):
            receive(i)

    began = time.monotonic()
    last = 15
    groups = 0
    with ThreadPoolExecutor(max_workers=1) as pool:
        producer = pool.submit(produce)
        while last < 15 + count:
            batch = group_delivery(journal, tables, pg, limit, 5)
            if batch is None:
                producer.result()
                raise AssertionError("publication stalled")
            ids = (
                [r[0] for r in batch["transactions"]]
                if "transactions" in batch
                else [batch["transaction"]]
            )
            assert 1 <= len(ids) <= limit
            assert ids == [
                f"{i}:{i * 10}" for i in range(last + 1, last + 1 + len(ids))
            ]
            pub.publish_group(tables, "a", batch)
            journal.published = batch["cursor"]
            last += len(ids)
            groups += 1
            assert read(load()) == [100 - last, last]
        producer.result()
    assert journal.lag()["pending_fragments"] == 0
    print(
        f"PASS concurrent limit={limit} groups={groups} tx/s={count / (time.monotonic() - began):.1f}",
        flush=True,
    )


def check_limits(cat):
    """Exercise native group limits over actual IPC without writing a large table."""
    table = SimpleNamespace(
        catalog=cat, properties={"ice1.generation": "limits", "ice1.sequence": "1"}
    )

    def assemble(counts):
        fragments = []
        for tx, count in enumerate(counts):
            fragments.append({"status": "BEGIN", "id": str(tx)})
            fragments.extend(
                {
                    "source": {"connector": "mysql", "table": "orders"},
                    "op": "d",
                    "transaction": {"id": str(tx), "total_order": i + 1},
                    "before": {"id": i},
                }
                for i in range(count)
            )
            fragments.append({"status": "END", "id": str(tx), "event_count": count})

        def page(cursor):
            return [
                (i + 1, json.dumps(fragments[i]))
                for i in range(cursor, min(cursor + 32, len(fragments)))
            ]

        return group_delivery(
            SimpleNamespace(generation="limits", page=page),
            {"orders": table},
            False,
            128,
            0,
        )

    full = assemble([6000, 4000, 1])
    assert (
        len(full["transactions"]) == 2
        and full["cursor"] == 10004
        and len(full["events"]) == 10000
    )
    try:
        assemble([10001])
    except ValueError:
        pass
    else:
        raise AssertionError("oversized transaction was split")
    assert assemble([1])["cursor"] == 3
    print(
        "PASS 10,000-row boundary, oversized transaction rejection and worker restart"
    )


if __name__ == "__main__":
    with fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        run(cat, reader, 1, False)
        run(cat, reader, 32, False)
        run(cat, reader, 128, False)
        run(cat, reader, 32, True)
        run(cat, reader, 128, True)
        check_limits(cat)
