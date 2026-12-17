"""Isolate journal intake with a simulated consumer and nested PostgreSQL plans."""

import json
import random
import time

from check import fixture
from journal import Journal
from scale_check import NAMES, image


def profile(engine):
    journal = Journal(engine, "profile", {name: ["id"] for name in NAMES})
    journal.bind(
        "a",
        {name: f"cdc.{name}" for name in NAMES},
        "mysql",
        "profile",
        initialize=True,
    )
    rng = random.Random(42)
    sequence = 0

    def transaction():
        nonlocal sequence
        key = rng.randrange(100 if sequence % 8 else 1000000)
        sequence += 1
        tx = str(sequence)
        return [
            {"status": "BEGIN", "id": tx},
            *[
                {
                    "source": {"table": name, "connector": "mysql"},
                    "op": "u",
                    "transaction": {"id": tx, "total_order": pos},
                    "after": image(key if name == "orders" else key % 10000, sequence),
                }
                for pos, name in enumerate(NAMES, 1)
            ],
            {"status": "END", "id": tx, "event_count": 2},
        ]

    def drain():
        # Fresh isolated generation; only acknowledge complete committed batches.
        while rows := journal.page(journal.published):
            assert json.loads(rows[-1][1])["status"] == "END"
            journal.advance(rows[-1][0])

    for history in (0, 5000, 15000, 27000):
        while sequence < history:
            n = min(125, history - sequence)
            events = [event for _ in range(n) for event in transaction()]
            added = journal.receive(*events)
            assert added == 4 * n
            drain()
        with engine.begin() as db:
            db.exec_driver_sql("ANALYZE ice1_fragments")
        timings = []
        for i in range(320):
            events = transaction()
            start = time.perf_counter()
            added = journal.receive(*events)
            timings.append((time.perf_counter() - start) * 1000)
            assert added == 4
            if i % 32 == 31:
                drain()
        assert journal.lag()["pending_fragments"] == 0
        timings.sort()
        print(
            f"history_tx={history} receive_ms median={timings[159]:.3f} p95={timings[303]:.3f}",
            flush=True,
        )
        # Roll back a single profiled call. Only print nested fragment scans,
        # never the full statement with its source payload.
        with engine.connect() as db:
            raw = db.connection.driver_connection
            with raw.cursor() as cursor:
                cursor.execute("LOAD 'auto_explain'")
                cursor.execute("SET LOCAL auto_explain.log_nested_statements = on")
                cursor.execute("SET LOCAL auto_explain.log_analyze = on")
                cursor.execute("SET LOCAL auto_explain.log_level = 'notice'")
                cursor.execute("SET LOCAL auto_explain.log_min_duration = 0")
                raw.notices.clear()
                cursor.execute(
                    "SELECT ice1_ingest_v1('profile','a','mysql','profile',%s::jsonb)",
                    (json.dumps(transaction()),),
                )
                plans = {
                    line.strip()
                    for msg in raw.notices
                    for line in msg.splitlines()
                    if ("Scan" in line and "ice1_fragments" in line)
                    or "Rows Removed by Filter" in line
                }
                assert plans, "no nested scan plans captured"
                print(*sorted(plans), sep="\n", flush=True)
            raw.rollback()
        sequence -= 1


if __name__ == "__main__":
    with fixture() as (_, cat, _):
        profile(cat.engine)
