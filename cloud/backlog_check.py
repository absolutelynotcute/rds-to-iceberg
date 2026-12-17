"""Check the exact intake cap and measure insertion cost with a deep queue."""

import time

from sqlalchemy import text

from check import fixture
from journal import Journal


def run(engine):
    journal = Journal(engine, "bench", {})
    journal.bind("a", {}, "mysql", "bench", initialize=True)

    def insert(i):
        journal.receive({"status": "BEGIN", "id": str(i)})

    def measure(start):
        began = time.monotonic()
        for i in range(start, start + 300):
            insert(i)
        return round(1000 * (time.monotonic() - began), 1)

    empty = measure(0)
    with engine.begin() as db:
        db.execute(
            text("""INSERT INTO ice1_fragments(generation,identity,body)
                    SELECT 'bench','seed-' || i,'{}'::jsonb FROM generate_series(1,19400) i""")
        )
        db.execute(text("ANALYZE ice1_fragments"))
    deep = measure(300)
    assert journal.lag()["pending_fragments"] == 20000
    insert(599)
    try:
        insert(600)
    except BufferError:
        pass
    else:
        raise AssertionError("inbox cap bypassed")
    journal.advance(journal.page(0)[0][0])
    with engine.begin() as db:
        db.execute(
            text("""INSERT INTO ice1_fragments(generation,identity,body)
                    SELECT 'other',i::text,'{}'::jsonb FROM generate_series(1,100) i""")
        )
    journal.advance(journal.page(journal.published)[0][0])
    insert(600)
    insert(601)
    assert journal.lag()["pending_fragments"] == 20000
    print(
        f"300 inserts in ms: empty={empty} deep={deep}. PASS cap, replay, sequence gaps"
    )


if __name__ == "__main__":
    with fixture() as (_, cat, _):
        run(cat.engine)
