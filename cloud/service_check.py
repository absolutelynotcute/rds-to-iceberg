"""Drive the real service process, including loss of scratch during a transaction."""

import json
import os
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from sqlalchemy import create_engine

from check import fixture, pub
from journal import Journal


@contextmanager
def worker(env):
    engine = create_engine(env["ICE1_JOURNAL_URI"], hide_parameters=True)
    routes = json.loads(env["ICE1_ROUTES"])
    journal = Journal(engine, env["ICE1_GENERATION"], {k: ["id"] for k in routes})
    journal.bind(
        env["ICE1_OWNER"], routes, env["ICE1_CONNECTOR"], env["ICE1_SERVER_ID"]
    )
    with (
        tempfile.TemporaryDirectory() as scratch,
        subprocess.Popen(
            [
                sys.executable,
                str(Path(__file__).with_name("service.py").resolve()),
                "serve",
            ],
            cwd=scratch,
            env=env,
            stdout=subprocess.PIPE,
            text=True,
        ) as proc,
    ):
        try:
            assert proc.stdout.readline().strip() == "writer ready"

            def send(event, reject=False):
                try:
                    journal.receive(event)
                except ValueError:
                    if not reject:
                        raise
                else:
                    assert not reject

            yield send
        finally:
            proc.kill()
            proc.wait(timeout=5)
            engine.dispose()


def run():
    with fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        routes = {"items": "cdc.items", "sales": "cdc.sales"}
        env = dict(
            os.environ,
            ICE1_ROUTES=json.dumps(routes),
            ICE1_SCHEMAS=json.dumps(
                {
                    k: {"keys": ["id"], "fields": {"id": "int", "amount": "int"}}
                    for k in routes
                }
            ),
            ICE1_GENERATION="test",
            ICE1_CONNECTOR="postgresql",
            ICE1_OWNER="a",
            ICE1_SERVER_ID="fixture",
            ICE1_BATCH_TRANSACTIONS="32",
            ICE1_BATCH_WINDOW_MS="50",
            ICE1_BATCH_TARGET_MS="200",
            ICE1_JOURNAL_URI=os.environ["ICE1_SQL_URI"],
        )
        subprocess.run(
            [sys.executable, str(Path(__file__).with_name("service.py")), "initialize"],
            check=True,
            env=env,
        )

        def check(seq, values):
            for _ in range(150):
                tables = [cat.load_table(t) for t in routes.values()]
                if all(int(t.properties["ice1.sequence"]) == seq for t in tables):
                    for table, value in zip(tables, values, strict=True):
                        rows = reader.execute(
                            "SELECT * FROM iceberg_scan(?)", [table.metadata_location]
                        ).fetchall()
                        assert rows == [(1, value)], rows
                    return
                time.sleep(0.1)
            raise TimeoutError("publication stalled")

        def row(name, amount, marker):
            return {
                "source": {
                    "connector": "postgresql",
                    "table": name,
                    "snapshot": marker,
                    "txId": 17,
                    "lsn": 45,
                },
                "op": "r",
                "after": {"id": 1, "amount": amount},
            }

        begin = {"status": "BEGIN", "id": "17:44"}
        change = dict(
            row("sales", 25, "false"),
            op="u",
            transaction={"id": "17:45", "total_order": 1},
        )
        end = {"status": "END", "id": "17:45", "event_count": 1}
        with worker(env) as send:
            send(row("items", 10, "first"))
            send(row("sales", 20, "last"))
            check(1, [10, 20])
            send(begin)
            send(change)
        with worker(env) as send:
            send(change)
            send(dict(change, after={"id": 1, "amount": 99}), reject=True)
            send(end)
            check(2, [10, 25])
            send(begin)
            send(change)
            send(end)
            check(2, [10, 25])
        journal = Journal(cat.engine, "test", {k: ["id"] for k in routes})
        journal.bind("a", routes, "postgresql", "fixture")
        frontier = int(cat.load_table("cdc.sales").properties["ice1.cursor"])
        assert journal.compact(frontier) == 0
        assert journal.compact(frontier, age_days=0) == 4
        assert journal.compact(frontier, age_days=0) == 0
        journal.receive(change)
        try:
            journal.receive(dict(change, after={"id": 1, "amount": 888}))
        except ValueError:
            pass
        else:
            raise AssertionError("conflicting compacted receipt accepted")
        print("PASS compacted receipt replay, conflict and retention boundary")
        # Restore both journal and SQL catalog while retaining immutable S3 files.
        cid = env["ICE1_TEST_CONTAINER"]
        subprocess.run(
            [
                "docker",
                "exec",
                cid,
                "sh",
                "-ec",
                "pg_dump -U postgres -Fc postgres -f /tmp/test.dump && createdb -U postgres recovered && pg_restore -U postgres --exit-on-error -d recovered /tmp/test.dump",
            ],
            check=True,
            timeout=60,
        )
        uri = env["ICE1_SQL_URI"].rsplit("/", 1)[0] + "/recovered"
        env.update(ICE1_JOURNAL_URI=uri, ICE1_SQL_URI=uri)
        os.environ["ICE1_SQL_URI"] = uri
        cat = pub.catalog()
        check(2, [10, 25])
        with worker(env) as old:
            subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).with_name("service.py")),
                    "takeover",
                    "--successor",
                    "b",
                ],
                env=env,
                check=True,
            )
            old({"status": "BEGIN", "id": "18:46"}, reject=True)
        env["ICE1_OWNER"] = "b"
        with worker(env) as send:
            send({"status": "BEGIN", "id": "18:46"})
            send(
                dict(
                    change,
                    source=dict(change["source"], txId=18, lsn=47),
                    transaction={"id": "18:47", "total_order": 1},
                    after={"id": 1, "amount": 29},
                )
            )
            send(dict(end, id="18:47"))
            check(3, [10, 29])
        print("PASS pg_dump restore, retired intake rejected and successor resumed")
        print(
            "PASS service restart between fragments, conflict rejection, two-table readback"
        )


if __name__ == "__main__":
    run()
