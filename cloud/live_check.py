"""Exercise JDBC capture, lost acknowledgements and v3 publication with both real connectors."""

import hashlib
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import make_url

from guard import Guard
from journal import Journal
from pipeline import group_delivery

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from contextlib import contextmanager

from live import SHA256, configure, source

from check import fixture, pub


@contextmanager
def capture(server, work):
    with (
        (work / "capture.log").open("a") as log,
        subprocess.Popen(
            ["java", "-Xmx384m", "-cp", f"{server}:{server}/lib/*", "IceCapture"],
            cwd=work,
            stdout=log,
            stderr=log,
        ) as proc,
    ):
        try:
            yield proc
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()


def jdbc(config, pg, generation, identity, owner="first"):
    url = make_url(os.environ["ICE1_SQL_URI"])
    props = config / "application.properties"
    lines = [
        line
        for line in props.read_text().splitlines()
        if not line.startswith(
            (
                "debezium.sink.",
                "debezium.source.offset.storage",
                "debezium.source.schema.history.internal",
            )
        )
    ]
    stores = {"offset.storage": "offset.JdbcOffsetBackingStore"}
    if not pg:
        stores["schema.history.internal"] = "history.JdbcSchemaHistory"
    for store, impl in stores.items():
        prefix = "debezium.source." + store
        lines.extend(
            [
                f"{prefix}=io.debezium.storage.jdbc.{impl}",
                f"{prefix}.jdbc.connection.url=jdbc:postgresql://{url.host}:{url.port}/{url.database}",
                f"{prefix}.jdbc.connection.user={url.username}",
                f"{prefix}.jdbc.connection.password={url.password}",
                f"{prefix}.jdbc.table.name={'pg' if pg else 'my'}_{store.split('.')[0]}",
            ]
        )
    lines.extend(
        [
            f"ice1.generation={generation}",
            f"ice1.server={identity}",
            f"ice1.owner={owner}",
        ]
    )
    props.write_text("\n".join(lines) + "\n")


def run(server, work, pg, cat, reader):
    db = "postgresql" if pg else "mysql"
    mode = "jdbc"
    name = f"cdc.{db}_{mode}"
    work.mkdir()
    with source(pg) as (port, password, sql, generation):
        pub.initialize(cat, name, generation, "a")
        journal = Journal(cat.engine, generation, {"orders": ["id"]})
        routes = {"orders": name}
        journal.bind("a", routes, db, generation, initialize=True)
        uri = (
            f"postgresql+psycopg2://postgres:{password}@127.0.0.1:{port}/postgres"
            if pg
            else f"mysql+pymysql://root:{password}@127.0.0.1:{port}/shop"
        )
        guard = Guard(uri, db, generation, local=True)
        guard.check(journal)
        sql(
            "INSERT INTO orders VALUES "
            + ",".join(f"({i},{i})" for i in range(3, 1001))
        )
        jdbc(
            configure(work, pg, port, password, 0, True),
            pg,
            generation,
            generation,
            "a",
        )
        table = cat.load_table(name)

        def consume(proc, expected):
            batch = group_delivery(journal, {"orders": table}, pg, timeout=60)
            assert batch and len(batch["events"]) == expected, (
                proc.poll(),
                journal.lag(),
            )
            pub.publish_group({"orders": table}, "a", batch)
            assert (
                table.metadata.format_version == 3
                and table.metadata.next_row_id >= 1000
            )
            assert table.current_snapshot().first_row_id is not None
            journal.advance(batch["cursor"])
            guard.check(journal)
            actual = reader.execute(
                "SELECT id,amount FROM iceberg_scan(?) ORDER BY id",
                [table.metadata_location],
            ).fetchall()
            assert actual == [
                tuple(map(int, line.split("|" if pg else "\t")))
                for line in sql("SELECT id,amount FROM orders ORDER BY id").splitlines()
            ]

        with capture(server, work) as proc:
            consume(proc, 1000)
            time.sleep(2)
            start = time.monotonic()
            sql("UPDATE orders SET amount=amount+1")
            with cat.engine.connect() as conn:
                while not conn.execute(
                    text(
                        "SELECT 1 FROM ice1_fragments WHERE generation=:g AND seq>:n AND body->>'status'='END'"
                    ),
                    {"g": generation, "n": journal.published},
                ).first():
                    assert time.monotonic() - start < 60 and proc.poll() is None, (
                        proc.poll(),
                        journal.lag(),
                    )
                    time.sleep(0.01)
            print(
                db,
                mode,
                "1000 changes through END (ms)",
                round((time.monotonic() - start) * 1000),
                flush=True,
            )
            consume(proc, 1000)
            time.sleep(2)
        (work / "armed").touch()
        with capture(server, work) as victim:
            time.sleep(4)
            sql("UPDATE orders SET amount=16 WHERE id=1")
            assert victim.wait(timeout=35) == 71
            consume(victim, 1)
        (work / "armed").unlink()
        sql("UPDATE orders SET amount=17 WHERE id=1")
        with capture(server, work) as proc:
            consume(proc, 1)
            assert journal.lag()["pending_fragments"] == 0
            assert (work / "retried").exists(), "committed END was not replayed"
            print("PASS", db, mode, "snapshot, update, restart, DuckDB", flush=True)


if __name__ == "__main__":
    archive = Path(sys.argv[1]).resolve()
    with archive.open("rb") as stream:
        assert hashlib.file_digest(stream, "sha256").hexdigest() == SHA256
    with tempfile.TemporaryDirectory() as tmp, fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        subprocess.run(["tar", "xzf", archive, "-C", tmp], check=True)
        server = Path(tmp) / "debezium-server"
        java = Path(__file__).resolve().parents[1] / "deploy/capture/IceCapture.java"
        # Instrument only the disposable test build, after JDBC commit and before markProcessed.
        src = java.read_text().replace(
            "write(db,input,mapper.writeValueAsString(chunk));",
            """
            write(db,input,mapper.writeValueAsString(chunk));
            for (var event : chunk) {
                if ("END".equals(event.path("status").asText())) {
                    Path receipt = Path.of("committed");
                    String id = event.path("id").asText();
                    if (Files.exists(Path.of("armed")) && event.path("event_count").asInt() == 1) {
                        Files.writeString(receipt,id);
                        Runtime.getRuntime().halt(71);
                    }
                    if (Files.exists(receipt) && id.equals(Files.readString(receipt))) {
                        Files.createFile(Path.of("retried"));
                    }
                }
            }
        """,
        )
        assert "halt(71)" in src
        java = Path(tmp) / "IceCapture.java"
        java.write_text(src)
        subprocess.run(
            ["javac", "-proc:none", "-cp", f"{server}/lib/*", "-d", server, java],
            check=True,
        )
        for pg in (True, False):
            run(server, Path(tmp) / str(pg), pg, cat, reader)
