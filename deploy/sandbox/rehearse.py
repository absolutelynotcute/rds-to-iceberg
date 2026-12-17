"""Exercise the sandbox sequence without credentials, using disposable local databases."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

import audit
import exercise

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "cloud"))
from check import fixture
from container_check import configure, jdbc, source, start, task


@contextmanager
def writer(env, root, crash=False):
    args = [
        "docker",
        "run",
        "--network",
        "host",
        "--cap-drop=ALL",
        "--user",
        str(os.getuid()),
        "-v",
        f"{root}:/run/ice",
        "-d",
    ]
    for key in env:
        args += ["--env", key]
    args += [
        "--entrypoint",
        "/opt/ice1/.venv/bin/python",
        "ice1-cloud:local",
        "/run/ice/fault.py",
        "serve",
    ]
    cid = subprocess.check_output(args, env=dict(os.environ, **env), text=True).strip()
    try:
        yield
        if crash:
            assert (
                subprocess.check_output(
                    ["docker", "wait", cid], timeout=30, text=True
                ).strip()
                == "71"
            )
            assert (root / "interrupted").exists()
    finally:
        subprocess.run(
            ["docker", "rm", "-f", cid], check=True, stdout=subprocess.DEVNULL
        )


def stage(pg, cat, reader, root):
    generation = "mysql_fixture" if not pg else "pg_fixture"
    with source(pg) as (port, pw, sql, identity):
        sql("CREATE TABLE ledger(id INT PRIMARY KEY,amount INT NOT NULL)")
        sql("INSERT INTO ledger VALUES (1,100)")
        sql(
            "INSERT INTO orders VALUES "
            + ",".join(f"({i},{i * 3})" for i in range(3, 1003))
        )
        jdbc(configure(root, pg, port, pw, 0, True), pg, generation, identity)
        props = (
            (root / "config/application.properties")
            .read_text()
            .replace(".orders", ".(orders|ledger)")
        )
        env = {
            k: os.environ[k]
            for k in (
                "ICE1_SQL_URI",
                "ICE1_WAREHOUSE",
                "ICE1_S3_ENDPOINT",
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_DEFAULT_REGION",
            )
        }
        routes = {name: f"cdc.{generation}_{name}" for name in exercise.TABLES}
        env.update(
            ICE1_GENERATION=generation,
            ICE1_CONNECTOR="postgresql" if pg else "mysql",
            ICE1_OWNER="first",
            ICE1_SERVER_ID=identity,
            ICE1_ROUTES=json.dumps(routes),
            ICE1_SCHEMAS=json.dumps(
                {
                    k: {"keys": ["id"], "fields": {"id": "int", "amount": "int"}}
                    for k in routes
                }
            ),
            ICE1_JOURNAL_URI=env["ICE1_SQL_URI"],
        )
        start(env, "ice1-cloud:local", "initialize", detach=False)
        exercise.ROOT = root
        (root / "writer").write_text("\n".join(k + "=" + v for k, v in env.items()))
        scheme = "postgresql+psycopg2" if pg else "mysql+pymysql"
        (root / "admin").write_text(
            f"{scheme}://{'postgres' if pg else 'root'}:{pw}@127.0.0.1:{port}/{'postgres' if pg else 'shop'}"
        )

        def verify(seq):
            for _ in range(300):
                tables = {k: cat.load_table(v) for k, v in routes.items()}
                if all(
                    t.properties["ice1.sequence"] == str(seq) for t in tables.values()
                ):
                    break
                time.sleep(0.1)
            else:
                raise TimeoutError("sequence " + str(seq))
            for name, table in tables.items():
                rows = reader.execute(
                    "SELECT * FROM iceberg_scan(?) ORDER BY id",
                    [table.metadata_location],
                ).fetchall()
                source_rows = [
                    [
                        None if v in ("", "NULL") else int(v)
                        for v in row.split("|" if pg else "\t")
                    ]
                    for row in sql(
                        "SELECT * FROM " + name + " ORDER BY id"
                    ).splitlines()
                ]
                assert exercise.digest(rows) == exercise.digest(source_rows)
            print("PASS", generation, seq, flush=True)

        capture = {"ICE1_CAPTURE_PROPERTIES": props}
        (root / "gate").touch()
        with writer(env, root, True), task(capture, "ice1-capture:embedded"):
            exercise.wait_for("first")
            assert (root / "gate").exists()
            exercise.mutate("during")
            (root / "gate").unlink()
            verify(3)
            (root / "armed").touch()
            exercise.mutate("mixed")
            for _ in range(120):
                if (root / "interrupted").exists():
                    break
                time.sleep(0.1)
            assert (root / "interrupted").exists()
            for name, sequence, value in [("orders", 4, 40), ("ledger", 3, 100)]:
                paused = cat.load_table(routes[name])
                assert paused.properties["ice1.sequence"] == str(sequence)
                assert reader.execute(
                    "SELECT amount FROM iceberg_scan(?) WHERE id=1",
                    [paused.metadata_location],
                ).fetchone() == (value,)
            assert reader.execute(
                "SELECT amount FROM iceberg_scan(?) WHERE id=2",
                [cat.load_table(routes["orders"]).metadata_location],
            ).fetchone() == (22,)
            print("PASS", generation, "partial read", flush=True)
        with writer(env, root), task(capture, "ice1-capture:embedded"):
            verify(4)
            time.sleep(3)
        exercise.mutate("offline")
        with writer(env, root), task(capture, "ice1-capture:embedded"):
            verify(5)
            time.sleep(3)
        exercise.mutate("ddl")
        start(
            env,
            "ice1-cloud:local",
            "add-column",
            "--add",
            "orders",
            "extra",
            "int",
            detach=False,
        )
        with writer(env, root), task(capture, "ice1-capture:embedded"):
            exercise.mutate("after")
            verify(6)
            (root / "writer").write_text("\n".join(k + "=" + v for k, v in env.items()))
            exercise.edges()
            verify(14)
        exercise.disruption()
        with writer(env, root), task(capture, "ice1-capture:embedded"):
            exercise.verify_backlog()
            verify(27)
            exercise.contend()
            verify(39)
            print(
                "PASS", generation, audit.audit(cat, "cdc", generation, 39), flush=True
            )


if __name__ == "__main__":
    with fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        for pg in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                shutil.copyfile(HERE / "fault.py", Path(tmp) / "fault.py")
                stage(pg, cat, reader, Path(tmp))
