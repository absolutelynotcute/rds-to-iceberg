"""Linux host-network smoke test using only disposable loopback endpoints."""

import json
import os
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from check import fixture
from live_check import configure, jdbc, source


def start(env, image, *args, detach=True):
    opts = ["docker", "run", "--rm", "--network", "host", "--cap-drop=ALL"]
    if detach:
        opts.append("-d")
    if image == "ice1-cloud:local":
        opts.append("--read-only")
    for key in env:
        opts.extend(["--env", key])
    return subprocess.check_output(
        [*opts, image, *args], env=dict(os.environ, **env), text=True, timeout=60
    ).strip()


@contextmanager
def task(env, image):
    cid = start(env, image)
    try:
        yield
    finally:
        subprocess.run(
            ["docker", "stop", "-t", "15", cid],
            timeout=30,
            check=True,
            stdout=subprocess.DEVNULL,
        )


def run():
    with fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        for pg in (True, False):
            db = "postgresql" if pg else "mysql"
            name = f"cdc.{db}_orders"
            with (
                source(pg) as (port, password, sql, generation),
                tempfile.TemporaryDirectory() as tmp,
            ):
                jdbc(
                    configure(Path(tmp), pg, port, password, 0, True),
                    pg,
                    generation,
                    generation,
                )
                env = {
                    key: os.environ[key]
                    for key in (
                        "ICE1_SQL_URI",
                        "ICE1_WAREHOUSE",
                        "ICE1_S3_ENDPOINT",
                        "AWS_ACCESS_KEY_ID",
                        "AWS_SECRET_ACCESS_KEY",
                        "AWS_DEFAULT_REGION",
                    )
                }
                env.update(
                    ICE1_ROUTES=json.dumps({"orders": name}),
                    ICE1_GENERATION=generation,
                    ICE1_OWNER="first",
                    ICE1_CONNECTOR=db,
                    ICE1_SERVER_ID=generation,
                    ICE1_JOURNAL_URI=env["ICE1_SQL_URI"],
                    ICE1_SCHEMAS=json.dumps(
                        {
                            "orders": {
                                "keys": ["id"],
                                "fields": {"id": "int", "amount": "int"},
                            }
                        }
                    ),
                )
                start(env, "ice1-cloud:local", "initialize", detach=False)

                def verify(expected, name=name, db=db):
                    for _ in range(200):
                        table = cat.load_table(name)
                        if table.current_snapshot():
                            actual = reader.execute(
                                "SELECT id,amount FROM iceberg_scan(?) ORDER BY id",
                                [table.metadata_location],
                            ).fetchall()
                            if actual == expected:
                                return
                        time.sleep(0.2)
                    raise TimeoutError(db)

                with (
                    task(env, "ice1-cloud:local"),
                    task(
                        {
                            "ICE1_CAPTURE_PROPERTIES": (
                                Path(tmp) / "config/application.properties"
                            ).read_text()
                        },
                        "ice1-capture:embedded",
                    ),
                ):
                    verify([(1, 10), (2, 20)])
                    sql(
                        "BEGIN; UPDATE orders SET amount=99 WHERE id=1; DELETE FROM orders WHERE id=2; COMMIT"
                    )
                    verify([(1, 99)])
                    print("PASS", db, "packaged capture and worker", flush=True)


if __name__ == "__main__":
    run()
