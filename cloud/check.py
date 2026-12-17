"""Disposable local S3 and SQL catalog integration check."""

import json
import logging
import os
import secrets
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

import boto3
import duckdb
from moto.server import ThreadedMotoServer
from pyiceberg.exceptions import CommitFailedException

import publisher as pub

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from live import POSTGRES, docker


@contextmanager
def fixture():
    password = secrets.token_hex(16)
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        os.environ.update(
            AWS_ACCESS_KEY_ID="test",
            AWS_SECRET_ACCESS_KEY="test",
            AWS_DEFAULT_REGION="us-east-1",
            ICE1_S3_ENDPOINT=endpoint,
            ICE1_WAREHOUSE="s3://ice1-test/tables",
        )
        s3 = boto3.client("s3", endpoint_url=endpoint)
        s3.create_bucket(Bucket="ice1-test")
        cid = docker(
            "run",
            "--rm",
            "-d",
            "-p",
            "127.0.0.1::5432",
            "--tmpfs",
            "/var/lib/postgresql/data",
            "-e",
            "POSTGRES_PASSWORD=" + password,
            POSTGRES,
        )
        try:
            os.environ["ICE1_TEST_CONTAINER"] = cid
            dbport = docker("port", cid, "5432").split(":")[-1]
            os.environ["ICE1_SQL_URI"] = (
                f"postgresql+psycopg2://postgres:{password}@127.0.0.1:{dbport}/postgres"
            )
            for _ in range(90):
                try:
                    docker("exec", cid, "pg_isready", "-h", "127.0.0.1")
                    break
                except subprocess.CalledProcessError:
                    time.sleep(0.5)
            with duckdb.connect() as reader:
                reader.execute("LOAD iceberg; LOAD httpfs")
                reader.execute(f"""CREATE SECRET (TYPE s3, KEY_ID 'test', SECRET 'test',
                    REGION 'us-east-1', ENDPOINT '{host}:{port}', URL_STYLE 'path', USE_SSL false)""")
                yield s3, pub.catalog(), reader
        finally:
            docker("stop", cid)
    finally:
        server.stop()


def worker(name, seq, crash):
    with tempfile.TemporaryDirectory() as scratch:
        proc = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), name, str(seq), crash],
            cwd=scratch,
            check=False,
            timeout=60,
        )
        assert proc.returncode == (71 if crash == "crash" else 0), proc.returncode


def verify(s3, cat, reader, name, batch, expected):
    seq = batch["sequence"]
    s3.put_object(
        Bucket="ice1-test",
        Key=f"inbox/{name}/{seq}",
        Body=json.dumps(batch).encode(),
        IfNoneMatch="*",
    )
    worker(name, seq, "crash")
    location = cat.load_table(name).metadata_location
    worker(name, seq, "retry")
    assert cat.load_table(name).metadata_location == location
    result = reader.execute(
        "select id,amount from iceberg_scan(?) order by id", [location]
    ).fetchall()
    assert result == expected, (result, expected)
    print("PASS", name, seq, "fresh worker replay and DuckDB readback", flush=True)


def group_check(cat, reader):
    targets = ["items", "sales"]
    for dest in targets:
        pub.initialize(cat, "cdc." + dest, "group", "a")

    def load():
        return {dest: cat.load_table("cdc." + dest) for dest in targets}

    batch = {
        "generation": "group",
        "sequence": 1,
        "events": [
            {"source": {"table": dest}, "op": "r", "after": {"id": 1, "amount": 5}}
            for dest in targets
        ],
    }
    tables = load()
    # Cause a real process exit after the first catalog has committed.
    with tempfile.TemporaryDirectory() as scratch:
        proc = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "group"],
            cwd=scratch,
            input=json.dumps(batch),
            text=True,
            timeout=60,
            check=False,
        )
        assert proc.returncode == 72
    tables = load()
    first = tables["items"].metadata_location
    assert tables["sales"].current_snapshot() is None
    assert pub.laggard(tables, "group", "a").properties["ice1.sequence"] == "0"
    pub.publish_group(tables, "a", batch)
    assert load()["items"].metadata_location == first
    for table in load().values():
        assert reader.execute(
            "select * from iceberg_scan(?)", [table.metadata_location]
        ).fetchall() == [(1, 5)]
    print("PASS recovery between two catalog commits", flush=True)


def check():
    with fixture() as (s3, cat, reader):
        cat.create_namespace("cdc")
        group_check(cat, reader)
        name = "cdc.orders"
        pub.initialize(cat, name, "source1", "a")
        batch = {
            "generation": "source1",
            "sequence": 1,
            "events": [{"op": "r", "after": {"id": 1, "amount": 5}}],
        }
        verify(s3, cat, reader, name, batch, [(1, 5)])
        paused = cat.load_table(name)
        pub.takeover(cat.load_table(name), "source1", "a", "b")
        try:
            pub.publish(
                paused,
                "a",
                dict(batch, sequence=2, events=[{"op": "d", "before": {"id": 1}}]),
            )
        except CommitFailedException:
            print("PASS stale writer rejected")
        else:
            raise AssertionError("old owner committed")
        assert cat.load_table(name).properties["ice1.owner"] == "b"


if __name__ == "__main__":
    if len(sys.argv) == 1:
        check()
    elif sys.argv[1] == "group":
        cat = pub.catalog()
        original = pub.v3.accept

        def interrupted(*args, **kwargs):
            original(*args, **kwargs)
            os._exit(72)

        pub.v3.accept = interrupted
        pub.publish_group(
            {d: cat.load_table("cdc." + d) for d in ("items", "sales")},
            "a",
            json.load(sys.stdin),
        )
    else:
        name, seq, mode = sys.argv[1:]
        client = boto3.client("s3", endpoint_url=os.environ["ICE1_S3_ENDPOINT"])
        batch = json.load(
            client.get_object(Bucket="ice1-test", Key=f"inbox/{name}/{seq}")["Body"]
        )
        applied = pub.publish(pub.catalog().load_table(name), "a", batch)
        if mode == "crash" and applied:
            os._exit(71)
        assert not applied
