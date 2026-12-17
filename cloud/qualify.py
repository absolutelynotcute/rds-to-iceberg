"""Deterministic two-table CDC qualification on isolated loopback fixtures."""

import argparse
import hashlib
import json
import os
import random
import resource
import signal
import tempfile
import time
from collections import Counter
from pathlib import Path
from unittest.mock import patch

from moto.s3.responses import S3Response
from sqlalchemy import create_engine

from check import fixture, pub
from container_check import configure, jdbc, source, task
from journal import Journal
from load_check import native_peak_kib
from pipeline import group_delivery

NAMES = ("orders", "ledger")
GEN = "qualification"
OWNER = "first"


def require(ok, why):
    if not ok:
        raise AssertionError(why)


def emit(**values):
    print(json.dumps(values, sort_keys=True), flush=True)


def verify(tables, source_db, reader, expected, sequence):
    frontier, scans = pub.consistent_scans(tables, GEN)
    require(frontier == sequence, "wrong common frontier")
    with source_db.connect() as conn:
        for name, table in tables.items():
            require(table.metadata.format_version == 3, "format drift")
            model = sorted(expected[name].items())
            rows = [
                tuple(r)
                for r in conn.exec_driver_sql(
                    f"SELECT id,amount FROM {name} ORDER BY id"
                )
            ]
            require(rows == model, f"{name} source mismatch at {sequence}")
            ice = reader.execute(
                "SELECT id,amount FROM iceberg_scan(?, snapshot_from_id=?) ORDER BY id",
                [table.metadata_location, scans[name].snapshot_id],
            ).fetchall()
            require(ice == model, f"{name} Iceberg mismatch at {sequence}")


def mutate(db, state, rng, cycle, width):
    # Never construct expected state from a source or destination read.
    start = rng.randint(1, 501 - width)
    delta = rng.choice([-17, -5, 3, 11])
    old, new = (501, 502) if cycle % 2 else (502, 501)
    value = rng.randint(-100000, 100000)
    with db.connect() as conn:
        conn.exec_driver_sql("UPDATE orders SET amount=987654321 WHERE id=1")
        conn.rollback()
        with conn.begin():
            for name, step in zip(NAMES, (delta, -delta), strict=True):
                conn.exec_driver_sql(
                    f"UPDATE {name} SET amount=amount+({step}) WHERE id BETWEEN {start} AND {start + width - 1}"
                )
            conn.exec_driver_sql(f"UPDATE ledger SET id={new} WHERE id={old}")
            conn.exec_driver_sql("DELETE FROM orders WHERE id=501")
            conn.exec_driver_sql(f"INSERT INTO orders VALUES (501,{value})")
    committed = time.monotonic()
    for key in range(start, start + width):
        state["orders"][key] += delta
        state["ledger"][key] -= delta
    state["ledger"][new] = state["ledger"].pop(old)
    state["orders"][501] = value
    return committed


def interrupt(cat, tables, batch, point):
    child = cat._ice1_writer.child
    put = S3Response.put_object
    accept = pub.v3.accept
    count = 0

    def kill():
        child.kill()
        require(child.wait(timeout=10) == -signal.SIGKILL, "writer was not killed")

    def upload(req):
        nonlocal count
        count += 1
        if point == "upload" and count == 1:
            kill()
        return put(req)

    def receipt(table, message):
        accept(table, message)
        if point == table.name()[-1]:
            kill()

    with (
        patch.object(S3Response, "put_object", upload),
        patch.object(pub.v3, "accept", receipt),
    ):
        try:
            pub.publish_group(tables, OWNER, batch)
        except (BrokenPipeError, RuntimeError):
            require(child.returncode == -signal.SIGKILL, "unexpected worker failure")
        else:
            raise AssertionError("missed fault injection")


def exercise(args, cat, reader, db, journal, routes, model):
    pg = args.engine == "postgresql"
    rng = random.Random(args.seed)
    faults = random.Random(args.seed + 1)

    def load():
        return {name: cat.load_table(dest) for name, dest in routes.items()}

    tables = load()
    while True:
        batch = group_delivery(journal, tables, pg, timeout=60)
        require(batch and not batch["transaction"], "snapshot incomplete")
        pub.publish_group(tables, OWNER, batch)
        journal.advance(batch["cursor"])
        if batch["snapshot"] == "complete":
            break
    sequence = batch["sequence"]
    verify(load(), db, reader, model, sequence)
    emit(
        event="snapshot",
        engine=args.engine,
        sequence=sequence,
        seed=args.seed,
        width=args.width,
        seconds=args.seconds,
        cycles=args.cycles,
        interval=args.interval,
        faults=args.faults,
    )
    started = time.monotonic()
    pid = cat._ice1_writer.child.pid
    samples = []
    crashes = Counter()
    changed = 0
    cycle = 0
    deadline = started + (args.seconds or 0)
    while True:
        cycle += 1
        committed = mutate(db, model, rng, cycle, args.width)
        batch = group_delivery(journal, tables, pg, timeout=60)
        require(
            batch and batch["transaction"] and batch["sequence"] == sequence + 1,
            "missing transaction",
        )
        require(batch["cursor"] > journal.published, "cursor regression")
        require(
            len(batch["events"]) in (2 * args.width + 3, 2 * args.width + 4),
            "unexpected event count",
        )
        if args.faults:
            point = faults.choice(("upload", "orders", "ledger"))
            interrupt(cat, tables, batch, point)
            crashes[point] += 1
            # Recreate the reader and cursor from durable state after each kill.
            identity = journal.server_id
            journal = Journal(cat.engine, GEN, journal.keys)
            journal.bind(OWNER, routes, args.engine, identity)
            tables = load()
            observed = [int(t.properties["ice1.sequence"]) for t in tables.values()]
            require(
                observed
                == {
                    "upload": [sequence, sequence],
                    "orders": [sequence + 1, sequence],
                    "ledger": [sequence + 1, sequence + 1],
                }[point],
                "unexpected crash boundary",
            )
            if point != "ledger":
                replay = group_delivery(journal, tables, pg, timeout=5)
                require(replay == batch, "reconstructed transaction changed")
                pub.publish_group(tables, OWNER, replay)
            else:
                require(
                    all(
                        int(t.properties["ice1.cursor"]) == batch["cursor"]
                        and t.properties["ice1.group"] == pub.digest_of(batch)
                        for t in tables.values()
                    ),
                    "lost receipt mismatch",
                )
        else:
            pub.publish_group(tables, OWNER, batch)
            require(cat._ice1_writer.child.pid == pid, "unexpected native restart")
        sequence += 1
        journal.advance(batch["cursor"])
        changed += len(batch["events"])
        verify(load(), db, reader, model, sequence)
        samples.append((time.monotonic() - committed) * 1000)
        require(not journal.lag()["pending_fragments"], "unconsumed fragments")
        if cycle % 25 == 0:
            for table in tables.values():
                pub.expire_metadata(table, GEN, OWNER, 32, int(time.time() * 1000))
            verify(load(), db, reader, model, sequence)
        elapsed = time.monotonic() - started
        done = cycle >= args.cycles if args.cycles else time.monotonic() >= deadline
        if done or cycle == 1 or cycle % 10 == 0:
            emit(
                event="pass" if done else "progress",
                engine=args.engine,
                elapsed=round(elapsed, 2),
                transactions=cycle,
                rollbacks=cycle,
                changes=changed,
                sequence=sequence,
                crashes=dict(crashes),
                p95_ms=round(sorted(samples)[(95 * cycle - 1) // 100], 2),
                max_ms=round(max(samples), 2),
                native_peak_kib=native_peak_kib(cat) if not args.faults else None,
                fixture_peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                digest=hashlib.sha256(
                    json.dumps(model, sort_keys=True).encode()
                ).hexdigest(),
            )
        if done:
            break
        until = started + cycle * args.interval
        time.sleep(
            max(0, (until if args.cycles else min(until, deadline)) - time.monotonic())
        )


def run(args):
    pg = args.engine == "postgresql"
    model = {name: {k: k * 10 for k in range(1, 502)} for name in NAMES}
    with (
        fixture() as (_, cat, reader),
        source(pg) as (port, password, sql, identity),
        tempfile.TemporaryDirectory() as tmp,
    ):
        cat.create_namespace("cdc")
        routes = {name: "cdc." + name for name in NAMES}
        sql("CREATE TABLE ledger(id INT PRIMARY KEY, amount INT NOT NULL)")
        for name in NAMES:
            sql(
                f"INSERT INTO {name} VALUES "
                + ",".join(
                    f"({k},{v})"
                    for k, v in model[name].items()
                    if name == "ledger" or k > 2
                )
            )
            pub.initialize(cat, routes[name], GEN, OWNER)
        journal = Journal(cat.engine, GEN, {name: ["id"] for name in NAMES})
        journal.bind(OWNER, routes, args.engine, identity, initialize=True)
        config = configure(Path(tmp), pg, port, password, 0, True)
        jdbc(config, pg, GEN, identity)
        props = (
            (config / "application.properties")
            .read_text()
            .replace(".orders", ".(orders|ledger)")
        )
        scheme = "postgresql+psycopg2://postgres" if pg else "mysql+pymysql://root"
        db = create_engine(
            f"{scheme}:{password}@127.0.0.1:{port}/" + ("postgres" if pg else "shop"),
            pool_pre_ping=True,
            hide_parameters=True,
        )
        try:
            with task({"ICE1_CAPTURE_PROPERTIES": props}, "ice1-capture:embedded"):
                exercise(args, cat, reader, db, journal, routes, model)
        finally:
            db.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("engine", choices=["mysql", "postgresql"])
    length = parser.add_mutually_exclusive_group(required=True)
    length.add_argument("--seconds", type=int)
    length.add_argument("--cycles", type=int)
    parser.add_argument("--seed", type=int, default=731)
    parser.add_argument("--width", type=int, default=96)
    parser.add_argument("--interval", type=float, default=0)
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.width <= 500 or not 0 <= args.interval <= 60:
        parser.error("invalid width or interval")
    if args.seconds is not None and not (
        1 <= args.seconds <= 86400 and args.interval >= args.seconds / 4000
    ):
        parser.error("set a positive duration and pace to at most 4000 intervals")
    if args.cycles is not None and not 1 <= args.cycles <= 4000:
        parser.error("expected 1–4000 cycles")
    if args.faults and not args.cycles:
        parser.error("use --cycles for the fault campaign")
    if os.getenv("PYTHONOPTIMIZE"):
        parser.error("use normal Python checks")

    def stop(*_):
        raise SystemExit(1)

    signal.signal(signal.SIGTERM, stop)
    run(args)
