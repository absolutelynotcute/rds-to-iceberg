"""Run inside the writer image. Return only counts, typed digests and milestones."""

import hashlib
import json
import os
import secrets
import sys
import time
from pathlib import Path

import boto3
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

ROOT = Path(os.environ.get("STATE", "/run/ice"))
TABLES = ("orders", "ledger")


def digest(rows):
    return hashlib.sha256(
        json.dumps(
            [list(row) for row in rows], separators=(",", ":"), allow_nan=False
        ).encode()
    ).hexdigest()


def props(template, pg, host, user, pw, jpw, generation, identity):
    section, rest = template.split("# Aurora PostgreSQL writer")
    aurora, mysql = rest.split("# RDS MySQL writer")
    config = section + (aurora if pg else mysql)
    config = config.replace(
        "jdbc:postgresql://JOURNAL_HOST:5432/JOURNAL_DB?sslmode=verify-full&sslrootcert=/opt/rds.pem",
        "jdbc:postgresql://127.0.0.1:55432/ice",
    )
    for key, value in {
        "GENERATION": generation,
        "OWNER": "first",
        "SERVER_ID": str(identity),
        "WRITER_HOST": host,
        "REPLICATION_USER": user,
        "REPLICATION_PASSWORD": pw,
        "JDBC_USER": "ice",
        "JDBC_PASSWORD": jpw,
        "UNIQUE_INTEGER": "997133",
    }.items():
        config = config.replace(key, value)
    config = config.replace("[.]orders", "[.](orders|ledger)")
    return (
        "\n".join(
            line
            for line in config.splitlines()
            if line.startswith(("debezium.", "ice1."))
        )
        + "\n"
    )


def setup(pg, host, db, generation, secret):
    if pg:
        url = (
            "postgresql+psycopg2://iceadmin@"
            + host
            + ":5432/shop?sslmode=verify-full&sslrootcert=/opt/rds.pem"
        )
    else:
        url = (
            "mysql+pymysql://iceadmin@"
            + host
            + ":3306/shop?ssl_ca=/opt/rds.pem&ssl_check_hostname=true"
        )
    password = boto3.client("secretsmanager").get_secret_value(SecretId=secret)[
        "SecretString"
    ]
    engine = create_engine(make_url(url).set(password=password), hide_parameters=True)
    if not pg:
        # RDS changes session binlogging inside this procedure (MySQL 1694).
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as cfg:
            cfg.execute(
                text("CALL mysql.rds_set_configuration('binlog retention hours', 6)")
            ).close()
    pw = secrets.token_hex(20)
    with engine.begin() as conn:

        def execute(sql):
            return conn.execute(text(sql))

        for name in TABLES:
            execute(f"CREATE TABLE {name}(id INT PRIMARY KEY,amount INT NOT NULL)")
        execute("INSERT INTO ledger VALUES(1,100)")
        conn.execute(
            text("INSERT INTO orders VALUES(:i,:v)"),
            [{"i": i, "v": i * 3} for i in range(1, 1003)],
        )
        if pg:
            identity = execute(
                "SELECT system_identifier FROM pg_control_system()"
            ).scalar_one()
            execute(f"CREATE ROLE icecapture LOGIN PASSWORD '{pw}'")
            execute("GRANT rds_replication TO icecapture")
            execute("GRANT USAGE ON SCHEMA public TO icecapture")
            execute("GRANT SELECT ON orders,ledger TO icecapture")
            execute(
                "GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO icecapture"
            )
            execute(f"CREATE PUBLICATION {generation} FOR TABLE orders,ledger")
        else:
            identity = execute("SELECT @@server_uuid").scalar_one()

            execute(f"CREATE USER 'icecapture'@'%' IDENTIFIED BY '{pw}' REQUIRE SSL")
            execute(
                "GRANT REPLICATION SLAVE,REPLICATION CLIENT,RELOAD,SHOW DATABASES ON *.* TO 'icecapture'@'%'"
            )
            execute("GRANT SELECT,LOCK TABLES ON shop.* TO 'icecapture'@'%'")
    jpw = secrets.token_hex(20)
    env = {
        "ICE1_GENERATION": generation,
        "ICE1_CONNECTOR": "postgresql" if pg else "mysql",
        "ICE1_OWNER": "first",
        "ICE1_SLOT": generation,
        "ICE1_SOURCE_URI": make_url(url)
        .set(username="icecapture", password=pw)
        .render_as_string(hide_password=False),
        "ICE1_SERVER_ID": str(identity),
        "ICE1_JOURNAL_URI": f"postgresql+psycopg2://ice:{jpw}@127.0.0.1:55432/ice",
        "ICE1_ROUTES": json.dumps({t: db + "." + generation + "_" + t for t in TABLES}),
        "ICE1_SCHEMAS": json.dumps(
            {
                t: {"keys": ["id"], "fields": {"id": "int", "amount": "int"}}
                for t in TABLES
            }
        ),
    }
    for key, data in {
        "writer": "\n".join(k + "=" + v for k, v in env.items()),
        "journal": "POSTGRES_USER=ice\nPOSTGRES_PASSWORD=" + jpw,
        "capture": props(
            (ROOT / "template").read_text(),
            pg,
            host,
            "icecapture",
            pw,
            jpw,
            generation,
            identity,
        ),
        "admin": engine.url.render_as_string(hide_password=False),
    }.items():
        (ROOT / key).write_text(data)
    print(json.dumps({"setup": generation}))


def mutate(action):
    engine = create_engine((ROOT / "admin").read_text(), hide_parameters=True)
    statements = {
        "during": ["UPDATE orders SET amount=40 WHERE id=1"],
        "mixed": [
            "INSERT INTO orders VALUES(1200,8)",
            "UPDATE orders SET amount=22 WHERE id=2",
            "DELETE FROM orders WHERE id=3",
            "UPDATE ledger SET amount=101 WHERE id=1",
        ],
        "offline": [
            "INSERT INTO orders VALUES(3,99)",
            "UPDATE ledger SET amount=102 WHERE id=1",
        ],
        "ddl": ["ALTER TABLE orders ADD COLUMN extra INT"],
        "after": [
            "UPDATE orders SET extra=17 WHERE id=1",
            "UPDATE ledger SET amount=103 WHERE id=1",
        ],
    }
    with engine.begin() as conn:
        for sql in statements[action]:
            conn.execute(text(sql))
        hashes = {}
        for table in TABLES:
            rows = conn.execute(text(f"SELECT * FROM {table} ORDER BY id")).fetchall()
            hashes[table] = [len(rows), digest(rows)]
    print(json.dumps(hashes))


def empty_suffix(rows):
    return (
        bool(rows)
        and len(rows) % 2 == 0
        and all(
            a.get("status") == "BEGIN"
            and b.get("status") == "END"
            and a.get("id")
            and a["id"] == b.get("id")
            and type(b.get("event_count")) is int
            and b["event_count"] == 0
            for a, b in zip(rows[::2], rows[1::2], strict=True)
        )
    )


def wait_for(state):
    env = dict(
        line.split("=", 1) for line in (ROOT / "writer").read_text().splitlines()
    )
    engine = create_engine(env["ICE1_JOURNAL_URI"], hide_parameters=True)
    sys.path.insert(0, "/opt/ice1")
    import publisher

    cat = publisher.catalog()
    for _ in range(300):
        with engine.connect() as db:
            count, end = db.execute(
                text(
                    "SELECT count(*),max(seq) FROM ice1_fragments WHERE generation=:g"
                ),
                {"g": env["ICE1_GENERATION"]},
            ).one()
        if state == "first" and count:
            print(json.dumps({"fragments": count}))
            return
        if state != "first":
            tables = [
                cat.load_table(n) for n in json.loads(env["ICE1_ROUTES"]).values()
            ]
            cursors = [int(t.properties.get("ice1.cursor", 0)) for t in tables]
            committed = min(cursors)
            caught_up = committed == end
            if end and committed and committed < end and min(cursors) == max(cursors):
                with engine.connect() as db:
                    suffix = (
                        db.execute(
                            text(
                                "SELECT body FROM ice1_fragments WHERE generation=:g AND seq>:n AND seq<=:end ORDER BY seq LIMIT 1001"
                            ),
                            {"g": env["ICE1_GENERATION"], "n": committed, "end": end},
                        )
                        .scalars()
                        .all()
                    )
                caught_up = empty_suffix(suffix)
            if (
                end
                and caught_up
                and min(cursors) == max(cursors)
                and all(t.properties.get("ice1.snapshot") == "complete" for t in tables)
                and min(int(t.properties["ice1.sequence"]) for t in tables)
                >= int(state)
            ):
                print(
                    json.dumps(
                        {
                            "cursor": committed,
                            "sequences": [
                                t.properties["ice1.sequence"] for t in tables
                            ],
                        }
                    )
                )
                return
        time.sleep(0.5)
    raise TimeoutError("replication deadline")


def edges():
    """Isolated post-DDL transactions on synthetic rows, checked after every commit."""
    engine = create_engine((ROOT / "admin").read_text(), hide_parameters=True)
    sys.path.insert(0, "/opt/ice1")
    import publisher

    cat = publisher.catalog()
    env = dict(
        line.split("=", 1) for line in (ROOT / "writer").read_text().splitlines()
    )
    routes = json.loads(env["ICE1_ROUTES"])
    with engine.connect() as conn:
        trans = conn.begin()
        conn.execute(text("DELETE FROM orders WHERE id=1"))
        conn.execute(text("UPDATE ledger SET amount=-1"))
        trans.rollback()
    cases = [
        (
            "rollback_and_limits",
            [
                "INSERT INTO orders VALUES(-1,-2147483648,2147483647),(0,2147483647,NULL)"
            ],
        ),
        (
            "same_row",
            [
                "UPDATE orders SET amount=10 WHERE id=0",
                "UPDATE orders SET amount=-12,extra=0 WHERE id=0",
                "UPDATE orders SET extra=NULL WHERE id=-1",
            ],
        ),
        (
            "reuse_in_tx",
            ["DELETE FROM orders WHERE id=0", "INSERT INTO orders VALUES(0,42,NULL)"],
        ),
        (
            "transient",
            ["INSERT INTO orders VALUES(4000,4,0)", "DELETE FROM orders WHERE id=4000"],
        ),
        (
            "savepoint",
            [
                "SAVEPOINT before_change",
                "DELETE FROM orders WHERE id=1",
                "ROLLBACK TO SAVEPOINT before_change",
                "UPDATE orders SET amount=0 WHERE id=3",
            ],
        ),
        ("bulk", ["UPDATE orders SET amount=amount+1 WHERE id BETWEEN 4 AND 259"]),
        ("move_key", ["UPDATE orders SET id=5000 WHERE id=-1"]),
        ("cleanup", ["DELETE FROM orders WHERE id IN (0,5000)"]),
    ]
    for seq, (label, sqls) in enumerate(cases, 7):
        with engine.begin() as conn:
            for sql in sqls:
                conn.execute(text(sql))
            conn.execute(
                text("UPDATE ledger SET amount=:a WHERE id=1"), {"a": 100 + seq}
            )
        wait_for(str(seq))
        evidence = {}
        with engine.connect() as conn:
            for table, name in routes.items():
                rows = [
                    list(row)
                    for row in conn.execute(
                        text("SELECT * FROM " + table + " ORDER BY id")
                    )
                ]
                target = cat.load_table(name)
                cols = ["id", "amount"] + (["extra"] if table == "orders" else [])
                copy = sorted(
                    [[r[k] for k in cols] for r in target.scan().to_arrow().to_pylist()]
                )
                if rows != copy or target.properties["ice1.sequence"] != str(seq):
                    raise RuntimeError("edge mismatch")
                evidence[table] = [len(rows), digest(rows)]
        print(json.dumps({"edge": label, "evidence": evidence}), flush=True)


def disruption():
    """Commit a bounded backlog while the adapter is down."""
    from sqlalchemy.exc import IntegrityError

    engine = create_engine((ROOT / "admin").read_text(), hide_parameters=True)
    if engine.dialect.name == "mysql":
        with engine.connect() as db:
            mode = db.execute(text("SELECT @@SESSION.sql_mode")).scalar_one()
            if not {"STRICT_TRANS_TABLES", "STRICT_ALL_TABLES"}.intersection(
                mode.split(",")
            ):
                db.execute(text("UPDATE orders SET amount=NULL WHERE id=1"))
                if (
                    db.execute(
                        text("SELECT amount FROM orders WHERE id=1")
                    ).scalar_one()
                    != 0
                ):
                    raise RuntimeError("unexpected NULL coercion")
                db.rollback()
                print(json.dumps({"permissive_null": 0}))
    for invalid in (
        "INSERT INTO orders VALUES(1,0,0)",
        "UPDATE orders SET amount=NULL WHERE id=1",
    ):
        try:
            with engine.begin() as db:
                if engine.dialect.name == "mysql":
                    db.execute(
                        text(
                            "SET SESSION sql_mode='STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION'"
                        )
                    )
                db.execute(text("DELETE FROM orders WHERE id=2"))
                db.execute(text(invalid))
                raise RuntimeError("constraint missing")
        except IntegrityError:
            pass

    with engine.connect() as outer, outer.begin():
        outer.execute(text("UPDATE orders SET extra=888 WHERE id=1"))
        with engine.begin() as inner:
            inner.execute(text("UPDATE orders SET extra=999 WHERE id=2"))
            inner.execute(text("UPDATE ledger SET amount=115 WHERE id=1"))
        outer.execute(text("UPDATE ledger SET amount=116 WHERE id=1"))
    for n in range(10):
        with engine.begin() as db:
            db.execute(text("UPDATE orders SET amount=amount+1 WHERE id=3"))
            db.execute(text("UPDATE ledger SET amount=amount+1 WHERE id=1"))
    with engine.begin() as db:
        db.execute(text("UPDATE orders SET extra=COALESCE(extra,0)+1"))
        db.execute(text("UPDATE ledger SET amount=127 WHERE id=1"))
    print(json.dumps({"backlog": 13}))


def contend():
    """Four simultaneous sessions sharing the same two keys in a fixed lock order."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    engine = create_engine((ROOT / "admin").read_text(), hide_parameters=True)
    barrier = Barrier(4, timeout=30)

    def amounts():
        with engine.connect() as conn:
            return tuple(
                conn.scalar(text(f"SELECT amount FROM {t} WHERE id=1")) for t in TABLES
            )

    before = amounts()

    def update(worker):
        with engine.connect() as conn:
            barrier.wait()
            for attempt in range(4):
                with conn.begin() as tx:
                    conn.execute(text("UPDATE orders SET amount=amount+1 WHERE id=1"))
                    conn.execute(text("UPDATE ledger SET amount=amount-1 WHERE id=1"))
                    if attempt == worker:
                        tx.rollback()

    start = time.monotonic()
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(update, range(4)))
    elapsed = time.monotonic() - start
    if amounts() != (before[0] + 12, before[1] - 12):
        raise ValueError("source transfer balance")
    wait_for("39")
    print(
        json.dumps(
            {
                "contention": {
                    "sessions": 4,
                    "committed": 12,
                    "rolled_back": 4,
                    "write_seconds": round(elapsed, 3),
                    "drain_seconds": round(time.monotonic() - start - elapsed, 3),
                }
            }
        )
    )
    source_rows()


def verify_backlog():
    wait_for("27")
    source_rows()


def source_rows():
    engine = create_engine((ROOT / "admin").read_text(), hide_parameters=True)
    with engine.connect() as db:
        print(
            json.dumps(
                {
                    name: [len(rows), digest(rows)]
                    for name in TABLES
                    for rows in [
                        [
                            list(row)
                            for row in db.execute(
                                text("SELECT * FROM " + name + " ORDER BY id")
                            )
                        ]
                    ]
                }
            )
        )


if __name__ == "__main__":
    # The session log must not include secret-bearing SQL on bootstrap failures.
    def diagnostic(error, value, tb):
        import traceback

        cause = getattr(value, "orig", value)
        code = getattr(cause, "pgcode", None)
        if cause.args and isinstance(cause.args[0], int):
            code = cause.args[0]
        lines = [
            f.lineno
            for f in traceback.extract_tb(tb)
            if f.filename.endswith("/exercise.py")
        ]
        print("fixture failure", error.__name__, lines, code, file=sys.stderr)

    sys.excepthook = diagnostic
    os.umask(0o077)
    action = sys.argv[1]
    if action == "setup":
        setup(sys.argv[2] == "aurora", *sys.argv[3:])
    elif action == "disrupt":
        disruption()
    elif action == "contend":
        contend()
    elif action == "backlog":
        verify_backlog()
    elif action == "edges":
        edges()
    elif action == "wait":
        wait_for(sys.argv[2])
    else:
        mutate(action)
