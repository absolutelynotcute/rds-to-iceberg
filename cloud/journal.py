"""Single serial Debezium stream per generation. PostgreSQL persists receipt order."""

import json
import select
import time
import weakref
from pathlib import Path

from sqlalchemy import text


def _close_listener(raw):
    try:
        raw.close()
    except Exception:
        pass


class Journal:
    def __init__(self, engine, generation, keys):
        self.owner = None
        self.keys = keys
        self.published = 0
        self._page = []
        self._page_start = 0
        self._listener = None
        self._listener_finalizer = None
        self.engine = engine
        self.generation = generation
        with engine.begin() as db:
            db.execute(
                text("""CREATE TABLE IF NOT EXISTS ice1_fragments(
                seq BIGSERIAL PRIMARY KEY, generation TEXT NOT NULL, identity TEXT NOT NULL,
                received TIMESTAMPTZ DEFAULT now() NOT NULL, body JSONB NOT NULL, UNIQUE(generation,identity))""")
            )

            db.execute(
                text(
                    "CREATE INDEX IF NOT EXISTS ice1_pending ON ice1_fragments(generation,seq)"
                )
            )

    def bind(
        self,
        owner,
        routes,
        connector,
        server_id,
        *,
        initialize=False,
        successor=None,
    ):
        # Keep the source identity and full destination set immutable. Check
        # the owner under the same lock as the actual fragment insertion.
        binding = [routes, connector, server_id]
        if set(routes) != set(self.keys):
            raise ValueError("missing direct intake keys")
        binding.extend(["jdbc", self.keys])
        config = json.dumps(binding, sort_keys=True)
        params = {"g": self.generation, "config": config, "owner": owner}
        with self.engine.begin() as db:
            db.execute(text("SELECT pg_advisory_xact_lock(hashtext(:g))"), params)
            if initialize:
                db.execute(
                    text("""CREATE TABLE IF NOT EXISTS ice1_generations(
                    generation TEXT PRIMARY KEY, config TEXT NOT NULL, owner TEXT NOT NULL, retired TEXT[] NOT NULL DEFAULT '{}')""")
                )
                db.execute(
                    text(
                        "INSERT INTO ice1_generations(generation,config,owner) VALUES(:g,:config,:owner)"
                    ),
                    params,
                )
                db.exec_driver_sql(Path(__file__).with_name("intake.sql").read_text())
                db.execute(
                    text("INSERT INTO ice1_progress(generation) VALUES (:g)"),
                    params,
                )
            row = db.execute(
                text(
                    "SELECT config,owner,retired FROM ice1_generations WHERE generation=:g FOR UPDATE"
                ),
                params,
            ).one()
            if row.config != config or row.owner not in (owner, successor):
                raise ValueError("changed routes, source or owner")
            if successor and row.owner != successor:
                if successor in row.retired:
                    raise ValueError("cannot reuse retired owner")
                db.execute(
                    text(
                        "UPDATE ice1_generations SET retired=array_append(retired,owner),owner=:new WHERE generation=:g"
                    ),
                    dict(params, new=successor),
                )
        self.owner = successor or owner
        self.connector = connector
        self.server_id = server_id

    def advance(self, cursor):
        with self.engine.begin() as db:
            db.execute(
                text("""UPDATE ice1_progress p SET published=:n FROM ice1_generations b
                WHERE p.generation=:g AND b.generation=p.generation AND b.owner=:owner
                AND p.published<=:n RETURNING p.published"""),
                {"g": self.generation, "owner": self.owner, "n": cursor},
            ).one()
        self.published = cursor

    def verify_cursor(self, cursor):
        if cursor:
            with self.engine.connect() as db:
                if not db.execute(
                    text("SELECT 1 FROM ice1_fragments WHERE generation=:g AND seq=:n"),
                    {"g": self.generation, "n": cursor},
                ).first():
                    raise ValueError("published cursor missing from journal")

    def compact(self, frontier, age_days=30):
        """Replace old published payloads with verifiable receipts, keeping source positions."""
        if age_days < 0 or frontier <= 0 or self.owner is None:
            raise ValueError("expected a published frontier and bound owner")
        params = {
            "g": self.generation,
            "owner": self.owner,
            "n": frontier,
            "age": age_days,
        }
        with self.engine.begin() as db:
            db.execute(text("SELECT pg_advisory_xact_lock(hashtext(:g))"), params)
            if not db.execute(
                text(
                    "SELECT 1 FROM ice1_generations WHERE generation=:g AND owner=:owner FOR SHARE"
                ),
                params,
            ).first():
                raise ValueError("retired maintenance owner")
            result = db.execute(
                text("""WITH target AS (
                    SELECT seq, body FROM ice1_fragments
                    WHERE generation=:g AND seq<:n AND received<now()-make_interval(days=>:age)
                    AND NOT (body ? '_ice1_digest') ORDER BY seq LIMIT 512 FOR UPDATE
                )
                UPDATE ice1_fragments f
                SET body = jsonb_build_object(
                        '_ice1_digest',
                        encode(sha256(convert_to((t.body - ARRAY['ts_ms','ts_us','ts_ns'])::text,'UTF8')),'hex')
                    )
                    || CASE WHEN t.body ? 'source' THEN jsonb_build_object('source', t.body->'source') ELSE '{}'::jsonb END
                    || CASE WHEN t.body ? 'event_count' THEN jsonb_build_object('event_count', t.body->'event_count') ELSE '{}'::jsonb END
                FROM target t
                WHERE f.generation=:g AND f.seq=t.seq"""),
                params,
            )
            return result.rowcount

    def lag(self):
        with self.engine.connect() as db:
            count, age = db.execute(
                text("""SELECT count(*),extract(epoch from now()-min(received)) FROM ice1_fragments
                WHERE generation=:g AND seq>:cursor"""),
                {"g": self.generation, "cursor": self.published},
            ).one()
            return {"pending_fragments": count, "oldest_seconds": float(age or 0)}

    def receive(self, *events):
        """Drive the same SQL intake function as Embedded Engine in local checks."""
        from sqlalchemy.exc import DBAPIError

        try:
            with self.engine.begin() as db:
                return db.execute(
                    text(
                        "SELECT ice1_ingest_v1(:g,:owner,:connector,:server,CAST(:events AS jsonb))"
                    ),
                    {
                        "g": self.generation,
                        "owner": self.owner,
                        "connector": self.connector,
                        "server": self.server_id,
                        "events": json.dumps(events, allow_nan=False),
                    },
                ).scalar_one()
        except DBAPIError as exc:
            if exc.orig.pgcode == "P5001":
                raise BufferError("inbox full") from exc
            if exc.orig.pgcode in ("P0001", "P0002"):
                raise ValueError("rejected journal batch") from exc
            raise

    def page(self, cursor):
        # Only the serial publisher reads this immutable prefix. A transaction
        # may end mid-page, and a new intake may follow the final cached row.
        if self._page and self._page_start <= cursor < self._page[-1][0]:
            return [row for row in self._page if row[0] > cursor]
        # PostgreSQL emits JSONB text. Forward directly without decoding each row.
        with self.engine.connect() as db:
            self._page = db.execute(
                text("""SELECT seq, body::text FROM ice1_fragments
                WHERE generation=:g AND seq>:n ORDER BY seq LIMIT 512"""),
                {"g": self.generation, "n": cursor},
            ).all()
        self._page_start = cursor
        return self._page

    def wait(self, timeout):
        """Wait for PostgreSQL LISTEN/NOTIFY wakeup up to timeout seconds."""
        if timeout <= 0:
            return
        try:
            if self._listener is None:
                raw = self.engine.raw_connection()
                raw.detach()
                raw.autocommit = True
                with raw.cursor() as cur:
                    cur.execute("LISTEN ice1_ingest")
                self._listener = raw
                self._listener_finalizer = weakref.finalize(self, _close_listener, raw)
                # Re-check journal immediately after LISTEN is active to avoid missed wakeups.
                return
            conn = self._listener.driver_connection
            deadline = time.monotonic() + timeout
            while True:
                conn.poll()
                if conn.notifies:
                    matched = any(n.payload == self.generation for n in conn.notifies)
                    conn.notifies.clear()
                    if matched:
                        return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return
                ready, _, _ = select.select([conn], [], [], remaining)
                if not ready:
                    return
        except Exception:
            if self._listener_finalizer is not None:
                self._listener_finalizer()
                self._listener_finalizer = None
            self._listener = None
            time.sleep(min(timeout, 0.1))
