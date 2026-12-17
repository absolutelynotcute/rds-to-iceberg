"""Experimental single-source worker. Consume committed JDBC batches from the journal."""

import argparse
import json
import os
import time

from sqlalchemy import create_engine, text

import publisher
from guard import Guard
from journal import Journal
from pipeline import AdaptiveWindow, group_delivery


def run():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "command",
        choices=[
            "initialize",
            "health",
            "serve",
            "status",
            "takeover",
            "add-column",
            "compact",
            "expire-metadata",
            "reclaim",
            "compact-journal",
        ],
    )
    parser.add_argument("--successor")
    parser.add_argument("--add", nargs=3, metavar=("SOURCE", "COLUMN", "TYPE"))
    parser.add_argument("--source")
    parser.add_argument("--apply-plan")
    parser.add_argument("--target-rows", type=int, default=4096)
    args = parser.parse_args()
    if args.command in ("reclaim", "compact") and not args.source:
        parser.error(f"{args.command} requires --source")
    if args.command not in ("reclaim", "compact") and args.source:
        parser.error("--source is only valid with reclaim or compact")
    if args.command != "reclaim" and args.apply_plan:
        parser.error("--apply-plan is only valid with reclaim")
    routes = json.loads(os.environ["ICE1_ROUTES"])
    if (
        not isinstance(routes, dict)
        or not routes
        or len(set(routes.values())) != len(routes)
    ):
        parser.error("expected a unique destination per source table")
    generation = os.environ["ICE1_GENERATION"]
    owner = os.environ["ICE1_OWNER"]
    if not generation or not owner:
        parser.error("empty identity")
    catalog = publisher.catalog()
    connector = os.environ["ICE1_CONNECTOR"]
    if connector not in ("mysql", "postgresql"):
        parser.error("unsupported connector")
    identity = os.environ["ICE1_SERVER_ID"]
    engine = create_engine(
        os.environ["ICE1_JOURNAL_URI"], pool_pre_ping=True, hide_parameters=True
    )
    params = {"g": generation, "owner": owner}
    if args.command == "health":
        with engine.connect() as db:
            db.execute(
                text("""SELECT 1 FROM ice1_progress JOIN ice1_generations USING(generation)
                WHERE generation=:g AND owner=:owner AND heartbeat>now()-interval '90 seconds'"""),
                params,
            ).one()
        return
    if args.command == "initialize":
        schemas = json.loads(os.environ["ICE1_SCHEMAS"])
        if any(
            type(schemas[k].get("adaptive_sizing", False)) is not bool for k in routes
        ):
            parser.error("expected a boolean adaptive_sizing")
        if any(
            schemas[k].get("metadata_codec", "none") not in ("none", "gzip")
            for k in routes
        ):
            parser.error("expected metadata_codec none or gzip")
        Journal(engine, generation, {k: schemas[k]["keys"] for k in routes}).bind(
            owner, routes, connector, identity, initialize=True
        )
        for source, name in routes.items():
            publisher.initialize(
                catalog,
                name,
                generation,
                owner,
                fields=schemas[source]["fields"],
                keys=schemas[source]["keys"],
                metadata_codec=schemas[source].get("metadata_codec", "none"),
                adaptive_sizing=schemas[source].get("adaptive_sizing", False),
            )
        return

    def load():
        return {source: catalog.load_table(dest) for source, dest in routes.items()}

    if args.command == "reclaim":
        if args.source not in routes:
            parser.error("unknown source")
        tables = load()
        publisher.laggard(tables, generation, owner)
        if len({t.properties["ice1.sequence"] for t in tables.values()}) != 1:
            parser.error("finish pending group before maintenance")
        print(
            json.dumps(
                publisher.v3.reclaim(
                    tables[args.source], generation, owner, args.apply_plan
                )
            )
        )
        return
    tables = load()
    journal = Journal(
        engine,
        generation,
        {src: json.loads(t.properties["ice1.keys"]) for src, t in tables.items()},
    )
    if args.command != "takeover":
        journal.bind(owner, routes, connector, identity)
    for table in tables.values():
        journal.verify_cursor(int(table.properties.get("ice1.cursor", 0)))
    if args.command == "add-column":
        if not args.add:
            parser.error("expected --add SOURCE COLUMN TYPE")
        source, column, spec = args.add
        if source not in routes:
            parser.error("unknown source")
        publisher.laggard(tables, generation, owner)
        if len({t.properties["ice1.sequence"] for t in tables.values()}) != 1:
            parser.error("finish pending group before maintenance")
        publisher.add_column(tables[source], generation, owner, column, spec)
        return
    if args.command == "compact":
        if args.source not in routes:
            parser.error("unknown source")
        publisher.laggard(tables, generation, owner)
        if len({t.properties["ice1.sequence"] for t in tables.values()}) != 1:
            parser.error("finish pending group before maintenance")
        compacted = publisher.compact(
            tables[args.source], generation, owner, target_rows=args.target_rows
        )
        print(json.dumps({"source": args.source, "compacted": compacted}))
        return
    if args.command == "compact-journal":
        table = publisher.laggard(tables, generation, owner)
        frontier = int(table.properties.get("ice1.cursor", 0))
        count = 0
        while changed := journal.compact(frontier):
            count += changed
        print(json.dumps({"compacted_fragments": count}))
        return
    if args.command == "expire-metadata":
        for table in tables.values():
            print(
                publisher.expire_metadata(
                    table,
                    generation,
                    owner,
                    100,
                    int((time.time() - 30 * 86400) * 1000),
                )
            )
        return
    if args.command == "status":
        print(
            json.dumps(
                {
                    src: {
                        k: v
                        for k, v in table.properties.items()
                        if k.startswith("ice1.")
                    }
                    for src, table in tables.items()
                }
            )
        )
        return
    if args.command == "takeover":
        if not args.successor or args.successor == owner:
            parser.error("expected a fresh owner ID")
        journal.bind(owner, routes, connector, identity, successor=args.successor)
        for table in tables.values():
            if table.properties["ice1.owner"] != args.successor:
                publisher.takeover(table, generation, owner, args.successor)
        return
    table = publisher.laggard(tables, generation, owner)
    journal.advance(int(table.properties.get("ice1.cursor", 0)))
    guard = None
    if not os.getenv("ICE1_SQL_URI") or os.getenv("ICE1_SOURCE_URI"):
        guard = Guard(
            os.environ["ICE1_SOURCE_URI"],
            connector,
            os.environ["ICE1_SERVER_ID"],
            os.getenv("ICE1_SLOT", "debezium"),
        )
        print(json.dumps(guard.check(journal)), flush=True)
    limit = int(os.getenv("ICE1_BATCH_TRANSACTIONS", "1"))
    window_ms = int(os.getenv("ICE1_BATCH_WINDOW_MS", "0"))
    target_ms = int(os.getenv("ICE1_BATCH_TARGET_MS", "0"))
    if target_ms and (limit < 2 or not window_ms):
        parser.error(
            "adaptive batching requires at least two transactions and a positive window"
        )
    adaptive = AdaptiveWindow(target_ms, window_ms) if target_ms else None

    def heartbeat():
        with engine.begin() as db:
            db.execute(
                text("""UPDATE ice1_progress p SET heartbeat=now() FROM ice1_generations b
                WHERE p.generation=:g AND b.generation=p.generation AND b.owner=:owner RETURNING p.published"""),
                params,
            ).one()

    heartbeat()
    checked = time.monotonic()
    print("writer ready", flush=True)
    while True:
        if time.monotonic() - checked >= 30:
            if guard:
                print(json.dumps(guard.check(journal)), flush=True)
            print(json.dumps(journal.lag()), flush=True)
            heartbeat()
            checked = time.monotonic()
        publisher.laggard(tables, generation, owner)
        batch = group_delivery(
            journal,
            tables,
            connector == "postgresql",
            limit,
            window_ms=window_ms,
            adaptive=adaptive,
        )
        if batch:
            start = time.monotonic()
            metrics = publisher.publish_group(tables, owner, batch)
            journal.advance(batch["cursor"])
            elapsed_ms = (time.monotonic() - start) * 1000
            transactions = len(batch.get("transactions", [1]))
            if adaptive is not None:
                metrics["batch_budget_ms"] = adaptive.budget_ms
                if batch.get("transaction") is not None or "transactions" in batch:
                    adaptive.observe(
                        transactions, elapsed_ms, metrics["write_amplification"]
                    )
                metrics["batch_reserve_ms"] = round(adaptive.reserve_ms)
            print(
                json.dumps(
                    {
                        "sequence": batch["sequence"],
                        "rows": len(batch["events"]),
                        "transactions": transactions,
                        "publication_ms": round(elapsed_ms),
                        **metrics,
                    }
                ),
                flush=True,
            )


if __name__ == "__main__":
    run()
