"""Transport journal pages to the native coordinator and encode durable receipts."""

import hashlib
import json
import time

import v3


def group_delivery(journal, tables, pg, limit=1, timeout=10):
    deadline = time.monotonic() + timeout

    def page(after, wait):
        while not (rows := journal.page(after)):
            remaining = deadline - time.monotonic()
            if not wait or remaining <= 0:
                break
            journal.wait(min(remaining, 1.0))
        return (
            "[" + ",".join(f"[{seq},{body}]" for seq, body in rows) + "]\n"
        ).encode()

    plan = {"generation": journal.generation, "pg": pg, "limit": limit, "tables": {}}
    for name, table in tables.items():
        props = table.properties
        if props["ice1.generation"] != journal.generation:
            raise ValueError("wrong generation")
        plan["tables"][name] = {
            "sequence": int(props["ice1.sequence"]),
            "cursor": int(props.get("ice1.cursor", 0)),
            "partial": props.get("ice1.snapshot") == "partial",
            "count": int(props.get("ice1.count", 1)),
        }
    parts = v3.native(next(iter(tables.values())).catalog).request(plan, page)
    if not parts:
        return None
    first = parts[0]
    if len(parts) == 1:
        return first
    # Keep the canonical receipt encoding stable across interrupted upgrades.
    receipts = [
        [
            p["transaction"],
            p["cursor"],
            len(p["events"]),
            hashlib.sha256(
                json.dumps(
                    p, sort_keys=True, separators=(",", ":"), allow_nan=False
                ).encode()
            ).hexdigest(),
        ]
        for p in parts
    ]
    return dict(
        first,
        transaction=None,
        transactions=receipts,
        cursor=parts[-1]["cursor"],
        events=[e for p in parts for e in p["events"]],
    )
