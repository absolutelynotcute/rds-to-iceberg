"""Read the committed metadata chain of a short, unexpired sandbox generation."""

import json
from concurrent.futures import ThreadPoolExecutor
from itertools import pairwise


def audit(cat, db, generation, last):
    import publisher

    stamps = []
    contention_times = []
    for name in ("orders", "ledger"):
        table = cat.load_table(f"{db}.{generation}_{name}")
        prefix = table.location().rstrip("/") + "/metadata/"

        def properties(path, prefix=prefix, table=table):
            if not path.startswith(prefix):
                raise ValueError("unexpected metadata history path")
            with table.io.new_input(path).open() as stream:
                meta = json.load(stream)
            props = meta["properties"]
            return (
                int(props["ice1.sequence"]),
                props.get("ice1.digest"),
                meta["last-updated-ms"],
            )

        files = [entry.metadata_file for entry in table.metadata.metadata_log] + [
            table.metadata_location
        ]
        with ThreadPoolExecutor(max_workers=4) as pool:
            history = list(pool.map(properties, files))
        seen = {}
        for seq, digest, ts in history:
            if not seq:
                continue
            if not digest or seen.setdefault(seq, digest) != digest:
                raise ValueError("receipt changed")
        if list(seen) != list(range(1, last + 1)):
            raise ValueError("missing or reordered receipts")
        fourth = [ts for seq, _, ts in history if seq == 4]
        if len(fourth) != 1:
            raise ValueError("unexpected replay of interrupted commit")
        stamps.append(fourth[0])
        contention_times.append({seq: ts for seq, _, ts in history if seq >= 28})
        batch = {
            "generation": generation,
            "sequence": last,
            "events": [{"op": "invalid"}],
        }
        for owner, reason in [
            ("stale", "source generation or writer changed"),
            (table.properties["ice1.owner"], "out of order or conflicting delivery"),
        ]:
            try:
                publisher.publish(table, owner, batch)
            except ValueError as exc:
                if str(exc) != reason:
                    raise
            else:
                raise RuntimeError("accepted invalid retry")
    orders, ledger = contention_times
    # Rust constructs all metadata before the first catalog CAS. These times
    # describe preparation only, even when the commits are seconds apart.
    prepared = [max(orders[i], ledger[i]) for i in range(28, last + 1)]
    return {
        "preparation_interval_ms": [b - a for a, b in pairwise(prepared)],
        "table_preparation_gap_ms": [
            abs(orders[i] - ledger[i]) for i in range(28, last + 1)
        ],
        "receipts_per_table": last,
        "sequence_4_preparation_gap_ms": abs(stamps[0] - stamps[1]),
        "invalid_retries_rejected": 4,
    }
