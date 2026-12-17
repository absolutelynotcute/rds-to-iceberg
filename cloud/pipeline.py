"""Transport journal pages to the native coordinator and encode durable receipts."""

import hashlib
import json
import time

import v3


class AdaptiveWindow:
    """Transient timing feedback only; never part of the group receipt."""

    def __init__(self, target_ms, cap_ms):
        if not 1 <= target_ms <= 60000 or not 1 <= cap_ms <= 10000:
            raise ValueError("expected target 1–60000 ms and window 1–10000 ms")
        self.target_ms = target_ms
        self.cap_ms = cap_ms
        self.probe_ms = min(5, cap_ms)
        self.desired_ms = self.probe_ms
        self.reserve_ms = 0
        self.last_commit = None
        self.budget_ms = 0

    def budget(self, oldest_seconds):
        # After a quiet period don't make the first change pay for an old burst.
        if self.last_commit is not None and time.monotonic() - self.last_commit >= 1:
            self.desired_ms = self.probe_ms
        remaining = self.target_ms - max(0, oldest_seconds * 1000) - self.reserve_ms
        self.budget_ms = max(0, min(self.desired_ms, int(remaining)))
        return self.budget_ms

    def observe(self, transactions, publication_ms, amplification):
        # React immediately to slow commits, decay the reserve on faster ones.
        self.reserve_ms = max(
            publication_ms, 0.75 * self.reserve_ms + 0.25 * publication_ms
        )
        now = time.monotonic()
        # A busy publisher can receive single transactions faster than the
        # initial probe. Grow for these too, not just already grouped bursts.
        busy = (
            self.last_commit is not None
            and (now - self.last_commit) * 1000 <= publication_ms + 25
        )
        if transactions > 1 or busy:
            step = self.desired_ms if (amplification or 0) >= 10 else self.probe_ms
            self.desired_ms = min(self.cap_ms, self.desired_ms + step)
        else:
            self.desired_ms = max(self.probe_ms, self.desired_ms // 2)
        self.last_commit = now


def group_delivery(
    journal, tables, pg, limit=1, timeout=10, *, window_ms=0, adaptive=None
):
    if not 0 <= window_ms <= 10000:
        raise ValueError("batch window must be 0–10000 ms")
    deadline = time.monotonic() + timeout
    collect_until = None
    if adaptive is not None:
        adaptive.budget_ms = 0

    def page(after, wait):
        nonlocal collect_until
        if not wait and collect_until is None and (adaptive is None or replay):
            collect_until = min(deadline, time.monotonic() + window_ms / 1000)
        while not (rows := journal.page(after)):
            # Only sample lag once a complete group could be published and
            # the journal is dry. Never extend the deadline on another wakeup.
            if not wait and collect_until is None:
                now = time.monotonic()
                if now >= deadline:
                    break
                budget = adaptive.budget(journal.lag()["oldest_seconds"])
                collect_until = min(deadline, now + budget / 1000)
            remaining = (deadline if wait else collect_until) - time.monotonic()
            if remaining <= 0:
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
    replay = len({t["sequence"] for t in plan["tables"].values()}) > 1
    if replay:
        window_ms = 0  # Replay already has a fixed boundary.
    elif adaptive is not None and 32 < limit <= 128 and not any(
        t["partial"] for t in plan["tables"].values()
    ):
        age_ms = journal.lag()["oldest_seconds"] * 1000
        if age_ms >= adaptive.target_ms / 2:
            # Drain available transactions without waiting for a larger group.
            plan["limit"] = min(limit, 128 if age_ms >= adaptive.target_ms else 64)
            collect_until = 0.0
        else:
            plan["limit"] = 32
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
