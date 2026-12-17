#!/usr/bin/env python3
"""Read the newest numbered local sandbox manifest or an explicit path. No AWS calls."""

import argparse
import datetime as dt
import json
from pathlib import Path


def report(path):
    run = json.loads(path.read_text())
    events = run["events"]
    kinds = {event["event"] for event in events}
    clean = "verified_clean" in kinds
    passed = "test_pass" in kinds
    now = dt.datetime.now(dt.UTC)
    age = (now - dt.datetime.fromisoformat(events[-1]["at"])).total_seconds()
    status = "PASS" if passed else "NO PASS RECORDED"
    if not passed and not clean:
        status += " (possibly interrupted)" if age > 180 else " (recent activity)"
    print(path)
    print(run["run"], run["region"], status)
    print("Cleanup", "VERIFIED" if clean else "UNCONFIRMED")
    print("Watchdog deadline", dt.datetime.fromtimestamp(run["expiry"], dt.UTC))
    for engine in ("mysql", "aurora"):
        phases = [
            e["phase"]
            for e in events
            if e["event"] == "published" and e["source"] == engine
        ]
        checks = [
            e
            for e in events
            if e["event"] == "reconcile" and e["generation"].endswith("_" + engine)
        ]
        success = any(
            e["event"] == "source_pass" and e["source"] == engine for e in events
        )
        print(engine, "PASS" if success else "no completion marker", ", ".join(phases))
        if checks:
            print(
                "  matched table reads",
                sum(e["actual"] == e["source"] for e in checks),
                "of",
                len(checks),
            )
            for e in checks:
                if e["actual"] != e["source"]:
                    print("  MISMATCH", e["phase"], e["table"])
        for e in events:
            if (
                e["event"] in ("contention", "history", "partial_visibility")
                and e["source"] == engine
            ):
                print(
                    " ",
                    e["event"],
                    {k: v for k, v in e.items() if k not in ("at", "source", "event")},
                )
    print("Last event", events[-1]["at"], events[-1]["event"])
    for e in [x for x in events if x["event"] != "budget"][-4:]:
        print(
            e["at"][11:19],
            "UTC",
            e["event"],
            *(e[k] for k in ("part", "stage", "stack", "phase", "table") if k in e),
        )
    print("Private log", path.with_suffix(".log"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", nargs="?", type=Path)
    args = parser.parse_args()
    directory = Path.home() / ".local/state/ice1-goal2"
    path = args.manifest or max(
        (p for p in directory.glob("run*.json") if p.stem[3:].isdigit()),
        key=lambda p: int(p.stem[3:]),
        default=None,
    )
    if not path:
        parser.error("No numbered manifest found. Supply a path.")
    report(path)
