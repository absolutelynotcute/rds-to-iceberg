"""Check completed local qualification logs before quoting results."""

import argparse
import json
from pathlib import Path


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(path, engine):
    header, *rows = map(json.loads, path.read_text().splitlines())
    check(header["engine"] == engine and header["event"] == "snapshot", "wrong source")
    check(rows and rows[-1]["event"] == "pass", "incomplete run")
    samples = {}
    for row in rows:
        n = row["transactions"]
        check(
            row["engine"] == engine and n > max(samples, default=0), "unexpected sample"
        )
        check(
            row["event"] == ("pass" if row is rows[-1] else "progress"),
            "unexpected event",
        )
        check(
            row["sequence"] == header["sequence"] + n and row["rollbacks"] == n,
            "checkpoint mismatch",
        )
        base = 2 * header["width"] + 3
        check(base * n <= row["changes"] <= (base + 1) * n, "change count mismatch")
        check(
            sum(row["crashes"].values()) == (n if header["faults"] else 0),
            "kill count mismatch",
        )
        samples[n] = row["digest"]
    if header["cycles"]:
        check(n == header["cycles"], "wrong cycle count")
    else:
        check(row["elapsed"] >= header["seconds"], "short soak")
    if header["faults"]:
        check(
            set(row["crashes"]) == {"upload", "orders", "ledger"}, "missing crash point"
        )
    del header["engine"]
    return header, samples, row


def report(mysql, postgresql, rate):
    a, left, m = read(mysql, "mysql")
    b, right, p = read(postgresql, "postgresql")
    check(a == b, "different workloads")
    common = left.keys() & right.keys()
    check(common and all(left[i] == right[i] for i in common), "divergent model")
    if a["cycles"]:
        check(left == right and m["crashes"] == p["crashes"], "different coverage")
    for row in (m, p):
        speed = row["changes"] / row["elapsed"]
        print(
            row["engine"],
            row["transactions"],
            "transactions",
            round(speed, 1),
            "changes/s",
            row["p95_ms"],
            "ms p95",
            row["crashes"],
        )
        if rate:
            check(
                not a["interval"]
                and not a["faults"]
                and speed >= 1000
                and row["p95_ms"] < 5000,
                "throughput or latency gate failed",
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mysql", type=Path)
    parser.add_argument("postgresql", type=Path)
    parser.add_argument("--rate", action="store_true")
    args = parser.parse_args()
    report(args.mysql, args.postgresql, args.rate)
