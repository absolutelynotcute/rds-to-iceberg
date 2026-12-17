"""Small-table local publication stress. No credentials, no external sources."""

import argparse
import json
import random
import resource
import statistics
import time
from pathlib import Path

from check import fixture, pub


def native_peak_kib(cat):
    status = Path(f"/proc/{cat._ice1_writer.child.pid}/status")
    if status.exists():
        for line in status.read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    return None


def test(seconds, limit, expire):
    rng = random.Random(42)
    with fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        name = "cdc.load"
        pub.initialize(cat, name, "load", "owner")
        source = {}
        timings = []
        began = time.monotonic()
        seq = 0
        while time.monotonic() - began < seconds or seq == 0:
            seq += 1
            events = []
            for _ in range(100):
                k = rng.randrange(limit)
                if k in source and rng.random() < 0.25:
                    events.append({"op": "d", "before": {"id": k}})
                    del source[k]
                else:
                    amount = rng.randrange(100000)
                    events.append(
                        {
                            "op": "u" if k in source else "c",
                            "after": {"id": k, "amount": amount},
                        }
                    )
                    source[k] = amount
            batch = {"generation": "load", "sequence": seq, "events": events}
            start = time.monotonic()
            pub.publish(cat.load_table(name), "owner", batch)
            timings.append(1000 * (time.monotonic() - start))
            if expire and seq % 25 == 0:
                pub.expire_metadata(
                    cat.load_table(name), "load", "owner", 32, int(time.time() * 1000)
                )
            if seq % 10 == 0:
                assert not pub.publish(cat.load_table(name), "owner", batch)
            if seq % 25 == 0 or time.monotonic() - began >= seconds:
                path = cat.load_table(name).metadata_location
                rows = reader.execute(
                    "SELECT id,amount FROM iceberg_scan(?) ORDER BY id", [path]
                ).fetchall()
                assert rows == sorted(source.items())
                elapsed = time.monotonic() - began
                print(
                    json.dumps(
                        {
                            "seconds": round(elapsed, 1),
                            "events": seq * 100,
                            "rate": round(seq * 100 / elapsed),
                            "p50_ms": round(statistics.median(timings), 1),
                            "p95_ms": round(
                                sorted(timings)[int(0.95 * len(timings))], 1
                            ),
                            "native_peak_kib": native_peak_kib(cat),
                            "max_rss_kib": resource.getrusage(
                                resource.RUSAGE_SELF
                            ).ru_maxrss,
                        }
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--keys", type=int, default=1000)
    parser.add_argument("--expire", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.keys <= 10000 or not 1 <= args.seconds <= 300:
        parser.error(
            "use 1-10000 keys and 1-300 seconds for the in-memory object store"
        )
    test(args.seconds, args.keys, args.expire)
