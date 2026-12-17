"""Sandbox-only writer entry point. Die after the first durable table commit."""

import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, "/opt/ice1")
import publisher
import service

read = service.Journal.page


def gate(self, cursor):
    ready = Path("/tmp/ice1-ready")
    if not ready.exists():
        ready.touch()
    item = read(self, cursor)
    stop = Path("/run/ice/gate")
    if item and json.loads(item[0][1]).get("op") == "r" and stop.exists():
        end = time.monotonic() + 40
        while stop.exists():
            if time.monotonic() > end:
                raise TimeoutError("snapshot gate")
            time.sleep(0.05)

    return item


service.Journal.page = gate
original = publisher.v3.accept


def interrupted(table, *args, **kwargs):
    original(table, *args, **kwargs)
    if Path("/run/ice/armed").exists():
        Path("/run/ice/armed").rename("/run/ice/interrupted")
        os._exit(71)


publisher.v3.accept = interrupted
service.run()
