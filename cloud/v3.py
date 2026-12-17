"""Serial client for the native ice1-v3 publisher."""

import json
import os
import subprocess
import threading
import weakref
from pathlib import Path

from pyiceberg.exceptions import CommitFailedException
from pyiceberg.schema import assign_fresh_schema_ids
from pyiceberg.table.metadata import TableMetadataUtil

BINARY = os.environ.get(
    "ICE1_V3_BIN", Path(__file__).resolve().parents[1] / "target/debug/ice1-v3"
)


def stop(child):
    if child.poll() is None:
        child.kill()
    child.wait()
    child.stdout.close()
    child.stdin.close()


class NativeWriter:
    """One serial file builder per catalog. A restart only loses cached bytes."""

    def __init__(self):
        self.child = subprocess.Popen(
            [BINARY],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            env={
                k: v
                for k, v in os.environ.items()
                if k.startswith("AWS_")
                or k in ("HOME", "ICE1_SQL_URI", "ICE1_WAREHOUSE", "ICE1_S3_ENDPOINT")
            },
        )
        self.close = weakref.finalize(self, stop, self.child)
        self.lock = threading.Lock()

    def request(self, request, page=None, targets=None, cleanup=False):
        with self.lock:
            watchdog = threading.Timer(120, self.child.kill)
            watchdog.start()
            try:
                if cleanup:
                    self.child.stdin.write(b"reclaim ")
                elif page:
                    self.child.stdin.write(b"assemble ")
                elif targets:
                    self.child.stdin.write(b"group ")
                self.child.stdin.write(
                    json.dumps(request, allow_nan=False, separators=(",", ":")).encode()
                    + b"\n"
                )
                self.child.stdin.flush()
                line = self.child.stdout.readline()
                while page and line.startswith(b"{"):
                    self.child.stdin.write(page(**json.loads(line)))
                    self.child.stdin.flush()
                    line = self.child.stdout.readline()
                while targets and line:
                    receipt = json.loads(line)
                    if "committed" not in receipt:
                        break
                    accept(targets[tuple(receipt["committed"])], receipt["receipt"])
                    self.child.stdin.write(b"ok\n")
                    self.child.stdin.flush()
                    line = self.child.stdout.readline()
                if not line:
                    if self.child.wait() == 1:
                        raise ValueError("native v3 writer rejected request")
                    raise RuntimeError("native writer exited before completion")
                message = json.loads(line)
            except BaseException:
                self.close()
                raise
            finally:
                watchdog.cancel()
            if page or cleanup:
                return message
            if message.get("conflict"):
                raise CommitFailedException("stale catalog pointer")
            self.reads = message["reads"]
            self.parquet_reads = message["parquet_reads"]
            if targets:
                if not message.get("done"):
                    raise RuntimeError("missing group completion")
                metrics = message["io"]
                logical = metrics["logical_bytes"]
                metrics["write_amplification"] = (
                    round(metrics["parquet_write_bytes"] / logical, 3) if logical else None
                )
                return metrics
            return message["location"], TableMetadataUtil.parse_obj(message["metadata"])


def accept(table, receipt):
    table.metadata = TableMetadataUtil.parse_obj(receipt["metadata"])
    table.metadata_location = receipt["location"]


def native(cat):
    writer = getattr(cat, "_ice1_writer", None)
    if writer is None or writer.child.poll() is not None:
        cat._ice1_writer = writer = NativeWriter()
    return writer


def build(cat, table, request):
    return native(cat).request(dict(request, table=table))


def initialize(cat, name, schema, properties):
    if {"_row_id", "_last_updated_sequence_number"}.intersection(schema.names):
        raise ValueError("reserved lineage column")
    schema = assign_fresh_schema_ids(cat._convert_schema_if_needed(schema))
    root = cat._resolve_table_location(None, *name.split("."))
    if hasattr(cat, "engine") and not cat.namespace_exists(name.split(".")[0]):
        raise ValueError("missing namespace")
    build(
        cat,
        name.split("."),
        {
            "location": root,
            "schema": schema.model_dump(mode="json", by_alias=True),
            "properties": properties,
        },
    )


def commit(table, props, **kwargs):
    if table.metadata.format_version != 3:
        raise ValueError("expected v3")
    cat = table.catalog
    db, name = table.name()
    prior = table.metadata_location
    request = {
        "metadata": table.metadata.model_dump(
            mode="json", by_alias=True, exclude_none=True
        ),
        "location": prior,
        "properties": props,
        **kwargs,
    }
    table.metadata_location, table.metadata = build(cat, (db, name), request)


def reclaim(table, generation, owner, apply=None):
    return native(table.catalog).request(
        {
            "table": table.name(),
            "head": table.metadata_location,
            "generation": generation,
            "owner": owner,
            "apply": apply,
        },
        cleanup=True,
    )
