"""Small-table publication experiment. Input is a trusted, sequenced transaction."""

import hashlib
import json
import os

import pyarrow as pa
from pyiceberg.catalog import load_catalog

import v3
from rows import schema


def catalog():
    props = {"warehouse": os.environ["ICE1_WAREHOUSE"]}
    if uri := os.getenv("ICE1_SQL_URI"):
        props.update(type="sql", uri=uri)
        props["s3.endpoint"] = os.environ["ICE1_S3_ENDPOINT"]
        props["s3.region"] = "us-east-1"
    else:
        props.update(type="glue")
    return load_catalog("ice1", **props)


def initialize(
    cat,
    name,
    generation,
    owner,
    fields=None,
    keys=("id",),
    *,
    metadata_codec="none",
    adaptive_sizing=False,
):
    if type(adaptive_sizing) is not bool:
        raise ValueError("expected a boolean adaptive_sizing")
    if metadata_codec not in ("none", "gzip"):
        raise ValueError("expected metadata_codec none or gzip")
    if fields is None:
        fields = {"id": "int", "amount": "int"}
    v3.initialize(
        cat,
        name,
        schema=schema(fields, keys),
        properties={
            "ice1.fields": json.dumps(fields),
            "ice1.keys": json.dumps(keys),
            "ice1.generation": generation,
            "ice1.sequence": "0",
            "ice1.owner": owner,
            "write.metadata.compression-codec": metadata_codec,
            "ice1.adaptive-sizing": str(adaptive_sizing).lower(),
        },
    )


def require_owner(table, generation, owner):
    if (table.properties["ice1.generation"], table.properties["ice1.owner"]) != (
        generation,
        owner,
    ):
        raise ValueError("source generation or writer changed")


def takeover(table, generation, owner, successor):
    require_owner(table, generation, owner)
    if not successor or successor == owner:
        raise ValueError("expected fresh writer identity")
    v3.commit(table, {"ice1.owner": successor})


def digest_of(batch):
    return hashlib.sha256(
        json.dumps(
            batch, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
    ).hexdigest()


def publish(table, owner, batch):
    require_owner(table, batch["generation"], owner)
    seq = batch["sequence"]
    if type(seq) is not int or seq < 1 or not batch["events"]:
        raise ValueError("invalid delivery")
    digest = digest_of(batch)
    current = int(table.properties["ice1.sequence"])
    if seq == current and digest == table.properties["ice1.digest"]:
        return False
    if seq != current + 1:
        raise ValueError("out of order or conflicting delivery")
    submit({"": table}, owner, batch, digest)
    return True


def target(source, table):
    fields = json.loads(table.properties["ice1.fields"])
    keys = json.loads(table.properties["ice1.keys"])
    expected = schema(fields, keys)
    actual = table.schema().as_arrow()
    if expected.names != actual.names or any(
        not (
            f.type == a.type
            or (pa.types.is_string(f.type) and pa.types.is_large_string(a.type))
            or (pa.types.is_binary(f.type) and pa.types.is_large_binary(a.type))
        )
        for f, a in zip(expected, actual, strict=True)
    ):
        raise ValueError("unexpected Iceberg schema")
    return {
        "source": source,
        "table": table.name(),
        "location": table.metadata_location,
        "metadata": table.metadata.model_dump(
            mode="json", by_alias=True, exclude_none=True
        ),
    }


def submit(tables, owner, batch, digest):
    cat = next(iter(tables.values())).catalog
    targets = {t.name(): t for t in tables.values()}
    if len(targets) != len(tables) or any(
        t.catalog is not cat for t in targets.values()
    ):
        raise ValueError("expected distinct tables in one catalog")
    return v3.native(cat).request(
        {
            "owner": owner,
            "digest": digest,
            "batch": batch,
            "targets": [target(name, t) for name, t in tables.items()],
        },
        targets=targets,
    )


def laggard(tables, generation, owner):
    """All configured tables participate in every delivery, including no-ops."""
    for table in tables.values():
        require_owner(table, generation, owner)
    ordered = sorted(tables.values(), key=lambda t: int(t.properties["ice1.sequence"]))
    low, high = ordered[0], ordered[-1]
    if int(high.properties["ice1.sequence"]) - int(low.properties["ice1.sequence"]) > 1:
        raise ValueError("divergent publication frontiers")
    return low


def publish_group(tables, owner, batch):
    """Reapply an identical journal transaction from the least advanced cursor."""
    first = laggard(tables, batch["generation"], owner)
    if batch["sequence"] != int(first.properties["ice1.sequence"]) + 1:
        raise ValueError("unexpected group sequence")
    if not batch["events"] or "" in tables:
        raise ValueError("invalid group")
    digest = digest_of(batch)
    if any(
        int(t.properties["ice1.sequence"]) == batch["sequence"]
        and t.properties.get("ice1.group") != digest
        for t in tables.values()
    ):
        raise ValueError("out of order or conflicting delivery")
    return submit(tables, owner, batch, digest)


def add_column(table, generation, owner, column, spec):
    """Stopped writer, drained journal, new nullable column with NULL default."""
    import re

    from pyiceberg.schema import Schema
    from pyiceberg.types import NestedField

    require_owner(table, generation, owner)
    fields = json.loads(table.properties["ice1.fields"])
    if not re.fullmatch("[a-z][a-z0-9_]*", column) or column in fields:
        raise ValueError("expected a fresh column name")
    fields[column] = spec
    arrow = schema(fields, json.loads(table.properties["ice1.keys"]))
    converted = table.catalog._convert_schema_if_needed(arrow)
    added = converted.find_field(column)
    current = table.schema()
    next_id = max(table.metadata.last_column_id, current.highest_field_id) + 1
    new = Schema(
        *current.fields,
        NestedField(
            field_id=next_id,
            name=column,
            field_type=added.field_type,
            required=False,
        ),
        identifier_field_ids=list(current.identifier_field_ids),
    )
    v3.commit(
        table,
        {"ice1.fields": json.dumps(fields)},
        schema=new.model_dump(mode="json", by_alias=True),
    )


def compact(table, generation, owner, target_rows=4096):
    """Offline rewrite into disjoint key-range files in a single manifest, preserving v3 lineage."""
    require_owner(table, generation, owner)
    if type(target_rows) is not int or target_rows < 1:
        raise ValueError("expected positive target_rows")
    if table.current_snapshot() is None:
        return False
    v3.commit(table, {}, compact=True, target_rows=target_rows)
    return True


def expire_metadata(table, generation, owner, keep, older_than_ms):
    """Offline only. Remove old snapshot references, never delete objects."""
    require_owner(table, generation, owner)
    if keep < 2 or older_than_ms < 0:
        raise ValueError("retain at least two snapshots")
    retained = {ref.snapshot_id for ref in table.metadata.refs.values()}
    previous = json.loads(table.properties.get("ice1.previous", "{}"))
    if previous.get("snapshot_id") is not None:
        retained.add(previous["snapshot_id"])
    history = sorted(
        table.metadata.snapshots, key=lambda snapshot: snapshot.sequence_number
    )
    candidates = [
        snap.snapshot_id
        for snap in history[:-keep]
        if snap.timestamp_ms < older_than_ms and snap.snapshot_id not in retained
    ]
    if candidates:
        v3.commit(table, {}, expire=candidates)
    return len(candidates)


def consistent_scans(tables, generation):
    """Pin one complete group across freshly loaded tables, including during recovery."""
    sequences = {name: int(t.properties["ice1.sequence"]) for name, t in tables.items()}
    frontier = min(sequences.values())
    if frontier < 1 or max(sequences.values()) > frontier + 1:
        raise ValueError("no common frontier, reload tables")
    groups = set()
    scans = {}
    for name, t in tables.items():
        props = t.properties
        if props["ice1.generation"] != generation:
            raise ValueError("wrong generation")
        if sequences[name] == frontier:
            snapshot = t.current_snapshot()
            sid = snapshot.snapshot_id if snapshot else None
            group = props.get("ice1.group")
            state = props.get("ice1.snapshot")
            participant = props.get("ice1.participant")
        else:
            previous = json.loads(props.get("ice1.previous", "{}"))
            sid = previous.get("snapshot_id")
            group = previous.get("group")
            state = previous.get("state")
            participant = previous.get("participant")
        if (
            not group
            or participant != name
            or state != "complete"
            or not sid
            or not t.snapshot_by_id(sid)
        ):
            raise ValueError("missing or incomplete group snapshot")
        groups.add(group)
        scans[name] = t.scan(snapshot_id=sid)
    if len(groups) != 1:
        raise ValueError("conflicting group receipts")
    return frontier, scans
