"""Explicit immutable keys and scalar types. Reject lossy or missing fields."""

import re

import pyarrow as pa

TYPES = {
    "int": pa.int64(),
    "text": pa.string(),
    "boolean": pa.bool_(),
    "bytes": pa.binary(),
    "date": pa.date32(),
    "utc": pa.timestamp("us", tz="UTC"),
    "json": pa.string(),
    "uint64": pa.decimal128(20, 0),
}


def dtype(spec):
    if match := re.fullmatch(r"decimal\((\d+),(\d+)\)", spec):
        precision, scale = map(int, match.groups())
        if 0 <= scale <= precision <= 38 and precision:
            return pa.decimal128(precision, scale)
    return TYPES[spec]


def schema(fields, keys):
    if not keys or len(set(keys)) != len(keys) or not set(keys) <= fields.keys():
        raise ValueError("explicit primary key required")
    if any(fields[k] not in ("int", "text", "boolean", "uint64") for k in keys):
        raise ValueError("unsupported key type")
    if len({k.lower() for k in fields}) != len(fields):
        raise ValueError("ambiguous column names")
    return pa.schema([(k, dtype(v)) for k, v in fields.items()])
