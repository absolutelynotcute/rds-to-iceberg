"""Independent Iceberg scans of disposable local warehouses, not raw Parquet reads.

Run with uv run tests/interop.py after cargo build --locked and installing
DuckDB's iceberg extension. See README.md for the offline reproduction command.
https://py.iceberg.apache.org/api/
https://duckdb.org/docs/stable/core_extensions/iceberg/overview
"""
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5", "pyiceberg[pyarrow]==0.12.0", "pyarrow==25.0.1"]
# ///
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile

import duckdb
import pyiceberg
from pyiceberg.table import StaticTable


def event(op, after=None, before=None):
    return {'source': {'table': 'orders', 'ts_ms': 1700000000123},
            'op': op, 'before': before, 'after': after}


def initialize(root, *args):
    cmd = ['target/debug/ice1', '--warehouse', root, *args]
    identity = subprocess.check_output(cmd + ['--initialize'], text=True, timeout=10).strip()
    return cmd + ['--warehouse-id', identity, '--verify-on-start']


def publish(cmd, *events):
    # Restart for each snapshot. Resolve the current pointer independently;
    # guessing the newest file could accidentally read an unpublished snapshot.
    data = ''.join(json.dumps(e, ensure_ascii=False) + '\n' for e in events)
    subprocess.run(cmd, input=data.encode(), check=True, timeout=20)
    path = Path(cmd[2]) / 'catalog.db'
    db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)
    try:
        [(location,)] = db.execute('SELECT metadata_location FROM iceberg_tables').fetchall()
        return location
    finally:
        db.close()


def history(reader):
    with tempfile.TemporaryDirectory() as root:
        cmd = initialize(root)
        text = '雪 🦀 café\n\t"\\\x00'
        first = {'id': -(2**63), 'note': text, 'enabled': False, 'ratio': -1.25, 'late': None}
        second = {'id': 2**63 - 1, 'note': '', 'enabled': True, 'ratio': 0.5, 'late': 'new'}
        initial = publish(cmd, event('r', first))
        assert 'late' not in StaticTable.from_metadata(initial).schema().column_names
        publish(cmd, event('u', second, first))
        latest = publish(cmd, event('d', before=second), None)
        expected = [dict(row, __op=op, __source_ts_ms=1700000000123)
                    for row, op in [(first, 'r'), (second, 'u'), (second, 'd')]]
        table = StaticTable.from_metadata(latest)
        assert len(table.snapshots()) == 3
        assert table.metadata.format_version == 3 and table.metadata.next_row_id == 3
        assert sorted((s.sequence_number, s.first_row_id) for s in table.snapshots()) == [(1, 0), (2, 1), (3, 2)]
        arrow_rows = table.scan().to_arrow().to_pylist()
        result = reader.execute('SELECT * FROM iceberg_scan(?)', [latest])
        names = [column[0] for column in result.description]
        sql_rows = [dict(zip(names, row, strict=True)) for row in result.fetchall()]
        for rows in (arrow_rows, sql_rows):
            # Compare JSON encodings so True vs 1 and 0.0 vs 0 cannot pass as equal.
            assert sorted(json.dumps(r, sort_keys=True) for r in rows) == sorted(
                json.dumps(r, sort_keys=True) for r in expected), rows
    print('PASS: DuckDB and PyIceberg history, all scalar types, Unicode, nulls and additive evolution')


def keyed(reader):
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch) / 'warehouse'
        cmd = initialize(root, '--key', 'tenant,id')
        def row(tenant, number, value):
            return {'tenant': tenant, 'id': number, 'value': value}

        def scan(location):
            return reader.execute('SELECT tenant,id,value FROM iceberg_scan(?) ORDER BY tenant,id',
                                  [location]).fetchall()

        a, b = row('a', 1, 'first'), row('b', 1, 'other')
        first = publish(cmd, event('r', a), event('r', b))
        original = [('a', 1, 'first'), ('b', 1, 'other')]
        assert scan(first) == original
        incomplete = event('u', {'tenant': 'a', 'id': 1})
        rejected = subprocess.run(cmd, input=json.dumps(incomplete).encode(), timeout=20)
        assert rejected.returncode != 0
        with sqlite3.connect((root / 'catalog.db').as_uri() + '?mode=ro', uri=True) as db:
            assert db.execute('SELECT metadata_location FROM iceberg_tables').fetchall() == [(first,)]
        assert scan(first) == original
        moved = row('a', 2, 'moved')
        second = publish(cmd, event('u', moved, a))
        assert scan(second) == [('a', 2, 'moved'), ('b', 1, 'other')]
        reused = row('a', 1, 'reused')
        third = publish(cmd, event('c', reused), event('u', row('a', 2, 'updated'), moved),
                        event('d', before=b))
        # Scan this metadata version for the first time only after restoration.
        backup = Path(scratch) / 'backup'
        offline = ['target/debug/ice1', '--warehouse', root]
        result = json.loads(subprocess.check_output(offline + ['backup', backup], timeout=20))
        root.rename(Path(scratch) / 'original')
        restore = offline + ['restore', backup, '--sha256', result['sha256']]
        restored = json.loads(subprocess.check_output(restore, timeout=20))
        assert restored['restored'] and restored['verification'] == result['verification']
        assert scan(third) == [('a', 1, 'reused'), ('a', 2, 'updated')]
        last = publish(cmd, event('d', before=reused), event('d', before={'tenant': 'a', 'id': 2}))
        assert scan(last) == []
        assert scan(first) == original
    print('PASS: DuckDB restored composite keys, equality deletes, reuse, subsequent writes and retained history')


def retained_deletes(reader):
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch) / 'warehouse'
        rules = Path(scratch) / 'rules.json'
        rules.write_text(json.dumps({'version': 1, 'default': 'exclude', 'tables': [
            {'source': {'table': 'orders'}, 'include': True, 'key': ['id'], 'keep_deletes': True}]}))
        cmd = initialize(root, '--table-rules', rules)

        def scan(path):
            return reader.execute('SELECT id,n,__op FROM iceberg_scan(?) ORDER BY id', [path]).fetchall()

        a, b = {'id': 1, 'n': 10}, {'id': 2, 'n': 20}
        publish(cmd, event('c', a))
        moved = publish(cmd, event('u', b, a))
        assert scan(moved) == [(1,10,'d'),(2,20,'u')]
        deleted = publish(cmd, event('d', before=b))
        assert scan(deleted) == [(1,10,'d'),(2,20,'d')]
        reused = publish(cmd, event('c', {'id': 1, 'n': 11}))
        assert scan(reused) == [(1,11,'c'),(2,20,'d')]
        assert scan(deleted) == [(1,10,'d'),(2,20,'d')]
        print('PASS: retained deletes, complete old image on moves, reuse and time travel')


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError('Assertions must be enabled for interoperability checks')
    with duckdb.connect(config={'autoinstall_known_extensions': False}) as reader:
        reader.execute('LOAD iceberg')
        version, = reader.execute("SELECT extension_version FROM duckdb_extensions() WHERE extension_name='iceberg'").fetchone()
        print('DuckDB', duckdb.__version__, 'iceberg', version, 'PyIceberg', pyiceberg.__version__)
        history(reader)
        keyed(reader)
        retained_deletes(reader)
