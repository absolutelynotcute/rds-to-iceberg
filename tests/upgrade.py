"""uv run tests/upgrade.py PREVIOUS_BINARY NEW_BINARY"""
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess as sp
import sys
import tempfile

import duckdb
from crash_recovery import writer


old, new = map(Path, sys.argv[1:])
with tempfile.TemporaryDirectory() as tmp, duckdb.connect(config={'autoinstall_known_extensions': False}) as reader:
    reader.execute('LOAD iceberg')
    root = Path(tmp) / 'warehouse'
    options = ['--warehouse', str(root), '--ordered', '--key', 'id', '--listen', '127.0.0.1:0']
    identity = sp.check_output([old, *options, '--initialize'], text=True).strip()
    options.extend(['--verify-on-start', '--warehouse-id', identity])

    def send(client, seq):
        after = {'id': 1, 'amount': seq * 10}
        if seq >= 2:
            after['extra'] = seq
        if seq >= 3:
            after['added'] = 'new'
        body = {'op': 'u', 'source': {'table': 'orders'}, 'after': after}
        client.request('POST', '/events', json.dumps(body), {'Idempotency-Key': str(seq)})
        response = client.getresponse()
        response.read()
        assert response.status == 200

    def pointer():
        with sqlite3.connect(root / 'catalog.db') as db:
            (location,), = db.execute('SELECT metadata_location FROM iceberg_tables').fetchall()
        db.close()
        return location

    with writer([old, *options]) as client:
        send(client, 1)
        send(client, 2)
    previous = pointer()
    with writer([new, *options]) as client:
        send(client, 2)
        assert pointer() == previous
        send(client, 3)
    current = pointer()
    assert reader.execute('SELECT id,amount,extra FROM iceberg_scan(?)', [previous]).fetchall() == [(1,20,2)]
    assert reader.execute('SELECT id,amount,extra,added FROM iceberg_scan(?)', [current]).fetchall() == [(1,30,3,'new')]
    report = json.loads(sp.check_output([new, '--warehouse', root, '--warehouse-id', identity, 'verify']))
    assert report['checkpoint']['last_sequence'] == 3
    print('PASS: previous warehouse, replay, schema evolution and retained rows')
    for binary in (old, new):
        with binary.open('rb') as f:
            print(hashlib.file_digest(f, 'sha256').hexdigest())
