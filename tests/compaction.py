"""Compaction and process exits with independent expected rows."""
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
import json
import os
from pathlib import Path
import sqlite3
import subprocess as sp
import tempfile

import duckdb
from crash_recovery import test_binary, writer


def exercise(reader, binary, keyed):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / 'warehouse'
        cmd = ['target/debug/ice1', '--warehouse', str(root)]
        mode = ['--ordered'] + (['--key', 'id'] if keyed else [])
        serve = mode + ['--listen', '127.0.0.1:0']
        identity = sp.check_output(cmd + serve + ['--initialize'], text=True).strip()
        cmd += ['--warehouse-id', identity]

        def current():
            with sqlite3.connect(root / 'catalog.db') as db:
                pair, = db.execute('SELECT table_name,metadata_location FROM iceberg_tables').fetchall()
            db.close()
            return pair

        def send(client, seq, op, row):
            event = {'op': op, 'source': {'table': 'items'}, 'before' if op == 'd' else 'after': row}
            client.request('POST', '/events', json.dumps(event), {'Idempotency-Key': str(seq)})
            resp = client.getresponse()
            resp.read()
            assert resp.status == 200

        def scan(path):
            return reader.execute('SELECT id,amount,label FROM iceberg_scan(?) ORDER BY id,amount', [path]).fetchall()

        with writer(cmd + serve) as client:
            send(client, 1, 'c', {'id': 1, 'amount': 10})
            send(client, 2, 'c', {'id': 2, 'amount': 20})
            send(client, 3, 'u', {'id': 1, 'amount': 15, 'label': '東京'})
            send(client, 4, 'd', {'id': 2, 'amount': 20})
            send(client, 5, 'c', {'id': 3, 'amount': 30, 'label': None})
            name, prior = current()
            plan = cmd + mode + ['--compact', name]
            apply = plan + ['--apply-compaction']
            assert sp.run(apply, capture_output=True).returncode != 0
        expected = [(1,15,'東京'), (3,30,None)]
        if not keyed:
            expected = [(1,10,None), (1,15,'東京'), (2,20,None), (2,20,None), (3,30,None)]
        assert scan(prior) == expected
        report = json.loads(sp.check_output(plan))
        assert not report['published'] and report['delete_files'] == (4 if keyed else 0)
        assert current()[1] == prior
        checkpoint = sp.check_output(cmd + ['checkpoint'])
        for point in ('compact_staged', 'compact_committed'):
            env = dict(os.environ, ICE1_TEST_POINT=point, ICE1_TEST_ARGS=json.dumps(apply))
            result = sp.run([binary, '--ignored', '--exact', 'tests::crash_writer', '--nocapture'],
                            env=env, timeout=30)
            assert result.returncode == 86, result
            assert (current()[1] == prior) == (point == 'compact_staged')
            assert scan(current()[1]) == scan(prior) == expected
            assert sp.check_output(cmd + ['checkpoint']) == checkpoint
            sp.check_output(cmd + ['verify'])
        def physical_lineage():
            files = reader.execute(
                "SELECT file_path FROM iceberg_metadata(?) WHERE status = 'ADDED'",
                [current()[1]]).fetchall()
            assert len(files) == 1, files
            return reader.execute(
                'SELECT id,amount,_row_id,_last_updated_sequence_number FROM read_parquet(?) ORDER BY id,amount',
                [files[0][0]]).fetchall()

        lineage = physical_lineage()
        if keyed:
            assert lineage == [(1,15,2,3),(3,30,3,5)], lineage
        else:
            assert sorted((r[2],r[3]) for r in lineage) == [(i,i+1) for i in range(5)]
        report = json.loads(sp.check_output(plan))
        assert report['data_files'] == 1 and report['delete_files'] == 0
        with writer(cmd + serve + ['--verify-on-start']) as client:
            send(client, 5, 'c', {'id': 3, 'amount': 30, 'label': None})
            send(client, 6, 'u', {'id': 3, 'amount': 31, 'label': 'next'})
        expected = (expected[:-1] if keyed else expected) + [(3,31,'next')]
        assert scan(current()[1]) == expected
        report = json.loads(sp.check_output(apply))
        assert report['published'] and report['logical_rows'] == len(expected)
        assert scan(current()[1]) == expected
        retained = physical_lineage()
        for old in lineage:
            if not keyed or old[0] != 3:
                assert old in retained, (old, retained)
        sp.check_output(cmd + ['verify'])
        expire = cmd + mode + ['--expire-snapshots', name, '--retain-last', '2']
        previous = current()[1]
        history = json.loads(sp.check_output(cmd + ['snapshots', name]))['snapshots']
        report = json.loads(sp.check_output(expire))
        assert report['retained'] == 2 and len(report['expire_snapshot_ids']) == len(history)-2
        assert current()[1] == previous
        checkpoint = sp.check_output(cmd + ['checkpoint'])
        for point in ('expire_staged', 'expire_committed'):
            env = dict(os.environ, ICE1_TEST_POINT=point, ICE1_TEST_ARGS=json.dumps(expire + ['--apply-expiration']))
            result = sp.run([binary, '--ignored', '--exact', 'tests::crash_writer', '--nocapture'],
                            env=env, timeout=30)
            assert result.returncode == 86, result
            assert (current()[1] == previous) == (point == 'expire_staged')
            assert scan(current()[1]) == scan(previous) == expected
            assert sp.check_output(cmd + ['checkpoint']) == checkpoint
            sp.check_output(cmd + ['verify'])
        assert json.loads(sp.check_output(cmd + ['snapshots', name]))['snapshots'] == history[-2:]
        assert not json.loads(sp.check_output(expire + ['--apply-expiration']))['published']
        with writer(cmd + serve + ['--verify-on-start']) as client:
            send(client, 7, 'c', {'id': 4, 'amount': 40, 'label': 'after expiration'})
        assert scan(current()[1]) == expected + [(4,40,'after expiration')]
        print('PASS: expiration, retained history and resume', 'keyed' if keyed else 'append')
        print('PASS: compaction, interruption, retained history, replay and resume', 'keyed' if keyed else 'append')


if __name__ == '__main__':
    binary = test_binary()
    with duckdb.connect(config={'autoinstall_known_extensions': False}) as reader:
        reader.execute('LOAD iceberg')
        for keyed in (True, False):
            exercise(reader, binary, keyed)
