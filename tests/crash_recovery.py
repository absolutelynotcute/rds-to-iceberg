"""Process-exit tests for HTTP, backup and restore. Requires cached DuckDB Iceberg."""
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
import http.client
import json
import os
from pathlib import Path
import select
import signal
import sqlite3
import subprocess
import tempfile
from contextlib import contextmanager

import duckdb


# File suffix, header and number of newly staged Parquet files at interruption.
PARTIAL = {
    'delete_parquet': ('.parquet', b'PAR1', 1),
    'data_parquet': ('.parquet', b'PAR1', 2),
    'data_manifest': ('-0.avro', b'Obj\x01', 2),
    'delete_manifest': ('-1.avro', b'Obj\x01', 2),
    'manifest_list': ('-list.avro', b'Obj\x01', 2),
}


def test_binary():
    output = subprocess.check_output(['cargo', 'test', '--locked', '--no-run', '--message-format=json'],
                                     text=True, timeout=120)
    [binary] = [m['executable'] for m in map(json.loads, output.splitlines())
                if m.get('executable') and m['target']['name'] == 'ice1']
    return binary


@contextmanager
def writer(args, binary=None, point=None):
    env = os.environ.copy()
    command = args
    if point:
        env.update(ICE1_TEST_ARGS=json.dumps(args), ICE1_TEST_POINT=point)
        command = [binary, '--ignored', '--exact', 'tests::crash_writer', '--nocapture']
    with subprocess.Popen(command, stderr=subprocess.PIPE, stdout=subprocess.DEVNULL,
                          text=True, env=env) as proc:
        try:
            assert select.select([proc.stderr], [], [], 10)[0], 'startup timeout'
            line = proc.stderr.readline()
            assert line.startswith('Listening on '), (point, line)
            client = http.client.HTTPConnection(line.split()[-1], timeout=10)
            try:
                yield client
            finally:
                client.close()
            if not point:
                proc.terminate()
            expected = -signal.SIGXFSZ if point in PARTIAL else (86 if point else 0)
            assert proc.wait(timeout=10) == expected, (point, proc.returncode, proc.stderr.read())
        finally:
            if proc.poll() is None:
                proc.kill()


def body(seq, evolve):
    events = [{'op': 'c' if seq == 1 else 'u', 'source': {'table': name},
               'after': {'id': 1, 'amount': seq * scale}}
              for name, scale in [('orders', 10), ('payments', 100)]]
    if evolve:
        for event in events:
            event['after']['extra'] = f'value-{seq}'
    return json.dumps(events)


def deliver(client, seq, expect_exit=False, evolve=False):
    client.request('POST', '/events', body(seq, evolve), {'Idempotency-Key': str(seq)})
    try:
        response = client.getresponse()
    except (http.client.RemoteDisconnected, ConnectionResetError):
        if not expect_exit:
            raise
        return
    response.read()
    assert not expect_exit and response.status == 200, response.status


def check(reader, root, seq):
    # Read only published catalog pointers, never staged files. The restarted
    # writer has already opened SQLite to allow any hot journal to recover.
    db = sqlite3.connect((root / 'catalog.db').as_uri() + '?mode=ro', uri=True)
    try:
        assert db.execute('SELECT last_seq FROM ice1_stream').fetchall() == [(seq,)]
        assert db.execute('SELECT id FROM ice1_deliveries ORDER BY id').fetchall() == [
            (str(i),) for i in range(1, seq + 1)]
        pointers = db.execute('SELECT table_name, metadata_location FROM iceberg_tables ORDER BY table_name').fetchall()
        checksums = db.execute('SELECT path, sha256 FROM ice1_checksums ORDER BY path').fetchall()
    finally:
        db.close()
    # The source name, database and schema are empty in this fixture.
    prefix = 'cdc_' + '__' * 3
    expected = {prefix + 'orders': [(1, seq * 10)], prefix + 'payments': [(1, seq * 100)]}
    assert len(pointers) == 2
    for name, path in pointers:
        assert len(json.loads(Path(path.removeprefix('file://')).read_bytes())['snapshots']) == seq
        actual = reader.execute('SELECT id, amount FROM iceberg_scan(?)', [path]).fetchall()
        assert actual == expected.pop(name), (name, seq, actual)
    assert not expected
    return pointers, checksums


def exercise(reader, binary, point, committed):
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch) / 'warehouse'
        base = ['target/debug/ice1', '--warehouse', str(root)]
        args = base + ['--key', 'id', '--ordered', '--listen', '127.0.0.1:0']
        identity = subprocess.check_output(args + ['--initialize'], text=True, timeout=10).strip()
        args += ['--warehouse-id', identity, '--verify-on-start']
        with writer(args) as client:
            deliver(client, 1)
        original = check(reader, root, 1)
        evolve = point not in PARTIAL
        existing = set(root.rglob('*'))
        with writer(args, binary, point) as client:
            deliver(client, 2, expect_exit=True, evolve=evolve)
        if point in PARTIAL:
            suffix, magic, parquet_count = PARTIAL[point]
            staged = [p for p in set(root.rglob('*')) - existing if p.is_file()]
            assert sum(p.suffix == '.parquet' for p in staged) == parquet_count, (point, staged)
            [partial] = [p for p in staged if p.name.endswith(suffix) and p.stat().st_size == 64]
            prefix = partial.read_bytes()
            assert prefix.startswith(magic), (point, partial)
        # Open once to recover a hot SQLite journal before read-only inspection.
        with writer(args):
            pass
        delivery = Path(scratch) / 'delivery.json'
        delivery.write_text(body(2, evolve))
        reconcile = base + ['--warehouse-id', identity, 'reconcile', '2', str(delivery), '--key', 'id']
        outcome = json.loads(subprocess.check_output(reconcile, timeout=15))
        assert outcome['delivery'] == {'sequence': 2, 'committed': committed}
        if committed:
            delivery.write_text(body(3, evolve))
            conflict = subprocess.run(reconcile, capture_output=True, timeout=15)
            assert conflict.returncode and b'already used' in conflict.stderr
        with writer(args) as client:
            recovered = check(reader, root, 2 if committed else 1)
            if not committed:
                assert recovered == original
            for _, path in recovered[0]:
                metadata = json.loads(Path(path.removeprefix('file://')).read_bytes())
                schema = next(s for s in metadata['schemas'] if s['schema-id'] == metadata['current-schema-id'])
                assert ('extra' in {f['name'] for f in schema['fields']}) == (evolve and committed)
            deliver(client, 2, evolve=evolve)
            published = check(reader, root, 2)
            if committed:
                assert published == recovered
            deliver(client, 2, evolve=evolve)
            assert check(reader, root, 2) == published
            deliver(client, 3, evolve=evolve)
        pointers, checksums = check(reader, root, 3)
        if evolve:
            for _, path in pointers:
                assert reader.execute('SELECT extra FROM iceberg_scan(?)', [path]).fetchall() == [('value-3',)]
        if point in PARTIAL:
            assert partial.read_bytes() == prefix
            assert all(Path(path.removeprefix('file://')) != partial for path, _ in checksums)
        subprocess.check_output(base + ['--warehouse-id', identity, 'verify'], timeout=10)
        print('PASS:', point, 'recovered sequence', 2 if committed else 1, 'replay and resume')


def offline_crashes(reader, binary):
    def interrupt(point, args):
        result = subprocess.run([binary, '--ignored', '--exact', 'tests::crash_writer', '--nocapture'],
                                env=dict(os.environ, ICE1_TEST_ARGS=json.dumps(args), ICE1_TEST_POINT=point),
                                capture_output=True, timeout=15)
        expected = -signal.SIGXFSZ if point == 'backup_manifest' else 86
        assert result.returncode == expected, (point, result)

    def rejected(args, reason):
        result = subprocess.run(args, input='', capture_output=True, text=True, timeout=10)
        assert result.returncode == 1 and reason in result.stderr, result

    with tempfile.TemporaryDirectory() as scratch:
        parent = Path(scratch)
        root = parent / 'warehouse'
        base = ['target/debug/ice1', '--warehouse', str(root)]
        mode = ['--key', 'id', '--ordered', '--listen', '127.0.0.1:0']
        identity = subprocess.check_output(base + mode + ['--initialize'], text=True, timeout=10).strip()
        base += ['--warehouse-id', identity]
        args = base + mode + ['--verify-on-start']
        with writer(args) as client:
            deliver(client, 1)
            deliver(client, 2)
        before = check(reader, root, 2)
        backup = str(parent / 'complete')
        report = json.loads(subprocess.check_output(base + ['backup', backup], timeout=15))
        pin = ['--sha256', report['sha256']]
        for point in ('backup_object', 'backup_manifest'):
            dest = parent / point
            interrupt(point, base + ['backup', str(dest)])
            manifest = dest / 'manifest.json'
            if point == 'backup_object':
                assert any(dest.iterdir()) and not manifest.exists()
                reason = 'No such file'
            else:
                assert manifest.stat().st_size == 64
                reason = 'manifest SHA-256 mismatch'
            rejected(base + ['verify-backup', str(dest)] + pin, reason)
            rejected(base + ['backup', str(dest)], 'new directory')
            assert check(reader, root, 2) == before
            print('PASS:', point, 'incomplete backup rejected, source intact')

        root.rename(parent / 'original')
        restore = base + ['restore', backup] + pin
        for point in ('restore_object', 'restore_staged', 'restore_linked', 'restore_verified', 'restore_complete'):
            interrupt(point, restore)
            assert json.loads(subprocess.check_output(base + ['verify-backup', backup] + pin, timeout=15)) == report
            marker = root / '.ice1-restore-incomplete'
            if point != 'restore_complete':
                assert marker.is_file()
                assert (root / 'catalog.db').exists() == (point in ('restore_linked', 'restore_verified'))
                rejected(args, 'incomplete restore')
                rejected(base + ['backup', str(parent / 'unsafe')], 'incomplete restore')
                rejected(restore, 'absent warehouse')
                root.rename(parent / point)
                assert json.loads(subprocess.check_output(restore, timeout=15))['restored']
            assert not marker.exists() and check(reader, root, 2) == before
            with writer(args) as client:
                deliver(client, 2)
                assert check(reader, root, 2) == before
                deliver(client, 3)
            check(reader, root, 3)
            subprocess.check_output(base + ['verify'], timeout=15)
            root.rename(parent / (point + '-resumed'))
            print('PASS:', point, 'verified recovery, replay and resume')


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError('Assertions must be enabled')
    binary = test_binary()
    with duckdb.connect(config={'autoinstall_known_extensions': False}) as reader:
        reader.execute('LOAD iceberg')
        offline_crashes(reader, binary)
        for point in ('schema_planned', 'after_pointers', *PARTIAL, 'before_files', 'after_files', 'after_metadata', 'after_checkpoint',
                      'between_tables', 'before_commit', 'after_commit', 'before_http_ack'):
            exercise(reader, binary, point, point in ('after_commit', 'before_http_ack'))
