"""Linux process-level smoke test. Run after cargo build --locked."""
import http.client
import json
import math
import os
import shutil
import signal
import socket
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time
import uuid
from contextlib import contextmanager


@contextmanager
def server(args):
    proc = subprocess.Popen(args, stderr=subprocess.PIPE, text=True)
    try:
        line = proc.stderr.readline()
        assert line.startswith('Listening on '), line
        client = http.client.HTTPConnection(line.split()[-1], timeout=5)
        try:
            yield proc, client
        finally:
            client.close()
    finally:
        if proc.poll() is None:
            proc.terminate()
            assert proc.wait(timeout=5) == 0, proc.stderr.read()
        proc.stderr.close()


def send_event(client, key, value):
    image = {'id': 1, 'amount': value}
    if key == 3:
        image['currency'] = 'USD'
    body = json.dumps({'op': 'u', 'source': {'table': 'orders'},
                       'after': image})
    headers = {} if key is None else {'Idempotency-Key': str(key)}
    client.request('POST', '/events', body, headers)


def post(client, key, value, expected):
    send_event(client, key, value)
    response = client.getresponse()
    response.read()
    assert response.status == expected, (key, response.status, expected)


def probe(client, path, expected=200):
    client.request('GET', path)
    response = client.getresponse()
    body = response.read().decode()
    assert response.status == expected, (path, response.status, body)
    return json.loads(body) if path == '/stats' else body


def metrics(client, commits):
    client.request('GET', '/metrics')
    response = client.getresponse()
    assert response.status == 200 and response.getheader('Content-Type').startswith('text/plain; version=0.0.4')
    body = response.read().decode()
    assert body.endswith('\n')
    name = 'ice1_commit_duration_seconds'
    assert f'# TYPE {name} histogram\n' in body
    samples = [line.split() for line in body.splitlines() if not line.startswith('#')]
    values = {key: float(value) for key, value in samples}
    assert len(values) == len(samples)
    for outcome in ('processed', 'committed', 'ignored', 'rejected', 'retried', 'ingest_errors'):
        counter = f'ice1_events_{outcome}_total'
        assert f'# TYPE {counter} counter\n' in body and values[counter] >= 0
    for gauge in ('ice1_process_resident_memory_bytes', 'ice1_warehouse_filesystem_capacity_bytes',
                  'ice1_warehouse_filesystem_used_bytes', 'ice1_warehouse_filesystem_available_bytes'):
        assert f'# TYPE {gauge} gauge\n' in body and values[gauge] >= 0, gauge
    buckets = [(float(k.split('"')[1]), v) for k,v in values.items() if k.startswith(name + '_bucket{le="')]
    assert len(buckets) > 1 and buckets[-1] == (float('inf'), commits)
    assert all(a < b and 0 <= x <= y for (a,x),(b,y) in zip(buckets, buckets[1:]))
    assert values[name + '_count'] == commits and (values[name + '_sum'] > 0) == (commits > 0)
    assert set(k for k in values if '{' in k) == {k for k in values if k.startswith(name + '_bucket{le="')}
    return values


def must_fail(args, reason):
    result = subprocess.run(args, capture_output=True, text=True, timeout=5)
    assert result.returncode and reason in result.stderr, result.stderr


def checkpoint(db):
    return db.execute('SELECT last_seq, (SELECT count(*) FROM ice1_deliveries), '
                      '(SELECT metadata_location FROM iceberg_tables) FROM ice1_stream').fetchone()


with tempfile.TemporaryDirectory() as root:
    base = ['target/debug/ice1', '--warehouse', root]
    args = base + ['--ordered', '--key', 'id', '--listen', '127.0.0.1:0']
    identity = subprocess.check_output(args + ['--initialize'], text=True, timeout=5).strip()
    args += ['--warehouse-id', identity, '--verify-on-start', '--shutdown-timeout-ms', '250']
    for invalid in ('0', '3600001'):
        must_fail(base + ['--shutdown-timeout-ms', invalid, '--validate-config'], 'invalid value')
    must_fail(base + ['--shutdown-timeout-ms', '250', 'verify'], 'inspection cannot')
    db = sqlite3.connect(Path(root) / 'catalog.db')
    try:
        for seq, sig in enumerate((signal.SIGTERM, signal.SIGINT), 1):
            with server(args) as (proc, client):
                peer = http.client.HTTPConnection(client.host, client.port, timeout=8)
                try:
                    db.execute('BEGIN EXCLUSIVE')
                    try:
                        send_event(peer, seq, seq * 10)
                        deadline = time.monotonic() + 2
                        while time.monotonic() < deadline:
                            stats = probe(client, '/stats')
                            if stats['in_flight'] == 1 and stats['writer_queue_depth'] == 0:
                                break
                            time.sleep(0.01)
                        else:
                            raise AssertionError(stats)
                        queued = http.client.HTTPConnection(client.host, client.port, timeout=3)
                        slow = socket.create_connection((client.host, client.port), timeout=3)
                        try:
                            send_event(queued, seq + 1, 99)
                            slow.sendall(b'POST /events HTTP/1.1\r\nHost: localhost\r\nIdempotency-Key: 9\r\n'
                                         b'Expect: 100-continue\r\nContent-Length: 80\r\n\r\n')
                            with slow.makefile('rb') as wire:
                                assert wire.readline().startswith(b'HTTP/1.1 100 ')
                                assert wire.readline() == b'\r\n'
                                deadline = time.monotonic() + 1
                                while probe(client, '/stats')['writer_queue_depth'] != 1:
                                    assert time.monotonic() < deadline
                                    time.sleep(0.01)
                                start = time.monotonic()
                                proc.send_signal(sig)
                                assert queued.getresponse().status == 503
                                assert time.monotonic() - start >= 0.2
                                assert wire.readline().startswith(b'HTTP/1.1 408 ')
                        finally:
                            queued.close()
                            slow.close()
                        # Wait for listener closure, not an arbitrary shutdown delay.
                        deadline = time.monotonic() + 2
                        while time.monotonic() < deadline:
                            try:
                                socket.create_connection((client.host, client.port), timeout=1).close()
                            except ConnectionRefusedError:
                                break
                            time.sleep(0.01)
                        else:
                            raise AssertionError('listener still accepting during shutdown')
                        assert proc.poll() is None
                        must_fail(args, 'warehouse lock')
                    finally:
                        db.rollback()
                    response = peer.getresponse()
                    response.read()
                    assert response.status == 200, response.status
                    assert proc.wait(timeout=5) == 0, proc.stderr.read()
                finally:
                    peer.close()
            published = checkpoint(db)
            assert published[:2] == (seq, seq)
            with server(args) as (_, client):
                post(client, seq, seq * 10, 200)
                assert checkpoint(db) == published
                restored = metrics(client, 0)
                assert restored['ice1_events_retried_total'] == 1
                assert restored['ice1_events_committed_total'] == 0
                assert restored['ice1_checkpoint_sequence'] == seq
                assert math.isnan(restored['ice1_last_batch_source_lag_seconds'])
            print(f'PASS: {sig.name} expires queued writes and uploads, retains lock, drains delivery and allows verified replay')
    finally:
        db.close()


with tempfile.TemporaryDirectory(dir='/dev/shm') as parent:
    mount = Path(parent)
    root = mount / 'warehouse'
    base = ['target/debug/ice1', '--warehouse', str(root)]
    required = base + ['--require-mount', '/dev/shm']
    args = required + ['--ordered', '--key', 'id', '--listen', '127.0.0.1:0']
    must_fail(base + ['--require-mount', str(mount), '--initialize'], 'not mounted')
    must_fail(base + ['--require-mount', '/dev', '--initialize'], 'another mount')
    must_fail(base + ['--require-mount', str(mount / 'missing'), '--initialize'], 'existing canonical')
    assert not root.exists()
    identity = subprocess.check_output(args + ['--initialize'], timeout=5, text=True).strip()
    # Keep the fixture usable on a 64 MiB shared-memory mount.
    args += ['--warehouse-id', identity, '--min-free-bytes', '1048576']
    with server(args) as (proc, client):
        post(client, 1, 10, 200)
        values = metrics(client, 1)
        rss = next(line for line in Path(f'/proc/{proc.pid}/status').read_text().splitlines()
                   if line.startswith('VmRSS:'))
        observed = values['ice1_process_resident_memory_bytes']
        assert observed > 0 and abs(observed - int(rss.split()[1]) * 1024) < 4 * 1024**2
        disk = shutil.disk_usage(root)
        prefix = 'ice1_warehouse_filesystem_'
        assert values[prefix + 'capacity_bytes'] == disk.total
        # Other processes may allocate blocks between the two measurements.
        assert abs(values[prefix + 'used_bytes'] - disk.used) < 4 * 1024**2
        assert abs(values[prefix + 'available_bytes'] - disk.free) < 4 * 1024**2
        print('PASS: Prometheus resident memory and warehouse filesystem gauges match Linux readings')
    def verified():
        return json.loads(subprocess.check_output(required + ['--warehouse-id', identity, 'verify'], timeout=10))
    before = verified()
    for target in (root, root / 'catalog.db'):
        with server(args) as (_, client):
            original = target.rename(mount / 'preserved')
            try:
                if original.is_dir():
                    shutil.copytree(original, target)
                else:
                    shutil.copyfile(original, target)
                # Even the UUID and existing receipt match the replacement.
                post(client, 1, 10, 500)
                assert probe(client, '/readyz', 503) == 'ingest_failed'
                post(client, 2, 20, 500)
            finally:
                target.rename(mount / ('clone-' + target.name))
                original.rename(target)
            post(client, 1, 10, 500)
        assert verified() == before
    with server(args) as (_, client):
        original = root.rename(mount / 'away')
        try:
            post(client, 2, 20, 500)
            assert not root.exists()
        finally:
            original.rename(root)
    with server(args + ['--verify-on-start']) as (_, client):
        post(client, 1, 10, 200)
        post(client, 2, 20, 200)
    assert verified()['checkpoint']['last_sequence'] == 2
    print('PASS: mount preflight, missing path, live same-UUID swaps, latched refusal and verified restart')


with tempfile.TemporaryDirectory() as root:
    base = ['target/debug/ice1', '--warehouse', root, '--key', 'id', '--listen', '127.0.0.1:0']
    args = base + ['--ordered']
    must_fail(args, 'ordered warehouse absent')
    identity = subprocess.check_output(args + ['--initialize'], text=True, timeout=5).strip()
    assert uuid.UUID(identity).version == 4
    must_fail(args + ['--initialize'], 'refusing to reinitialize')
    with tempfile.TemporaryDirectory() as other:
        other_args = [other if arg == root else arg for arg in args]
        must_fail(other_args + ['--warehouse-id', identity], 'pinned warehouse missing')
        assert not list(Path(other).iterdir())
        second = subprocess.check_output(other_args + ['--initialize'], text=True, timeout=5).strip()
        assert identity != second
        must_fail(other_args + ['--warehouse-id', identity], 'warehouse identity mismatch')
    args += ['--warehouse-id', identity, '--unavailable-placeholder', 'CUSTOM_UNAVAILABLE']
    inspect = ['target/debug/ice1', '--warehouse', root, '--warehouse-id', identity]
    def report(*command):
        return json.loads(subprocess.check_output(inspect + list(command), timeout=10))
    assert report('checkpoint')['last_sequence'] == 0
    assert report('verify')['verified_files'] == 0
    for addr in ('0.0.0.0:0', '[::]:0', '192.0.2.1:0'):
        must_fail([addr if a == '127.0.0.1:0' else a for a in args], 'loopback-only')
    for option in ('--http-max-bytes', '--http-timeout-ms', '--http-max-requests'):
        must_fail(args + [option, '0', '--validate-config'], 'invalid value')
    limits = ['--http-max-requests', '1', '--http-max-bytes', '128', '--http-timeout-ms', '1000']
    with server(args + limits) as (_, client):
        assert probe(client, '/livez') == 'live'
        assert probe(client, '/readyz') == 'ready'
        # The interim response proves the handler is reading the stalled body.
        with socket.create_connection((client.host, client.port), timeout=5) as slow:
            slow.sendall(b'POST /events HTTP/1.1\r\nHost: localhost\r\nIdempotency-Key: 1\r\n'
                         b'Expect: 100-continue\r\nContent-Length: 80\r\n\r\n')
            with slow.makefile('rb') as wire:
                assert wire.readline().startswith(b'HTTP/1.1 100 ')
                assert wire.readline() == b'\r\n'
                slow.sendall(b'{')
                assert probe(client, '/readyz', 503) == 'saturated'
                assert probe(client, '/livez') == 'live'
                stats = probe(client, '/stats')
                assert stats['capacity'] == stats['in_flight'] == 1
                assert stats['writer_queue_depth'] == 0
                post(client, 1, 10, 503)
                assert wire.readline().startswith(b'HTTP/1.1 408 ')
        client.close()
        assert probe(client, '/readyz') == 'ready'
        stats = probe(client, '/stats')
        assert stats['overloaded_total'] == stats['upload_timeouts_total'] == 1
        values = metrics(client, 0)
        for key, value in stats.items():
            assert values['ice1_http_' + key] == value
        assert stats['in_flight'] == stats['ingest_errors_total'] == 0
        for chunked in (False, True):
            client.close()
            body = b'null' + b' ' * 125
            client.request('POST', '/events', [body[:70], body[70:]] if chunked else body,
                           {'Idempotency-Key': '1'}, encode_chunked=chunked)
            response = client.getresponse()
            response.read()
            assert response.status == 413, response.status
        client.close()
        client.request('POST', '/events', b'null' + b' ' * 124, {'Idempotency-Key': '2'})
        response = client.getresponse()
        response.read()
        assert response.status == 409, response.status
    assert report('checkpoint')['last_sequence'] == 0
    print('PASS: loopback restriction, HTTP overload, stalled upload, fixed and chunked byte limits, no checkpoint advance')
    with server(args) as (proc, client):
        must_fail(inspect + ['verify'], 'stop the warehouse writer')
        must_fail(args, 'warehouse lock')
        for key in (None, '01', 0, -1, 2):
            post(client, key, 10, 409)
        for number in (-(2**63)-1, 2**63, 2**64-1, 2**64, 10**100):
            body = json.dumps([{'op':'c', 'source':{'table':'orders'}, 'after':{'id':i, 'amount':n}}
                               for i, n in enumerate((1, number))])
            client.request('POST', '/events', body, {'Idempotency-Key':'1'})
            response = client.getresponse()
            response.read()
            assert response.status == 400, response.status
        with sqlite3.connect(Path(root) / 'catalog.db') as untouched:
            assert untouched.execute('SELECT last_seq FROM ice1_stream').fetchone() == (0,)
            for table in ('ice1_deliveries', 'iceberg_tables', 'ice1_checksums'):
                assert untouched.execute(f'SELECT count(*) FROM {table}').fetchone() == (0,)
        untouched.close()
        print('PASS: HTTP integer overflow rejects entire request before schema or receipt publication')
        for body, expected in [
            (r'{"op":"u","source":{"table":"orders"},"after":{"id":1,"\u0069d":2}}', 400),
            ('{"op":"d","payload":null}', 422),
            ('{"op":"d","source":{"table":"orders"},"before":{"id":1},"after":{"id":2}}', 422),
        ]:
            client.request('POST', '/events', body, {'Idempotency-Key':'1'})
            response = client.getresponse()
            response.read()
            assert response.status == expected, response.status
        post(client, 1, 10, 200)
        db = sqlite3.connect(Path(root) / 'catalog.db')
        before = checkpoint(db)
        assert before[:2] == (1, 1)
        for marker in ('CUSTOM_UNAVAILABLE', '__debezium_unavailable_value'):
            post(client, 2, marker, 422)
            assert checkpoint(db) == before
        proc.kill()
        assert proc.wait(timeout=5) < 0
    must_fail(base, 'delivery mode mismatch')
    must_fail(args + ['--min-free-bytes', '0', '--validate-config'], 'invalid value')
    original = set(Path(root).rglob('*'))
    with server(args + ['--min-free-bytes', str(2**62)]) as (_, client):
        post(client, 1, 10, 200)
        post(client, 1, 99, 409)
        post(client, 2, 20, 500)
        assert probe(client, '/readyz', 503) == 'ingest_failed'
    assert checkpoint(db) == before and set(Path(root).rglob('*')) == original
    if os.geteuid() != 0:
        data = next(Path(root).rglob('*.parquet')).parent
        metadata = Path(before[2].removeprefix('file://')).parent
        for directory in (data, metadata):
            mode = directory.stat().st_mode
            with server(args) as (_, client):
                try:
                    directory.chmod(0o500)
                    post(client, 2, 20, 500)
                    assert checkpoint(db) == before
                finally:
                    directory.chmod(mode)
            assert report('verify')['checkpoint']['last_sequence'] == 1
        print('PASS: denied Parquet and metadata writes leave published state intact')
    else:
        print('SKIP: directory permission tests require a non-root user')
    print('PASS: low space blocks staging without blocking replay or advancing delivery')
    # Block a replay's SQLite read, then queue a second request behind it.
    # The writer deadline must not cancel the first request once admitted.
    with server(args + ['--http-timeout-ms', '1000']) as (_, client):
        db.execute('BEGIN EXCLUSIVE')
        peers = [http.client.HTTPConnection(client.host, client.port, timeout=5) for _ in range(2)]
        try:
            for peer in peers:
                peer.request('POST', '/events', json.dumps({'op':'u', 'source':{'table':'orders'},
                             'after':{'id':1,'amount':10}}), {'Idempotency-Key':'1'})
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                stats = probe(client, '/stats')
                if stats['in_flight'] == 2 and stats['writer_queue_depth'] == 1:
                    break
                time.sleep(0.01)
            else:
                raise AssertionError(stats)
            assert probe(client, '/livez') == 'live'
            while time.monotonic() < deadline:
                stats = probe(client, '/stats')
                if stats['admission_timeouts_total'] == 1:
                    break
                time.sleep(0.02)
            assert stats['admission_timeouts_total'] == 1 and stats['writer_queue_depth'] == 0
            assert metrics(client, 0)['ice1_http_in_flight'] == 1
        finally:
            db.rollback()
        assert sorted(peer.getresponse().status for peer in peers) == [200, 503]
        for peer in peers:
            peer.close()
        assert checkpoint(db) == before
    print('PASS: live probes during writer contention, queue depth and admission timeout')
    with server(args) as (_, client):
        post(client, 1, 10, 200)
        post(client, 1, 11, 409)
        post(client, 3, 30, 409)
        assert probe(client, '/readyz') == 'ready'
        assert checkpoint(db) == before
        # Fail after the checkpoint and receipt writes, during pointer publication.
        db.execute("CREATE TRIGGER fault BEFORE UPDATE ON iceberg_tables BEGIN SELECT RAISE(ABORT, 'injected failure'); END")
        db.commit()
        checks = db.execute('SELECT count(*) FROM ice1_checksums').fetchone()
        post(client, 2, 20, 500)
        assert probe(client, '/livez') == 'live'
        assert probe(client, '/readyz', 503) == 'ingest_failed'
        post(client, 1, 10, 200)
        assert probe(client, '/readyz', 503) == 'ingest_failed'
        assert probe(client, '/stats')['ingest_errors_total'] == 1
        failed = metrics(client, 0)
        assert failed['ice1_http_ingest_errors_total'] == 1
        assert failed['ice1_checkpoint_sequence'] == 1
        assert failed['ice1_events_ingest_errors_total'] == 1
        assert failed['ice1_events_committed_total'] == 0
        assert failed['ice1_events_rejected_total'] == 2
        assert db.execute('SELECT count(*) FROM ice1_checksums').fetchone() == checks
        assert checkpoint(db) == before
        db.execute('DROP TRIGGER fault')
        db.commit()
        post(client, 2, 20, 200)
        assert probe(client, '/readyz') == 'ready'
        assert probe(client, '/stats')['ingest_errors_total'] == 1
        post(client, 1, 10, 200)
        assert metrics(client, 1)['ice1_checkpoint_sequence'] == 2
        print('PASS: Prometheus scrape, successful commit histogram excludes rollback and replay')
        after = checkpoint(db)
        assert after[:2] == (2, 2) and after[2] != before[2]
        meta = json.loads(Path(after[2].removeprefix('file://')).read_text())
        assert len(meta['snapshots']) == 2
    catalog = Path(root, 'catalog.db')
    original_catalog = catalog.read_bytes()
    assert report('checkpoint')['last_sequence'] == 2
    table, = report('tables')['tables']
    assert report('table', table['name'])['keys'] == 'id'
    history = report('snapshots', table['name'])['snapshots']
    assert [s['sequence'] for s in history] == [1, 2]
    assert history[1]['parent_id'] == history[0]['id']
    assert table['current_snapshot_id'] == history[1]['id']
    must_fail(inspect + ['table', 'missing'], 'unknown destination')
    result = report('verify')
    files = db.execute('SELECT path,bytes FROM ice1_checksums').fetchall()
    assert len(files) == result['verified_files'] and len(files) >= 9
    assert result['verified_bytes'] == sum(size for _,size in files)
    assert catalog.read_bytes() == original_catalog
    with server(args + ['--verify-on-start']) as (_, client):
        # Receipt failure must roll back the schema, checksums and data together.
        db.execute("CREATE TRIGGER fault BEFORE INSERT ON ice1_deliveries BEGIN SELECT RAISE(ABORT, 'receipt failure'); END")
        db.commit()
        post(client, 3, 30, 500)
        db.execute('DROP TRIGGER fault')
        db.commit()
    assert report('verify')['verified_files'] == result['verified_files']
    assert report('checkpoint')['last_sequence'] == 2
    assert report('tables')['tables'][0]['current_snapshot_id'] == table['current_snapshot_id']
    with server(args + ['--verify-on-start']) as (_, client):
        post(client, 3, 30, 200)
    result = report('verify')
    assert result['checkpoint']['last_sequence'] == 3
    receipt = db.execute("SELECT digest FROM ice1_deliveries WHERE id='2'").fetchone()[0]
    for bad_id, bad_digest in [('4', receipt), ('02', receipt), ('2', b'x'), ('2', 'x'*32)]:
        with db:
            db.execute("UPDATE ice1_deliveries SET id=?,digest=? WHERE id='2'", (bad_id, bad_digest))
        for cmd in (args, inspect + ['verify']):
            must_fail(cmd, 'delivery ledger and checkpoint disagree')
        with db:
            db.execute("UPDATE ice1_deliveries SET id='2',digest=? WHERE id=?", (receipt, bad_id))
    print('PASS: startup and offline verification reject same-count ledger damage')
    files = db.execute('SELECT path,bytes FROM ice1_checksums').fetchall()
    assert len(files) == result['verified_files']
    for filename, size in files:
        path = Path(filename)
        contents = path.read_bytes()
        assert len(contents) == size
        if path.suffix == '.parquet':
            path.unlink()
            must_fail(inspect + ['verify'], 'missing file')
            path.write_bytes(contents[:-1])
            must_fail(inspect + ['verify'], 'file size mismatch')
        path.write_bytes(bytes([contents[0] ^ 1]) + contents[1:])
        must_fail(inspect + ['verify'], 'SHA-256 mismatch')
        if path.suffix == '.parquet':
            must_fail(args + ['--verify-on-start'], 'SHA-256 mismatch')
        path.write_bytes(contents)
    assert report('verify') == result
    db.execute('DELETE FROM ice1_checksums WHERE path=?', (files[0][0],))
    db.commit()
    must_fail(inspect + ['verify'], 'no trusted checksum')
    db.close()
    parquet = next(Path(root).rglob('*.parquet'))
    with parquet.open('r+b') as f:
        f.truncate(5)
    must_fail(args, 'data file size mismatch')
    Path(root, 'catalog.db').rename(Path(root, 'catalog.lost'))
    must_fail(args, 'pinned warehouse missing')
    must_fail(base + ['--ordered'], 'without catalog.db')
    with tempfile.TemporaryDirectory() as scratch:
        cmd = ['target/debug/ice1','--warehouse',scratch]
        must_fail(cmd, 'unordered warehouse absent')
        assert not list(Path(scratch).iterdir())
        marker = Path(scratch) / 'existing-data'
        marker.write_text('keep')
        must_fail(cmd + ['--initialize'], 'nonempty warehouse')
        assert marker.read_text() == 'keep' and not (Path(scratch) / 'catalog.db').exists()
        marker.unlink()
        uid = subprocess.check_output(cmd + ['--initialize'], text=True, timeout=5).strip()
        assert uuid.UUID(uid).version == 4
        must_fail(cmd + ['--initialize'], 'refusing to reinitialize')
        rejected = subprocess.run(['target/debug/ice1','--warehouse',scratch], input='{"op":"c","op":"d"}\n', text=True, capture_output=True, timeout=5)
        assert rejected.returncode and 'duplicate JSON field' in rejected.stderr
        for number in (-(2**63)-1, 2**64):
            data = json.dumps({'op':'c', 'source':{'table':'orders'}, 'after':{'id':number}})
            rejected = subprocess.run(cmd, input=data+'\n', text=True, capture_output=True, timeout=5)
            assert rejected.returncode and 'outside signed 64-bit range' in rejected.stderr, rejected
        assert json.loads(subprocess.check_output(cmd + ['tables'], timeout=5))['tables'] == []
        print('PASS: stdin rejects overflow without creating a table')
        # A stopped catalog in a different persistent journal mode must not be
        # silently converted. Only the test operator restores its original mode.
        catalog_path = Path(scratch) / 'catalog.db'
        operator = sqlite3.connect(catalog_path)
        assert operator.execute('PRAGMA journal_mode=WAL').fetchone() == ('wal',)
        operator.close()
        before = catalog_path.read_bytes()
        must_fail(cmd, 'unsupported SQLite journal_mode=wal')
        assert catalog_path.read_bytes() == before
        operator = sqlite3.connect(catalog_path)
        assert operator.execute('PRAGMA journal_mode').fetchone() == ('wal',)
        assert operator.execute('PRAGMA journal_mode=DELETE').fetchone() == ('delete',)
        operator.close()
        subprocess.run(cmd + ['--verify-on-start'], input=b'', capture_output=True, timeout=5, check=True)
        print('PASS: writer rejects WAL without changing catalog bytes and restarts after offline correction')
        with sqlite3.connect(Path(scratch) / 'catalog.db') as damaged:
            for statement, reason in [('DELETE FROM ice1_stream', 'stream configuration missing'),
                                      ('DROP TABLE ice1_identity', 'warehouse identity missing')]:
                damaged.execute(statement)
                damaged.commit()
                before = (Path(scratch) / 'catalog.db').read_bytes()
                must_fail(cmd, reason)
                assert (Path(scratch) / 'catalog.db').read_bytes() == before
        print('PASS: explicit unordered initialization and no reprovisioning of damaged state')
    print('PASS: recovery, read-only inspection, schema rollback/retry, missing files, truncation, SHA-256 checks on', len(files), 'files')

with tempfile.TemporaryDirectory() as root:
    base = ['target/debug/ice1', '--warehouse', root]
    args = base + ['--table-rules', 'examples/table-rules.json']
    subprocess.check_output(args + ['--initialize'], timeout=5)
    def change(table, row):
        return {'op':'c', 'source':{'name':'shop','db':'sales','schema':'public','table':table},'after':row}
    events = [change('order_lines', {'order_id':1, 'line_no':2}), change('audit', {'note':'ok'}), change('other', {'id':4})]
    with server(args + ['--listen', '127.0.0.1:0']) as (_, client):
        assert 'ice1_checkpoint_sequence' not in metrics(client, 0)
        move = change('orders', {'id': 2})
        move.update(op='u', before={'id': 1})
        batch = [move, events[2], None, {'payload': None}]
        for payload, expected in [(batch, 200), (batch, 200), ([move, {'op': 'invalid'}], 422)]:
            client.request('POST', '/events', json.dumps(payload), {'Idempotency-Key': 'move'})
            response = client.getresponse()
            response.read()
            assert response.status == expected, response.status
        counts = metrics(client, 1)
        assert counts['ice1_events_processed_total'] == 10
        assert counts['ice1_events_committed_total'] == 1
        assert counts['ice1_events_ignored_total'] == 3
        assert counts['ice1_events_retried_total'] == 4
        assert counts['ice1_events_rejected_total'] == 2
        print('PASS: event totals distinguish key moves, exclusions, tombstones, receipt retries and atomic batch rejection')
    subprocess.run(args, input=''.join(json.dumps(e)+'\n' for e in events), text=True, check=True,timeout=10)
    report = json.loads(subprocess.check_output(base + ['verify'], timeout=10))
    assert report['tables'] == 3
    must_fail(base, 'warehouse table rules mismatch')
    print('PASS: CLI filters, table overrides and missing rules on restart')

with tempfile.TemporaryDirectory() as root:
    args = ['target/debug/ice1', '--warehouse', root, '--ordered', '--key', 'id', '--listen', '127.0.0.1:0']
    subprocess.check_output(args + ['--initialize'], timeout=5)
    lag = 'ice1_last_batch_source_lag_seconds'
    seq = 'ice1_checkpoint_sequence'
    with server(args) as (_, client):
        initial = metrics(client, 0)
        assert initial[seq] == 0 and math.isnan(initial[lag])
        start = time.time_ns() // 1_000_000
        for key, ts in enumerate((start - 10000, None, start + 600000, 0), 1):
            batch = [{'op': 'c', 'source': {'table': 'orders', 'ts_ms': stamp},
                      'ts_ms': start, 'after': {'id': 1}} for stamp in (ts, start - 1000)]
            for attempt in range(2):
                client.request('POST', '/events', json.dumps(batch), {'Idempotency-Key': str(key)})
                response = client.getresponse()
                response.read()
                assert response.status == 200
                current = metrics(client, key)
                assert current['ice1_events_committed_total'] == 2 * key
                assert current['ice1_events_retried_total'] == 2 * (key - 1 + attempt)
                assert current[seq] == key
                if key == 1:
                    assert 10 <= current[lag] <= (time.time_ns() // 1_000_000 - ts + 1) / 1000
                    if attempt:
                        assert current[lag] == previous
                    previous = current[lag]
                else:
                    assert math.isnan(current[lag])
    print('PASS: ordered checkpoint and pre-dedup source lag, replay, missing and invalid clocks')

with tempfile.TemporaryDirectory() as root:
    warehouse = Path(root) / 'must-not-exist'
    check = ['target/debug/ice1', '--warehouse', str(warehouse), '--validate-config']
    example = 'examples/column-rules.json'
    result = json.loads(subprocess.check_output(check + ['--table-rules', example], timeout=5))
    assert result['valid'] and ['order_id'] in result['policy']['tables'].values()
    must_fail(check + ['--table-rules', example, '--key', 'private_notes'], 'cannot filter key column')
    must_fail(check + ['--listen', '0.0.0.0:8080'], 'loopback-only')
    must_fail(check + ['verify'], 'inspection cannot be combined')
    assert not warehouse.exists()
    print('PASS: offline configuration validation without warehouse creation')

with tempfile.TemporaryDirectory() as scratch:
    root = Path(scratch)
    base = ['target/debug/ice1', '--warehouse', root / 'warehouse']
    subprocess.check_output(base + ['--initialize'])
    token = root / 'secret'
    secret = os.urandom(32).hex()
    token.write_text(secret + '\n')
    args = base + ['--listen', '127.0.0.1:0', '--bearer-token-file', token]
    token.chmod(0o644)
    must_fail(args, 'private regular file')
    token.chmod(0o600)
    link = root / 'link'
    link.symlink_to(token)
    assert subprocess.run(args[:-1] + [link], capture_output=True, timeout=5).returncode == 1
    with server(args) as (_, client):
        for path in ('/livez', '/readyz', '/stats', '/metrics', '/events'):
            for auth, status in [({}, 401), ({'Authorization': 'Bearer ' + '0'*64}, 401),
                                 ({'Authorization': 'Bearer ' + secret}, 200)]:
                client.request('POST' if path == '/events' else 'GET', path, 'null' if path == '/events' and status == 200 else None, auth)
                response = client.getresponse()
                assert response.status == status and secret.encode() not in response.read()
        client.putrequest('POST', '/events')
        client.putheader('Authorization', 'Bearer ' + secret)
        client.putheader('Authorization', 'Bearer ' + secret)
        client.putheader('Content-Length', '0')
        client.endheaders()
        assert client.getresponse().status == 401
    print('PASS: private token file, symlink rejection and authenticated HTTP endpoints')
