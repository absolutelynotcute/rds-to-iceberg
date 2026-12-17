"""Exercise offline backup, independent validation and same-path recovery."""
import hashlib
import http.client
import json
from pathlib import Path
import subprocess
import tempfile
import uuid
from contextlib import contextmanager


def run(*args):
    return subprocess.check_output(args, timeout=15, text=True).strip()


def reject(args, reason):
    result = subprocess.run(args, capture_output=True, text=True, timeout=10)
    assert result.returncode != 0 and reason in result.stderr, result


@contextmanager
def writer(args):
    proc = subprocess.Popen(args, stderr=subprocess.PIPE, text=True)
    try:
        line = proc.stderr.readline()
        assert line.startswith('Listening on '), line
        client = http.client.HTTPConnection(line.split()[-1], timeout=5)
        try:
            def send(seq, amount, status=200):
                body = json.dumps({'source': {'table': 'orders'}, 'op': 'u',
                                   'after': {'id': 1, 'amount': amount}})
                client.request('POST', '/events', body, {'Idempotency-Key': str(seq)})
                response = client.getresponse()
                response.read()
                assert response.status == status, response.status
            yield send
        finally:
            client.close()
    finally:
        proc.terminate()
        assert proc.wait(timeout=5) == 0, proc.stderr.read()
        proc.stderr.close()


with tempfile.TemporaryDirectory() as scratch:
    parent = Path(scratch)
    root, copy = parent / 'warehouse', parent / 'backup'
    base = ['target/debug/ice1', '--warehouse', root]
    ingest = ['--key', 'id', '--ordered', '--listen', '127.0.0.1:0']
    identity = run(*base, *ingest, '--initialize')
    base += ['--warehouse-id', identity]
    backup = base + ['backup', copy]
    with writer(base + ingest) as send:
        send(1, 10)
        send(2, 20)
        reject(backup, 'stop the warehouse writer')
    reject(base + ['backup', root / 'bad'], 'outside warehouse')
    link = root / 'link'
    link.symlink_to(root / 'catalog.db')
    reject(backup, 'link or special file')
    link.unlink()
    sidecar = root / 'catalog.db-journal'
    sidecar.touch()
    reject(backup, 'SQLite sidecar')
    sidecar.unlink()
    parquet = next(root.rglob('*.parquet'))
    original = parquet.read_bytes()
    parquet.write_bytes(bytes([original[0] ^ 1]) + original[1:])
    reject(backup, 'SHA-256 mismatch')
    parquet.write_bytes(original)
    assert not copy.exists()
    before = json.loads(run(*base, 'verify'))
    result = json.loads(run(*backup))
    assert result['verification'] == before and before['checkpoint']['last_sequence'] == 2
    manifest = (copy / 'manifest.json').read_bytes()
    sha = hashlib.sha256(manifest).hexdigest()
    assert sha == result['sha256']
    verify = base + ['verify-backup', copy, '--sha256', sha]
    restore = base + ['restore', copy, '--sha256', sha]
    reject(backup, 'new directory')
    reject(restore, 'absent warehouse')
    reject(verify[:-1] + ['0' * 64], 'manifest SHA-256 mismatch')
    reject([str(uuid.uuid4()) if a == identity else a for a in verify], 'identity mismatch')
    reject([parent / 'wrong' if a == root else a for a in restore], 'original absolute path')
    old = root.rename(parent / 'preserved')
    assert json.loads(run(*verify)) == result and not root.exists()
    entries = json.loads(manifest)['entries']
    for i, item in enumerate(entries):
        if item['file'] is None:
            continue
        obj = copy / str(i)
        data = obj.read_bytes()
        assert (old / item['path']).read_bytes() == data
        obj.write_bytes(bytes([data[0] ^ 1]) + data[1:])
        reject(restore, 'backup checksum mismatch')
        assert not root.exists()
        obj.write_bytes(data)
    obj.unlink()
    reject(verify, 'checking backup object')
    obj.write_bytes(data)
    extra = copy / 'extra'
    extra.touch()
    reject(verify, 'unexpected backup objects')
    extra.unlink()
    assert json.loads(run(*restore))['restored']
    assert json.loads(run(*base, 'verify')) == before
    assert {p.relative_to(old) for p in old.rglob('*')} == {p.relative_to(root) for p in root.rglob('*')}
    for file in old.rglob('*'):
        if file.is_file():
            assert file.read_bytes() == (root / file.relative_to(old)).read_bytes()
    with writer(base + ingest + ['--verify-on-start']) as send:
        send(2, 20)
        send(2, 99, 409)
        send(4, 40, 409)
        send(3, 30)
    after = json.loads(run(*base, 'verify'))['checkpoint']
    assert after['last_sequence'] == after['receipts'] == 3 and after['warehouse_id'] == identity
    assert json.loads(run(*verify)) == result
    print('PASS: stopped backup, pinned manifest, corruption rejection, byte-exact restore, ordered replay and resume')
