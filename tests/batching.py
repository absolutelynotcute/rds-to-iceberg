"""Exercise stdin boundaries through the real binary and published snapshots."""
import json
import fcntl
import os
import signal
import select
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time


def snapshots(db):
    row = db.execute('SELECT metadata_location FROM iceberg_tables').fetchone()
    if not row:
        return 0
    metadata = Path(row[0].removeprefix('file://'))
    return len(json.loads(metadata.read_bytes())['snapshots'])


with tempfile.TemporaryDirectory() as root:
    cmd = ['target/debug/ice1', '--warehouse', root]
    for option in ('--batch-records', '--batch-bytes', '--batch-latency-ms'):
        for extra in ([option, '0'], [option, '1', '--listen', '127.0.0.1:0']):
            result = subprocess.run(cmd + ['--validate-config'] + extra, capture_output=True, timeout=5)
            assert result.returncode == 2, result
    subprocess.check_output(cmd + ['--initialize'], timeout=5)
    db = sqlite3.connect(Path(root) / 'catalog.db')
    event = '{"op":"c","source":{"table":"test"},"after":{"id":1,"note":"é"}}'.encode()
    def ingest(data, *options):
        return subprocess.run(cmd + ['--batch-latency-ms', '60000', *options], input=data,
                              capture_output=True, timeout=10)
    for option, value, expected in [('--batch-records', 2, 2), ('--batch-bytes', 2*len(event)-1, 5),
                                    ('--batch-bytes', len(event), 8)]:
        result = ingest(b'\r\n\n'.join([event]*3), option, str(value))
        assert result.returncode == 0 and b'Committed 3 changes' in result.stdout, result
        assert snapshots(db) == expected
    result = ingest(event + b'\n' + event + b'  ', '--batch-bytes', str(len(event)+1))
    assert result.returncode and b'line 2 exceeds --batch-bytes' in result.stderr, result
    assert snapshots(db) == 8
    # Keep the pipe open with an unfinished second record. The first must publish
    # without waiting for the next newline; EOF must publish the second exactly once.
    with subprocess.Popen(cmd + ['--batch-latency-ms', '100'], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        try:
            proc.stdin.write(event + b'\n' + event[:10])
            proc.stdin.flush()
            deadline = time.monotonic() + 5
            while snapshots(db) == 8 and time.monotonic() < deadline:
                time.sleep(0.02)
            assert snapshots(db) == 9
            out, err = proc.communicate(event[10:], timeout=5)
            assert proc.returncode == 0 and b'Committed 2 changes' in out, (out, err)
        finally:
            if proc.poll() is None:
                proc.kill()
    assert snapshots(db) == 10
    for expected, sig in enumerate((signal.SIGTERM, signal.SIGINT), 11):
        with subprocess.Popen(cmd + ['--batch-latency-ms', '60000'], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
            try:
                # Force the reader past two complete lines into a third, valid
                # JSON record with no delimiter. Keep the pipe open through exit.
                fd = proc.stdin.fileno()
                capacity = fcntl.fcntl(fd, fcntl.F_GETPIPE_SZ)
                os.set_blocking(fd, False)
                data = memoryview((event + b'\n') * 2 + event + b' ' * (capacity + 65536))
                deadline = time.monotonic() + 5
                while data:
                    assert select.select([], [fd], [], max(0, deadline - time.monotonic()))[1]
                    data = data[os.write(fd, data):]
                assert snapshots(db) == expected - 1
                proc.send_signal(sig)
                status = proc.wait(timeout=5)
                err = proc.stderr.read()
                assert status == 1 and b'interrupted before EOF: committed 2 changes through line 2;' in err, (status, err)
                assert not proc.stdout.read()
                assert snapshots(db) == expected
            finally:
                if proc.poll() is None:
                    proc.kill()
        subprocess.check_output(cmd + ['verify'], timeout=10)
        print(f'PASS: stdin {sig.name} drains complete lines only and reports interrupted input')
    # Block a one-record publication with the next complete record queued.
    with subprocess.Popen(cmd + ['--batch-records', '1', '--shutdown-timeout-ms', '100'],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        try:
            proc.stdin.write(event + b'\n')
            proc.stdin.flush()
            deadline = time.monotonic() + 5
            while snapshots(db) == 12 and time.monotonic() < deadline:
                time.sleep(0.01)
            assert snapshots(db) == 13
            db.execute('BEGIN EXCLUSIVE')
            try:
                fd = proc.stdin.fileno()
                capacity = fcntl.fcntl(fd, fcntl.F_GETPIPE_SZ)
                os.set_blocking(fd, False)
                data = memoryview((event + b'\n') * 2 + b' ' * (capacity + 65536))
                deadline = time.monotonic() + 3
                while data:
                    assert select.select([], [fd], [], max(0, deadline - time.monotonic()))[1]
                    data = data[os.write(fd, data):]
                proc.terminate()
                time.sleep(0.3)
                assert proc.poll() is None
            finally:
                db.rollback()
            assert proc.wait(timeout=5) == 1
            err = proc.stderr.read()
            assert b'shutdown deadline reached' in err, err
            assert snapshots(db) == 14
        finally:
            if proc.poll() is None:
                proc.kill()
    subprocess.check_output(cmd + ['verify'], timeout=10)
    print('PASS: stdin deadline preserves active publication and refuses next batch')
    db.close()
    print('PASS: stdin count, UTF-8 bytes, CRLF, overflow, idle deadline, partial line, EOF and verification')
