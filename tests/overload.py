"""Closed-loop pressure from concurrent retries. Fail on unexpected HTTP status or content."""
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
from pathlib import Path
import resource
import shutil
import sqlite3
import subprocess as sp
import tempfile
import threading
import time

import duckdb

parser = argparse.ArgumentParser()
parser.add_argument('binary')
parser.add_argument('--seconds', type=int, default=60)
parser.add_argument('--directory', default='.')
options = parser.parse_args()
if options.seconds < 1 or not __debug__:
    raise ValueError('enable assertions and choose a positive duration')


def request(port, seq, data):
    client = http.client.HTTPConnection('127.0.0.1', port, timeout=15)
    try:
        client.request('POST', '/events', data, {'Idempotency-Key':str(seq)})
        response = client.getresponse()
        response.read()
        assert response.status in (200,503), response.status
        return response.status
    finally:
        client.close()


with tempfile.TemporaryDirectory(dir=options.directory) as scratch:
    root = Path(scratch).resolve() / 'warehouse'
    offline = [options.binary, '--warehouse', str(root)]
    mode = ['--key','id','--ordered','--listen','127.0.0.1:0','--http-max-requests','2']
    uid = sp.check_output(offline+mode+['--initialize'],text=True).strip()
    offline += ['--warehouse-id',uid]
    counts = Counter()
    samples = []
    with sp.Popen(offline+mode,stderr=sp.PIPE,text=True) as proc:
        try:
            line = proc.stderr.readline()
            assert line.startswith('Listening on '), line
            port = int(line.split(':')[-1])
            drain = threading.Thread(target=lambda: sum(1 for _ in proc.stderr),daemon=True)
            drain.start()
            admin = http.client.HTTPConnection('127.0.0.1',port,timeout=10)
            seq = 0
            start = time.monotonic()
            with ThreadPoolExecutor(max_workers=12) as pool:
                while time.monotonic()-start < options.seconds:
                    if shutil.disk_usage(root).free < 2*1024**3:
                        raise RuntimeError('below 2 GiB benchmark reserve')
                    seq += 1
                    data = json.dumps([{'op':'u','source':{'table':'orders'},
                                        'after':{'id':i,'n':seq,'v':'x'*120}} for i in range(256)]).encode()
                    until = time.monotonic()+.25
                    while True:
                        results = list(pool.map(lambda _: request(port,seq,data),range(12)))
                        counts.update(results)
                        assert 200 in results
                        if time.monotonic() >= until:
                            break
                    admin.request('GET','/metrics')
                    metrics = admin.getresponse().read().decode().splitlines()
                    samples.append(next(int(s.split()[1]) for s in metrics if s.startswith('ice1_process_resident_memory_bytes ')))
            elapsed = time.monotonic()-start
            admin.request('GET','/stats')
            stats = json.loads(admin.getresponse().read())
            admin.close()
            assert counts[503] == stats['overloaded_total'] > 0
            assert stats['ingest_errors_total'] == 0 and stats['in_flight'] == 0
            proc.terminate()
            assert proc.wait(timeout=15)==0
            drain.join(timeout=2)
        finally:
            if proc.poll() is None:
                proc.kill()
    peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    report = json.loads(sp.check_output(offline + ['verify'],timeout=120))
    assert report['checkpoint']['receipts'] == report['checkpoint']['last_sequence'] == seq
    with sqlite3.connect(root/'catalog.db') as db:
        (path,), = db.execute('SELECT metadata_location FROM iceberg_tables').fetchall()
    db.close()
    assert len(json.loads(Path(path).read_text())['snapshots']) == seq
    with duckdb.connect(config={'autoinstall_known_extensions': False}) as reader:
        reader.execute('LOAD iceberg')
        rows = reader.execute('SELECT id,n,v FROM iceberg_scan(?) ORDER BY id',[path]).fetchall()
        assert rows == [(i,seq,'x'*120) for i in range(256)]
    print(json.dumps(dict(seconds=elapsed, deliveries=seq, responses=counts, peak_kib=peak,
                          rss_first=samples[0],rss_last=samples[-1],rss_max=max(samples),verified_rows=len(rows))))
