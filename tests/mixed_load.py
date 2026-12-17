"""Linux closed-loop keyed ingest with independent verification."""
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
import argparse
import json
import math
from pathlib import Path
import resource
import sqlite3
import statistics
import subprocess as sp
import tempfile
import time

import duckdb
from crash_recovery import writer

parser = argparse.ArgumentParser()
parser.add_argument('binary')
parser.add_argument('--batches', type=int, default=100)
parser.add_argument('--size', type=int, default=500)
parser.add_argument('--directory', default='.')
opts = parser.parse_args()
if opts.batches < 2 or opts.size < 5 or opts.size % 5:
    parser.error('use at least two batches and a positive multiple of five events per batch')

with tempfile.TemporaryDirectory(dir=opts.directory) as scratch:
    root = Path(scratch).resolve() / 'warehouse'
    cmd = [opts.binary, '--warehouse', str(root), '--ordered', '--listen', '127.0.0.1:0', '--key', 'id']
    identity = sp.check_output(cmd + ['--initialize'], text=True).strip()
    model = {}
    elapsed = []
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    with writer(cmd + ['--warehouse-id', identity]) as client:
        for batch in range(opts.batches):
            events = []
            for i in range(opts.size):
                key = i
                op = 'c' if key not in model else 'd' if (batch+i) % 5 == 0 else 'u'
                event = {'op': op, 'source': {'table': 'orders'}}
                if op == 'd':
                    event['before'] = {'id': key}
                    del model[key]
                else:
                    model[key] = (batch, f'item-{i}-東京')
                    event['after'] = {'id': key, 'amount': batch, 'label': model[key][1]}
                events.append(event)
            payload = json.dumps(events).encode()
            start = time.monotonic()
            client.request('POST', '/events', payload, {'Idempotency-Key': str(batch+1)})
            response = client.getresponse()
            response.read()
            elapsed.append(time.monotonic()-start)
            if response.status != 200:
                raise RuntimeError((batch, response.status))
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    report = json.loads(sp.check_output([opts.binary, '--warehouse', root, 'verify']))
    assert report['checkpoint']['last_sequence'] == opts.batches
    with sqlite3.connect(root / 'catalog.db') as db:
        (path,), = db.execute('SELECT metadata_location FROM iceberg_tables').fetchall()
    db.close()
    with duckdb.connect(config={'autoinstall_known_extensions': False}) as reader:
        reader.execute('LOAD iceberg')
        actual = reader.execute('SELECT id,amount,label FROM iceberg_scan(?) ORDER BY id', [path]).fetchall()
        assert actual == sorted((key, *value) for key, value in model.items())
    print(json.dumps(dict(events=opts.size*opts.batches, live_rows=len(model),
                          events_per_request_second=opts.size*opts.batches/sum(elapsed),
                          p50_ms=statistics.median(elapsed)*1000,
                          p95_ms=sorted(elapsed)[math.ceil(len(elapsed)*.95)-1]*1000,
                          first10_ms=statistics.mean(elapsed[:10])*1000,
                          last10_ms=statistics.mean(elapsed[-10:])*1000,
                          max_child_rss_kib=after.ru_maxrss,
                          cpu_seconds=after.ru_utime+after.ru_stime-before.ru_utime-before.ru_stime,
                          output_blocks=after.ru_oublock-before.ru_oublock,
                          verified_bytes=report['verified_bytes']), indent=2))
