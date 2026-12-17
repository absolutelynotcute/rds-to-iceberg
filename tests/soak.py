"""Bounded serial handoff soak. Uses a private new directory and keeps evidence."""
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess as sp
import threading
import time

import duckdb


def run(binary, directory, seconds, interval):
    os.umask(0o077)
    directory.mkdir()
    executable = directory / 'ice1'
    shutil.copy2(binary, executable)
    with executable.open('rb') as f:
        digest = hashlib.file_digest(f, 'sha256').hexdigest()
    key = secrets.token_hex(32)
    secret = directory / 'token'
    secret.write_text(key)
    root = directory / 'warehouse'
    command = [executable, '--warehouse', root]
    mode = ['--ordered','--debezium-stream','soak','--key','id','--listen','127.0.0.1:0']
    identity = sp.check_output(command + mode + ['--initialize'], text=True, timeout=30).strip()
    command.extend(['--warehouse-id', identity])
    evidence = directory / 'results.jsonl'
    start = time.monotonic()

    def record(**data):
        data.update(elapsed=time.monotonic()-start, unix=time.time())
        with evidence.open('a') as log:
            log.write(json.dumps(data)+'\n')
            log.flush()
            os.fsync(log.fileno())

    record(state='starting', sha256=digest, warehouse_id=identity, seconds=seconds, interval=interval)
    with duckdb.connect(config={'autoinstall_known_extensions': False, 'threads':2}) as reader:
        reader.execute('LOAD iceberg')
        with sp.Popen(command + mode + ['--bearer-token-file', secret],stderr=sp.PIPE,text=True) as proc:
            try:
                line = proc.stderr.readline()
                if not line.startswith('Listening on '):
                    raise RuntimeError(line)
                address = line.split()[-1]
                # Keep draining diagnostics throughout the soak so backpressure
                # from captured stderr cannot stall the server.
                drain = threading.Thread(target=lambda: sum(1 for _ in proc.stderr),daemon=True)
                drain.start()
                headers = {'Authorization':'Bearer '+key}
                model = {}
                seq = 0

                def send(event, expected):
                    client.request('POST','/events',json.dumps(event),headers)
                    response = client.getresponse()
                    response.read()
                    assert response.status == expected, (seq,expected,response.status)

                def verify():
                    with sqlite3.connect((root / 'catalog.db').as_uri()+'?mode=ro',uri=True) as db:
                        (location,), = db.execute('SELECT metadata_location FROM iceberg_tables').fetchall()
                        counts = db.execute('SELECT last_seq, (SELECT count(*) FROM ice1_deliveries), '
                                            '(SELECT count(*) FROM ice1_source_log), '
                                            '(SELECT pending FROM ice1_handoff) FROM ice1_stream').fetchone()
                    db.close()
                    assert counts == (seq,seq,seq,0), counts
                    assert len(json.loads(Path(location).read_text())['snapshots']) == seq
                    actual = reader.execute('SELECT id,n FROM iceberg_scan(?) ORDER BY id',[location]).fetchall()
                    assert actual == sorted(model.items()), (seq,actual)

                started = time.monotonic()
                deadline = started + seconds
                while time.monotonic() < deadline:
                    if shutil.disk_usage(directory).free < 5*1024**3:
                        raise RuntimeError('below 5 GiB free space reserve')
                    seq += 1
                    mark = time.monotonic()
                    client = http.client.HTTPConnection(address,timeout=30)
                    source = {'connector':'postgresql','name':'soak','table':'items','snapshot':'false'}
                    if seq == 1:
                        for i in range(16):
                            marker = 'first' if i==0 else 'last' if i==15 else 'true'
                            model[i] = 1
                            send({'op':'r','source':dict(source,snapshot=marker,lsn=1),
                                  'after':{'id':i,'n':1}},200 if marker=='last' else 202)
                    else:
                        send({'status':'BEGIN','id':f'{seq}:{100*seq+1}'},202)
                        for index in range(1,9):
                            i = (seq+index) % 16
                            lsn = 100*seq+index
                            event = {'source':dict(source,lsn=lsn,txId=seq),
                                     'transaction':{'id':f'{seq}:{lsn}','total_order':index}}
                            if i in model and index == 1:
                                event.update(op='d',before={'id':i,'n':model.pop(i)})
                            else:
                                event.update(op='u' if i in model else 'c',after={'id':i,'n':seq})
                                model[i] = seq
                            send(event,202)
                        end = {'status':'END','id':f'{seq}:{100*seq+9}','event_count':8}
                        send(end,200)
                        send(end,200)
                    elapsed = time.monotonic()-mark
                    client.request('GET','/metrics',headers=headers)
                    lines = client.getresponse().read().decode().splitlines()
                    client.close()
                    assert 'ice1_inbox_pending_fragments 0' in lines
                    rss = next(int(s.split()[1]) for s in lines if s.startswith('ice1_process_resident_memory_bytes '))
                    checked = seq==1 or seq%60==0
                    if checked:
                        verify()
                    record(state='running',sequence=seq,seconds_per_delivery=elapsed,rss=rss,
                           scan=checked,rows=len(model),free=shutil.disk_usage(directory).free)
                    time.sleep(max(0,min(deadline,started+seq*interval)-time.monotonic()))
                assert proc.poll() is None
                verify()
                proc.terminate()
                assert proc.wait(timeout=30)==0
                drain.join(timeout=5)
            finally:
                if proc.poll() is None:
                    proc.kill()
    report = json.loads(sp.check_output(command+['verify'],timeout=600))
    assert report['checkpoint']['last_sequence']==seq
    record(state='passed',sequence=seq,verified_files=report['verified_files'],verified_bytes=report['verified_bytes'])


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('binary',type=Path)
    p.add_argument('directory',type=Path)
    p.add_argument('--seconds',type=int,default=86400)
    p.add_argument('--interval',type=int,default=60)
    args = p.parse_args()
    if not __debug__ or min(args.seconds,args.interval)<1 or args.seconds > args.interval * 1500:
        p.error('use assertions, positive times and at most 1500 deliveries')
    run(args.binary.resolve(),args.directory.resolve(),args.seconds,args.interval)
