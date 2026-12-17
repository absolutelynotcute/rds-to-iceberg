"""Durable delivery tests with isolated process exits and independent scans."""
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
import http.client
import json
from pathlib import Path
import sqlite3
import subprocess as sp
import tempfile

import duckdb
from crash_recovery import writer, test_binary


def submit(client, event, expected):
    client.request('POST', '/events', json.dumps(event))
    try:
        response = client.getresponse()
    except (http.client.RemoteDisconnected, ConnectionResetError):
        assert expected is None
        return
    response.read()
    assert response.status == expected, (response.status, expected)


def pending(client, count):
    client.request('GET','/metrics')
    result = client.getresponse().read().decode().splitlines()
    assert f'ice1_inbox_pending_fragments {count}' in result
    assert ('ice1_inbox_pending_bytes 0' in result) == (count == 0)


def row(table, order, amount):
    return {'source': {'connector':'postgresql','name':'live','table':table,
                       'txId':1, 'lsn':100+order, 'snapshot':'false'},
            'transaction': {'id':f'1:{100+order}', 'total_order':order},
            'op':'c','after':{'id':1,'amount':amount}}


def exercise(root, binary, reader):
    base = ['target/debug/ice1','--warehouse',str(root)]
    args = base + ['--key','id','--ordered','--debezium-stream','live','--listen','127.0.0.1:0']
    uuid = sp.check_output(args + ['--initialize'], text=True).strip()
    args += ['--warehouse-id',uuid,'--verify-on-start']
    def check(seq, pending):
        progress = json.loads(sp.check_output(base + ['verify']))['checkpoint']
        assert progress['last_sequence'] == progress['receipts'] == seq
        assert progress['pending_fragments'] == pending
        with sqlite3.connect(root/'catalog.db') as db:
            paths = db.execute('SELECT metadata_location FROM iceberg_tables ORDER BY table_name').fetchall()
        db.close()
        assert len(paths) == seq*2
        if seq:
            assert [reader.execute('SELECT amount FROM iceberg_scan(?)', [path]).fetchall()
                    for path, in paths] == [[(10,)],[(20,)]]

    begin = {'status':'BEGIN','id':'1:101'}
    a,b = row('a',1,10),row('b',2,20)
    end = {'status':'END','id':'1:103','event_count':2}
    with writer(args) as client:
        submit(client, a, 422)
        submit(client, begin, 202)
        submit(client, b, 422)
    for point,buffered in [('before_inbox_commit',1),('after_inbox_commit',2)]:
        with writer(args,binary,point) as client:
            submit(client,a,None)
        with writer(args):
            pass
        check(0,buffered)
    with writer(args) as client:
        pending(client,2)
        submit(client,dict(a,ts_ms=999),202)
        submit(client,row('a',1,999),422)
        submit(client,end,422)
        submit(client,b,202)
        pending(client,3)
    check(0,3)
    for point,seq in [('between_tables',0),('before_http_ack',1)]:
        with writer(args,binary,point) as client:
            submit(client,end,None)
        with writer(args):
            pass
        check(seq,0 if seq else 3)
    with writer(args) as client:
        pending(client,0)
        for event in (begin,a,b,end):
            submit(client,event,200)
        submit(client,dict(end,event_count=3),422)
        submit(client,{'status':'BEGIN','id':'2:111'},202)
    check(1,1)
    with sqlite3.connect(root/'catalog.db') as db:
        db.execute('DELETE FROM ice1_inbox WHERE seq=2')
    db.close()
    for command in [args,base+['verify']]:
        assert sp.run(command,capture_output=True,timeout=10).returncode == 1
    print('PASS: fragment durability, partial transaction isolation, atomic retry, lost response and missing tail')


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as scratch, duckdb.connect(config={'autoinstall_known_extensions': False}) as reader:
        reader.execute('LOAD iceberg')
        exercise(Path(scratch)/'warehouse',test_binary(),reader)
