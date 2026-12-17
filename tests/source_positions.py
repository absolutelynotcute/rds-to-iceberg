"""Producer transaction protocol tests. Synthetic boundaries, separate from live.py."""
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
import json
import sqlite3
import subprocess as sp
import tempfile
from pathlib import Path

from crash_recovery import test_binary, writer


def delivery(partition, txn, previous, offset):
    events = []
    for index, name in enumerate(('orders', 'payments'), 1):
        events.append({'op':'u', 'source':{'name':partition, 'table':name, 'connector':offset['connector']},
                       'transaction':{'id':txn, 'total_order':index}, 'after':{'id':1,'value':txn}})
    return {'checkpoint':{'partition':partition,'transaction_id':txn,'previous_sequence':previous,
                          'event_count':len(events),'offset':offset},'events':events}


def send(client, seq, data, status=200):
    client.request('POST', '/events', json.dumps(data), {'Idempotency-Key':str(seq)})
    try:
        response = client.getresponse()
    except ConnectionError:
        assert status is None
        return
    response.read()
    assert response.status == status, (seq, response.status)


def pg(lsn):
    return {'connector':'postgresql', 'lsn':lsn}


def mysql(file, pos):
    return {'connector':'mysql','file':f'binlog.{file:06d}','pos':pos,'gtid':f'server:{file}'}


binary = test_binary()
with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp) / 'warehouse'
    cmd = ['target/debug/ice1','--warehouse',str(root)]
    flags = ['--key','id','--ordered','--listen','127.0.0.1:0','--source-checkpoints']
    identity = sp.check_output(cmd + flags + ['--initialize'], text=True).strip()
    cmd += ['--warehouse-id',identity]
    args = cmd + flags + ['--verify-on-start']
    a = delivery('east','t1',0,pg(10))
    b = delivery('west','t2',0,mysql(1,150))
    c = delivery('east','t3',1,pg(20))
    d = delivery('west','t4',2,mysql(2,4))
    with writer(args) as client:
        send(client,1,a['events'],422)
        send(client,1,dict(a,events=a['events'][:1]),422)
        send(client,1,dict(a,events=a['events'][::-1]),422)
        send(client,1,a)
        send(client,1,a)
        send(client,1,delivery('east','t1',0,pg(11)),409)
        send(client,2,b)
        send(client,3,delivery('east','t3',1,pg(10)),409)
        send(client,3,delivery('east','t1',1,pg(11)),409)
        send(client,3,delivery('east','t3',2,pg(20)),409)
        send(client,3,delivery('west','t3',2,mysql(1,140)),409)
    with writer(args,binary,'between_tables') as client:
        send(client,3,c,None)
    with writer(args):
        pass
    check = lambda: json.loads(sp.check_output(cmd + ['checkpoint']))
    assert check()['sources'] == [{'sequence':1,'checkpoint':a['checkpoint']},{'sequence':2,'checkpoint':b['checkpoint']}]
    with writer(args,binary,'before_http_ack') as client:
        send(client,3,c,None)
    with writer(args) as client:
        send(client,3,c)
        send(client,4,d)
    assert check()['sources'] == [{'sequence':3,'checkpoint':c['checkpoint']},{'sequence':4,'checkpoint':d['checkpoint']}]
    body = Path(tmp) / 'body.json'
    body.write_text(json.dumps(c))
    assert json.loads(sp.check_output(cmd + ['reconcile','3',body,'--key','id']))['delivery']['committed']
    assert sp.run(cmd + flags[:-1], capture_output=True, timeout=5).returncode == 1
    with sqlite3.connect(root / 'catalog.db') as db:
        original = db.execute('SELECT boundary FROM ice1_source_log WHERE seq=4').fetchone()[0]
        changed = json.loads(original)
        changed['offset']['pos'] += 1
        db.execute('UPDATE ice1_source_log SET boundary=? WHERE seq=4', (json.dumps(changed),))
        db.commit()
        assert sp.run(cmd + ['verify'], capture_output=True, timeout=5).returncode == 1
        db.execute('UPDATE ice1_source_log SET boundary=? WHERE seq=4', (original,))
        db.execute('DELETE FROM ice1_source_log WHERE seq=1')
    db.close()
    for command in (args,cmd + ['verify']):
        assert sp.run(command, capture_output=True, timeout=5).returncode == 1
    print('PASS: transaction boundaries, per-partition progress, stale/conflicting positions, atomic replay, rotation and ledger damage')
