"""Check real stderr records, filtering and separation from command output."""
import http.client
import json
import signal
import sqlite3
import subprocess
import tempfile
import uuid
from pathlib import Path


secret = 'private_row_and_credential_3984'


def records(stderr):
    assert secret not in stderr, stderr
    lines = [json.loads(line) for line in stderr.splitlines()]
    assert all(row['timestamp_ms'] > 0 and row['level'] in ('debug', 'info', 'warn', 'error')
               for row in lines)
    return lines


with tempfile.TemporaryDirectory() as root:
    cmd = ['target/debug/ice1', '--warehouse', root, '--log-format', 'json']
    def run(*args, data='', status=0):
        result = subprocess.run(cmd + list(args), input=data, text=True, capture_output=True, timeout=5)
        assert result.returncode == status, result
        return result.stdout, records(result.stderr)

    identity, logs = run('--initialize')
    assert uuid.UUID(identity.strip()) and logs[0]['event'] == 'initialized'
    assert run('--log-level', 'warn', data='null\n') == ('Committed 0 changes\n', [])
    out, logs = run(data='{"op":"c","source":{"table":"x"},"after":{"' + secret + '":[]}}', status=1)
    assert not out and logs[-1]['event'] == 'failed' and logs[-1]['operation'] == 'stdin'
    assert logs[0]['event'] == 'stdin_batch' and not logs[0]['success'] and uuid.UUID(logs[0]['batch_id'])
    data = ''.join(json.dumps({'op':'c', 'source':{'table':'x'}, 'after':row}) + '\n'
                   for row in ({'id':1}, {'id':2, 'extra':True}))
    out, logs = run('--log-level', 'debug', '--batch-records', '1', data=data)
    batches = [row['batch_id'] for row in logs if row['event'] == 'stdin_batch']
    assert len(set(batches)) == len(batches) == 2
    transactions = [row for row in logs if row['event'] == 'transaction']
    assert len({uuid.UUID(row['transaction_id']) for row in transactions}) == 2
    for batch in batches:
        trace = [row for row in transactions if row['batch_id'] == batch]
        assert [row['operation'] for row in trace[::2]] == ['publish']
        for start, end in zip(trace[::2], trace[1::2]):
            assert start['transaction_id'] == end['transaction_id']
            assert (start['phase'], end['phase']) == ('started', 'committed')
    out, logs = run('verify')
    assert not logs and json.loads(out)['checkpoint']['warehouse_id'] == identity.strip()
    with sqlite3.connect(Path(root) / 'catalog.db') as db:
        db.execute(f"CREATE TRIGGER fault BEFORE INSERT ON ice1_deliveries WHEN NEW.id='{secret}' BEGIN SELECT RAISE(ABORT, '{secret}'); END")
    db.close()
    for level in ('info', 'debug'):
        with subprocess.Popen(cmd + ['--listen', '127.0.0.1:0', '--log-level', level],
                              stderr=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as proc:
            try:
                first = records(proc.stderr.readline())[0]
                assert first['event'] == 'listening'
                client = http.client.HTTPConnection(first['address'], timeout=5)
                batch_ids = []
                retry_headers = {'Idempotency-Key': level, 'X-Ice1-Batch-Id': secret}
                for body, headers, status in [('null', retry_headers, 200), ('null', retry_headers, 200), ('{', {}, 400),
                                             (json.dumps({'op':'c','source':{'table':'x'},'after':{secret:[]}}), {}, 422),
                                             ('null', {'Idempotency-Key':secret}, 500)]:
                    client.request('POST', '/events', body, headers)
                    response = client.getresponse()
                    response.read()
                    assert response.status == status, response.status
                    batch_id = response.getheader('X-Ice1-Batch-Id')
                    assert uuid.UUID(batch_id).version == 4 and batch_id not in batch_ids
                    batch_ids.append(batch_id)
                client.close()
                proc.send_signal(signal.SIGTERM)
                out, err = proc.communicate(timeout=5)
                assert not out and proc.returncode == 0
                logs = records(err)
                assert logs[-1]['event'] == 'stopped'
                expected = [(400,'warn'), (422,'warn'), (500,'error')]
                if level == 'debug':
                    expected = [(200,'debug')] * 2 + expected
                deliveries = [row for row in logs if row['event'] == 'delivery']
                assert [(row['status'], row['level']) for row in deliveries] == expected
                assert [row['batch_id'] for row in deliveries] == batch_ids[-len(expected):]
                tx = [row for row in logs if row['event'] == 'transaction']
                assert tx[-1]['phase'] == 'error' and tx[-1]['batch_id'] == batch_ids[-1]
                if level == 'debug':
                    assert [row['batch_id'] for row in tx] == [batch_ids[0]] * 2 + [batch_ids[-1]] * 2
                    assert tx[-1]['transaction_id'] == tx[-2]['transaction_id'] != tx[0]['transaction_id']
                else:
                    assert len(tx) == 1
            finally:
                if proc.poll() is None:
                    proc.kill()
    print('PASS: structured stderr, log filtering, stdout contracts, HTTP and SQLite error redaction')
    print('PASS: stdin and HTTP batch correlation, atomic schema publication, replay and publication failure')
