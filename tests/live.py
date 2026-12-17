"""Real disposable WAL and binlog capture. Run via uv run tests/live.py SERVER_ARCHIVE."""
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.5"]
# ///
import hashlib
import http.client
import http.server
import json
import threading
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess as sp
import sys
import tempfile
import time
from contextlib import contextmanager

import duckdb
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from source_guard import Unavailable, preflight
from crash_recovery import writer

POSTGRES = 'postgres@sha256:639ab7ceb90e13123085b741fb31ef493fba25463002f6da665352e7b534b652'
MYSQL = 'mysql@sha256:85b9bf2e29cf836ecb8c2a15a935d4ba0c606631dff1dd79531a11983c638f2a'
SHA256 = '259c7e574ababfa2a868072c2e5647b8dec09fd7531f9902a60bb9bb1dfde370'


def docker(*args):
    return sp.check_output(['docker', *args], text=True, stderr=sp.PIPE, timeout=120).strip()


@contextmanager
def capture(server, work):
    runner, = server.glob('*runner.jar')
    with (work / 'capture.log').open('a') as log:
        with sp.Popen(['java', '-Xmx384m', '-cp', f'{runner}:{server}/lib/*',
                       'io.debezium.server.Main'], cwd=work, stdout=log, stderr=log) as proc:
            try:
                yield proc
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=20)
                except sp.TimeoutExpired:
                    proc.kill()


@contextmanager
def relay(port, token=None, observe=None):
    """Hold one post-commit response until the capture process dies."""
    armed = threading.Event()
    committed = threading.Event()
    release = threading.Event()
    replayed = threading.Event()
    blocked = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            data = self.rfile.read(int(self.headers['Content-Length']))
            event = json.loads(data)['payload']
            source = event.get('source', {})
            position = (source.get('lsn'), source.get('file'), source.get('pos'), source.get('row'))
            if 'status' in event:
                position = (event['status'], event['id'])
            upstream = http.client.HTTPConnection('127.0.0.1', port, timeout=10)
            try:
                headers = {'Content-Type': 'application/json'}
                if token:
                    headers['Authorization'] = 'Bearer ' + token
                upstream.request('POST', '/events', data, headers)
                response = upstream.getresponse()
                response.read()
            finally:
                upstream.close()
            if response.status == 202 and observe:
                observe(event)
            if response.status >= 400:
                print('relay rejected', response.status, event.get('status'), event.get('op'), position, flush=True)
            if response.status == 200:
                if armed.is_set():
                    armed.clear()
                    blocked.append((position, event.get('after')))
                    committed.set()
                    release.wait(30)
                    return
                if blocked and blocked[0] == (position, event.get('after')):
                    replayed.set()
            self.send_response(response.status)
            self.end_headers()

    with http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server.server_port, armed, committed, release, replayed
        finally:
            release.set()
            server.shutdown()
            thread.join()


@contextmanager
def source(pg):
    password = secrets.token_hex(16)
    port = '5432' if pg else '3306'
    opts = (['--tmpfs', '/var/lib/postgresql/data', '-e', 'POSTGRES_PASSWORD=' + password,
             POSTGRES, '-c', 'wal_level=logical'] if pg else
            ['--tmpfs', '/var/lib/mysql', '-e', 'MYSQL_ROOT_PASSWORD=' + password,
             '-e', 'MYSQL_ROOT_HOST=%', '-e', 'MYSQL_DATABASE=shop', MYSQL,
             '--server-id=42', '--binlog-row-image=FULL'])
    cid = docker('run', '--rm', '-d', '-p', f'127.0.0.1::{port}', *opts)
    try:
        dbport = docker('port', cid, port).split(':')[-1]
        def sql(stmt):
            cmd = (['psql', '-U', 'postgres', '-At', '-v', 'ON_ERROR_STOP=1', '-c'] if pg else
                   ['mysql', '-uroot', '-N', '-B', 'shop', '-e'])
            return docker('exec', '-e', 'MYSQL_PWD=' + password, cid, *cmd, stmt)

        for attempt in range(90):
            try:
                sql('SELECT 1')
                break
            except sp.CalledProcessError:
                if attempt == 89:
                    raise
                time.sleep(1)
        server_id = sql('SELECT system_identifier FROM pg_control_system()' if pg else 'SELECT @@server_uuid')
        sql('CREATE TABLE orders(id INT PRIMARY KEY, amount INT NOT NULL)')
        sql('INSERT INTO orders VALUES (1,10),(2,20)')
        yield dbport, password, sql, server_id
    finally:
        docker('stop', cid)


def configure(server_work, pg, dbport, password, http_port, transactions):
    work = server_work
    connector = 'postgresql.PostgresConnector' if pg else 'mysql.MySqlConnector'
    settings = ('plugin.name=pgoutput\ndatabase.dbname=postgres\ntable.include.list=public.orders'
                if pg else 'database.server.id=7733\nconnect.keep.alive.interval.ms=3000\ndatabase.include.list=shop\ntable.include.list=shop.orders\n'
                'include.schema.changes=false\nschema.history.internal=io.debezium.storage.file.history.FileSchemaHistory\n'
                'schema.history.internal.file.filename=history.dat')
    config = work / 'config'
    config.mkdir()
    (config / 'application.properties').write_text(f"""quarkus.http.host=127.0.0.1
quarkus.http.port=0
debezium.sink.type=http
debezium.sink.http.url=http://127.0.0.1:{http_port}/events
debezium.format.value=json
debezium.format.value.schemas.enable=true
debezium.source.connector.class=io.debezium.connector.{connector}
debezium.source.database.hostname=127.0.0.1
debezium.source.database.port={dbport}
debezium.source.database.user={'postgres' if pg else 'root'}
debezium.source.database.password={password}
debezium.source.topic.prefix=live
debezium.source.provide.transaction.metadata={str(transactions).lower()}
debezium.source.tombstones.on.delete=false
debezium.source.offset.storage=org.apache.kafka.connect.storage.FileOffsetBackingStore
debezium.source.offset.storage.file.filename={work}/offsets.dat
debezium.source.offset.flush.interval.ms=500
""" + ''.join('debezium.source.' + line + '\n' for line in settings.splitlines()))
    return config


def exercise(server, work, pg, reader, transactions):
    kind = 'postgres' if pg else 'mysql'
    with source(pg) as (dbport, password, sql, server_id):
        try:
            root = work / 'warehouse'
            args = ['target/debug/ice1', '--warehouse', str(root), '--key', 'id', '--listen', '127.0.0.1:0']
            if transactions:
                args += ['--ordered', '--debezium-stream', 'live']
            identity = sp.check_output(args + ['--initialize'], text=True).strip()
            args.extend(['--warehouse-id', identity, '--verify-on-start'])
            token = None
            observed = []
            if transactions:
                token = secrets.token_hex(32)
                secret = work / 'auth'
                secret.write_text(token)
                secret.chmod(0o600)
                args.extend(['--bearer-token-file', str(secret)])

            def observe(event):
                # The HTTP relay hasn't returned the intermediate receipt yet, so
                # the serial connector cannot have sent the terminal fragment.
                if event.get('op') == 'r' or (event.get('transaction') or {}).get('total_order') == 2:
                    with sqlite3.connect(root / 'catalog.db') as db:
                        state = db.execute('SELECT last_seq, (SELECT count(*) FROM iceberg_tables), '
                                           '(SELECT pending FROM ice1_handoff) FROM ice1_stream').fetchone()
                    db.close()
                    observed.append(state)

            with writer(args) as client, relay(client.port, token, observe) as gate:
                http_port, armed, committed, release, replayed = gate
                config = configure(work, pg, dbport, password, http_port, transactions)

                def compare(proc, phase, cols='id,amount'):
                    expected = [tuple(map(int, row.split('|' if pg else '\t')))
                                for row in sql(f'SELECT {cols} FROM orders ORDER BY id').splitlines()]
                    for _ in range(240):
                        if proc.poll() is not None:
                            break
                        with sqlite3.connect(root / 'catalog.db') as db:
                            pointers = db.execute('SELECT metadata_location FROM iceberg_tables').fetchall()
                        db.close()
                        if pointers:
                            (path,), = pointers
                            if 'extra' not in cols or 'extra' in Path(path).read_text():
                                actual = reader.execute(f'SELECT {cols} FROM iceberg_scan(?) ORDER BY id', [path]).fetchall()
                                if actual == expected:
                                    print('PASS', kind, phase, actual, flush=True)
                                    return
                        time.sleep(.25)
                    raise RuntimeError(f'{kind} failed at {phase}')

                with capture(server, work) as proc:
                    compare(proc, 'snapshot')
                    sql('INSERT INTO orders VALUES (3,30)')
                    compare(proc, 'insert')
                    sql('UPDATE orders SET amount=44 WHERE id=2')
                    compare(proc, 'update')
                    sql('DELETE FROM orders WHERE id=1')
                    compare(proc, 'delete')
                    sql('ALTER TABLE orders ADD COLUMN extra INT')
                    sql('UPDATE orders SET extra=id+10')
                    compare(proc, 'add column', 'id,amount,extra')
                    if transactions:
                        with sqlite3.connect(root / 'catalog.db') as db:
                            assert db.execute('SELECT last_seq FROM ice1_stream').fetchone() == (5,)
                            assert db.execute('SELECT count(*) FROM ice1_inbox WHERE body IS NOT NULL').fetchone() == (0,)
                            assert db.execute('SELECT count(*) FROM ice1_source_log').fetchone() == (5,)
                        db.close()
                        assert observed == [(0,0,1),(4,1,3)], observed
                        print('PASS',kind,'atomic initial snapshot and two-row streaming transaction',flush=True)
                    time.sleep(2)
                if not (work / 'offsets.dat').stat().st_size:
                    raise RuntimeError('connector did not persist offsets')
                sql('INSERT INTO orders VALUES (4,40,14)')
                with capture(server, work) as proc:
                    compare(proc, 'restart catch-up', 'id,amount,extra')
                    time.sleep(2)
                    armed.set()
                    sql('UPDATE orders SET amount=55 WHERE id=4')
                    if not committed.wait(20):
                        raise RuntimeError('no committed HTTP delivery to interrupt')
                    proc.kill()
                    proc.wait(timeout=10)
                    release.set()
                with capture(server, work) as proc:
                    if not replayed.wait(35):
                        raise RuntimeError('missing redelivery at the interrupted source position')
                    compare(proc, 'lost acknowledgement replay', 'id,amount,extra')
                    if pg:
                        if sql("SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name='debezium'") != 't':
                            raise RuntimeError('no active WAL sender')
                    else:
                        connection = sql("SELECT id FROM information_schema.processlist WHERE command LIKE 'Binlog Dump%'")
                        sql(f'KILL CONNECTION {int(connection)}')
                    sql('UPDATE orders SET amount=66 WHERE id=4')
                    compare(proc, 'stream disconnect', 'id,amount,extra')
                    time.sleep(2)
            # No source mutations between the final check and stopping both processes.
            offline = ['target/debug/ice1', '--warehouse', root, '--warehouse-id', identity]
            backup = work / 'backup'
            report = json.loads(sp.check_output(offline + ['backup', backup], timeout=30))
            state = ['offsets.dat'] if pg else ['offsets.dat', 'history.dat']
            for name in state:
                shutil.copyfile(work / name, work / (name + '.saved'))
                (work / name).rename(work / (name + '.original'))
            root.rename(work / 'original')
            sql('INSERT INTO orders VALUES (5,50,15)')
            sp.check_output(offline + ['restore', backup, '--sha256', report['sha256']], timeout=30)
            for name in state:
                shutil.copyfile(work / (name + '.saved'), work / name)
            with writer(args) as client, relay(client.port, token) as restored:
                props = config / 'application.properties'
                props.write_text(props.read_text().replace(f':{http_port}/events', f':{restored[0]}/events'))
                with capture(server, work) as proc:
                    compare(proc, 'restored catch-up', 'id,amount,extra')
                    sql('DELETE FROM orders WHERE id=3')
                    compare(proc, 'post-restore streaming', 'id,amount,extra')
            report = json.loads(sp.check_output(offline + ['verify'], timeout=30))
            if transactions:
                progress = report['checkpoint']
                assert progress['last_sequence'] == progress['receipts'] == 10, progress
                assert progress['pending_fragments'] == 0
                assert progress['sources'][0]['checkpoint']['offset']['connector'] == ('postgresql' if pg else 'mysql')
                print('PASS',kind,'ten committed transactions including snapshot, replay did not advance sequence',flush=True)

            # Deliberately invalidate only this disposable fixture's capture state.
            # The SQL guard is outside the HTTP sink and never recreates a slot.
            before = sp.check_output(offline + ['tables'])
            if pg:
                def available():
                    return sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='debezium' "
                               "AND plugin='pgoutput' AND database=current_database() "
                               "AND restart_lsn IS NOT NULL AND wal_status IN ('reserved','extended')") == '1'
            else:
                last_file, last_pos, *_ = sql('SHOW BINARY LOG STATUS').split('\t')

                def available():
                    for row in sql('SHOW BINARY LOGS').splitlines():
                        filename, size, *_ = row.split('\t')
                        if filename == last_file:
                            return int(size) >= int(last_pos)
                    return False
            if not available():
                raise RuntimeError('fixture history unavailable before fault')
            if transactions:
                assert preflight(progress, 'live', server_id, 'debezium', sql)['sequence'] == 10
                try:
                    preflight(progress, 'live', 'different-server', 'debezium', sql)
                except Unavailable:
                    pass
                else:
                    raise RuntimeError('different source server was accepted')
            sql('INSERT INTO orders VALUES (6,60,16)')
            if pg:
                sql("SELECT pg_drop_replication_slot('debezium')")
            else:
                sql('FLUSH BINARY LOGS')
                newest = sql('SHOW BINARY LOG STATUS').split('\t')[0]
                if not newest.startswith('binlog.') or not newest[7:].isdigit():
                    raise RuntimeError('unexpected disposable binlog name')
                sql(f"PURGE BINARY LOGS TO '{newest}'")
            if transactions:
                try:
                    preflight(progress, 'live', server_id, 'debezium', sql)
                except Unavailable:
                    print('PASS',kind,'operator guard accepted intact history, rejected changed server and missing history',flush=True)
                else:
                    raise RuntimeError('operator guard accepted lost history')
            if available():
                raise RuntimeError('removed source history was accepted')
            assert sp.check_output(offline + ['tables']) == before
            print('PASS', kind, 'fixture SQL preflight detected unavailable history, restart withheld', flush=True)
        except Exception:
            log = work / 'capture.log'
            if log.exists():
                print(log.read_text()[-3000:].replace(password, '[redacted]'), file=sys.stderr)
            raise


if __name__ == '__main__':
    archive = Path(sys.argv[1]).resolve()
    with archive.open('rb') as stream:
        if hashlib.file_digest(stream, 'sha256').hexdigest() != SHA256:
            raise ValueError('expected pinned Debezium Server 3.2.4.Final archive')
    with tempfile.TemporaryDirectory() as tmp, duckdb.connect(config={'autoinstall_known_extensions': False}) as reader:
        reader.execute('LOAD iceberg')
        sp.run(['tar', '-xzf', archive, '-C', tmp], check=True)
        transactions = '--transactions' in sys.argv[2:]
        for kind in [k for k in sys.argv[2:] if k != '--transactions'] or ['postgres', 'mysql']:
            if kind not in ('postgres', 'mysql'):
                raise ValueError('choose postgres or mysql')
            work = Path(tmp) / kind
            work.mkdir()
            exercise(Path(tmp) / 'debezium-server', work, kind == 'postgres', reader, transactions)
