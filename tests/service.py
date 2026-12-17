"""Linux user service smoke test. Uses an isolated transient unit without installation."""
import http.client
import json
from pathlib import Path
import secrets
import socket
import subprocess as sp
import sys
import tempfile
import time


with tempfile.TemporaryDirectory() as scratch:
    root = Path(scratch)
    token = secrets.token_hex(32)
    secret = root / 'bearer'
    secret.write_text(token)
    secret.chmod(0o600)
    binary = Path(sys.argv[1]).resolve()
    base = [str(binary), '--warehouse', str(root / 'warehouse')]
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    options = ['--ordered','--key','id','--listen',f'127.0.0.1:{port}']
    uid = sp.check_output(base + options + ['--initialize'],text=True).strip()
    base.extend(['--warehouse-id', uid])
    unit = 'ice1-test-' + secrets.token_hex(8)
    ctl = ['systemctl','--user']
    sp.run(['systemd-run','--user','--collect','--unit',unit,'--service-type=exec',
            '--property=UMask=0077','--property=NoNewPrivileges=true',
            '--property=LoadCredential=bearer:'+str(secret),
            *base,*options,'--bearer-token-file','${CREDENTIALS_DIRECTORY}/bearer','--verify-on-start',
            '--log-format','json'], check=True)
    try:
        for iteration in range(2):
            if iteration:
                sp.run(ctl + ['restart', unit], check=True)
            for _ in range(100):
                client = http.client.HTTPConnection('127.0.0.1',port,timeout=2)
                try:
                    client.request('GET','/readyz')
                    response = client.getresponse()
                    response.read()
                    assert response.status == 401
                    break
                except ConnectionRefusedError:
                    time.sleep(.05)
            else:
                raise RuntimeError('service startup failed')
            auth = {'Authorization': 'Bearer ' + token}
            client.request('GET','/readyz',headers=auth)
            assert client.getresponse().read() == b'ready'
            for seq in range(1,iteration+2):
                event = {'op':'u','source':{'table':'orders'},'after':{'id':1,'amount':seq}}
                client.request('POST','/events',json.dumps(event),dict(auth,**{'Idempotency-Key':str(seq)}))
                response = client.getresponse()
                response.read()
                assert response.status == 200
            client.close()
    finally:
        sp.run(ctl + ['stop',unit],check=True)
    assert json.loads(sp.check_output(base + ['verify']))['checkpoint']['last_sequence'] == 2
    print('PASS: transient user unit credential, readiness, write, restart, replay and graceful stop')
