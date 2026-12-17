"""Run the writer against a read-only bind mount between normal writes."""
import json
import os
from pathlib import Path
import subprocess as sp
import tempfile


with tempfile.TemporaryDirectory() as scratch:
    root = Path(scratch) / 'warehouse'
    binary = Path('target/debug/ice1').resolve()
    args = ['--warehouse', root]
    cmd = [binary, *args]
    identity = sp.check_output(cmd + ['--initialize'], text=True).strip()
    args.extend(['--warehouse-id', identity])
    first = b'{"op":"c","source":{"table":"items"},"after":{"id":1}}'
    second = b'{"op":"c","source":{"table":"items"},"after":{"id":2,"n":4}}'
    sp.run(cmd, input=first, check=True)
    prior = sp.check_output(cmd + ['verify'])
    tables = sp.check_output(cmd + ['tables'])
    container = ['docker', 'run', '--rm', '-i', '--network', 'none', '--read-only',
                 '--user', f'{os.getuid()}:{os.getgid()}', '--cap-drop=ALL',
                 '-v', f'{binary}:/ice1:ro', '-v', f'{root}:{root}:ro',
                 '--entrypoint', '/ice1',
                 'postgres@sha256:639ab7ceb90e13123085b741fb31ef493fba25463002f6da665352e7b534b652',
                 *args]
    assert sp.check_output(container + ['verify']) == prior
    failed = sp.run(container, input=second, capture_output=True, timeout=45)
    assert failed.returncode == 1 and b'readonly' in failed.stderr.lower().replace(b'-', b''), failed
    assert sp.check_output(cmd + ['verify']) == prior
    assert sp.check_output(cmd + ['tables']) == tables
    sp.run(cmd, input=second, check=True)
    assert json.loads(sp.check_output(cmd + ['tables']))['tables'][0]['snapshot_count'] == 2
    sp.check_output(cmd + ['verify'])
    print('PASS: read-only restart refused mutation, preserved prior snapshot and resumed')
