"""Check that source preflight gates the foreground startup command."""
import json
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import source_guard

progress = dict(last_sequence=1, pending_fragments=0, warehouse_id='test',
                sources=[dict(sequence=1, checkpoint=dict(partition='live',
                    offset=dict(connector='mysql', file='bin.1', pos=100)))])
argv = ['guard', '--warehouse', 'test', '--warehouse-id', 'test', '--stream', 'live',
        '--server-id', 'pinned', '--launch', '/startup', '--foreground']
for identity, size, pending, allowed in [
    ('changed', 101, 0, False), ('pinned', 99, 0, False),
    ('pinned', 101, 1, False), ('pinned', 100, 0, True)
]:
    progress['pending_fragments'] = pending
    replies = [json.dumps(dict(checkpoint=progress)), identity, f'bin.1\t{size}']
    with patch.object(sys, 'argv', argv), patch('subprocess.check_output', side_effect=replies), \
            patch('os.execvp') as launch:
        try:
            source_guard.main()
        except SystemExit as error:
            assert error.code == 1 and not allowed
            launch.assert_not_called()
        else:
            assert allowed
            launch.assert_called_once_with('/startup', argv[-2:])
print('PASS: guarded launch, identity mismatch, truncated binlog and pending fragments')
