"""Offline, read-only resume checks for the Debezium transaction bridge.

Read connection settings from the database client's environment or private
configuration. Never pass passwords in arguments. A successful check is a
necessary condition for resume, not proof of offset-file integrity.
"""
import argparse
import json
import os
import re
import subprocess


class Unavailable(Exception):
    pass


def require(condition, reason):
    if not condition:
        raise Unavailable(reason)


def preflight(progress, stream, server_id, slot, query):
    require(progress.get('pending_fragments') == 0, 'incomplete handoff requires reconciliation')
    sources = progress.get('sources', [])
    require(len(sources) == 1, 'expected one committed bridge partition')
    entry = sources[0]
    require(entry['sequence'] == progress['last_sequence'], 'source checkpoint trails delivery ledger')
    boundary = entry['checkpoint']
    require(boundary['partition'] == stream, 'stream identity mismatch')
    offset = boundary['offset']
    if offset['connector'] == 'postgresql':
        require(re.fullmatch('[a-z0-9_]{1,63}', slot), 'invalid slot name')
        require(query('SELECT system_identifier FROM pg_control_system()') == server_id,
                'PostgreSQL cluster identity changed')
        lsn = offset['lsn']
        require(type(lsn) is int and lsn > 0, 'invalid source LSN')
        result = query(f"""SELECT count(*) FROM pg_replication_slots
            WHERE slot_name='{slot}' AND plugin='pgoutput' AND database=current_database()
              AND NOT active AND wal_status IN ('reserved','extended')
              AND restart_lsn IS NOT NULL
              AND pg_wal_lsn_diff(restart_lsn,'0/0') <= {lsn}
              AND pg_wal_lsn_diff(pg_current_wal_lsn(),'0/0') >= {lsn}""")
        require(result == '1', 'slot missing, busy, invalid, or WAL coordinate unavailable')
    elif offset['connector'] == 'mysql':
        require(query('SELECT @@server_uuid') == server_id, 'MySQL server identity changed')
        files = {}
        for line in query('SHOW BINARY LOGS').splitlines():
            filename, size, *_ = line.split('\t')
            require(filename not in files, 'ambiguous binlog list')
            files[filename] = int(size)
        require(4 <= offset['pos'] <= files.get(offset['file'], 0), 'binlog missing or too short')
    else:
        raise Unavailable('unsupported connector')
    return {'warehouse_id':progress['warehouse_id'], 'sequence':entry['sequence'],
            'partition':stream, 'history_check':'passed'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ice1', default='ice1')
    parser.add_argument('--warehouse', required=True)
    parser.add_argument('--warehouse-id', required=True)
    parser.add_argument('--stream', required=True)
    parser.add_argument('--server-id', required=True, help='previously pinned system_identifier or server_uuid')
    parser.add_argument('--slot', default='debezium')
    parser.add_argument('--launch', nargs=argparse.REMAINDER,
                        help='replace guard with a foreground startup command after successful checks')
    options = parser.parse_args()
    if options.launch == []:
        parser.error('--launch requires a command')
    try:
        report = json.loads(subprocess.check_output([options.ice1,'--warehouse',options.warehouse,
                            '--warehouse-id',options.warehouse_id,'verify'],timeout=600))
        progress = report['checkpoint']
        sources = progress.get('sources', [])
        require(len(sources) == 1, 'expected one committed source')
        pg = sources[0]['checkpoint']['offset']['connector'] == 'postgresql'
        client = ['psql','-X','-w','-At','-v','ON_ERROR_STOP=1','-c'] if pg else ['mysql','-N','-B','-e']

        def query(statement):
            return subprocess.check_output(client+[statement],text=True,timeout=20).strip()

        print(json.dumps(preflight(progress,options.stream,options.server_id,options.slot,query)), flush=True)
        if options.launch:
            os.execvp(options.launch[0], options.launch)
    except (Unavailable, OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as err:
        parser.exit(1, f'Resume blocked. Preserve offsets and investigate. {err}\n')


if __name__ == '__main__':
    main()
