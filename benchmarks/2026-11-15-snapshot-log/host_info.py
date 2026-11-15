#!/usr/bin/env python3
"""Read-only host and allowlisted workload settings; never saves credentials."""
import json
import subprocess
from pathlib import Path

commands = {
    'kernel': ['uname', '-a'],
    'cpu': ['lscpu'],
    'storage': ['lsblk', '-o', 'NAME,SIZE,MODEL,ROTA,TYPE,MOUNTPOINT'],
    'filesystem': ['findmnt', '/data'],
}
info = {name: subprocess.check_output(command, universal_newlines=True)
        for name, command in commands.items()}
keys = {'GRANATUM_RAFT_SNAPSHOT_LOGS', 'GRANATUM_BENCH_COMMIT_TRACE',
        'GRANATUM_UNSAFE_LOCAL_NO_S3', 'GRANATUM_FAILPOINT',
        'GRANATUM_BASE_DISK_CACHE_BYTES', 'GRANATUM_JOURNAL_DISK_CACHE_BYTES',
        'GRANATUM_JOURNAL_BACKLOG_BYTES', 'GRANATUM_ARCHIVE_BATCH_BYTES',
        'BENCH_SECONDS', 'BENCH_WARM_SECONDS', 'BENCH_CACHE_BYTES',
        'BENCH_ARCHIVE_INTERVAL_MS', 'BENCH_BACKGROUND'}
info['processes'] = []
root = Path(__file__).resolve().parent
for proc in Path('/proc').glob('[0-9]*'):
    try:
        exe = str((proc / 'exe').resolve())
        if exe not in (str(root / 'main'), str(root / 'delta')):
            continue
        settings = {}
        for item in (proc / 'environ').read_bytes().split(b'\0'):
            key, _, value = item.partition(b'=')
            if key.decode(errors='replace') in keys:
                settings[key.decode()] = value.decode()
        info['processes'].append({'pid': int(proc.name), 'exe': exe,
                                  'settings': settings,
                                  'cgroup': (proc / 'cgroup').read_text()})
    except (OSError, RuntimeError):
        pass
print(json.dumps(info, indent=2))
