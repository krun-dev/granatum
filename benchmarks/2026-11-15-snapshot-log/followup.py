#!/usr/bin/env python3
"""Repeat contentious cases, then diagnose them serially on one host."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

root, host, slot = Path(sys.argv[1]), sys.argv[2], int(sys.argv[3])
credentials = sys.stdin.buffer.read()
base = [sys.executable, str(root / 'runner.py'), '--root', str(root),
        '--host', host, '--slot', str(slot), '--case', 'counter-b1-w1',
        '--case', 'counter-b1-w32']
formal = ('round1', ['--case', 'counter-b10-w32', '--case', 'partial-64k-w8',
                     '--case', 'replace-1024k-w1']) if '--full' in sys.argv[4:] else ('round2', [])
if '--rest' in sys.argv[4:]:
    formal = ('round1', ['--case', 'counter-b10-w32', '--case', 'replace-1024k-w1'])
trials = [] if '--diagnostic-only' in sys.argv[4:] else [formal]
trials.append(('diagnostic', ['--seconds', '8', '--warm-seconds', '1', '--commit-trace',
                    '--variant', 'main', '--variant', 'delta']))
for name, extra in trials:
    with (root / (name + '.log')).open('w') as log:
        result = subprocess.run(base + extra, input=credentials, stdout=log,
                                stderr=subprocess.STDOUT)
    print(name, result.returncode, flush=True)
    if result.returncode:
        sys.exit(result.returncode)

run = Path((root / 'diagnostic.log').read_text().splitlines()[0])
index = []
for directory in sorted(run.iterdir()):
    if not directory.is_dir() or not (directory / 'trace.json').exists():
        continue
    with (directory / 'analysis.log').open('w') as log:
        subprocess.check_call([sys.executable, str(root / 'analyze_trace.py'),
                               str(directory), '--output', str(directory / 'analysis.json')],
                              stdout=log, stderr=subprocess.STDOUT)
    for name in ('trace.json', 'compute-trace.json', 'stdout.json'):
        path = directory / name
        digest = hashlib.sha256()
        with path.open('rb') as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b''):
                digest.update(chunk)
        index.append(dict(host=host, path=str(path), bytes=path.stat().st_size,
                          sha256=digest.hexdigest()))
(run / 'remote-traces.json').write_text(json.dumps(index, indent=2) + '\n')
print('diagnostic analysis complete', flush=True)
