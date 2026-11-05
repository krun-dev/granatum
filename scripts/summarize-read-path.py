#!/usr/bin/env python3
"""Summarize benchmark-read-path.py output, retaining every round's scalar metrics."""
import argparse
import hashlib
import json
import pathlib
import statistics

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('directory', type=pathlib.Path)
parser.add_argument('--output', type=pathlib.Path, required=True)
args = parser.parse_args()
raw = args.directory / 'measurements.jsonl'
records = [json.loads(line) for line in raw.read_text().splitlines()]
environment = json.loads((args.directory / 'environment.json').read_text())
setup = [r for r in records if r['mode'] == 'setup']
runs = []
for r in records:
    if r['mode'] == 'setup':
        continue
    before, after = r['measured_before'], r['measured_after']
    delta = {}
    if r['backend'] == 'granatum':
        for k in ('ram_hits', 'disk_hits', 'misses', 'disk_write_bytes'):
            delta[k] = after['page_cache'][k] - before['page_cache'][k]
        delta['page_rpc_calls'] = after['page_rpc_calls'] - before['page_rpc_calls']
        delta['s3_get'] = after['s3_http']['get'] - before['s3_http']['get']
    runs.append({k: r[k] for k in ('mode', 'round', 'backend', 'action', 'startup_ms', 'warmup_ms', 'warm_scan', 'validation')} | {
        'latency': {k: v for k, v in r['latency'].items() if k != 'samples_ms'},
        'delta': delta,
    })
groups = []
for mode, action in dict.fromkeys((r['mode'], r['action']) for r in runs):
    selected = [r for r in runs if (r['mode'], r['action']) == (mode, action)]
    by = {b: sorted((r for r in selected if r['backend'] == b), key=lambda r: r['round']) for b in ('native', 'granatum')}
    expected = list(range(1, environment['rounds'] + 1))
    assert all([r['round'] for r in rr] == expected for rr in by.values()), (mode, action, 'incomplete/duplicate rounds')
    medians = {}
    for backend, rr in by.items():
        medians[backend] = {
            'wall_ms': statistics.median(r['latency']['wall_seconds'] * 1000 for r in rr),
            'p50_ms': statistics.median(r['latency']['p50_ms'] for r in rr),
            'p99_ms': statistics.median(r['latency']['p99_ms'] for r in rr),
            'startup_ms': statistics.median(r['startup_ms'] for r in rr),
            'warmup_ms': statistics.median(r['warmup_ms'] for r in rr),
        }
    ratios = [g['latency']['wall_seconds'] / n['latency']['wall_seconds'] for n, g in zip(by['native'], by['granatum'])]
    delta = {k: {'min': min(r['delta'][k] for r in by['granatum']),
                 'max': max(r['delta'][k] for r in by['granatum']),
                 'median': statistics.median(r['delta'][k] for r in by['granatum'])}
             for k in by['granatum'][0]['delta']}
    groups.append({'mode': mode, 'action': action, 'medians': medians,
                   'wall_ratio_of_medians': medians['granatum']['wall_ms'] / medians['native']['wall_ms'],
                   'p99_ratio_of_medians': medians['granatum']['p99_ms'] / medians['native']['p99_ms'],
                   'paired_wall_ratios': ratios, 'delta': delta})
result = {'environment': environment, 'raw_directory': str(args.directory.resolve()),
          'raw_sha256': hashlib.sha256(raw.read_bytes()).hexdigest(),
          'sourceids': sorted({r['sqlite_sourceid'] for r in setup if 'sqlite_sourceid' in r}),
          'setup': setup, 'groups': groups, 'runs': runs}
args.output.write_text(json.dumps(result, indent=2) + '\n')
for g in groups:
    n, d = g['medians']['native'], g['medians']['granatum']
    print(f"{g['mode']:12s} {g['action']:6s} {n['wall_ms']:10.3f} {d['wall_ms']:10.3f} {g['wall_ratio_of_medians']:7.3f}x p99 {g['p99_ratio_of_medians']:.3f}x")
