"""Analyze inclusive counters alongside E2E samples; never sum nested/parallel spans."""
import gzip
import json
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PREVIOUS = ROOT.parent / '2026-11-05-independent-recovery'
COMPUTE_PHASES = {'compute_prepare', 'rpc'}


def read(path):
    with gzip.open(path, 'rt') as source:
        return [json.loads(line) for line in source]


def summarize(row):
    before, after = row['measured_before'], row['measured_after']
    count = row['latency']['count']
    phases = {}
    for phase in after['timing']:
        sources = ([before], [after]) if phase in COMPUTE_PHASES else (before['keeper_nodes'], after['keeper_nodes'])
        delta = {field: sum(node['timing'][phase][field] for node in sources[1]) -
                 sum(node['timing'][phase][field] for node in sources[0])
                 for field in ('ms', 'calls', 'bytes')}
        delta.update(ms_per_tx=delta['ms']/count, calls_per_tx=delta['calls']/count,
                     ms_per_call=delta['ms']/delta['calls'] if delta['calls'] else None)
        phases[phase] = delta
    maintenance = {key: value - before['connection_maintenance'][key]
                   for key, value in after['connection_maintenance'].items()
                   if isinstance(value, (int, float)) and not key.endswith('max_ms')}
    return dict(e2e={k: v for k, v in row['latency'].items() if k != 'samples_ms'},
                phases=phases, maintenance=maintenance,
                wal_rotation_ms_per_tx=maintenance['wal_rotation_ms']/count)


result = {}
for label, root in [('previous', PREVIOUS), ('current', ROOT)]:
    result[label] = {}
    records = read(root / '256mib/samples.jsonl.gz')
    for batch in (1, 10, 100):
        stage = 'write_' + str(batch)
        rounds = [summarize(r) for r in records if r.get('topology') == 'one' and r.get('stage') == stage]
        result[label][stage] = dict(
            rounds=rounds,
            e2e_ms_per_tx=statistics.median(r['e2e']['wall_seconds']*1000/r['e2e']['count'] for r in rounds),
            phase_ms_per_tx={p: statistics.median(r['phases'][p]['ms_per_tx'] for r in rounds) for p in rounds[0]['phases']},
            phase_calls_per_tx={p: statistics.median(r['phases'][p]['calls_per_tx'] for r in rounds) for p in rounds[0]['phases']},
            wal_rotation_ms_per_tx=statistics.median(r['wal_rotation_ms_per_tx'] for r in rounds))
    result[label]['stress'] = summarize(next(r for r in read(root/'64mib-restart/samples.jsonl.gz') if r.get('stage') == 'rotation_stress' and r.get('topology') == 'one'))
(ROOT/'timing-summary.json').write_text(json.dumps(result, indent=2)+'\n')
for stage in ('write_1', 'write_10', 'write_100'):
    d = result['current'][stage]
    print(stage, 'e2e_ms', round(d['e2e_ms_per_tx'], 4), 'rotation_ms', round(d['wal_rotation_ms_per_tx'], 4))
    print({k: round(v, 4) for k, v in d['phase_ms_per_tx'].items() if v})
    print('calls/tx', {k: round(v, 4) for k, v in d['phase_calls_per_tx'].items() if v})
for label in ('previous','current'):
    print(label, 'stress', {k: {'ms': round(v['ms'], 3), 'calls': v['calls']} for k, v in result[label]['stress']['phases'].items() if v['calls']})
    print('maintenance',result[label]['stress']['maintenance'])
