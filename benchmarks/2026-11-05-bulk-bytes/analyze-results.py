"""Compare end-to-end samples; inclusive diagnostic spans are never subtracted."""
import gzip
import json
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PREVIOUS = ROOT.parent / '2026-11-05-independent-recovery'
FIELDS = ('count', 'wall_ops_per_second', 'wall_seconds', 'p50_ms', 'p99_ms', 'max_ms')


def read(path):
    with gzip.open(path, 'rt') as source:
        return [json.loads(line) for line in source]


def select(records, stage, topology):
    return [r for r in records if r.get('stage') == stage and r.get('topology') == topology]


def summarize(rows):
    return {key: statistics.median(r['latency'][key] for r in rows) for key in FIELDS}


old = read(PREVIOUS / '256mib/samples.jsonl.gz')
new = read(ROOT / '256mib/samples.jsonl.gz')
result = {}
for stage in ['write_1', 'write_10', 'write_100', 'hot_point', 'cold_point', 'cold_range_1000']:
    result[stage] = {
        'previous': summarize(select(old, stage, 'one')),
        'current': summarize(select(new, stage, 'one')),
        'sqlite_historical': summarize(select(new, stage, 'native')),
    }
    item = result[stage]
    item['tps_change_percent'] = (item['current']['wall_ops_per_second'] / item['previous']['wall_ops_per_second'] - 1) * 100
    item['sqlite_time_ratio'] = item['sqlite_historical']['wall_ops_per_second'] / item['current']['wall_ops_per_second']
    if stage.startswith('write_'):
        item['current_rounds'] = [r['latency']['wall_ops_per_second'] for r in select(new, stage, 'one')]
result['rotation_stress'] = {
    label: summarize(select(read(root / '64mib-restart/samples.jsonl.gz'), 'rotation_stress', 'one'))
    for label, root in [('previous', PREVIOUS), ('current', ROOT)]
}
(ROOT / 'end-to-end.json').write_text(json.dumps(result, indent=2) + '\n')
print(json.dumps(result, indent=2))
