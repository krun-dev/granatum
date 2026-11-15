#!/usr/bin/env python3
"""Pool diagnostic duration sums, never independent percentiles."""
import argparse
import json
from pathlib import Path

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('root', type=Path)
p.add_argument('--output', type=Path, required=True)
a = p.parse_args()
a.output.mkdir(parents=True, exist_ok=True)
groups = {}
details = []
remote = []
for file in sorted(a.root.rglob('remote-traces.json')):
    remote.extend(json.loads(file.read_text()))
for file in sorted(a.root.rglob('analysis.json')):
    row = json.loads(file.read_text())
    assert not any(n for source in row['dropped'].values() for n in source.values())
    assert row['matched'] > .99 * row['measured_sql_txns']
    manifest = json.loads((file.parent.parent / 'run.json').read_text())
    assert manifest['status'] == 'complete' and manifest['commit_trace']
    name = file.parent.name
    groups.setdefault(name, []).append(row)
    details.append(dict(host=manifest['host'], case=name, analysis=row))
pooled = []
for name, trials in sorted(groups.items()):
    result = {'case': name, 'trials': len(trials)}
    for cohort in ('all', 'slowest_1pct', 'slowest_01pct'):
        values = [trial[cohort] for trial in trials]
        count = sum(value['count'] for value in values)
        total = sum(value['count'] * value['latency_us']['mean'] for value in values)
        phases = {}
        for phase in values[0]['phases']:
            duration = sum(value['count'] * value['phases'][phase]['mean_us'] for value in values)
            phases[phase] = dict(mean_us=duration / count, share=duration / total)
        result[cohort] = dict(count=count, latency_us={'mean': total / count}, phases=phases)
    pooled.append(result)
for name, value in [('phases.json', pooled), ('trace-details.json', details),
                    ('remote-traces.json', remote)]:
    (a.output / name).write_text(json.dumps(value, indent=2) + '\n')
print(f'{len(details)} diagnostics, {sum(x["analysis"]["matched"] for x in details)} matched commits')
