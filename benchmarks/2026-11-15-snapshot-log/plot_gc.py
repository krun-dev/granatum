#!/usr/bin/env python3
"""Show live arena retention across complete before/after workload processes."""
import argparse
import json
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('initial', type=Path)
p.add_argument('final', type=Path)
p.add_argument('--output', type=Path, required=True)
a = p.parse_args()
hosts = ['10.132.16.74', '10.132.20.114', '10.132.32.4']
fig, axes = plt.subplots(1, 3, figsize=(15, 4.5), layout='constrained', sharey=True)
for host, ax in zip(hosts, axes):
    for root, variant, label, color in [
        (a.initial, 'delta', 'Initial snapshot/log (both repeats)', '#c06052'),
        (a.final, 'main', 'Main reference', '#718093'),
        (a.final, 'delta', 'Final: bounded GC pass', '#007e80'),
    ]:
        first = True
        for file in sorted((root / host).rglob('series.jsonl')):
            if file.parent.name != 'counter-b1-w32-' + variant:
                continue
            manifest = json.loads((file.parent.parent / 'run.json').read_text())
            if manifest['commit_trace'] or manifest['status'] != 'complete':
                continue
            points = [json.loads(line) for line in file.read_text().splitlines()]
            points = [point for point in points if 'stats' in point]
            t0 = points[0]['time']
            ax.plot([point['time'] - t0 for point in points],
                    [point['stats']['state_memory_bytes'][1] / 1024**2 for point in points],
                    color=color, alpha=.8, lw=1, label=label if first else None)
            first = False
    ax.axhline(128, ls='--', color='#333333', lw=.7)
    ax.set_title(host); ax.set_xlabel('Elapsed process time (seconds)'); ax.grid(alpha=.15)
axes[0].set_ylabel('Payload arena capacity (MiB)')
fig.legend(*axes[0].get_legend_handles_labels(), loc='outside lower center', ncol=3)
fig.suptitle('32 resident writer databases: reclaim payloads even while Journal pruning remains pending\nArena capacity is not process RSS; curves include warmup and post-measurement validation')
a.output.mkdir(parents=True, exist_ok=True)
fig.savefig(a.output / 'gc-retention.png', dpi=170)
