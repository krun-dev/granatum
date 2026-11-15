#!/usr/bin/env python3
"""Plot nonoverlapping phases of the same complete diagnostic commits."""
import argparse
import json
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('baseline', type=Path)
p.add_argument('--output', type=Path, required=True)
a = p.parse_args()
data = json.loads(a.baseline.read_text())
groups = {
    'Compute': ['capture','prepare','route','receipt_validate','compute_publish','sqlite_return'],
    'RPC + scheduling': ['rpc_encode','outbound_and_server_schedule','server_decode','server_dispatch_validate','inbound_and_client_schedule','rpc_decode'],
    'Gateway queue': ['gateway_queue'],
    'Admission + encode': ['admission_encode'],
    'Raft dispatch + append': ['raft_schedule','append_slot_wait','append','flush_schedule','commit_to_apply'],
    'Raft durable sync': ['sync'],
    'Apply': ['apply_lock','apply'],
    'Response / dispatch': ['gateway_dispatch','raft_response','gateway_response'],
}
colors = ['#a4bed1','#537aa2','#bc658d','#da974e','#b3a2c5','#9254a3','#218c85','#b9b9b9']
fig, axes = plt.subplots(1, 2, figsize=(15, 5.5), layout='constrained')
for ax, cohort, title in zip(axes, ['all','slowest_01pct'], ['All measured COMMITs', 'Same slowest 0.1% COMMITs']):
    for i, row in enumerate(data):
        summary = row[cohort]
        phases = summary['phases']
        assert set(phases) == {k for values in groups.values() for k in values}
        left = 0
        for color, (label, keys) in zip(colors, groups.items()):
            share = sum(phases[k]['share'] for k in keys)*100
            ax.barh(i, share, left=left, height=.55, color=color, label=label if i==0 else None)
            if share>12:
                ax.text(left+share/2,i,f'{share:.0f}%',ha='center',va='center',color='white',fontsize=10)
            left += share
        ax.text(101, i, f"mean {summary['latency_us']['mean']/1000:.2f} ms\nn = {summary['count']:,}",va='center',fontsize=9)
    ax.set_yticks(range(len(data)),[r['case'] for r in data]);ax.invert_yaxis()
    ax.set_xlim(0,125);ax.set_xticks([0,25,50,75,100]);ax.set_xlabel('Share of summed COMMIT latency (%)')
    ax.set_title(title);ax.spines[['top','right']].set_visible(False)
fig.legend(*axes[0].get_legend_handles_labels(),loc='outside lower center',ncol=4,fontsize=9)
fig.suptitle('Before / after diagnostics: request ID + Raft index joins\nNonoverlapping phases of each SQL COMMIT; not a sum of independent percentiles')
a.output.mkdir(parents=True, exist_ok=True)
fig.savefig(a.output/'phases.png',dpi=170);fig.savefig(a.output/'phases.svg')
svg=a.output/'phases.svg';svg.write_text('\n'.join(line.rstrip() for line in svg.read_text().splitlines())+'\n')
