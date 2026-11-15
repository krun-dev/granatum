#!/usr/bin/env python3
"""Render standalone figures from summarize.py output (requires matplotlib)."""
import argparse
import json
from pathlib import Path
from statistics import median
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('summary',type=Path)
p.add_argument('--read-candidate-sha256')
a=p.parse_args()
colors={'main':'#697889','delta':'#087e8b','sqlite':'#db8b26'}
labels={'main':'Master','delta':'Candidate','sqlite':'SQLite'}
plt.rcParams.update({'font.size':10,'axes.spines.top':False,'axes.spines.right':False})

def aggregate(rows,keys,field):
    buckets={}
    for row in rows:
        if field in row:buckets.setdefault(tuple(row[k] for k in keys),[]).append(row[field])
    return {k:median(v) for k,v in buckets.items()}

rows=json.loads((a.summary/'writes.json').read_text())
if rows:
    cases=list(dict.fromkeys(r['case'] for r in rows))
    cases.sort(key=lambda c:(not c.startswith('counter'),c.split('-')[0],next(r['blob_bytes'] for r in rows if r['case']==c),next(r['batch'] for r in rows if r['case']==c),next(r['writers'] for r in rows if r['case']==c)))
    fig,axes=plt.subplots(1,3,figsize=(17,max(7,len(cases)*.48)),gridspec_kw={'width_ratios':[1.5,1,1.2]},layout='constrained')
    tps=aggregate(rows,('case','variant'),'tps');tail=aggregate(rows,('case','variant'),'p999_ms')
    for vi,v in enumerate(colors):
        ys=[i+(vi-1)*.23 for i,c in enumerate(cases)]
        axes[0].barh(ys,[tps.get((c,v),float('nan')) for c in cases],height=.22,color=colors[v],label=labels[v])
        axes[2].barh(ys,[tail.get((c,v),float('nan')) for c in cases],height=.22,color=colors[v])
    ratios=[tps.get((c,'delta'),float('nan'))/tps.get((c,'main'),float('nan')) for c in cases]
    axes[1].barh(range(len(cases)),ratios,color=['#087e8b' if r>=1 else '#b44b41' for r in ratios],height=.6)
    for i,r in enumerate(ratios):axes[1].text(r+.025,i,'{:.2f}x'.format(r),va='center',fontsize=9)
    axes[1].axvline(1,color='#333333',linewidth=1)
    axes[1].set_xlim(0,max(1.5,max(ratios)*1.25))
    axes[0].set_yticks(range(len(cases)),cases)
    axes[0].set_xscale('log');axes[2].set_xscale('log')
    for ax in axes:
        ax.invert_yaxis();ax.grid(axis='x',alpha=.15);ax.set_axisbelow(True)
    for ax in axes[1:]:ax.set_yticks(range(len(cases)),['']*len(cases))
    axes[0].set_title('Sustained transactions / second (log)');axes[1].set_title('Candidate / master TPS');axes[2].set_title('P99.9 milliseconds (log; lower is better)')
    axes[0].legend(loc='lower left')
    fig.suptitle('Same-host single-node comparison, 60-second windows\nb = rows per transaction; w = resident writer databases; BLOB updates: one row / transaction',fontsize=14)
    fig.savefig(a.summary/'writes.png',dpi=180);plt.close(fig)

rows=json.loads((a.summary/'reads.json').read_text())
if a.read_candidate_sha256:
    # Keep complete paired read runs containing this candidate.
    artifacts={r['artifact'] for r in rows if r['variant']=='delta' and r['binary_sha256']==a.read_candidate_sha256}
    rows=[r for r in rows if r['artifact'] in artifacts]
if rows:
    fig,axes=plt.subplots(1,2,figsize=(14,7),layout='constrained')
    qps=aggregate(rows,('variant','stage'),'qps')
    for ax,kind in zip(axes,['random','range']):
        names=[('main','journal'),('delta','journal'),('main','base'),('delta','base'),('sqlite','local')]
        for j,state in enumerate(['cold','warm']):
            values=[qps.get((v,'{}-{}-{}'.format(layout,kind,state)),float('nan')) for v,layout in names]
            ax.barh([i+(j-.5)*.32 for i in range(len(names))],values,height=.3,color=['#326c97','#c7ddeb'][j],label=state.capitalize())
        ax.set_yticks(range(len(names)),[labels[v]+' / '+layout for v,layout in names]);ax.invert_yaxis();ax.set_xscale('log');ax.grid(axis='x',alpha=.15);ax.set_axisbelow(True)
        ax.set_title('Random point QPS' if kind=='random' else '1000-row range QPS');ax.legend()
    fig.suptitle('Reads: empty caches at sequence start vs warmed working set\nCold queries warm caches normally; no eviction between queries. Warmup is outside the clock.',fontsize=13)
    fig.savefig(a.summary/'reads.png',dpi=180);plt.close(fig)
