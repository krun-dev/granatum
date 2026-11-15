#!/usr/bin/env python3
"""Plot saved same-host paired trials and diagnostic spans; never runs workloads."""
import argparse,json
from pathlib import Path
from statistics import median
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
p=argparse.ArgumentParser();p.add_argument('summary',type=Path);p.add_argument('--candidate-label',default='Snapshot / log / GC');a=p.parse_args()
rows=json.loads((a.summary/'writes.json').read_text())
colors={'main':'#718093','delta':'#007e80','sqlite':'#d48626'}
labels={'main':'Main','delta':a.candidate_label,'sqlite':'SQLite WAL+FULL'}
comparison={r['case']:r for r in json.loads((a.summary/'comparison.json').read_text())}
plt.rcParams.update({'font.size':10,'axes.spines.top':False,'axes.spines.right':False})
cases=list(comparison)
fig,axes=plt.subplots(1,4,figsize=(18,max(5,len(cases)*.9)),layout='constrained')
for j,(field,title) in enumerate([('tps','Sustained TPS'),('p99_ms','P99 (ms)'),('p999_ms','P99.9 (ms)')]):
    ax=axes[[0,2,3][j]]
    for vi,v in enumerate(colors):
        values=[comparison[c]['variants'][v][field] for c in cases]
        ax.barh([i+(vi-1)*.23 for i in range(len(cases))],values,height=.22,color=colors[v],label=labels[v])
    ax.set_xscale('log');ax.set_title(title+' (log)')
pairs={}
for r in rows:pairs.setdefault((r['case'],r['artifact']),{})[r['variant']]=r
for i,c in enumerate(cases):
    ratios=[v['delta']['tps']/v['main']['tps'] for (case,_),v in pairs.items() if case==c]
    m=median(ratios)
    axes[1].barh(i,m,color=colors['delta'],height=.6)
    axes[1].plot([min(ratios),max(ratios)],[i,i],color='#202020',marker='|')
    axes[1].text(max(ratios)+.025,i,f'{m:.2f}x',va='center')
axes[1].axvline(1,color='#202020',lw=1);axes[1].set_title('New / main paired TPS\nmedian and range')
axes[1].set_xlim(0,max(1.5,axes[1].get_xlim()[1]*1.15))
for i,ax in enumerate(axes):
    ax.set_yticks(range(len(cases)),cases if i==0 else ['']*len(cases));ax.invert_yaxis();ax.grid(axis='x',alpha=.15);ax.set_axisbelow(True)
fig.legend(*axes[0].get_legend_handles_labels(),loc='outside lower center',ncol=3)
fig.suptitle('Three hosts, independent same-host single-node comparisons\n60-second windows; b = rows / transaction; w = resident writer databases; lower latency is better')
fig.savefig(a.summary/'comparison.png',dpi=170);fig.savefig(a.summary/'comparison.svg');plt.close(fig)
svg=a.summary/'comparison.svg';svg.write_text('\n'.join(line.rstrip() for line in svg.read_text().splitlines())+'\n')
# Overall throughput must be assessed together with archive backlog, not just
# transient burst rate. These per-second series contain no profiler overhead.
fig,axes=plt.subplots(len(cases),1,figsize=(12,len(cases)*2.2),squeeze=False,layout='constrained')
for ax,c in zip(axes[:,0],cases):
    for v in ['main','delta']:
        for r in rows:
            if r['case']!=c or r['variant']!=v:continue
            file=Path(r['artifact']); raw=[json.loads(s) for s in file.read_text().splitlines()]
            x=next(x for x in raw if x['case']==c and x['variant']==v)
            ax.plot(range(len(x['txns_by_second'])),x['txns_by_second'],color=colors[v],alpha=.45,lw=.8)
    ax.set_title(c);ax.set_ylabel('txn / second');ax.grid(alpha=.15)
axes[-1,0].set_xlabel('Measured second');fig.suptitle('Sustained TPS: every host / repeat (main gray, new teal)')
fig.savefig(a.summary/'timeseries.png',dpi=160);plt.close(fig)
# Write accounting and distance from the user's half-SQLite throughput target.
fig,axes=plt.subplots(1,2,figsize=(13,5),layout='constrained')
for vi,v in enumerate(colors):
    values=[comparison[c]['variants'][v]['process_write_bytes_per_txn']/1024 for c in cases]
    axes[0].barh([i+(vi-1)*.23 for i in range(len(cases))],values,height=.22,color=colors[v],label=labels[v])
axes[0].set_xscale('log');axes[0].set_title('Process write accounting: KiB / txn (log)')
for i,c in enumerate(cases):
    ratios=[v['delta']['tps']/v['sqlite']['tps'] for (case,_),v in pairs.items() if case==c]
    m=median(ratios)
    axes[1].barh(i,m,color=colors['delta'],height=.6)
    axes[1].plot([min(ratios),max(ratios)],[i,i],color='#202020',marker='|')
    axes[1].text(max(ratios)+.015,i,f'{m:.1%}',va='center')
axes[1].axvline(.5,color='#b03a2e',ls='--',label='Half SQLite target')
axes[1].set_xlim(0,max(.65,axes[1].get_xlim()[1]*1.15))
axes[1].set_title('New / same-host SQLite TPS: median and range')
for i,ax in enumerate(axes):
    ax.set_yticks(range(len(cases)),cases if i==0 else ['']*len(cases))
    ax.invert_yaxis();ax.grid(axis='x',alpha=.15);ax.set_axisbelow(True)
fig.legend(*axes[0].get_legend_handles_labels(),loc='outside lower center',ncol=3)
fig.suptitle('Less repeated local writing does not by itself halve commit latency')
fig.savefig(a.summary/'write-and-target.png',dpi=170);plt.close(fig)
