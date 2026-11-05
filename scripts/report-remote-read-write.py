#!/usr/bin/env python3
"""Render a completed remote read/write matrix; requires matplotlib."""
import argparse
import csv
import gzip
import hashlib
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager
from matplotlib.patches import Patch
from matplotlib.ticker import FuncFormatter

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('directory',type=Path)
a=p.parse_args(); root=a.directory
status=json.loads((root/'formal-status.json').read_text())
assert status['status']=='complete' and status['object_cleanup'].startswith('complete')
raw=gzip.decompress((root/'formal-samples.jsonl.gz').read_bytes()).decode()
records=[json.loads(line) for line in raw.splitlines()]
timed=[r for r in records if 'latency' in r]
assert len(timed)==20 and all(r['validation'] for r in timed)
rows=[]
for r in timed:
    lat=r['latency']
    delta={}
    if r['engine']=='granatum':
        before,after=r['measured_before'],r['measured_after']
        delta={'page_rpc':after['page_rpc_calls']-before['page_rpc_calls'],
               's3_get':after['s3_http']['get']-before['s3_http']['get'],
               'cache_write_bytes':after['page_cache']['disk_write_bytes']-before['page_cache']['disk_write_bytes'],
               'total_s3_get':r['s3_http_total']['get']}
    rows.append(dict(engine=r['engine'],stage=r['stage'],pass_number=r['pass_number'],
        temperature=r['temperature'],count=lat['count'],seconds=lat['wall_seconds'],
        rate=lat['wall_ops_per_second'],p50_ms=lat['p50_ms'],p99_ms=lat['p99_ms'],
        first_query_ms=lat['samples_ms'][0],startup_ms=r['startup_ms'],warmup_ms=r['warmup_ms'],delta=delta))
reads=[]
for stage in ['random','range']:
    for pass_no in [1,2]:
        pair={e:next(r for r in rows if (r['engine'],r['stage'],r['pass_number'])==(e,stage,pass_no)) for e in ['sqlite','granatum']}
        reads.append(dict(stage=stage,temperature='cold' if pass_no==1 else 'warm',
            sqlite=pair['sqlite'],granatum=pair['granatum'],
            granatum_vs_sqlite=pair['granatum']['rate']/pair['sqlite']['rate']))
writes=[]
for batch in [1,10,100]:
    pair={}
    for e in ['sqlite','granatum']:
        rr=[r for r in rows if r['engine']==e and r['stage']=='write_'+str(batch)]
        assert len(rr)==2
        tx=sum(r['count'] for r in rr); seconds=sum(r['seconds'] for r in rr)
        pair[e]=dict(transactions=tx,seconds=seconds,tps=tx/seconds,rows_per_second=tx*batch/seconds,
                     p99_ms_by_pass=[r['p99_ms'] for r in rr],tps_by_pass=[r['rate'] for r in rr])
    writes.append(dict(batch=batch,sqlite=pair['sqlite'],granatum=pair['granatum'],
                       granatum_vs_sqlite=pair['granatum']['tps']/pair['sqlite']['tps']))
summary=dict(status=status,reads=reads,writes=writes,runs=rows,
             raw_sha256=hashlib.sha256(raw.encode()).hexdigest())
(root/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
with (root/'per-stage.csv').open('w') as f:
    w=csv.DictWriter(f,fieldnames=[k for k in rows[0] if k!='delta'],lineterminator='\n');w.writeheader()
    w.writerows({k:v for k,v in r.items() if k!='delta'} for r in rows)
for path in ['/System/Library/Fonts/STHeiti Light.ttc','/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc']:
    if Path(path).exists():
        font_manager.fontManager.addfont(path)
        plt.rcParams['font.family']=font_manager.FontProperties(fname=path).get_name();break
plt.rcParams.update({'font.size':12,'axes.unicode_minus':False,'svg.fonttype':'path'})
colors={'sqlite':'#526679','granatum':'#078A8B'}

def decorate(ax):
    ax.set_axisbelow(True);ax.grid(axis='y',color='#E3E8EE',lw=.7)
    ax.tick_params(length=0,pad=8)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda x,pos:f'{x:,.0f}'))
    for s in ax.spines.values():s.set_visible(False)

fig,axes=plt.subplots(2,2,figsize=(12,9.4));fig.subplots_adjust(left=.10,right=.97,top=.80,bottom=.16,hspace=.52,wspace=.30)
fig.suptitle('远程实测：Granatum vs SQLite · 读取',x=.05,y=.975,ha='left',fontsize=22)
fig.text(.05,.923,'内网 TOS（ivolces.com）· 同一 Linux 主机 · 单连接 · 一轮正式测量',fontsize=12,color='#364152')
fig.text(.05,.884,'262144 行 × 1 KiB；点查 10000 次，范围查询 1000 次 × 1000 行。QPS 越高越好。',fontsize=11,color='#364152')
for i,temp in enumerate(['cold','warm']):
    for j,stage in enumerate(['random','range']):
        ax=axes[i,j];r=next(r for r in reads if r['stage']==stage and r['temperature']==temp)
        vals=[r[e]['rate'] for e in colors]
        ax.bar([0,1],vals,color=list(colors.values()),width=.52)
        for x,v in enumerate(vals):ax.text(x,v+max(vals)*.035,f'{v:,.0f}',ha='center',va='bottom',fontsize=14)
        ax.set_xticks([0,1],['SQLite','Granatum']);ax.set_ylim(0,max(vals)*1.23);ax.set_ylabel('QPS（SQL/秒）')
        ax.set_title(('冷启动序列' if temp=='cold' else '独立预热后')+' · '+('点查' if stage=='random' else '范围查询'),loc='left',pad=14,fontsize=13)
        decorate(ax)
fig.text(.05,.085,'Compute RAM / L2 各 512 MiB；Keeper 磁盘缓存 1 GiB、窗口 8 MiB。SQLite pager 同为 2000 KiB。',fontsize=10,color='#364152')
fig.text(.05,.047,'冷序列边读边升温；热读全表预热在计时外。未限制相同总内存。各面板坐标独立，均从 0 开始。',fontsize=10,color='#364152')
fig.savefig(root/'reads.png',dpi=170,facecolor='white');fig.savefig(root/'reads.svg',facecolor='white');plt.close(fig)
fig,ax=plt.subplots(figsize=(11,5.8));fig.subplots_adjust(left=.10,right=.96,top=.73,bottom=.25)
fig.suptitle('远程实测：Granatum vs SQLite · 持久写入',x=.05,y=.96,ha='left',fontsize=21)
fig.text(.05,.885,'每种批量 2 遍 × 1000 事务；TPS = 总事务数 / 总计时耗时。越高越好。',fontsize=11,color='#364152')
fig.legend([Patch(color=colors[e]) for e in colors],['SQLite','Granatum'],loc='upper left',bbox_to_anchor=(.043,.85),ncol=2,frameon=False)
maximum=max(r[e]['tps'] for r in writes for e in colors)
for offset,e in [(-.18,'sqlite'),(.18,'granatum')]:
    xx=[i+offset for i in range(3)];vv=[r[e]['tps'] for r in writes]
    ax.bar(xx,vv,color=colors[e],width=.30)
    for x,v in zip(xx,vv):ax.text(x,v+maximum*.025,f'{v:,.0f}',ha='center',va='bottom',fontsize=13)
ax.set_xticks(range(3),['1 行/事务','10 行/事务','100 行/事务']);ax.set_ylabel('TPS（事务/秒）');ax.set_ylim(0,maximum*1.20);decorate(ax)
fig.text(.05,.125,'SQLite synchronous=FULL；Granatum 等待单 Keeper 持久 ACK，后台归档开启。',fontsize=10,color='#364152')
fig.text(.05,.075,'测试更新已有行，每事务 BEGIN IMMEDIATE / COMMIT；本次为单 Keeper，不代表三副本写入性能。',fontsize=10,color='#364152')
fig.savefig(root/'writes.png',dpi=170,facecolor='white');fig.savefig(root/'writes.svg',facecolor='white');plt.close(fig)
for r in reads:print(r['temperature'],r['stage'],round(r['sqlite']['rate'],2),round(r['granatum']['rate'],2),round(r['granatum_vs_sqlite'],3))
for r in writes:print('write',r['batch'],round(r['sqlite']['tps'],2),round(r['granatum']['tps'],2),round(r['granatum_vs_sqlite'],3))

for path in root.glob('*.svg'):
    path.write_text('\n'.join(line.rstrip() for line in path.read_text().splitlines())+'\n')
