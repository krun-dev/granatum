#!/usr/bin/env python3
"""Compare completed remote matrices, retaining both SQLite control runs."""
import argparse
import gzip
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager
from matplotlib.ticker import StrMethodFormatter

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('before', type=Path)
p.add_argument('after', type=Path)
a = p.parse_args()
summaries = {name: json.loads((root / 'summary.json').read_text())
             for name, root in [('before', a.before), ('after', a.after)]}
timings = []
for name, root in [('before', a.before), ('after', a.after)]:
    with gzip.open(root / 'formal-samples.jsonl.gz', 'rt') as f:
        for line in f:
            r = json.loads(line)
            if r['engine'] != 'granatum' or not r['stage'].startswith('write_'):
                continue
            b, c = r['measured_before'], r['measured_after']
            kb, kc = b['keeper_nodes'][0], c['keeper_nodes'][0]
            rpc = c['timing']['rpc']['ms'] - b['timing']['rpc']['ms']
            wall = r['latency']['wall_seconds'] * 1000
            timings.append(dict(
                run=name, batch=int(r['stage'].split('_')[1]), pass_number=r['pass_number'],
                transactions=r['latency']['count'], wall_ms=wall, rpc_ms=rpc,
                outside_rpc_ms=wall-rpc,
                keeper_sync_ms=kc['timing']['payload_sync']['ms']-kb['timing']['payload_sync']['ms'],
                compute_rchar=c['process_usage']['io']['rchar']-b['process_usage']['io']['rchar'],
                compute_physical_read_bytes=c['process_usage']['io']['read_bytes']-b['process_usage']['io']['read_bytes'],
                wal_write_bytes=c['vfs']['wal_write_bytes']-b['vfs']['wal_write_bytes'],
                cache_write_bytes=c['page_cache']['disk_write_bytes']-b['page_cache']['disk_write_bytes']))
(a.after / 'write-comparison.json').write_text(json.dumps(dict(
    baseline_source=summaries['before']['status']['source'],
    fixed_source=summaries['after']['status']['source'], timings=timings), indent=2)+'\n')
font = Path('/System/Library/Fonts/STHeiti Light.ttc')
if font.exists():
    font_manager.fontManager.addfont(str(font))
    plt.rcParams['font.family'] = font_manager.FontProperties(fname=str(font)).get_name()
plt.rcParams.update({'font.size': 12, 'axes.unicode_minus': False, 'svg.fonttype': 'path'})
fig, ax = plt.subplots(figsize=(12, 6.4))
fig.subplots_adjust(left=.09, right=.97, top=.72, bottom=.24)
fig.suptitle('修复 WAL 重复读取：远程持久写入对比', x=.05, y=.96, ha='left', fontsize=22)
fig.text(.05, .895, '相同机器与配置；每批量 2 遍 × 1000 事务。TPS = 总事务数 / 总耗时。', fontsize=12)
series = [('before', 'sqlite', 'SQLite · 前轮', '#B6C1CD'),
          ('after', 'sqlite', 'SQLite · 本轮', '#526679'),
          ('before', 'granatum', 'Granatum · 修复前', '#E9AB61'),
          ('after', 'granatum', 'Granatum · 修复后', '#078A8B')]
maximum = 0
for i, (run, engine, label, color) in enumerate(series):
    values = [r[engine]['tps'] for r in summaries[run]['writes']]
    xx = [j + (i-1.5)*.2 for j in range(3)]
    ax.bar(xx, values, width=.18, color=color, label=label)
    maximum = max(maximum, max(values))
    for x, value in zip(xx, values):
        ax.annotate(f'{value:,.0f}', (x, value), xytext=(0, 5), textcoords='offset points', ha='center', fontsize=11)
ax.set_xticks(range(3), ['1 行/事务', '10 行/事务', '100 行/事务'])
ax.set_ylabel('TPS（事务/秒，越高越好）')
ax.set_ylim(0, maximum*1.20)
ax.yaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'))
ax.set_axisbelow(True)
ax.grid(axis='y', color='#E3E8EE')
ax.tick_params(length=0, pad=8)
for spine in ax.spines.values():
    spine.set_visible(False)
fig.legend(loc='upper left', bbox_to_anchor=(.04, .855), ncol=4, frameon=False, fontsize=11)
fig.text(.05, .13, '内网 TOS · 同机独立单 Keeper · SQLite FULL / Granatum 持久 ACK · 后台归档开启', fontsize=11)
fig.text(.05, .075, '两轮分别测量，包含磁盘与后台任务波动；保留两轮 SQLite 结果作为对照。', fontsize=11)
for ext in ('png', 'svg'):
    fig.savefig(a.after / ('write-comparison.'+ext), dpi=170, facecolor='white')
path = a.after / 'write-comparison.svg'
path.write_text('\n'.join(line.rstrip() for line in path.read_text().splitlines())+'\n')
