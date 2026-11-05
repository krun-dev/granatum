#!/usr/bin/env python3
"""Plot measured read QPS (requires matplotlib). No benchmark rerun or estimation."""
import argparse
import csv
import json
import pathlib
import statistics

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager
from matplotlib.patches import Patch
from matplotlib.ticker import FuncFormatter, MaxNLocator

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--input', type=pathlib.Path, default=pathlib.Path('docs/experiments/read-path-performance-20261105.json'))
parser.add_argument('--output', type=pathlib.Path, default=pathlib.Path('docs/experiments/read-path-qps-20261105'))
args = parser.parse_args()
raw = json.loads(args.input.read_text())
for path in ('/System/Library/Fonts/STHeiti Light.ttc', '/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc'):
    if pathlib.Path(path).exists():
        font_manager.fontManager.addfont(path)
        plt.rcParams['font.family'] = font_manager.FontProperties(fname=path).get_name()
        break
plt.rcParams.update({'font.size': 12, 'axes.unicode_minus': False, 'svg.fonttype': 'path'})
colors = {'native': '#526679', 'granatum': '#078A8B'}
modes = ['ram', 'l2', 'restart-l2', 'small-cache']
labels = ['RAM 热读\nL2 512 MiB · RAM 512 MiB', 'L2 命中\nL2 512 MiB · RAM 0', '重启后无预扫描\nL2 512 MiB · RAM 0', '小缓存 / 大量远程缺页\nL2 4 MiB · RAM 4 MiB']
fig, axes = plt.subplots(1, 2, figsize=(16, 8.8), sharey=True)
fig.subplots_adjust(left=.18, right=.97, top=.77, bottom=.22, wspace=.22)
fig.suptitle('Granatum vs SQLite：读查询 QPS', x=.04, y=.97, ha='left', fontsize=23, fontweight='medium')
fig.text(.04, .915, '262144 行 × 1 KiB payload · 单连接串行 · 5 轮中位数 · QPS 越高越好', fontsize=13, color='#364152')
fig.legend([Patch(color=colors[b]) for b in ('native','granatum')], ['SQLite', 'Granatum'],
           loc='upper left', bbox_to_anchor=(.035,.89), frameon=False, ncol=2, fontsize=13)
fig.text(.97,.855,'细线：5 轮最小–最大值（非置信区间）',ha='right',fontsize=11,color='#566274')
rows=[]
for ax, action, title in zip(axes, ['random','range'], ['随机点查 · 每轮 10000 次 SQL', '范围查询 · 每轮 1000 次 SQL，每次 1000 行']):
    observed=[]
    for mode in modes:
        for backend in colors:
            runs=[r for r in raw['runs'] if r['mode']==mode and r['action']==action and r['backend']==backend]
            assert len(runs)==5
            values=[r['latency']['wall_ops_per_second'] for r in runs]
            for r, value in zip(runs,values):
                # QPS is measured completed SQL count / wall time, including loop overhead.
                assert abs(value-r['latency']['count']/r['latency']['wall_seconds']) < 1e-6
            observed.extend(values)
            rows.append(dict(mode=mode, action=action, backend=backend, median_qps=statistics.median(values),
                             min_qps=min(values), max_qps=max(values)))
    max_qps=max(observed)
    for i, mode in enumerate(modes):
        for b, offset in [('native',-.19),('granatum',.19)]:
            r=next(r for r in rows if (r['mode'],r['action'],r['backend'])==(mode,action,b))
            q,lo,hi=r['median_qps'],r['min_qps'],r['max_qps']
            y=i+offset
            ax.barh(y,q,height=.30,color=colors[b],zorder=3)
            ax.errorbar(q,y,xerr=[[q-lo],[hi-q]],fmt='none',ecolor='#293443',elinewidth=1,capsize=3,zorder=4)
            ax.text(hi+max_qps*.025,y,f'{q:,.0f}',va='center',fontsize=12,color='#172332')
    ax.set_title(title,loc='left',pad=17,fontsize=13)
    ax.set_xlim(0,max_qps*1.27)
    ax.set_ylim(3.55,-.55)
    ax.set_yticks(range(4),labels,fontsize=11)
    ax.tick_params(axis='y',length=0,pad=12)
    ax.tick_params(axis='x',labelsize=10,length=0,pad=8)
    ax.xaxis.set_major_locator(MaxNLocator(4))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda x,pos: f'{x/1000:g}k' if x>=1000 else f'{x:g}'))
    ax.set_xlabel('QPS（完整 SQL / 秒）',labelpad=11)
    ax.grid(axis='x',color='#E2E7ED',linewidth=.7,zorder=0)
    ax.axhline(2.5,color='#CCD4DE',linewidth=.8)
    for spine in ax.spines.values(): spine.set_visible(False)
fig.text(.04,.125,'测试条件：macOS ARM64，同一 SQLite；pager 2000 KiB，mmap=0；单个嵌入式 Keeper + 本机 MinIO。',fontsize=11,color='#364152')
fig.text(.04,.084,'缓存配额仅针对 Granatum；双方未限制总内存，启动与预热不计入 QPS。',fontsize=11,color='#364152')
fig.text(.04,.050,'小缓存组未启用 Keeper window 缓存，不能直接对照原三机 fast8。',fontsize=11,color='#364152')
fig.text(.04,.018,'数据：2026-11-05 · 实现提交 9835927 · 原始逐轮计数与延迟保留于 read-path-performance-20261105.json',fontsize=10,color='#667485')
args.output.parent.mkdir(parents=True,exist_ok=True)
fig.savefig(args.output.with_suffix('.png'),dpi=170,facecolor='white')
fig.savefig(args.output.with_suffix('.svg'),facecolor='white')
with args.output.with_suffix('.csv').open('w') as f:
    writer=csv.DictWriter(f,fieldnames=list(rows[0])); writer.writeheader();writer.writerows(rows)
print(args.output.with_suffix('.png').resolve())
