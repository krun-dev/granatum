#!/usr/bin/env python3
"""Plot topology comparison and small-write resource costs (matplotlib required)."""
import argparse
import json
from pathlib import Path


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('summary',type=Path)
    p.add_argument('--output',type=Path,required=True)
    a=p.parse_args()
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib.font_manager import FontProperties
    font_path=Path('/System/Library/Fonts/Supplemental/Arial Unicode.ttf')
    font=FontProperties(fname=str(font_path)) if font_path.exists() else FontProperties()
    data=json.loads(a.summary.read_text())
    if data['status']!='complete':p.error('a completed run is required')
    lookup={(r['rows'],r['stage'],r['topology']):r for r in data['groups']}
    sizes=sorted({r['rows'] for r in data['groups']})
    modes=[('native','本地 SQLite','#6b7280'),('one','单节点','#147d92'),('three','三节点','#d97706')]
    stages=[('hot','热读'),('write_batch_1','写 1 行'),('write_batch_10','写 10 行'),('write_batch_100','写 100 行'),
            ('segment_random','Segment 点查'),('base_random','Base 点查'),
            ('segment_range_1000','Segment 范围'),('base_range_1000','Base 范围')]
    a.output.mkdir(parents=True,exist_ok=True)
    for size in sizes:
        fig,axes=plt.subplots(2,1,figsize=(14,8),layout='constrained')
        for ax,metric,title in zip(axes,['p50_ms','p99_ms'],['p50 延迟','p99 延迟']):
            for offset,(mode,label,color) in zip([-.25,0,.25],modes):
                groups=[lookup[size,stage,mode][metric] for stage,_ in stages]
                values=[g['median'] for g in groups]
                ax.bar([i+offset for i in range(len(stages))],values,width=.23,color=color,label=label,
                       yerr=([g['median']-g['minimum'] for g in groups],[g['maximum']-g['median'] for g in groups]),capsize=2)
            ax.set_yscale('log');ax.set_ylabel('毫秒（对数刻度）',fontproperties=font)
            ax.set_title(title+'：三轮统计的中位数，误差线为最小/最大',fontproperties=font)
            ax.set_xticks(range(len(stages)),[s[1] for s in stages],fontproperties=font)
            ax.legend(prop=font);ax.grid(axis='y',alpha=.15)
        fig.suptitle('真实 TOS 内网 · {} MiB payload · 同机独立进程 · FULL · 单连接 · 非 HTTP'.format(size//1024),fontproperties=font,fontsize=15)
        fig.savefig(a.output/'latency-{}mib.png'.format(size//1024),dpi=160);plt.close(fig)
    fig,axes=plt.subplots(1,3,figsize=(15,4.5),layout='constrained')
    metrics=[('wall_ops_per_second','事务/秒'),('write_kib_per_operation','内核写入记账 KiB/事务'),('total_cpu_ms_per_operation','总 CPU 毫秒/事务')]
    for ax,(metric,title) in zip(axes,metrics):
        for offset,(mode,label,color) in zip([-.25,0,.25],modes):
            groups=[lookup[size,'write_batch_1',mode][metric] for size in sizes]
            values=[g['median'] for g in groups]
            ax.bar([i+offset for i in range(len(sizes))],values,width=.23,color=color,label=label)
            for i,value in enumerate(values):ax.text(i+offset,value,format(value,'.2f'),ha='center',va='bottom',fontsize=8)
        ax.set_xticks(range(len(sizes)),['{} MiB'.format(s//1024) for s in sizes])
        ax.set_title(title,fontproperties=font);ax.grid(axis='y',alpha=.15)
        ax.set_ylim(0,ax.get_ylim()[1]*1.17)
    axes[0].legend(prop=font)
    fig.suptitle('单行事务：相同 SQL，不同复制与持久化成本；CPU/写入计数含循环内维护',fontproperties=font,fontsize=14)
    fig.savefig(a.output/'write-resources.png',dpi=160);plt.close(fig)


if __name__=='__main__':main()
