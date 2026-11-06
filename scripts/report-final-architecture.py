#!/usr/bin/env python3
"""Render a reproducible report from the final acceptance matrix's raw samples."""
import argparse
import collections
import csv
import gzip
import json
from pathlib import Path
import statistics as st
import hashlib
from contextlib import ExitStack

p=argparse.ArgumentParser()
p.add_argument('--input',type=Path,required=True)
p.add_argument('--output',type=Path,required=True)
a=p.parse_args()
status=json.loads((a.input/'status.json').read_text())
if status['status']!='complete': raise SystemExit('Cannot publish a complete report from an incomplete matrix')
with (a.input/'samples.jsonl').open() as source:
    rows=[json.loads(line) for line in source]
a.output.mkdir(parents=True,exist_ok=True)
primary=['SQLite','Granatum-1','Granatum-3']
engines=primary+[e for e in ['PostgreSQL','MySQL','Neon-1'] if any(r['engine']==e for r in rows)]
labels={'SQLite':'SQLite','Granatum-1':'Granatum 单机','Granatum-3':'Granatum 三机','PostgreSQL':'PostgreSQL','MySQL':'MySQL','Neon-1':'Neon 单机'}
names={'cold_random':'冷启动点查','warm_random':'热缓存点查','cold_range':'冷启动范围查','warm_range':'热缓存范围查',
       'write_1':'1 行 / 事务','write_10':'10 行 / 事务','write_100':'100 行 / 事务',
       'mixed_hot_1':'修改 1% 热集合','mixed_hot_10':'修改 10% 热集合','mixed_hot_100':'修改 100% 热集合','long_reader':'长读事务 + 重复修改同页'}
groups=collections.defaultdict(list)
for r in rows: groups[r['engine'],r['stage']].append(r)
def rate(r):
    return r['latency']['wall_ops_per_second'] if 'latency' in r else r['rows']/r['load_wall_seconds']
def median(engine,stage):return st.median(rate(r) for r in groups[engine,stage])
for stage in names:
    for e in (primary if stage.startswith('mixed_') or stage=='long_reader' else engines):
        if len(groups[e,stage])!=status['rounds']:raise SystemExit('Missing paired rounds: '+e+' '+stage)
with (a.output/'rounds.csv').open('w') as f:
    w=csv.writer(f);w.writerow(['engine','stage','round','rate_ops_sec','p50_ms','p95_ms','p99_ms','wall_seconds','validation'])
    for r in rows:
        if 'latency' in r:
            x=r['latency'];w.writerow([r['engine'],r['stage'],r['pass_number'],rate(r),x['p50_ms'],x['p95_ms'],x['p99_ms'],x['wall_seconds'],r['validation']])
# Keep each raw round independently downloadable and below repository limits.
raw_dir=a.output/'samples';raw_dir.mkdir(exist_ok=True)
slugs={'SQLite':'sqlite','Granatum-1':'granatum-single','Granatum-3':'granatum-three','PostgreSQL':'postgres','MySQL':'mysql','Neon-1':'neon'}
raw_files={};digests={}
with ExitStack() as stack, (a.input/'samples.jsonl').open('rb') as source:
    for row,line in zip(rows,source):
        name=f"{slugs[row['engine']]}-r{row['pass_number']}.jsonl.gz"
        if name not in raw_files:
            raw_files[name]=stack.enter_context(gzip.open(raw_dir/name,'wb',compresslevel=6))
            digests[name]=hashlib.sha256()
        raw_files[name].write(line);digests[name].update(line)
(a.output/'samples-manifest.json').write_text(json.dumps([
    dict(path='samples/'+name,raw_sha256=digest.hexdigest(),gzip_sha256=hashlib.sha256((raw_dir/name).read_bytes()).hexdigest(),gzip_bytes=(raw_dir/name).stat().st_size)
    for name,digest in sorted(digests.items())],indent=2)+'\n')
for name in ['status.json','memory.jsonl']:
    (a.output/name).write_bytes((a.input/name).read_bytes())
summary=[]
for (engine,stage), rr in groups.items():
    if not any(k in rr[0] for k in ['latency','load_wall_seconds']):continue
    values=[rate(r) for r in rr]
    summary.append(dict(engine=engine,stage=stage,median=st.median(values),minimum=min(values),maximum=max(values),rounds=len(values)))
(a.output/'summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2))
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.font_manager import FontProperties
font=Path('/System/Library/Fonts/STHeiti Light.ttc')
if font.exists():plt.rcParams['font.family']=FontProperties(fname=str(font)).get_name()
plt.rcParams.update({'axes.unicode_minus':False,'figure.dpi':140,'savefig.dpi':180,'font.size':10,'axes.spines.top':False,'axes.spines.right':False})
colors=['#707784','#247ba0','#e69c35','#6c61ae','#3b9d70','#d66774']
def bars(ax,stages,relative=False):
    shown=primary if stages[0].startswith('mixed_') or stages[0]=='long_reader' else engines
    import numpy as np
    xs=np.arange(len(stages));width=.8/len(shown)
    for i,e in enumerate(shown):
        values=[median(e,s)/(median('SQLite',s) if relative else 1) for s in stages]
        spreads=[([rate(r)/(median('SQLite',stage) if relative else 1) for r in groups[e,stage]]) for stage in stages]
        lower=[v-min(rr) for v,rr in zip(values,spreads)];upper=[max(rr)-v for v,rr in zip(values,spreads)]
        ax.bar(xs+(i-(len(shown)-1)/2)*width,values,width,label=labels[e],color=colors[i],yerr=[lower,upper],capsize=2,error_kw={'linewidth':.7})
    ax.set_xticks(xs,[names[s] for s in stages]);ax.grid(axis='y',alpha=.2);ax.set_axisbelow(True)
    if relative:ax.axhline(1,color='#666',linewidth=.7);ax.set_ylabel('SQLite = 1.0')
fig,axes=plt.subplots(2,2,figsize=(11,7),layout='constrained')
for ax,stage in zip(axes.flat,['cold_random','warm_random','cold_range','warm_range']):
    bars(ax,[stage]);ax.set_ylabel('QPS');ax.set_title(names[stage]+f' · {status["rounds"]} 轮中位数')
axes[0,0].legend(fontsize=9)
fig.suptitle(f'读取：相同 {status["payload_bytes"]/1024**2:g} MiB 负载，独立冷热状态');fig.savefig(a.output/'reads.png');plt.close(fig)
fig,axes=plt.subplots(1,2,figsize=(12,4.6),layout='constrained')
bars(axes[0],['write_1','write_10','write_100']);axes[0].set_ylabel('事务 / 秒');axes[0].set_title('持久写入 TPS');axes[0].legend()
bars(axes[1],['write_1','write_10','write_100'],True);axes[1].set_title('相对 SQLite 吞吐')
fig.savefig(a.output/'writes.png');plt.close(fig)
fig,ax=plt.subplots(figsize=(12,4.7),layout='constrained')
bars(ax,['mixed_hot_1','mixed_hot_10','mixed_hot_100','long_reader'],True);ax.set_title(f'持续混合负载：90% 读 + 10% 写，{status["rounds"]} 轮中位数');ax.legend();fig.savefig(a.output/'mixed.png');plt.close(fig)

def table(stages):
    shown=primary if stages[0].startswith('mixed_') or stages[0]=='long_reader' else engines
    out=['| 场景 | '+' | '.join(labels[e] for e in shown)+' |','|---|'+'---:|'*len(shown)]
    for stage in stages:
        out.append('| '+names.get(stage,stage)+' | '+' | '.join(format(median(e,stage),',.1f') for e in shown)+' |')
    return '\n'.join(out)
commit=['| 部署 | 行 / 事务 | 关闭缓存写入 TPS | 正常 TPS | 配对额外时间中位数 | 提交后目录与缓存发布 / SQL 时间 |','|---|---:|---:|---:|---:|---:|']
commit_results=[]
for e in primary[1:]:
    for batch in [1,10,100]:
        enabled=sorted(groups[e,'write_'+str(batch)],key=lambda r:r['pass_number'])
        disabled=sorted(groups[e,'admission_off_write_'+str(batch)],key=lambda r:r['pass_number'])
        overhead=st.median((rate(off)/rate(on)-1)*100 for on,off in zip(enabled,disabled))
        shares=[]
        for r in enabled:
            before,after=r['measured_before']['timing']['compute_publish'],r['measured_after']['timing']['compute_publish']
            shares.append((after['ms']-before['ms'])/(r['latency']['wall_seconds']*1000)*100)
        share=st.median(shares)
        commit_results.append(dict(engine=e,batch=batch,paired_overhead_pct=overhead,publish_share_pct=share))
        commit.append('| %s | %d | %.1f | %.1f | %+.2f%% | %.2f%% |'%(labels[e],batch,median(e,'admission_off_write_'+str(batch)),median(e,'write_'+str(batch)),overhead,share))
mem=[json.loads(x) for x in (a.input/'memory.jsonl').read_text().splitlines()]
memlines=['| 部署 | 各主机内存上限 | 各主机观测峰值（跨轮取最大） | memory.failcnt 最大值 | memsw.failcnt 最大值 | OOM kills |','|---|---|---|---|---|---|']
for topology,e in [('sqlite','SQLite'),('single','Granatum-1'),('three','Granatum-3'),('postgres','PostgreSQL'),('mysql','MySQL'),('neon','Neon-1')]:
    records=[r for r in mem if r['topology']==topology]
    if not records:continue
    count=len(records[0]['hosts'])
    peaks=[max(int(r['hosts'][i]['stats']['memory.max_usage_in_bytes']) for r in records)/1024**2 for i in range(count)]
    limits=[records[0]['hosts'][i]['limit']/1024**2 for i in range(count)]
    fails=[max(int(r['hosts'][i]['stats']['memory.failcnt']) for r in records) for i in range(count)]
    memsw=[max((int(r['hosts'][i]['stats']['memory.memsw.failcnt']) for r in records if 'memory.memsw.failcnt' in r['hosts'][i]['stats']),default=None) for i in range(count)]
    oom=[max((int(dict(line.split() for line in r['hosts'][i]['stats']['memory.oom_control'].splitlines()).get('oom_kill',0)) for r in records if 'memory.oom_control' in r['hosts'][i]['stats']),default=None) for i in range(count)]
    counter=lambda values:'/'.join('未采集' if x is None else str(x) for x in values)
    memlines.append('| %s | %s MiB | %s MiB | %s | %s | %s |'%(labels[e],'/'.join('%.0f'%x for x in limits),'/'.join('%.1f'%x for x in peaks),counter(fails),counter(memsw),counter(oom)))
longs=[r for r in rows if r['stage']=='long_reader']
read_groups=['cold_random','warm_random','cold_range','warm_range']
write_groups=['write_1','write_10','write_100']
mixed_groups=['mixed_hot_1','mixed_hot_10','mixed_hot_100','long_reader']
read_gates=[]
read_gate_lines=['| 部署 | 热读场景 | 耗时 / SQLite | 耗时上限 | p99 / SQLite | p99 上限 | 结果 |','|---|---|---:|---:|---:|---:|---|']
for e in primary[1:]:
    for stage,limit in [('warm_random',1.25),('warm_range',1.35)]:
        ratio=median('SQLite',stage)/median(e,stage)
        p99=st.median(r['latency']['p99_ms'] for r in groups[e,stage])/st.median(r['latency']['p99_ms'] for r in groups['SQLite',stage])
        passed=ratio<=limit and p99<=1.5
        read_gates.append(dict(engine=e,stage=stage,time_ratio=ratio,time_limit=limit,p99_ratio=p99,p99_limit=1.5,passed=passed))
        read_gate_lines.append('| %s | %s | %.3f | %.2f | %.3f | 1.50 | %s |'%(labels[e],names[stage],ratio,limit,p99,'通过' if passed else '未通过'))
(a.output/'acceptance.json').write_text(json.dumps(dict(resident_reads=read_gates,cache_admission_net=commit_results),ensure_ascii=False,indent=2)+'\n')
load_lines=['| 部署 | 批量装载耗时中位数 | Payload 吞吐 |','|---|---:|---:|']
for e in engines:
    load_lines.append('| %s | %.2f 秒 | %.2f MiB/s |'%(labels[e],st.median(r['load_wall_seconds'] for r in groups[e,'load']),median(e,'load')/1024))
pass_commit=all(r['paired_overhead_pct']<10 for r in commit_results)
warmup_lines=['| 场景 | '+' | '.join(labels[e] for e in primary)+' |','|---|'+'---:|'*len(primary)]
for stage in ['warm_random','warm_range']+write_groups+mixed_groups:
    values=[]
    for e in primary:
        durations=[r['warmup_ms']/1000 for r in groups[e,stage]]
        values.append('%.3f / %.3f'%(st.median(durations),max(durations)))
    warmup_lines.append('| '+names[stage]+' | '+' | '.join(values)+' |')
startup_lines=['| 场景 | '+' | '.join(labels[e] for e in primary)+' |','|---|'+'---:|'*len(primary)]
for stage in ['cold_random','warm_random','mixed_hot_100','long_reader']:
    values=[]
    for e in primary:
        durations=[r['startup_ms']/1000 for r in groups[e,stage]]
        values.append('%.3f / %.3f'%(st.median(durations),max(durations)))
    startup_lines.append('| '+names[stage]+' | '+' | '.join(values)+' |')
headline=[]
for e in primary[1:]:
    headline.append('%s 热点查/热范围吞吐分别为 SQLite 的 %.1f%% / %.1f%%；1/10/100 行事务吞吐为 %.1f%% / %.1f%% / %.1f%%。'%(
        labels[e],100*median(e,'warm_random')/median('SQLite','warm_random'),100*median(e,'warm_range')/median('SQLite','warm_range'),
        *(100*median(e,s)/median('SQLite',s) for s in write_groups)))
text=f'''# 最终架构验收与性能报告

源码 `{status['source']}`；二进制 SHA-256 `{status['binary_sha256']}`。

Granatum 单机、三机与 SQLite 均使用同一最终二进制。PG、MySQL、Neon 使用此前已完成且路径未变的对照轮次，各自构建标识保留在 source_runs 中，不混入失败轮次。正式运行 {status['rounds']} 轮，单机任务分配到不同主机并行，三机任务独占三个节点，数据集 {status['rows']:,} 行 × 1 KiB payload；读取单位 QPS，写入单位 TPS。三机为 10.132.0.5 / .6 / .7 上独立 Keeper，通过真实 TCP 复制；Compute 位于 .5。

{' '.join(headline)}

## 口径

- SQLite 与 Granatum 使用相同内嵌 SQLite sourceid、4096 字节页、WAL / synchronous=FULL、约 2 MiB pager、mmap=0。SQLite 为本地单副本；Granatum 三机需要多数派确认，两者耐久性拓扑不同。
- 总内存均为 4 GiB cgroup 上限，覆盖进程和归属该 cgroup 的 OS page cache。Compute RAM/L2 各 512 MiB，Keeper 磁盘缓存各 512 MiB、窗口各 8 MiB，窗口缺页读取沿用默认每 Keeper 32 GET/s 上限。总内存相同不代表缓存与计算角色相同。
- 冷读每次重启 Keeper 并清空本次运行的 Compute/L2/Keeper 对象缓存；SQLite 对本次数据库文件执行 fadvise。冷读结果是冷启动查询序列吞吐，不是每条查询都清缓存。每次 Granatum 冷读均验证访问了权威远端 Base。
- 热读在同一测量进程预先全扫描并 drain；预热不计入 SQL 时间。每组热读均检查查询期间页 RPC 增量为 0。
- 持续混合每组至少 {status['mixed_seconds']} 秒、90% 查询和 10% 单行事务；热点集合分别为全表 1% / 10% / 100%。长事务每次固定快照 10 秒，期间反复 checkpoint；逐次校验快照、结束时校验所有更新的总和。
- SQLite 与 Granatum 在写入前检查 64 MiB WAL 维护阈值；SQLite 和 Granatum 均使用 PASSIVE 与不等待读者的 reset。所有 SQL、提交、维护和执行循环计入吞吐分母。延迟分位数是每条 SQL（含写前维护）的耗时；长读校验等循环外工作只计入总吞吐。

- PostgreSQL、MySQL、Neon 均以 TCP 本机客户端计时；SQLite / Granatum 是嵌入式调用。SQL、数据和随机查询序列一致，协议和执行器成本不同。PostgreSQL 使用 Neon 镜像内 PG 16.9 分发版，未加载 Neon 扩展；MySQL 8.4.0；Neon 所有角色同机、单 Safekeeper，源码版本见各轮元数据。
- 新增三个引擎均为 4 GiB 容器总内存；PostgreSQL shared_buffers 512 MiB，MySQL buffer pool 1 GiB，Neon shared_buffers 128 MiB / file cache 512 MiB / Pageserver page cache 512 MiB。Neon 冷读在连接建立后清空 Pageserver 历史层，并验证发生远端下载；热读预热后验证无新下载。PG/MySQL 冷读先停库、对所属文件 fadvise，再启动，关闭 MySQL buffer pool dump/load。
- PG/MySQL/Neon 仅参加公共读写对照；持续混合、长事务和缓存消融用于 Granatum 与 SQLite 的架构验收，不把缺失项目填成零。
- Granatum 单机与 SQLite 按每轮同机配对，并交替执行顺序；三台机器之间并行，每台机器同一时间只测一种部署。先前主机校准曾观察到接近 10% 的差异（host-calibration.json，旧版本背景记录），因此本次不使用跨机校准系数事后归一化。缓存开关对照也在同一主机、同一轮完成。
- 五轮给出中位数，图中细线为逐轮最小–最大值（不是置信区间），逐轮和逐次延迟均保留；这些是单客户端 QPS/TPS，不是多客户端饱和吞吐。机器与运行分配详见 status.json / memory.jsonl，硬件见 hardware.json。

## 读取

{table(read_groups)}

![读取对比](reads.png)

驻留 RAM 读取按设计阈值核对如下：总耗时与 p99 分别取五轮中位数后作比值。这里不把冷启动序列当作纯 L2 命中测试，也不推断本轮未单独测量的纯 L2 重启门槛。

{chr(10).join(read_gate_lines)}

## 写入

批量装载为每事务插入 100 行，并校验行数与总和；吞吐只按用户 payload 计算，未把 WAL、索引和副本字节算成有效吞吐。

{chr(10).join(load_lines)}

{table(write_groups)}

![写入对比](writes.png)

写入路径的 Compute、RPC、Raft 和持久化分段计时见[写入耗时分析](write-timing.md)。各阶段存在嵌套与并行，不能直接相加。

## 持续混合与长读事务

{table(mixed_groups)}

长读测试共完成 {sum(r['long_reader_cycles'] for r in longs)} 次快照周期、{sum(r['partial_checkpoint_attempts'] for r in longs)} 次持有读者期间的 checkpoint 尝试，全部逐次验证快照不变。此统计是尝试次数，不把每次尝试都声称为存在未回填页的 partial checkpoint。

![混合负载对比](mixed.png)

## 预热成本

以上热读、写入和混合吞吐均不包含全表预热。下表单列预热秒数，每格为五轮中位数 / 最大值；重开后缓存缺失需要从权威存储重读，也计入这里。不能用热缓存 QPS 代替恢复工作集所需的时间。更长的持续压力结果另见 [稳定性补充验收](stress.md)，不混入五轮中位数。

{chr(10).join(warmup_lines)}

每次新进程内打开数据库的启动秒数另列如下（中位数 / 最大值），包括取得权威 head 等打开路径，不包含后续全表预热和外部进程启动成本。完整进程耗时也保留在原始样本的 `process_wall_seconds` 中。

{chr(10).join(startup_lines)}

## 提交缓存额外成本

{'本次配对缓存写入对照的各组中位数均低于 10%。' if pass_commit else '本次配对缓存写入对照存在中位数达到或超过 10% 的场景，不能宣称该性能门禁全部通过。'}

{chr(10).join(commit)}

关闭组仅跳过 ACK 后的可选缓存写入；仍保留 WAL、Raft、页版本目录及 checkpoint 正确性路径。`配对额外时间 = 关闭组 TPS / 正常组 TPS - 1`，正负值都会保留。关闭准入会改变后续读缺页，因此这项对照测的是端到端净影响；负值可能来自缓存避免了缺页，并不表示缓存执行没有成本。发布计时包含提交帧目录与缓存写入，用于直接归因；它不代表整个新架构对旧架构的全部成本。五轮是本次环境的测量，不能证明所有硬件、数据量和负载都满足 10%。

## 实际内存

{chr(10).join(memlines)}

memory.failcnt 单独为零不能证明没有 OOM；验收中曾出现 memsw 限额触发 OOM 而 memory.failcnt 仍为零的失败轮次，已排除。新增 Granatum 轮次同时检查 memsw.failcnt 和 oom_control；较早对照未采集的计数明确留空。峰值包含 OS page cache；MySQL / PostgreSQL / Neon 记录包含容器内服务器和客户端；其 cgroup.procs 在停止服务后、销毁容器前采集，可能保留容器 init。三机各节点峰值未必同时发生，不能把峰值之和当作同步观测的节点总峰值。目录、pin 等组件配额仍分别存在；组件额度不冒充 RSS 上限。

## 数据与复现

- [正确性验收](correctness.md)、[每轮汇总 CSV](rounds.csv)、[中位数与范围](summary.json)、[逐轮原始样本及 SHA-256](samples-manifest.json)、[运行参数与哈希](status.json)、[cgroup 原始记录](memory.jsonl)。
- `scripts/benchmark-final-architecture.py` 执行矩阵；`scripts/report-final-architecture.py` 从原始数据生成本报告和图。
- 所有查询返回值与写入总和均校验；正式对象前缀清理结果：{status.get('object_cleanup','unknown')}。
- 本报告性能结论限于上述数据规模与拓扑；稀疏 100 GiB 页号目录测试属于正确性/配额测试，不等同于 100 GiB SQL 性能测试。
'''
(a.output/'report.md').write_text(text)
print(a.output/'report.md')
