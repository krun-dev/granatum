#!/usr/bin/env python3
"""Compare a Granatum-only rerun with previously collected baselines; never pool repeats."""
import argparse
import csv
import datetime
import gzip
import hashlib
import json
from pathlib import Path
import statistics

STAGES = [
    ('hot', '热主键点查'), ('write_batch_1', '1 行/事务'),
    ('write_batch_10', '10 行/事务'), ('write_batch_100', '100 行/事务'),
    ('segment_random', '合并前冷点查'), ('base_random', '合并后冷点查'),
    ('segment_range_1000', '合并前范围 1,000 行'),
    ('base_range_1000', '合并后范围 1,000 行'),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('result', type=Path)
    parser.add_argument('--previous', type=Path, required=True)
    parser.add_argument('--neon', type=Path, required=True)
    args = parser.parse_args()
    root, oldroot, neonroot = args.result, args.previous, args.neon
    current = json.loads((root / 'summary.json').read_text())
    previous = json.loads((oldroot / 'summary.json').read_text())
    neon = json.loads((neonroot / 'summary.json').read_text())
    sqlite = json.loads((neonroot / 'sqlite-supplement/summary-and-degradation.json').read_text())
    run = json.loads((root / 'run.json').read_text())
    samples = [json.loads(line) for line in gzip.open(root / 'samples.jsonl.gz', 'rt')]
    assert current['status'] == run['status'] == 'complete'
    assert set(run['topologies']) == {'one', 'three'}
    assert run['rows'] == [65536, 262144] and run['repeats'] == 3
    new = {(r['rows'], r['topology'], r['stage']): r for r in current['groups']}
    old = {(r['rows'], r['topology'], r['stage']): r for r in previous['groups']}
    assert all(r['repeats'] == 3 for r in new.values())
    new_provenance = json.loads((root / 'provenance.json').read_text())
    old_provenance = json.loads((oldroot / 'provenance.json').read_text())
    identical_inputs = ['Cargo.lock', 'Cargo.toml', 'build.rs', 'vendor/sqlite/sqlite3.c',
                        'src/app/benchmark.rs', 'src/app/benchmark/remote.rs', 'scripts/run-raft-performance.py']
    assert all(new_provenance['files'][p] == old_provenance['files'][p] for p in identical_inputs)
    old_samples = [json.loads(line) for line in gzip.open(oldroot / 'samples.jsonl.gz', 'rt')]
    old_results = {(s['rows'], s['repeat'], s['topology'], s['stage']): s
                   for s in old_samples if not s.get('profiled')}
    checked_results = 0
    for sample in samples:
        if sample.get('latency') or sample['stage'] == 'load':
            key = (sample['rows'], sample['repeat'], sample['topology'], sample['stage'])
            assert sample['validation'] == old_results[key]['validation'], key
            assert sample.get('expected_updates') == old_results[key].get('expected_updates'), key
            checked_results += 1
        if sample['stage'].startswith(('segment_', 'base_')):
            before, after = sample['measured_before'], sample['measured_after']
            assert before['region']['archived_lsn'] == before['region']['commit_lsn']
            assert after['archive_reads']['range_requests'] > before['archive_reads']['range_requests']
            if sample['stage'].startswith('base_'):
                assert before['region']['base_lsn'] > 0
                assert after['archive_reads']['base_range_requests'] > before['archive_reads']['base_range_requests']
    cases = {}
    for s in samples:
        if s['stage'] != 'protocol_preflight':
            assert s['topology'] in ('one', 'three') and not s['profiled']
            cases.setdefault((s['rows'], s['repeat'], s['topology']), []).append(s)
    assert len(cases) == 12 and all(len(v) == 22 for v in cases.values())
    def value(data, key, metric):
        return data[key][metric]['median']
    def pct(after, before):
        return (after / before - 1) * 100
    comparisons = []
    for key in sorted(new):
        for metric in ['p50_ms', 'p99_ms', 'wall_ops_per_second', 's3_get', 'range_mib',
                       'maintenance_seconds', 'compaction_seconds', 'load_seconds',
                       'total_cpu_ms_per_operation', 'write_kib_per_operation']:
            before, after = value(old, key, metric), value(new, key, metric)
            comparisons.append(dict(rows=key[0], topology=key[1], stage=key[2], metric=metric,
                previous=before, current=after, change_pct=pct(after, before) if before else None))
    with (root / 'comparison.csv').open('w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(comparisons[0]), lineterminator='\n')
        w.writeheader(); w.writerows(comparisons)
    baseline_files = [oldroot / 'summary.json', oldroot / 'provenance.json',
        neonroot / 'summary.json', neonroot / 'sqlite-supplement/summary-and-degradation.json']
    (root / 'comparison.json').write_text(json.dumps(dict(
        previous_baselines_reused=True, repeats_pooled=False,
        baselines={str(p.relative_to(root.parent)): hashlib.sha256(p.read_bytes()).hexdigest()
                   for p in baseline_files}, comparisons=comparisons), indent=2) + '\n')
    verification = dict(status='passed', databases=len(cases), stages=len(samples),
        measured_operations=current['measured_operations'], repeats_per_case=3,
        validation_results_matching_previous=checked_results,
        identical_sqlite_build_dependencies_and_workload=identical_inputs,
        sql_validation='benchmark runner validates load aggregates, point payloads, range aggregates and hot updates',
        cold_sources_checked=True, full_payload_hash=False, timed_http_errors=[])
    for s in samples:
        if not s.get('latency'): continue
        b, e = s['measured_before']['s3_http'], s['measured_after']['s3_http']
        for key in e:
            if ('error' in key or key in ('status_4xx', 'status_5xx')) and isinstance(e[key], (int, float)):
                if e[key] > b.get(key, 0):
                    verification['timed_http_errors'].append(dict(rows=s['rows'], repeat=s['repeat'],
                        topology=s['topology'], stage=s['stage'], counter=key, delta=e[key]-b.get(key, 0)))
    (root / 'verification.json').write_text(json.dumps(verification, indent=2) + '\n')
    totals = [dict(rows=k[0], repeat=k[1], topology=k[2],
        stage_total_seconds=sum(s['process_wall_seconds']+s.get('keeper_restart_seconds', 0) for s in group),
        group_peak_rss_mib=max(s['sampled_group_peak_rss_kib']/1024 for s in group))
        for k, group in sorted(cases.items())]
    with (root / 'case-totals.csv').open('w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(totals[0]), lineterminator='\n'); w.writeheader(); w.writerows(totals)
    status = json.loads((root / 'status.json').read_text())
    formal = next(s for s in status if s['phase'] == 'formal')
    elapsed = (datetime.datetime.fromisoformat(formal['finished_utc']) -
               datetime.datetime.fromisoformat(formal['started_utc'])).total_seconds()
    cleanups = [json.loads((root / name).read_text())
                for name in ['cleanup.json', 'smoke-cleanup.json']]
    assert all(c['verified_empty'] for c in cleanups)
    def change(mode, stage, metric='wall_ops_per_second'):
        key = 262144, mode, stage
        return pct(value(new, key, metric), value(old, key, metric))
    stem = root.name
    def cell(data, size, mode, stage):
        r = data[size, mode, stage]
        return ' / '.join('{:.3f}'.format(r[m]['median']) for m in ['p50_ms', 'p99_ms', 'wall_ops_per_second'])
    lines = ['# Compute 提交与前台读取优化复测', '',
        '2026-11-04。仅重跑当前 Granatum 单 Keeper、三 Keeper：64/256 MiB payload 各三轮，真实 TOS 北京内网。'
        '本地 SQLite、PostgreSQL、Neon 使用上次结果；没有重新运行这些系统。', '',
        f'完成 **12 组数据库、{len(samples)} 个阶段、{current["measured_operations"]:,} 次计时操作**。'
        f'正式矩阵用时 **{int(elapsed//60)} 分 {elapsed%60:.0f} 秒**，不含构建、冒烟和清理。', '',
        '## 主要结果', '',
        f'- 写入收益明显。256 MiB 单节点的 1/10/100 行事务吞吐分别提升 '
        f'{change("one", "write_batch_1"):.1f}% / {change("one", "write_batch_10"):.1f}% / '
        f'{change("one", "write_batch_100"):.1f}%；三节点单行写提升 {change("three", "write_batch_1"):.1f}%。',
        f'- 合并前范围读取更快：256 MiB 单节点吞吐提升 {change("one", "segment_range_1000"):.1f}%，'
        f'p50 下降 {-change("one", "segment_range_1000", "p50_ms"):.1f}%。'
        f'但 p99 上升 {change("one", "segment_range_1000", "p99_ms"):.1f}%，三节点 p99 上升 '
        f'{change("three", "segment_range_1000", "p99_ms"):.1f}%，首次读取和长尾仍需优化。',
        f'- 请求减少伴随读放大：256 MiB 单节点合并前范围 GET 减少 '
        f'{-change("one", "segment_range_1000", "s3_get"):.1f}%，成功 Range 字节增加 '
        f'{change("one", "segment_range_1000", "range_mib"):.1f}%。本轮增加了 8 MiB 缓存预算。',
        f'- 冷随机点查没有稳定收益，Base 范围读取也没有改善；256 MiB 单节点 Base 范围吞吐下降 '
        f'{-change("one", "base_range_1000"):.1f}%。相同请求数下的跨批次波动不能直接归因于本次代码。',
        '- 仍未追平 Neon 的层文件复用效果。上次 Neon 首次下载后的同 trace 点查/范围吞吐明显更高；本轮没有单独验证跨会话缓存的独立收益。', '',
        '## 比较边界', '',
        '- 本轮与上一轮使用同一 Linux 测试机、相同 SQLite 源码和 SQL trace。独立进程经 TCP 访问 Keeper；三副本共用主机磁盘，非跨主机、非 HTTP 服务压测。',
        '- Compute 保留 WAL/FULL 和提交回调，跳过本地 WAL fsync；Keeper 的持久化确认未关闭。MAIN 缓存保留按 LSN 隔离的旧版本；新增节点级 8 MiB Segment 物理缓存、至多 4 个 Range 在途，以及扫描窗口/预取。',
        '- SQLite pager 约 2 MiB，Compute 页缓存 4 MiB；原有 Segment/Base 索引与 Base chunk 各至多 8 MiB，compaction 临时窗口 32 MiB。新增 8 MiB 并非相同总缓存预算的对照。',
        '- 保留上轮每 10 笔写入重连、1 MiB WAL 轮转目标、约 32 MiB 积压时测试工具同步归档。SQL 延迟不含连接维护，总吞吐包含循环内维护；不是纯后台稳态写入。',
        '- 三项改动一起复测，没有逐项开关消融或新增跨会话热读专项；本轮只能给出组合效果，不能拆分每项改动的独立贡献。',
        '- 每个冷阶段重启 Compute 和 Keeper，确认真实 S3 请求及读取来源；不清 OS page cache。“冷”指阶段起始冷，随后查询可复用缓存。范围 SQL 聚合 payload 长度，不返回全部 BLOB。',
        '- 热读 10,000 次，冷点查 500 次，范围每轮 20 次；1/10 行事务各 1,000 笔，100 行事务 100 笔。各指标取三轮统计的中位数，不池化样本；范围 p99 为该轮最大值。',
        '- 旧 Granatum 数据来自[内存状态机对照](2026-11-04-memory-performance.md)；SQLite 使用[最近补测](2026-11-04-neon-performance.md)，PG/Neon 使用同报告的旧数据。共享主机与跨批次测量可能引入波动，不能把所有差异归因于代码。', '',
        '每格为 **p50 毫秒 / p99 毫秒 / QPS**；写入 QPS 表示事务/秒。', '']
    for size in [65536, 262144]:
        lines += [f'## {size//1024} MiB：改造前后', '',
            '| 场景 | 旧单节点 | 新单节点 | 单节点吞吐变化 | 旧三节点 | 新三节点 |',
            '| --- | ---: | ---: | ---: | ---: | ---: |']
        for stage, label in STAGES:
            key = size, 'one', stage
            change = pct(value(new, key, 'wall_ops_per_second'), value(old, key, 'wall_ops_per_second'))
            lines.append('| '+label+' | '+cell(old,size,'one',stage)+' | '+cell(new,size,'one',stage)+
                f' | {change:+.1f}% | '+cell(old,size,'three',stage)+' | '+cell(new,size,'three',stage)+' |')
        lines += ['', f'![{size//1024} MiB 改造前后]({stem}/comparison-{size//1024}mib.png)', '']
    lines += ['## 本轮 Granatum 与沿用基线', '',
        '下表为 256 MiB 的 **p50 毫秒 / TPS**。Neon 与本地 PG 包含 libpq/TCP 开销；Granatum/SQLite 为进程内 SQL 接口，跨引擎数值不是存储层的纯开销。', '',
        '| 场景 | SQLite（上次） | Granatum 单节点（本轮） | PostgreSQL（上次） | Neon（上次） |',
        '| --- | ---: | ---: | ---: | ---: |']
    nl = {(r['rows'], r['backend'], r['stage']): r for r in neon['groups']}
    sl = {(r['rows'], r['stage']): r for r in sqlite['sqlite_groups']}
    def short(r): return '{:.3f} / {:.1f}'.format(r['p50_ms']['median'], r['wall_ops_per_second']['median'])
    for stage, label in STAGES[1:4]:
        lines.append('| '+label+' | '+' | '.join([short(sl[262144,stage]),short(new[262144,'one',stage]),
            short(nl[262144,'postgres',stage]),short(nl[262144,'neon',stage])])+' |')
    lines += ['', '相对同引擎本地基线的吞吐下降（`1 - 分布式 TPS / 本地 TPS`）：', '',
        '| 场景 | 新 Granatum / SQLite | Neon / 本地 PostgreSQL（均为上次） |',
        '| --- | ---: | ---: |']
    for stage, label in STAGES[1:4]:
        g = 100 - 100 * new[262144,'one',stage]['wall_ops_per_second']['median'] / sl[262144,stage]['wall_ops_per_second']['median']
        n = 100 - 100 * nl[262144,'neon',stage]['wall_ops_per_second']['median'] / nl[262144,'postgres',stage]['wall_ops_per_second']['median']
        lines.append(f'| {label} | {g:.1f}% | {n:.1f}% |')
    lines += ['', '### 256 MiB 冷读与缓存复用', '',
        '每格为 **p50 毫秒 / p99 毫秒 / QPS**。本轮 Granatum 为阶段起始进程缓存冷；Neon 首次下载与随后相同 trace 的结果均沿用上次测量，后者已保留层文件。', '',
        '| 场景 | 新 Granatum 合并前 | 新 Granatum 合并后 | Neon 首次需 TOS（上次） | Neon 同 trace 再读（上次） |',
        '| --- | ---: | ---: | ---: | ---: |']
    def triple(r):
        return ' / '.join('{:.3f}'.format(r[m]['median']) for m in ['p50_ms','p99_ms','wall_ops_per_second'])
    for kind, seg, base, label in [('point','segment_random','base_random','500 次点查'),
            ('range','segment_range_1000','base_range_1000','20 次范围查询')]:
        lines.append('| '+label+' | '+' | '.join([cell(new,262144,'one',seg),cell(new,262144,'one',base),
            triple(nl[262144,'neon','remote_layer_'+kind]),triple(nl[262144,'neon','remote_layer_'+kind+'_repeat'])])+' |')
    lines += ['', '首次查询耗时单列，避免中位数掩盖首次下载：', '',
        '| 场景 | 新 Granatum 合并前首条 ms | 新 Granatum 合并后首条 ms | Neon 首条 ms（上次） |',
        '| --- | ---: | ---: | ---: |']
    for kind, seg, base, label in [('point','segment_random','base_random','点查'),
            ('range','segment_range_1000','base_range_1000','范围查询')]:
        first = [statistics.median(s['latency']['samples_ms'][0] for s in samples
            if s['rows']==262144 and s['topology']=='one' and s['stage']==stage) for stage in [seg,base]]
        lines.append(f'| {label} | {first[0]:.3f} | {first[1]:.3f} | '+
            '{:.3f} |'.format(nl[262144,'neon','remote_layer_'+kind]['first_ms']['median']))
    lines += ['', '## 冷读请求与读放大', '',
        '每格为阶段内 **GET 次数 / 成功 Range MiB**，均为三轮中位数。GET 覆盖进程 HTTP 计数，包含索引/元数据；Range 字节与请求计数统计范围不同。', '',
        '| 档位 | 场景 | 旧单节点 | 新单节点 | 旧三节点 | 新三节点 |',
        '| --- | --- | ---: | ---: | ---: | ---: |']
    for size in [65536,262144]:
        for stage,label in STAGES[4:]:
            cells=['{:.0f} / {:.2f}'.format(value(d,(size,m,stage),'s3_get'),value(d,(size,m,stage),'range_mib'))
                   for d,m in [(old,'one'),(new,'one'),(old,'three'),(new,'three')]]
            lines.append(f'| {size//1024} MiB | {label} | '+' | '.join(cells)+' |')
    lines += ['', '## 加载、维护与内存', '',
        '| 档位 | 拓扑 | 加载秒：旧 → 新 | compaction 秒：旧 → 新 | 本轮整组峰值 RSS MiB：中位 / 最大 |',
        '| --- | --- | ---: | ---: | ---: |']
    for size in [65536,262144]:
        for mode,label in [('one','单节点'),('three','三节点')]:
            peak=[t['group_peak_rss_mib'] for t in totals if t['rows']==size and t['topology']==mode]
            cells=['{:.2f} → {:.2f}'.format(value(old,(size,mode,s),m),value(new,(size,mode,s),m))
                   for s,m in [('load','load_seconds'),('compaction','compaction_seconds')]]
            lines.append(f'| {size//1024} MiB | {label} | '+' | '.join(cells)+f' | {statistics.median(peak):.1f} / {max(peak):.1f} |')
    lines += ['', 'RSS 每 20 ms 采样 Compute 与全部 Keeper 的同时驻留量，包括快照、恢复和缓存；不是固定缓存容量。逐轮维护、CPU 和内核 I/O 记账见 CSV。', '',
        '## 验证与原始记录', '',
        '- 每阶段由原有 benchmark runner 校验 SQL 结果；冷读断言归档水位与 Segment/Base 来源。没有计算全库 BLOB 哈希，也没有在性能循环中做新故障注入。',
        '- 实现阶段已通过提交前/后崩溃、Compute 状态丢失、三节点故障切换与混沌验证；见[实现说明](../docs/sqlite-remote-storage-production-design.md)。',
        f'- {checked_results} 组 SQL 校验结果与上次相同；计时 HTTP 错误增量 '
        f'{len(verification["timed_http_errors"])} 项，详情见 verification.json。',
        f'- 正式测试与冒烟的两个 UUID 前缀均已清空并验证；删除 '
        f'{sum(c["deleted_versions"] for c in cleanups)} 个对象版本，合计 '
        f'{sum(c["deleted_version_bytes"] for c in cleanups)/1024**3:.2f} GiB。', '',
        '复现入口（相同测试机，凭证通过环境或隐藏输入提供）：', '',
        '```sh',
        'cargo build --locked --release --features benchmarks',
        'python3 scripts/run-raft-performance.py --binary /PATH/granatum --workdir /TEST_DISK/run --bucket YOUR_BUCKET --topologies one three --rows 65536 262144 --repeats 3',
        '```', '',
        ' · '.join(f'[{label}]({stem}/{name})' for label,name in [('逐轮数据','per-repeat.csv'),('分组统计','summary.json'),
            ('前后差值','comparison.csv'),('基线摘要','comparison.json'),('原始样本','samples.jsonl.gz'),
            ('校验','verification.json'),('源码与二进制','provenance.json'),('配置','run.json'),('环境','environment.json'),
            ('工具链','toolchain.json'),('清理','cleanup.json'),('脱敏检查','audit.json')]), '']
    root.with_suffix('.md').write_text('\n'.join(lines))
    print(json.dumps(verification))


if __name__ == '__main__':
    main()
