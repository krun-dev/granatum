#!/usr/bin/env python3
"""Summarize per-repeat distributions without pooling different topologies."""
import argparse
import csv
import json
from pathlib import Path
import statistics


def difference(a, b, *path):
    for key in path:
        a = a.get(key, {}) if isinstance(a, dict) else {}
        b = b.get(key, {}) if isinstance(b, dict) else {}
    return (b if isinstance(b, (int, float)) else 0) - (a if isinstance(a, (int, float)) else 0)


def process_delta(before, after, ticks):
    return dict(cpu_seconds=sum(difference(before,after,key) for key in ('cpu_user_ticks','cpu_system_ticks'))/ticks,
                write_bytes=difference(before,after,'io','write_bytes'),
                read_bytes=difference(before,after,'io','read_bytes'))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run',type=Path)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    meta=json.loads((args.run/'run.json').read_text())
    samples=[json.loads(line) for line in (args.run/'samples.jsonl').open()]
    ticks=meta.get('clock_ticks_per_second',100)
    rows=[]
    for sample in samples:
        if sample.get('profiled') or sample['stage'].startswith('drain_') or sample['stage']=='protocol_preflight':
            continue
        before=sample.get('measured_before',sample.get('before',{}))
        after=sample.get('measured_after',sample.get('after',{}))
        compute=process_delta(before.get('process_usage',{}),after.get('process_usage',{}),ticks)
        node_before={n['node_id']:n for n in before.get('keeper_nodes',[])}
        node_after={n['node_id']:n for n in after.get('keeper_nodes',[])}
        node_usage=[process_delta(node_before[i].get('process_usage',{}),node_after[i].get('process_usage',{}),ticks)
                    for i in node_before if i in node_after]
        timed=sample.get('latency',{})
        count=timed.get('count',sample['rows'] if sample['stage']=='load' else 1)
        item=dict(rows=sample['rows'],repeat=sample['repeat'],topology=sample['topology'],stage=sample['stage'],
                  count=count,process_wall_seconds=sample['process_wall_seconds'],
                  load_seconds=sample.get('load_wall_seconds',0),compaction_seconds=sample.get('compaction_ms',0)/1000,
                  compute_cpu_seconds=compute['cpu_seconds'],keeper_cpu_seconds=sum(n['cpu_seconds'] for n in node_usage),
                  aggregate_write_mib=(compute['write_bytes']+sum(n['write_bytes'] for n in node_usage))/(1024*1024),
                  aggregate_read_mib=(compute['read_bytes']+sum(n['read_bytes'] for n in node_usage))/(1024*1024),
                  group_peak_rss_mib=sample['sampled_group_peak_rss_kib']/1024 if sample.get('sampled_group_peak_rss_kib') is not None else None,
                  maintenance_seconds=sample.get('maintenance_ms',0)/1000,
                  total_cpu_ms_per_operation=(compute['cpu_seconds']+sum(n['cpu_seconds'] for n in node_usage))*1000/count,
                  write_kib_per_operation=(compute['write_bytes']+sum(n['write_bytes'] for n in node_usage))/1024/count,
                  s3_get=difference(before,after,'s3_http','get'),
                  range_get=difference(before,after,'archive_reads','range_requests'),
                  range_mib=difference(before,after,'archive_reads','range_bytes')/(1024*1024))
        for key in ('p50_ms','p95_ms','p99_ms','max_ms','wall_seconds','wall_ops_per_second'):
            item[key]=timed.get(key,0)
        item['rows_per_second']=item['wall_ops_per_second']*sample.get('batch',1)
        rows.append(item)
    args.output.mkdir(parents=True,exist_ok=True)
    with (args.output/'per-repeat.csv').open('w',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=list(rows[0]),lineterminator='\n');writer.writeheader();writer.writerows(rows)
    grouped={}
    for row in rows:
        grouped.setdefault((row['rows'],row['stage'],row['topology']),[]).append(row)
    result=[]
    for (size,stage,topology),group in sorted(grouped.items()):
        item=dict(rows=size,stage=stage,topology=topology,repeats=len(group))
        for key in rows[0]:
            if key in ('rows','repeat','topology','stage'):continue
            values=[r[key] for r in group if r[key] is not None]
            item[key]=dict(median=statistics.median(values),minimum=min(values),maximum=max(values)) if values else None
        result.append(item)
    (args.output/'summary.json').write_text(json.dumps(dict(status=meta['status'],
        measured_operations=sum(s.get('latency',{}).get('count',0) for s in samples if not s.get('profiled')),
        groups=result),indent=2)+'\n')
    print(json.dumps(dict(groups=len(result),status=meta['status'],output=str(args.output))))


if __name__=='__main__':
    main()
