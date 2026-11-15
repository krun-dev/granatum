#!/usr/bin/env python3
"""Reduce saved benchmark artifacts; never runs a workload or changes raw data."""
import argparse
import csv
import json
from pathlib import Path

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('root', type=Path)
p.add_argument('--output', type=Path, required=True)
p.add_argument('--candidate-sha256', help='filter write runs by their candidate binary')
a = p.parse_args()
a.output.mkdir(parents=True, exist_ok=True)

def diff(after, before, field):
    return after.get(field, 0) - before.get(field, 0)

def write_row(x, file):
    count, seconds = x['txns'], x['seconds']
    row = {k: x[k] for k in ('host','case','variant','binary_sha256','writers','rows','batch','blob_bytes','mutation','txns','seconds','tps','rotations','page_rpcs')}
    row.update(rows_per_second=x['tps']*x['batch'], p99_ms=x['latency_ms']['p99'], p999_ms=x['latency_ms']['p999'])
    row['changed_value_mib_s'] = x['tps'] * x['batch'] * (8 if x['mutation']=='counter' else 40 if x['mutation']=='partial' else x['blob_bytes']+8) / 1024**2
    for name in ('maintenance','update','commit'):
        row[name+'_mean_ms'] = x[name+'_ms']['mean']
    processes=[(x['client_process_before'],x['client_process_after'])]
    if x.get('keeper_before'):
        b,c=x['keeper_before'][0],x['keeper_after'][0]
        processes.append((b['process_usage'],c['process_usage']))
        for phase in ('admission_wait','raft_append','apply_command','apply_metadata','payload_sync','archive_build','archive_upload'):
            row[phase+'_ms_per_txn']=diff(c['timing'][phase],b['timing'][phase],'ms')/count
        row['archive_upload_bytes_per_txn']=diff(c['timing']['archive_upload'],b['timing']['archive_upload'],'bytes')/count
        row['tos_gets']=diff(c['s3_http'],b['s3_http'],'get')
        row['tos_puts']=diff(c['s3_http'],b['s3_http'],'put')
        row['backlog_begin_bytes']=b['journal']['unarchived_bytes']
        row['backlog_end_bytes']=c['journal']['unarchived_bytes']
    row['cpu_cores']=sum(diff(c,b,'cpu_user_ticks')+diff(c,b,'cpu_system_ticks') for b,c in processes)/100/seconds
    row['process_write_bytes_per_txn']=sum(diff(c['io'],b['io'],'write_bytes') for b,c in processes)/count
    row['process_cancelled_write_bytes_per_txn']=sum(diff(c['io'],b['io'],'cancelled_write_bytes') for b,c in processes)/count
    # cgroup includes file cache and benchmark-owned diagnostic children.
    directory=file.parent/(x['case']+'-'+x['variant'])
    memory=directory/'memory.json'
    if memory.exists():
        m=json.loads(memory.read_text());row['cgroup_peak_mib']=int(m['memory.max_usage_in_bytes'])/1024**2
        row['memory_limit_hits']=int(m['memory.failcnt'])
    row['artifact']=str(file)
    return row

def read_row(x,file):
    if 'latency' not in x or not any(k in x['stage'] for k in ('-cold','-warm')): return None
    b,c=x['measured_before'],x['measured_after']
    row={k:x[k] for k in ('host','variant','stage','binary_sha256','startup_ms','process_seconds','warmup_ms')}
    row.update(qps=x['latency']['wall_ops_per_second'],first_ms=x['latency']['samples_ms'][0],p99_ms=x['latency']['p99_ms'],samples=x['latency']['count'])
    if 's3_http' in c:
        row['query_tos_gets']=diff(c['s3_http'],b['s3_http'],'get')
        row['query_range_bytes']=diff(c['archive_reads'],b['archive_reads'],'range_bytes')
        row['query_background_download_bytes']=diff(c['archive_reads'],b['archive_reads'],'object_cache_download_bytes')
        row['process_tos_gets']=diff(x['keeper_process_after']['s3_http'],x['keeper_process_before']['s3_http'],'get')
    row['artifact']=str(file)
    return row

writes,reads=[],[]
for file in sorted(a.root.rglob('samples.jsonl')):
    manifest=file.parent/'run.json'
    metadata=json.loads(manifest.read_text()) if manifest.exists() else {}
    for line in file.read_text().splitlines():
        x=json.loads(line)
        if 'case' in x and x.get('seconds',0)>=30:
            if len(metadata.get('variants',['main','delta','sqlite'])) != 3: continue
            candidate=metadata.get('builds',{}).get('delta')
            if a.candidate_sha256 and candidate!=a.candidate_sha256: continue
            row=write_row(x,file);row['candidate_sha256']=candidate
            row['run_status']=metadata.get('status')
            writes.append(row)
        elif 'stage' in x:
            row=read_row(x,file)
            if row:reads.append(row)
for name,rows in [('writes',writes),('reads',reads)]:
    (a.output/(name+'.json')).write_text(json.dumps(rows,indent=2)+'\n')
    fields=list(dict.fromkeys(k for row in rows for k in row))
    with (a.output/(name+'.csv')).open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
print('{} write results; {} read results'.format(len(writes),len(reads)))
