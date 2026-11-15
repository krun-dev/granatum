#!/usr/bin/env python3
"""Reduce saved benchmark artifacts; never runs a workload or changes raw data."""
import argparse
import csv
import json
from pathlib import Path

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('root', type=Path)
p.add_argument('--output', type=Path, required=True)
p.add_argument('--candidate-sha256', help='filter paired runs by their candidate binary')
a = p.parse_args()
a.output.mkdir(parents=True, exist_ok=True)

def diff(after, before, field):
    return after.get(field, 0) - before.get(field, 0)

def write_row(x, file):
    count, seconds = x['txns'], x['seconds']
    row = {k: x[k] for k in ('host','case','variant','binary_sha256','writers','rows','batch','blob_bytes','mutation','txns','seconds','tps','rotations','page_rpcs')}
    row['sqlite_sourceid'] = x['sqlite_sourceid']
    row.update(latency_mean_ms=x['latency_ms']['mean'], rows_per_second=x['tps']*x['batch'], p99_ms=x['latency_ms']['p99'], p999_ms=x['latency_ms']['p999'])
    row['changed_value_mib_s'] = x['tps'] * x['batch'] * (8 if x['mutation']=='counter' else 40 if x['mutation']=='partial' else x['blob_bytes']+8) / 1024**2
    for name in ('maintenance','update','commit'):
        row[name+'_mean_ms'] = x[name+'_ms']['mean']
    processes=[(x['client_process_before'],x['client_process_after'])]
    if x.get('keeper_before'):
        b,c=x['keeper_before'][0],x['keeper_after'][0]
        processes.append((b['process_usage'],c['process_usage']))
        for phase in ('admission_wait','raft_wait','raft_append','keeper_validate','apply','apply_command','apply_metadata','payload_sync','archive_build','archive_upload','archive_decide','archive_confirm','recovery_load','recovery_replay','recovery_publish'):
            row[phase+'_ms_per_txn']=diff(c['timing'][phase],b['timing'][phase],'ms')/count
        for phase in ('archive_build','archive_upload'):
            row[phase+'_active_equivalents']=diff(c['timing'][phase],b['timing'][phase],'ms')/1000/seconds
        for phase in ('checkpoint_publish','checkpoint_reuse','raft_reclaim'):
            if phase in c['timing']:
                for field in ('ms','bytes','calls'):
                    row[phase+'_'+field+'_per_txn']=diff(c['timing'][phase],b['timing'][phase],field)/count
        for phase in ('raft_wait','payload_sync','apply','archive_upload'):
            row[phase+'_calls']=diff(c['timing'][phase],b['timing'][phase],'calls')
        # Amortized ratios include maintenance entries; these are not the
        # latency experienced by an individual SQL transaction in a batch.
        row['sql_txns_per_sync']=count/row['payload_sync_calls'] if row['payload_sync_calls'] else 0
        row['sql_txns_per_raft_write']=count/row['raft_wait_calls'] if row['raft_wait_calls'] else 0
        row['archive_upload_bytes_per_txn']=diff(c['timing']['archive_upload'],b['timing']['archive_upload'],'bytes')/count
        row['tos_gets']=diff(c['s3_http'],b['s3_http'],'get')
        row['tos_puts']=diff(c['s3_http'],b['s3_http'],'put')
        row['archive_failures_total']=c['archiver']['failures']
        row['backlog_begin_bytes']=b['journal']['unarchived_bytes']
        row['backlog_end_bytes']=c['journal']['unarchived_bytes']
        row['arena_end_mib']=c['state_memory_bytes'][1]/1024**2
        row['metadata_end_mib']=c['state_memory_bytes'][0]/1024**2
    for phase in ('compute_prepare','compute_publish'):
        row[phase+'_ms_per_txn']=diff(x['compute_timing_after'][phase],x['compute_timing_before'][phase],'ms')/count
    for label,before,after in [('compute',x['client_process_before'],x['client_process_after'])]+([('keeper',x['keeper_before'][0]['process_usage'],x['keeper_after'][0]['process_usage'])] if x.get('keeper_before') else []):
        row[label+'_rss_end_mib']=after['memory_bytes'].get('VmRSS',0)/1024**2
    # The slowest transactions retain phases from the SAME transaction.
    tail=x.get('worst_txns',[])[:10]
    for idx,phase in [(1,'maintenance'),(2,'update'),(3,'commit')]:
        row['worst10_'+phase+'_share']=sum(t['phases'][idx] for t in tail)/sum(t['phases'][0] for t in tail) if tail else 0
    row['cpu_cores']=sum(diff(c,b,'cpu_user_ticks')+diff(c,b,'cpu_system_ticks') for b,c in processes)/100/seconds
    row['process_write_bytes_per_txn']=sum(diff(c['io'],b['io'],'write_bytes') for b,c in processes)/count
    row['process_cancelled_write_bytes_per_txn']=sum(diff(c['io'],b['io'],'cancelled_write_bytes') for b,c in processes)/count
    # cgroup includes file cache and benchmark-owned diagnostic children.
    directory=file.parent/(x['case']+'-'+x['variant'])
    memory=directory/'memory.json'
    if memory.exists():
        m=json.loads(memory.read_text());row['cgroup_peak_mib']=int(m['memory.max_usage_in_bytes'])/1024**2
        row['memory_limit_hits']=int(m['memory.failcnt'])
        row['cgroup_peak_fraction']=int(m['memory.max_usage_in_bytes'])/int(m['memory.limit_in_bytes'])
    series=directory/'series.jsonl'
    if series.exists():
        points=[json.loads(line) for line in series.read_text().splitlines()]
        arenas=[point['stats']['state_memory_bytes'][1]/1024**2 for point in points if 'stats' in point]
        if arenas:row['process_lifetime_arena_peak_mib']=max(arenas)
    row['artifact']=str(file)
    return row

def read_row(x,file):
    if 'latency' not in x or not any(k in x['stage'] for k in ('-cold','-warm')): return None
    b,c=x['measured_before'],x['measured_after']
    row={k:x[k] for k in ('host','variant','stage','binary_sha256','startup_ms','process_seconds','warmup_ms')}
    row.update(qps=x['latency']['wall_ops_per_second'],first_ms=x['latency']['samples_ms'][0],p99_ms=x['latency']['p99_ms'],samples=x['latency']['count'])
    row['query_wall_seconds']=x['latency']['wall_seconds']
    row['frontend_cpu_ms']=x.get('frontend_cpu_ns',0)/1e6
    row['query_page_rpcs']=diff(c,b,'page_rpc_calls')
    processes=[(b.get('process_usage',{}),c.get('process_usage',{}))]
    processes += [(old['process_usage'],new['process_usage']) for old,new in zip(b.get('keeper_nodes',[]),c.get('keeper_nodes',[]))]
    row['query_cpu_seconds']=sum(diff(new,old,'cpu_user_ticks')+diff(new,old,'cpu_system_ticks') for old,new in processes)/100
    if 's3_http' in c:
        row['query_tos_gets']=diff(c['s3_http'],b['s3_http'],'get')
        row['query_range_bytes']=diff(c['archive_reads'],b['archive_reads'],'range_bytes')
        row['query_background_download_bytes']=diff(c['archive_reads'],b['archive_reads'],'object_cache_download_bytes')
        row['process_tos_gets']=diff(x['keeper_process_after']['s3_http'],x['keeper_process_before']['s3_http'],'get')
        for name in ('range_bytes','object_cache_download_bytes'):
            row['process_'+name]=diff(x['keeper_process_after']['archive_reads'],x['keeper_process_before']['archive_reads'],name)
    memory=file.parent/x['variant']/'memory.json'
    if memory.exists():
        m=json.loads(memory.read_text());row['cgroup_peak_mib']=int(m['memory.max_usage_in_bytes'])/1024**2
        row['memory_limit_hits']=int(m['memory.failcnt'])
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
            if metadata.get('status') != 'complete': continue
            if metadata.get('cache_bytes') != 128*1024**2 or metadata.get('aggregate_memory_bytes') != 8*1024**3 or metadata.get('commit_trace'): continue
            if any(metadata.get(k) for k in ('perf','sync_trace','file_trace','snapshot_logs')): continue
            assert metadata['seconds']=='60' and metadata['warm_seconds']=='5'
            assert x['validation']
            candidate=metadata.get('builds',{}).get('delta')
            if a.candidate_sha256 and candidate!=a.candidate_sha256: continue
            row=write_row(x,file);row['candidate_sha256']=candidate
            row['run_status']=metadata.get('status')
            assert row['memory_limit_hits']==0
            writes.append(row)
        elif 'stage' in x:
            row=read_row(x,file)
            if row:reads.append(row)
if a.candidate_sha256:
    complete=set()
    for r in reads:
        manifest=Path(r['artifact']).parent/'complete.json'
        if r['variant']=='delta' and r['binary_sha256']==a.candidate_sha256 and manifest.exists() and not json.loads(manifest.read_text()).get('diagnostic',False):
            complete.add(r['artifact'])
    reads=[r for r in reads if r['artifact'] in complete]
for name,rows in [('writes',writes),('reads',reads)]:
    (a.output/(name+'.json')).write_text(json.dumps(rows,indent=2)+'\n')
    fields=list(dict.fromkeys(k for row in rows for k in row))
    with (a.output/(name+'.csv')).open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=fields,lineterminator="\n");w.writeheader();w.writerows(rows)
print('{} write results; {} read results'.format(len(writes),len(reads)))
