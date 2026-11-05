#!/usr/bin/env python3
"""Rebuild cold-read aggregates from archived samples; never sum nested counters twice."""
import gzip,json,statistics
from pathlib import Path
root=Path(__file__).resolve().parent
rows=[]
for phase in ['disk-off-256','disk-on-256']:
 with gzip.open(root/phase/'samples.jsonl.gz','rt') as source:
  for line in source:
   r=json.loads(line)
   if not r['stage'].startswith('cold_') or r['topology']=='native':continue
   before,after=r['measured_before'],r['measured_after']
   prior=r['keeper_before_process']
   def process_archive(key):
    return r['after']['archive_reads'].get(key,0)-sum(n.get('archive_reads',{}).get(key,0) for n in prior)
   a,b=after['archive_reads'],before['archive_reads']
   row=dict(phase=phase,topology=r['topology'],stage=r['stage'],repeat=r['repeat'],
    query_count=r['latency']['count'],qps=r['latency']['wall_ops_per_second'],
    p50_ms=r['latency']['p50_ms'],p99_ms=r['latency']['p99_ms'],max_ms=r['latency']['max_ms'],
    first_sql_ms=r['latency']['samples_ms'][0],startup_ms=r['startup_ms'],
    query_loop_ms=r['latency']['wall_seconds']*1000,process_wall_ms=r['process_wall_seconds']*1000,
    query_get=after['s3_http']['get']-before['s3_http']['get'],process_get=r['process_s3_http']['get'],
    query_head=after['s3_http']['head']-before['s3_http']['head'],process_head=r['process_s3_http']['head'],
    process_http_errors=r['process_s3_http']['http_errors'],process_transport_errors=r['process_s3_http']['transport_errors'],
    process_base_requests=r['process_base_requests'],
    query_range_mib=(a['range_bytes']-b['range_bytes'])/1048576,
    process_range_mib=process_archive('range_bytes')/1048576,
    object_downloads=process_archive('object_cache_downloads'),
    object_download_mib=process_archive('object_cache_download_bytes')/1048576,
    object_hits=process_archive('object_cache_hits'),
    object_evictions=process_archive('object_cache_evictions'),
    object_corruptions=process_archive('object_cache_corruptions'),
    object_install_failures=process_archive('object_cache_install_failures'),
    resident_mib=a['object_cache_resident_bytes']/1048576)
   rows.append(row)
groups={}
for row in rows:groups.setdefault((row['phase'],row['topology'],row['stage']),[]).append(row)
summary=[]
for key,values in groups.items():
 item=dict(zip(['phase','topology','stage'],key),repeats=len(values))
 for name,value in values[0].items():
  if isinstance(value,(float,int)) and name!='repeat':
   nums=[r[name] for r in values]
   item[name]=dict(median=statistics.median(nums),min=min(nums),max=max(nums),values=nums)
 summary.append(item)
(root/'cold-read-comparison.json').write_text(json.dumps(dict(samples=rows,groups=summary),indent=2)+'\n')
for g in summary:
 print(g['phase'],g['topology'],g['stage'], 'GET',g['query_get']['median'],'totalGET',g['process_get']['median'],
       'QPS',round(g['qps']['median'],2),'processMS',round(g['process_wall_ms']['median'],2),'MiB',round(g['process_range_mib']['median'],2))
