"""Read the captured remote results; does not execute any product workload."""
from pathlib import Path
import collections,csv,json,statistics,tarfile

root=Path(__file__).resolve().parent
tar=tarfile.open(root/'results.tar.gz')
def read(name):return tar.extractfile(name).read().decode()
def median(items):return statistics.median(items)
groups=collections.defaultdict(list)
compactions=collections.defaultdict(list)
attempts=[]
for member in tar.getmembers():
 if member.name.startswith('results/') and member.name.endswith('/run.json'):
  meta=json.loads(read(member.name));attempts.append(meta)
  if meta['status']!='complete':continue
  for line in read(member.name.removesuffix('run.json')+'samples.jsonl').splitlines():
   item=json.loads(line)
   if 'latency' in item:groups[(meta['variant'],item['stage'])].append(item)
   if item['stage']=='compact':compactions[meta['variant']].append(item)
rows=[]
for stage in ['hot_point','cold_point','cold_range_1000','cold_point_compute_restart','cold_point_keeper_restart','cold_range_1000_compute_restart','cold_range_1000_keeper_restart','write_1','write_10','write_100','warm_sustained_write']:
 row={'stage':stage}
 for variant in ['before','after']:
  values=groups[variant,stage];assert len(values)==4,(variant,stage,len(values))
  for metric in ['wall_ops_per_second','p50_ms','p99_ms']:
   data=[v['latency'][metric] for v in values]
   row[variant+'_'+metric]=median(data)
   row[variant+'_'+metric+'_min']=min(data)
   row[variant+'_'+metric+'_max']=max(data)
  for label,extract in [
   ('process_get',lambda v:v.get('keeper_http_through_query',v.get('keeper_http_through_drain',{})).get('get')),
   ('base_bytes',lambda v:v.get('keeper_base_bytes_through_query',v.get('keeper_base_bytes_through_drain'))),
  ]:
   data=[extract(v) for v in values]
   row[variant+'_'+label]=median(data) if all(v is not None for v in data) else None
 for metric in ['wall_ops_per_second','p50_ms','p99_ms']:
  row[metric+'_pct']=(row['after_'+metric]/row['before_'+metric]-1)*100
 rows.append(row)
maintenance=[json.loads(line) for line in read('maintenance.jsonl').splitlines()]
assert len(maintenance)==16 and all(m['validated'] for m in maintenance)
maint=[]
for kind,metrics in [('shared',['archive_ms','compact_ms','recovery_checkpoint_ms','recover_open_ms','restore_full_ms','verify_restart_ms']),('manual',['manual_checkpoint_ms','manual_restore_ms','restore_full_ms','verify_restart_ms'])]:
 for metric in metrics:
  row={'kind':kind,'metric':metric}
  for variant in ['before','after']:
   cases=[m for m in maintenance if m['variant']==variant and m['kind']==kind];assert len(cases)==4
   values=[m['verify_scan_ms']+m['recover_open_ms' if kind=='shared' else 'manual_restore_ms'] if metric=='restore_full_ms' else m[metric] for m in cases]
   row[variant]=median(values);row[variant+'_min']=min(values);row[variant+'_max']=max(values)
  row['pct']=(row['after']/row['before']-1)*100;maint.append(row)
for name,items in [('read-write',rows),('maintenance',maint)]:
 with (root/(name+'-summary.csv')).open('w') as out:
  writer=csv.DictWriter(out,fieldnames=list(items[0]),lineterminator='\n');writer.writeheader();writer.writerows(items)
tcp={}
for variant,items in compactions.items():
 assert len(items)==4
 tcp[variant]={'wall_ms':median([r['compaction_ms'] for r in items])}
 for name in ['get','put']:
  tcp[variant][name]=median([r['after']['s3_http'][name]-r['before']['s3_http'][name] for r in items])
 tcp[variant]['range_bytes']=median([r['after']['archive_reads']['range_bytes']-r['before']['archive_reads']['range_bytes'] for r in items])
 for phase in ['compaction_source','compaction_upload']:
  tcp[variant][phase+'_ms']=median([r['after']['keeper_nodes'][0]['timing'][phase]['ms']-r['before']['keeper_nodes'][0]['timing'][phase]['ms'] for r in items])
summary={'read_write':rows,'maintenance':maint,'tcp_compaction':tcp,'failed_attempts':[{'run_id':a['run_id'],'error':a['error']} for a in attempts if a['status']!='complete'],'io_probe':[json.loads(line) for line in read('io-probe/results.jsonl').splitlines()],'manifest':json.loads(read('manifest.json'))}
(root/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
print('Read/write: QPS or TPS; p50/p99 milliseconds; medians of four per-run statistics')
for r in rows:print(r['stage'],*[round(r[k],4) for k in ['before_wall_ops_per_second','after_wall_ops_per_second','wall_ops_per_second_pct','before_p50_ms','after_p50_ms','before_p99_ms','after_p99_ms']])
print('Maintenance: milliseconds; four-run medians')
for r in maint:print(r['kind'],r['metric'],*[round(r[k],3) for k in ['before','after','pct']])
print('I/O probe: successful GET Content-Length bytes, no timing inference')
for r in summary['io_probe']:print(r['variant'],r['kind'],r['stage'],r['http']['get'],r['http']['successful_get_body_bytes'])
print('TCP compaction',json.dumps(tcp))
