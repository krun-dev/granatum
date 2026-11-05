import gzip,json,statistics
from pathlib import Path
root=Path(__file__).resolve().parent
old=root.parent/'2026-11-04-wal-reuse'
def read(p):return [json.loads(s) for s in gzip.open(p,'rt')]
def timing(r,key):
 a,b=r['measured_after'],r['measured_before']
 if key in ['compute_prepare','rpc']:
  return a['timing'][key]['ms']-b['timing'][key]['ms']
 return sum(n['timing'][key]['ms'] for n in a['keeper_nodes'])-sum(n['timing'][key]['ms'] for n in b['keeper_nodes'])
def stats(r):
 n=r['latency']['count']
 d={k:v for k,v in r['latency'].items() if k!='samples_ms'}
 d['timing_ms_per_tx']={k:timing(r,k)/n for k in ['compute_prepare','keeper_validate','apply_command','payload_sync','rpc','raft_wait','raft_append','apply','admission_wait','range_read','archive','archive_build','archive_upload','archive_decide','recovery','recovery_load','recovery_replay','recovery_publish']}
 d['timing_ms_per_tx']['wal_rotation']=(r['measured_after']['connection_maintenance']['wal_rotation_ms']-r['measured_before']['connection_maintenance']['wal_rotation_ms'])/n
 return d
out={}
for name,base in [('before',old),('after',root)]:
 rows=read(base/'256mib/samples.jsonl.gz');out[name]={}
 for batch in [1,10,100]:
  rs=[stats(r) for r in rows if r.get('topology')=='one' and r.get('stage')=='write_'+str(batch)]
  out[name][str(batch)]={'rounds':rs,'median':{k:statistics.median(r[k] for r in rs) for k in ['wall_ops_per_second','p50_ms','p99_ms','wall_seconds']},'timing_ms_per_tx':{k:statistics.median(r['timing_ms_per_tx'][k] for r in rs) for k in rs[0]['timing_ms_per_tx']}}
 stress=next(r for r in read(base/'64mib-restart/samples.jsonl.gz') if r.get('stage')=='rotation_stress' and r.get('topology')=='one')
 out[name]['stress']=stats(stress)
 out[name]['stress'].update(maintenance=stress['measured_after']['connection_maintenance'],archiver=stress['measured_after']['archiver'],max_sampled_backlog=max(r.get('unarchived_bytes',0) for r in stress['backlog_samples']))
rows=read(root/'native-baseline.jsonl.gz')
out['sqlite']={str(batch):statistics.median(r['latency']['wall_ops_per_second'] for r in rows if r.get('rows')==262144 and r.get('stage')=='write_batch_'+str(batch) and r.get('backend')=='native') for batch in [1,10,100]}
(root/'timing-summary.json').write_text(json.dumps(out,indent=2)+'\n')
for batch in [1,10,100]:
 b=str(batch);prev=out['before'][b]['median']['wall_ops_per_second'];now=out['after'][b]['median']['wall_ops_per_second'];sql=out['sqlite'][b]
 print(b, 'TPS',round(prev,3),'->',round(now,3),'SQLite',round(sql,3),'gain%',round(100*(now/prev-1),2),'relative%',round(100*now/sql,2))
 print('timing',out['after'][b]['timing_ms_per_tx'])
print('stress',out['after']['stress'])
