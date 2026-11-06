#!/usr/bin/env python3
"""Collect explicitly selected completed jobs. Never combine failed/smoke runs.
Manifest is a JSON list: {host, output, kind: matrix|server}. Run after benchmarks
finish on a host; compression and transfers must not overlap its timed stages.
"""
import argparse,gzip,hashlib,io,json,shlex,subprocess,tarfile
from pathlib import Path
from benchmark_result_validation import validate_row
p=argparse.ArgumentParser();p.add_argument('--manifest',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
a.output.mkdir(parents=True,exist_ok=False);runs=json.loads(a.manifest.read_text());statuses=[];keys=set();sha=set();sqlite_ids=set()
with (a.output/'samples.jsonl').open('wb') as sample_out,(a.output/'memory.jsonl').open('wb') as mem_out:
 for index,run in enumerate(runs):
  directory=run['output']+('/formal' if run['kind']=='matrix' else '')
  if not directory.startswith('/mnt/vdb/granatum-read-path-20261105/'):raise ValueError('Unexpected fixture path')
  if run.get('local'):
   saved=Path(run['local'])
   status=json.loads((saved/'status.json').read_text())
   raw=(saved/'samples.jsonl').read_bytes();memory=(saved/'memory.jsonl').read_bytes()
   archive_sha=run['archive_sha256']
  else:
   command='tar -czf - -C '+shlex.quote(directory)+' status.json samples.jsonl memory.jsonl'
   data=subprocess.check_output(['ssh','root@'+run['host'],command])
   archive_sha=hashlib.sha256(data).hexdigest()
   with tarfile.open(fileobj=io.BytesIO(data),mode='r:gz') as tar:
    status=json.load(tar.extractfile('status.json'))
    raw=tar.extractfile('samples.jsonl').read();memory=tar.extractfile('memory.jsonl').read()
  assert status['status']=='complete'
  assert status['rows']==262144 and not status.get('smoke',False)
  local_keys=set();updates=0
  for line in raw.splitlines():
   row=json.loads(line);key=(row['engine'],row['stage'],row['pass_number'])
   assert key not in keys,'Duplicate completed round: '+str(key)
   keys.add(key);local_keys.add(key)
   updates=validate_row(row,updates)
   if row['engine'].startswith('Granatum'):sha.add(status['binary_sha256'])
   if row['stage']=='load' and row['engine'] in ['SQLite','Granatum-1','Granatum-3']:sqlite_ids.add(row['sqlite_sourceid'])
  if run['kind']=='matrix':assert status['object_cleanup']=='verified empty'
  sample_out.write(raw);mem_out.write(memory)
  status.update(collection=dict(host=run['host'],output=directory,archive_sha256=archive_sha))
  statuses.append(status)
  (a.output/('run-%02d-status.json'%index)).write_text(json.dumps(status,indent=2)+'\n')
  print('COLLECTED',run['host'],directory,len(local_keys),flush=True)
assert len(sha)==1,'Granatum binary differs across runs'
assert len(sqlite_ids)==1,'Embedded SQLite sourceid differs across engines'
for e in ['SQLite','Granatum-1','Granatum-3','PostgreSQL','MySQL','Neon-1']:
 for stage in ['load','cold_random','warm_random','cold_range','warm_range','write_1','write_10','write_100']:
  assert {r for engine,s,r in keys if engine==e and s==stage}==set(range(1,6)),(e,stage)
for e in ['SQLite','Granatum-1','Granatum-3']:
 for stage in ['mixed_hot_1','mixed_hot_10','mixed_hot_100','long_reader']:
  assert {r for engine,s,r in keys if engine==e and s==stage}==set(range(1,6)),(e,stage)
base=next(s for s in statuses if s.get('engines')==['single'])
combined=dict(base,status='complete',rounds=5,binary_sha256=next(iter(sha)),source_runs=statuses,
 object_cleanup='Granatum prefixes verified empty; Neon delete acknowledgements checked (see cleanup audit)',
 host_assignment={'Granatum-1':'see per-run collection','SQLite':'see per-run collection (paired with Granatum-1)','Granatum-3':['10.132.0.5','10.132.0.6','10.132.0.7'],'PostgreSQL':'10.132.0.7','MySQL':'10.132.0.7','Neon-1':'10.132.0.7'})
(a.output/'status.json').write_text(json.dumps(combined,indent=2)+'\n')
