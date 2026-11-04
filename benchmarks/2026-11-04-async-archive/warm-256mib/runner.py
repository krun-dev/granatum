import datetime,getpass,hashlib,importlib.util,json,os,subprocess,threading,time,uuid
from pathlib import Path
os.umask(0o077)
root=Path('/root/granatum-perf-20261104-async-v1')
secret=json.loads(getpass.getpass('TOS credentials (hidden): '))
source=root/'source';binary=str(root/'bin/granatum')
run_id='run-'+datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ-')+uuid.uuid4().hex
out=root/'warm-256'/run_id;out.mkdir(parents=True)
meta=json.loads(next((root/'normal-256').glob('*/run.json')).read_text())
meta.update(status='running',run_id=run_id,s3_root='dev/sqlite/perf/'+run_id,rows=262144,repeats=1,stress_samples=10000,workload='load then 10000 x 100-row writes; Keeper remains running; no explicit archive or compaction',started_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),runner_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
for key in ['error','finished_utc','wall_seconds','native_baseline_sha256','native_baseline_samples','baseline_sqlite_sourceid']:meta.pop(key,None)
(out/'run.json').write_text(json.dumps(meta,indent=2))
env={k:v for k,v in os.environ.items() if not k.lower().endswith('_proxy') and not k.startswith(('BENCH_','GRANATUM_','S3_','AWS_'))}
env.update(S3_ENDPOINT=meta['endpoint'],S3_REGION=meta['region'],S3_BUCKET=secret['bucket'],S3_ROOT=meta['s3_root'],S3_VIRTUAL_HOST_STYLE='true',S3_ACCESS_KEY_ID=secret['ak'],S3_SECRET_ACCESS_KEY=secret['sk'],BENCH_BACKGROUND='true',BENCH_ARCHIVE_INTERVAL_MS='10000',GRANATUM_ARCHIVE_INTERVAL_MS='10000',GRANATUM_ARCHIVE_TARGET_BYTES=str(64*1024*1024),GRANATUM_COMPACTION_INTERVAL_MS='0',BENCH_CLUSTER_ID=run_id,BENCH_ROWS='262144',BENCH_ROTATE_BYTES=str(64*1024*1024),GRANATUM_WAL_IDLE_ROTATION_BYTES=str(16*1024*1024),GRANATUM_WAL_IDLE_ROTATION_MS='1000',GRANATUM_MAX_COMPUTE_WAL_BYTES=str(128*1024*1024))
def redact(s):
 for value in [secret['ak'],secret['sk']]:s=s.replace(value,'[redacted]')
 return s
spec=importlib.util.spec_from_file_location('nodes',str(source/'scripts/keeper-test-cluster.py'));mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
nodes=None;started=time.monotonic()
try:
 nodes=mod.Nodes(binary,out/'keepers',1,run_id,env);env['BENCH_KEEPER_SEEDS']=json.dumps(nodes.endpoints)
 for stage,action,count,batch in [('load','init',1,1),('warm_sustained_write','writes',10000,100)]:
  print(stage+' running',flush=True)
  readings=[];stop=threading.Event();t=time.monotonic()
  def monitor():
   while not stop.wait(2):
    try:
     status=nodes.admin(0,{'benchmark':{'operation':'stats'}});s=json.loads(status['benchmark'])
     readings.append(dict(seconds=time.monotonic()-t,unarchived_bytes=s['journal']['unarchived_bytes'],journal_local_bytes=s['journal_local_bytes'],archiver=s['archiver']))
    except Exception as error:readings.append(dict(seconds=time.monotonic()-t,error=redact(str(error))))
  thread=threading.Thread(target=monitor);thread.start()
  try:
   p=subprocess.run([binary,'benchmark','granatum',action,str(out/'compute')],env=dict(env,BENCH_SAMPLES=str(count),BENCH_BATCH=str(batch)),stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=600)
  finally:
   stop.set();thread.join();(out/(stage+'.backlog.json')).write_text(redact(json.dumps(readings)))
  (out/(stage+'.stderr.log')).write_text(redact(p.stderr))
  if p.returncode:raise RuntimeError(redact(p.stderr[-1500:]))
  r=json.loads(p.stdout);assert r.get('validation')
  r.update(topology='one',stage=stage,repeat=0,rows=262144,backlog_samples=readings)
  with (out/'samples.jsonl').open('a') as f:f.write(redact(json.dumps(r))+'\n')
  print(stage+' complete'+(' TPS '+str(r['latency']['wall_ops_per_second']) if 'latency' in r else ''),flush=True)
 meta['status']='complete'
except Exception as error:
 meta.update(status='failed',error=redact(str(error)));print(meta['error'],flush=True)
finally:
 if nodes:nodes.close()
 meta.update(wall_seconds=time.monotonic()-started,finished_utc=datetime.datetime.now(datetime.timezone.utc).isoformat())
 (out/'run.json').write_text(json.dumps(meta,indent=2))
 with (root/'warm-cleanup.log').open('w') as log:
  c=subprocess.run(['python3',str(source/'scripts/cleanup-performance.py'),str(out/'run.json')],env=dict(env,PYTHONPATH='/root/granatum-perf-20261104-wal-v1/python36'),stdout=log,stderr=subprocess.STDOUT)
 print('status '+meta['status']+'; cleanup '+str(c.returncode),flush=True)
