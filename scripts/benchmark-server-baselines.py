#!/usr/bin/env python3
"""Owned containerd PG/MySQL/Neon baseline, aggregate 4 GiB, no host cache drop.
Input is a single private JSON line: credentials + job (engine, round, smoke).
Uses the pinned database-benchmarks harness for Neon's durable lifecycle.
"""
import os, sys, json, uuid, subprocess, shlex, time, socket, shutil, signal
from pathlib import Path
os.umask(0o077)
ROOT=Path('/mnt/vdb/granatum-read-path-20261105')
sys.path.insert(0,str(ROOT/'harness'))
request=json.loads(sys.stdin.readline()); secret=request['credentials']; job=request['job']
runid=uuid.uuid4().hex; engine=job['engine']; round_no=job['round']; smoke=job.get('smoke',False)
for k in list(os.environ):
 if k.lower().endswith('_proxy') or k.startswith(('BENCH_','GRANATUM_','AWS_','S3_')):os.environ.pop(k,None)
os.environ.update(S3_ENDPOINT=secret['endpoint'],S3_REGION=secret['region'],S3_BUCKET=secret['bucket'],S3_PREFIX='database-benchmarks',S3_VIRTUAL_HOST_STYLE='true',AWS_ACCESS_KEY_ID=secret['ak'],AWS_SECRET_ACCESS_KEY=secret['sk'],BENCH_STORAGE_PROFILE='s3',BENCH_RUN_ID=runid,BENCH_COHORT='final-server-v1')
from neon import Bench
from storage import prepare,cleanup
out=ROOT/('baseline-%s-r%d-%s'%(engine,round_no,runid));out.mkdir();os.chown(str(out),1000,1000)
ns='granatum-neon-bench-20261104'; ident='granatum-final-'+runid
ctr=['ctr','-n',ns]; group='/'+ident
rows=1024 if smoke else 262144; points=20 if smoke else 10000; ranges=10 if smoke else 1000; txs=10 if smoke else 1000
status=dict(status='running',engine=engine,round=round_no,rows=rows,host='10.132.0.7',run_id=runid,output=str(out),aggregate_memory_bytes=4*1024**3,smoke=smoke,image='granatum-neon-benchmark:20261104',source=job.get('source'))
(out/'status.json').write_text(json.dumps(status));(ROOT/'baseline-active.json').write_text(json.dumps(status));print(json.dumps(status),flush=True)
MYSQL='/assets/mysql-8.4.0-linux-glibc2.17-x86_64-minimal'
LIB='/usr/local/v16/lib:'+MYSQL+'/lib/private:'+MYSQL+'/lib:/assets/deps/usr/lib/x86_64-linux-gnu'

def evict(path):
 for p in path.rglob('*'):
  if p.is_file() and not p.is_symlink():
   fd=os.open(str(p),os.O_RDONLY)
   try:os.posix_fadvise(fd,0,0,os.POSIX_FADV_DONTNEED)
   finally:os.close(fd)

def metric(text,name):
 return sum(float(line.split()[-1]) for line in text.splitlines() if line.startswith(name+' ') or line.startswith(name+'{'))

class ContainerBench(Bench):
 def environment(self):
  return dict(LD_LIBRARY_PATH=LIB,AWS_ACCESS_KEY_ID=secret['ak'],AWS_SECRET_ACCESS_KEY=secret['sk'],AWS_REGION=secret['region'],AWS_ENDPOINT_URL=secret['endpoint'],AWS_EC2_METADATA_DISABLED='true',MYSQL_CLIENT_LIB=MYSQL+'/lib/libmysqlclient.so.24',UNIFIED_MYSQL_DISABLE_TLS='1',BENCH_SEED=str(0xf6371aab6c92041d^round_no),**self.extra)
 def popen(self,command,stdout=subprocess.PIPE,stderr=subprocess.PIPE):
  command=command.replace('/opt/bench/client','/bench/pg-client')
  child=subprocess.Popen(ctr+['tasks','exec','--exec-id',uuid.uuid4().hex,'--user','1000:1000',ident,'/bin/sh'],stdin=subprocess.PIPE,stdout=stdout,stderr=stderr,universal_newlines=True)
  script=''.join('export %s=%s\n'%(k,shlex.quote(v)) for k,v in self.environment().items())+command+'\n'
  child.stdin.write(script);child.stdin.close();child.stdin=None
  return child
 def run(self,command,check=True,timeout=180):
  child=self.popen(command);output,error=child.communicate(timeout=timeout)
  if check and child.returncode:raise RuntimeError('Container command failed: '+command+'\n'+error[-2500:])
  return output
 def write(self,name,text):
  if name=='pageserver/pageserver.toml':text=text.replace('page_cache_size=8192','page_cache_size=65536')
  if name=='metadata.json':
   metadata=json.loads(text);metadata.update(pg_buffers_mib=128,compute_file_cache_mib=512,pageserver_page_cache_mib=512);text=json.dumps(metadata,indent=2)+'\n'
  path=super().write(name,text);os.chown(str(path),1000,1000);return path
 def pg_config(self,neon):
  return super().pg_config(neon).replace("shared_buffers='2MB'","shared_buffers='%sMB'"%(128 if neon else 512)).replace('neon.max_file_cache_size=4','neon.max_file_cache_size=512').replace('neon.file_cache_size_limit=4','neon.file_cache_size_limit=512')
 def start_service(self,name,command):
  with (self.root/(name+'.log')).open('a') as log:
   self.children[name]=self.popen('echo $$ > /bench/'+name+'.pid; '+command,stdout=log,stderr=log)
 def stop_service(self,name):
  child=self.children.pop(name,None)
  if child and child.poll() is None:
   self.run('kill -TERM "$(cat /bench/'+name+'.pid)"',check=False)
   try:child.wait(timeout=40)
   except subprocess.TimeoutExpired:
    self.run('kill -KILL "$(cat /bench/'+name+'.pid)"',check=False);child.wait(timeout=10)
 def client(self,action,rows,samples=1000,batch=1):
  if engine=='mysql':return json.loads(self.run('/bench/mysql-client %d %s %d %d %d'%(self.state['pg'],action,rows,samples,batch),timeout=600))
  return super().client(action,rows,samples,batch)
 def mysql_start(self):
  command=MYSQL+'/bin/mysqld --no-defaults --basedir='+MYSQL+' --datadir=/bench/mysql --bind-address=127.0.0.1 --port='+str(self.state['pg'])+' --socket=/bench/mysql.sock --pid-file=/bench/mysqld.pid --mysqlx=OFF --skip-log-bin --innodb-buffer-pool-size=1G --innodb-flush-log-at-trx-commit=1 --innodb-doublewrite=ON --innodb-redo-log-capacity=256M --innodb-buffer-pool-load-at-startup=OFF --innodb-buffer-pool-dump-at-shutdown=OFF --max-connections=20'
  self.start_service('mysql','exec '+command)
  deadline=time.monotonic()+60
  while time.monotonic()<deadline:
   with socket.socket() as sock:
    if not sock.connect_ex(('127.0.0.1',self.state['pg'])):return
   if self.children['mysql'].poll() is not None:raise RuntimeError('MySQL exited: '+(out/'mysql.log').read_text()[-3000:])
   time.sleep(.2)
  raise RuntimeError('MySQL startup timeout')
 def measured(self,label,action,count,batch=1):
  cold=label.startswith('cold_');warm=not cold
  self.extra['BENCH_WARM_SCAN']='1'
  if cold:self.extra.pop('BENCH_WARM_SCAN',None)
  if cold:
   if engine=='mysql':self.stop_service('mysql');evict(out/'mysql');self.mysql_start()
   elif engine=='postgres':self.pg_stop();evict(out/self.state['pgdata'][7:]);self.pg_start()
   else:self.cold(False)
  before='';after=''
  if engine=='neon':
   gate='gate-'+uuid.uuid4().hex
   self.extra.update(NEON_BENCH_READY='/bench/'+gate+'.ready',NEON_BENCH_GO='/bench/'+gate+'.go')
   command='/bench/pg-client %s %s %d %d %d'%(shlex.quote(self.connection()),action,rows,count,batch)
   child=self.popen(command)
   try:
    deadline=time.monotonic()+180
    while not (out/(gate+'.ready')).exists():
     if child.poll() is not None:raise RuntimeError('Neon gate client exited: '+child.communicate()[1][-2000:])
     if time.monotonic()>deadline:raise RuntimeError('Neon gate timeout')
     time.sleep(.05)
    if cold:
     self.stop_service('pageserver');self.start_pageserver();deadline=time.monotonic()+30
     while True:
      layers=self.api(self.timeline_path()+'/layer')['historic_layers'];resident=[x for x in layers if not x.get('remote')]
      if not resident:break
      if time.monotonic()>deadline:raise RuntimeError('Resident Neon layers at cold gate')
      for x in resident:self.api(self.timeline_path()+'/layer/'+x['layer_file_name'],'DELETE')
      time.sleep(.2)
    before=self.metrics();(out/(gate+'.go')).touch();output,error=child.communicate(timeout=600)
    if child.returncode:raise RuntimeError('Neon client: '+error[-2000:])
    result=json.loads(output);after=self.metrics()
   finally:
    (out/(gate+'.go')).touch();self.extra.pop('NEON_BENCH_READY',None);self.extra.pop('NEON_BENCH_GO',None)
    if child.poll() is None:child.terminate();child.wait(timeout=10)
   result['neon_layer_downloads']=int(metric(after,'pageserver_remote_ondemand_downloaded_layers_total')-metric(before,'pageserver_remote_ondemand_downloaded_layers_total'))
   if cold and result['neon_layer_downloads']<=0:raise RuntimeError('Cold Neon read did not download a layer')
   if warm and result['neon_layer_downloads']!=0:raise RuntimeError('Warm Neon read downloaded a layer')
   self.write('metrics/'+label+'-before.txt',before);self.write('metrics/'+label+'-after.txt',after)
  else:result=self.client(action,rows,count,batch)
  return result

bench=None;started=False;prepared=False
try:
 for name in ['pg','mysql']:
  source=ROOT/'source/scripts/bench-clients'/(name+'_client.c')
  subprocess.check_call(['gcc','-std=c11','-O2','-Wall','-Wextra','-Werror',str(source),'-ldl','-o',str(out/(name+'-client'))]);os.chmod(str(out/(name+'-client')),0o755)
 subprocess.check_call(ctr+['run','--detach','--net-host','--cgroup',group,'--memory-limit',str(4*1024**3),'--mount','type=bind,src='+str(out)+',dst=/bench,options=rbind:rw','--mount','type=bind,src='+str(ROOT/'baseline-assets')+',dst=/assets,options=rbind:ro','granatum-neon-benchmark:20261104',ident,'/bin/sleep','infinity'],stdout=subprocess.DEVNULL)
 started=True
 cg=Path('/sys/fs/cgroup/memory')/ident
 if int((cg/'memory.limit_in_bytes').read_text())!=4*1024**3:raise RuntimeError('Container memory limit mismatch')
 if (cg/'memory.memsw.limit_in_bytes').exists():(cg/'memory.memsw.limit_in_bytes').write_text(str(4*1024**3))
 args=type('Args',(),{'root':str(out)})();bench=ContainerBench(args);bench.extra={}
 if engine=='neon':prepare(bench.private);prepared=True;bench.bootstrap()
 if engine=='mysql':
  bench.run(MYSQL+'/bin/mysqld --no-defaults --initialize-insecure --basedir='+MYSQL+' --datadir=/bench/mysql',timeout=180)
  bench.mysql_start();bench.run('/bench/mysql-client %d bootstrap 1024'%bench.state['pg'])
  status['version']=bench.run(MYSQL+'/bin/mysqld --version').strip()
 else:
  bench.create('neon' if engine=='neon' else 'postgres',rows,round_no)
  status['version']=bench.run('/usr/local/v16/bin/postgres --version').strip()
 status['buffers']=dict(postgres_shared_mib=512,neon_shared_mib=128,neon_file_mib=512,neon_pageserver_mib=512,mysql_pool_mib=1024)
 def record(label,result):
  assert result['validation'] is True
  result.update(engine={'postgres':'PostgreSQL','mysql':'MySQL','neon':'Neon-1'}[engine],stage=label,pass_number=round_no,host='10.132.0.7')
  if label=='load':result['load_wall_seconds']=result['wall_seconds']
  else:
   result['latency']={k:v for k,v in result.items() if k in ['wall_ops_per_second','wall_seconds','count','p50_ms','p95_ms','p99_ms','max_ms','samples_ms']}
   values=sorted(result['samples_ms']);result['latency']['p95_ms']=values[(95*len(values)+99)//100-1]
  with (out/'samples.jsonl').open('a') as f:f.write(json.dumps(result)+'\n')
  print(json.dumps(dict(engine=result['engine'],stage=label,round=round_no,rate=result.get('wall_ops_per_second'),seconds=result['wall_seconds'])),flush=True)
 record('load',bench.client('load',rows))
 if engine=='neon':bench.flush()
 elif engine=='postgres':bench.sql('CHECKPOINT')
 for action,count in [('random',points),('range',ranges)]:
  for temperature in ['cold','warm']:record(temperature+'_'+action,bench.measured(temperature+'_'+action,action,count))
 previous=0
 for batch in [1,10,100]:
  bench.extra['BENCH_PREVIOUS_UPDATES']=str(previous)
  record('write_'+str(batch),bench.measured('write_'+str(batch),'writes',txs,batch));previous+=txs*batch
 status['status']='complete'
except BaseException as error:
 status.update(status='failed',error=str(error));raise
finally:
 try:
  if bench:
   if engine!='mysql':bench.pg_stop()
   bench.close()
  if started:
   stats={name:(cg/name).read_text().strip() for name in ['memory.limit_in_bytes','memory.max_usage_in_bytes','memory.failcnt','memory.stat','cgroup.procs']}
   if int(stats['memory.max_usage_in_bytes'])==0:raise RuntimeError('Empty memory accounting')
   (out/'memory.jsonl').write_text(json.dumps(dict(topology=engine,round=round_no,hosts=[dict(host='10.132.0.7',limit=4*1024**3,stats=stats)]))+'\n')
 finally:
  if started:
   subprocess.call(ctr+['tasks','kill','--signal','SIGKILL',ident],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
   subprocess.call(ctr+['tasks','delete','--force',ident],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
   subprocess.call(ctr+['containers','delete',ident],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
  if prepared:cleanup(bench.private)
  # The status contains no credentials. Keep error text redacted as a precaution.
  data=json.dumps(status)
  for value in secret.values():data=data.replace(value,'[redacted]')
  (out/'status.json').write_text(data);print(data,flush=True)
