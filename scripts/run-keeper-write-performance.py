#!/usr/bin/env python3
"""Focused 64 MiB/1000-commit comparison with an explicit cross-host leader placement."""
import argparse
import datetime
import getpass
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import time
import uuid


def load_module(path,name):
    spec=importlib.util.spec_from_file_location(name,path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary',type=Path,required=True)
    p.add_argument('--workdir',type=Path,required=True)
    p.add_argument('--bucket',required=True)
    p.add_argument('--hosts',nargs=3,required=True,help='the first host bootstraps the initial leader')
    p.add_argument('--rows',type=int,default=65536)
    p.add_argument('--repeats',type=int,default=3)
    p.add_argument('--start-repeat',type=int,default=0)
    p.add_argument('--keeper-port',type=int,default=31080)
    a=p.parse_args()
    if a.rows<1024 or a.repeats<1 or a.start_repeat<0:p.error('invalid size/repeat')
    os.umask(0o077)
    ak=os.environ.get('S3_ACCESS_KEY_ID') or getpass.getpass('S3 access key (hidden): ')
    sk=os.environ.get('S3_SECRET_ACCESS_KEY') or getpass.getpass('S3 secret key (hidden): ')
    if not ak or not sk:p.error('credentials required')
    run_id='run-'+datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ-')+uuid.uuid4().hex
    root=a.workdir/run_id;root.mkdir(parents=True)
    env=dict(os.environ)
    for key in list(env):
        if key.lower().endswith('_proxy') or key.startswith('BENCH_') or key=='GRANATUM_UNSAFE_LOCAL_NO_S3':env.pop(key)
    env.update(S3_ENDPOINT='https://tos-s3-cn-beijing.ivolces.com',S3_REGION='cn-beijing',S3_BUCKET=a.bucket,S3_ROOT='dev/sqlite/perf/'+run_id,S3_ACCESS_KEY_ID=ak,S3_SECRET_ACCESS_KEY=sk,S3_VIRTUAL_HOST_STYLE='true',GRANATUM_ARCHIVE_INTERVAL_MS='0',GRANATUM_COMPACTION_INTERVAL_MS='0')
    meta=dict(run_id=run_id,endpoint=env['S3_ENDPOINT'],bucket=a.bucket,s3_root=env['S3_ROOT'],status='running',rows=[a.rows],repeats=a.repeats,repeat_start=a.start_repeat,keeper_hosts=a.hosts,same_host=False,topologies=['three'],clock_ticks_per_second=os.sysconf('SC_CLK_TCK'),synchronous='FULL',os_page_cache='not flushed',scenario='focused load, hot reads and single-row commits')
    metadata=root/'run.json';metadata.write_text(json.dumps(meta,indent=2))
    scripts=Path(__file__).resolve().parent
    base=load_module(scripts/'run-raft-performance.py','write_benchmark_base')
    remote=load_module(scripts/'performance-remote-cluster.py','write_benchmark_remote')
    cls=remote.remote_nodes_type(base.Nodes);cls.hosts=a.hosts;cls.keeper_port=a.keeper_port;cls.ssh_user='root'
    binary=str(a.binary.resolve());nodes=None
    try:
        started=time.monotonic()
        probe=subprocess.run([binary,'benchmark','native','preflight',str(root/'probe')],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=120)
        if probe.returncode:raise RuntimeError(probe.stderr.replace(ak,'[redacted]').replace(sk,'[redacted]')[-1500:])
        sample=json.loads(probe.stdout)
        sample.update(topology='native',stage='protocol_preflight',rows=1,repeat=0,profiled=False,process_wall_seconds=time.monotonic()-started)
        (root/'samples.jsonl').write_text(json.dumps(sample)+'\n')
        for repeat in range(a.start_repeat,a.start_repeat+a.repeats):
            case=root/str(repeat)/'compute'
            run_env=dict(env,S3_ROOT=env['S3_ROOT']+'/'+str(repeat),BENCH_CLUSTER_ID=run_id+'-'+str(repeat),BENCH_ROWS=str(a.rows),BENCH_ROTATE_BYTES='1048576',BENCH_BACKGROUND='false',BENCH_NATIVE_PERSISTENT='true')
            nodes=cls(binary,case.parent/'keepers',3,run_env['BENCH_CLUSTER_ID'],run_env)
            run_env['BENCH_KEEPER_SEEDS']=json.dumps(nodes.endpoints)
            for stage,action,count in [('load','init',500),('hot','hot',10000),('write_batch_1','writes',1000)]:
                current=dict(run_env,BENCH_SAMPLES=str(count),BENCH_BATCH='1')
                started=time.monotonic()
                result=subprocess.run([binary,'benchmark','granatum',action,str(case)],env=current,stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=600)
                if result.returncode:raise RuntimeError(result.stderr.replace(ak,'[redacted]').replace(sk,'[redacted]')[-1500:])
                sample=json.loads(result.stdout)
                sample.update(topology='three',stage=stage,rows=a.rows,repeat=repeat,profiled=False,process_wall_seconds=time.monotonic()-started,keeper_restart_seconds=0,sampled_group_peak_rss_kib=None,group_rss_scope='unavailable across hosts')
                with (root/'samples.jsonl').open('a') as out:out.write(json.dumps(sample)+'\n')
                print(json.dumps(dict(finished=stage,repeat=repeat,p50_ms=sample.get('latency',{}).get('p50_ms'))),flush=True)
            nodes.close();nodes=None
        meta['status']='complete'
    except Exception as error:
        meta.update(status='failed',error=str(error).replace(ak,'[redacted]').replace(sk,'[redacted]'));raise
    finally:
        if nodes:nodes.close()
        meta['finished_utc']=datetime.datetime.now(datetime.timezone.utc).isoformat()
        metadata.write_text(json.dumps(meta,indent=2)+'\n')


if __name__=='__main__':main()
