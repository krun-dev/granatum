#!/usr/bin/env python3
"""Fresh-cache read sequences and fully warmed working sets, with targeted OS eviction.
No cache is disabled and no machine-wide drop_caches is used.
"""
import argparse
import ctypes
import hashlib
import importlib.util
import json
import mmap
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--root',type=Path,required=True)
p.add_argument('--host',required=True)
p.add_argument('--slot',type=int,required=True)
p.add_argument('--variant',action='append',choices=['main','delta','sqlite'])
p.add_argument('--only-base-range',action='store_true',help='Separate diagnostic; excluded from the formal read matrix')
a=p.parse_args()
secret=json.load(sys.stdin)
def module(name,file):
    spec=importlib.util.spec_from_file_location(name,str(file))
    result=importlib.util.module_from_spec(spec); spec.loader.exec_module(result); return result
Nodes=module('nodes',a.root/'keeper-test-cluster.py').Nodes
clear_compute=module('comparison',a.root/'scripts'/'compare-sqlite.py').clear_compute_page_cache
out=a.root/'reads'/uuid.uuid4().hex[:10]; out.mkdir(parents=True)
env={k:v for k,v in os.environ.items() if not k.lower().endswith('_proxy')}
env.update(S3_ACCESS_KEY_ID=secret['ak'],S3_SECRET_ACCESS_KEY=secret['sk'],
           S3_ENDPOINT=secret['endpoint_lan'],S3_BUCKET=secret['bucket'],
           S3_REGION=secret['region'],S3_VIRTUAL_HOST_STYLE='true',LC_ALL='C',
           GRANATUM_BASE_DISK_CACHE_BYTES=str(1024**3),
           GRANATUM_JOURNAL_DISK_CACHE_BYTES=str(256*1024**2),
           BENCH_CACHE_BYTES=str(128*1024**2),GRANATUM_PAGE_CACHE_RAM_BYTES=str(128*1024**2),
           BENCH_ROWS='65536',BENCH_SAMPLES='1000',
           BENCH_NATIVE_PERSISTENT='true',BENCH_BACKGROUND='true',BENCH_ARCHIVE_INTERVAL_MS='10000',
           BENCH_ROTATE_BYTES=str(64*1024**2),BENCH_RANGE='1000')
launcher=out/'launch'
launcher.write_text("#!/usr/bin/python3\nimport os,sys\nfrom pathlib import Path\n(Path(os.environ['BENCH_MEMORY_CGROUP'])/'cgroup.procs').write_text(str(os.getpid()))\nb=os.environ['BENCH_BINARY']\nos.execv(b,[b]+sys.argv[1:])\n")
launcher.chmod(0o755)

def cold_files(case):
    result=[]
    for file in case.rglob('*'):
        if file.is_file() and file.name.startswith('native.sqlite') and file.stat().st_size:
            fd=os.open(str(file),os.O_RDONLY)
            try:
                os.fsync(fd)
                os.posix_fadvise(fd,0,0,os.POSIX_FADV_DONTNEED)
                length=file.stat().st_size
                mm=mmap.mmap(fd,length,flags=mmap.MAP_PRIVATE,prot=mmap.PROT_READ|mmap.PROT_WRITE)
                address=ctypes.addressof(ctypes.c_char.from_buffer(mm))
                count=(length+4095)//4096; vector=(ctypes.c_ubyte*count)()
                rc=ctypes.CDLL(None).mincore(ctypes.c_void_p(address),ctypes.c_size_t(length),vector)
                if rc: raise RuntimeError('mincore failed')
                resident=sum(v&1 for v in vector); mm.close()
                result.append(dict(file=str(file),pages=count,resident_pages=resident))
                if resident: raise RuntimeError('native cold cache still contains resident pages')
            finally: os.close(fd)
    if not result: raise RuntimeError('native data file missing')
    return result

variants=['main','delta','sqlite']; variants=variants[a.slot:]+variants[:a.slot]
if a.variant: variants=[v for v in variants if v in a.variant]
print(str(out),flush=True)
for variant in variants:
    directory=out/variant; directory.mkdir()
    case=directory/'compute'; nonce=uuid.uuid4().hex
    binary=a.root/('main' if variant=='sqlite' else variant)
    group=Path('/sys/fs/cgroup/memory')/('granatum-page-read-'+nonce);group.mkdir()
    for key in ('memory.limit_in_bytes','memory.memsw.limit_in_bytes'):
        if (group/key).exists(): (group/key).write_text(str(8*1024**3))
    settings=dict(env,BENCH_BINARY=str(binary),BENCH_MEMORY_CGROUP=str(group),
                  BENCH_CLUSTER_ID='page-read-'+nonce,S3_ROOT='dev/benchmark/granatum/page-read-'+nonce)
    nodes=None; backend='native' if variant=='sqlite' else 'granatum'
    def call(action,stage,**options):
        current=dict(settings,**{k:str(v) for k,v in options.items()})
        before=nodes.diagnostic(0,'stats') if nodes else None
        started=time.monotonic()
        with (directory/(stage+'.stderr.log')).open('w') as error:
            result=subprocess.check_output([str(launcher),'benchmark',backend,action,str(case)],env=current,stderr=error,universal_newlines=True,timeout=900)
        data=json.loads(result)
        data.update(host=a.host,variant=variant,stage=stage,binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),process_seconds=time.monotonic()-started,
                    keeper_process_before=before,keeper_process_after=nodes.diagnostic(0,'stats') if nodes else None)
        (directory/(stage+'.json')).write_text(json.dumps(data))
        with (out/'samples.jsonl').open('a') as f:f.write(json.dumps(data)+'\n')
        if 'latency' in data: print('{} {} {:.1f} QPS, first {:.3f} ms'.format(variant,stage,data['latency']['wall_ops_per_second'],data['latency']['samples_ms'][0]),flush=True)
        return data
    try:
        if variant!='sqlite':
            nodes=Nodes(str(launcher),directory/'keepers',1,settings['BENCH_CLUSTER_ID'],settings)
            settings['BENCH_KEEPER_SEEDS']=json.dumps(nodes.endpoints)
        call('init','load')
        call('writes','updates',BENCH_SAMPLES=4096,BENCH_BATCH=1)
        call('archive','archive')
        layouts=['local'] if variant=='sqlite' else (['base'] if a.only_base_range else ['journal','base'])
        for layout in layouts:
            if layout=='base':
                call('compact','compact');call('archive','after-compact-archive')
            for action,samples in [('random',1000),('range',50)]:
                if a.only_base_range and action!='range':continue
                stage=layout+'-'+action
                if nodes:
                    nodes.stop();nodes.clear_object_cache();clear_compute(out,case);nodes.start(False)
                    settings['BENCH_KEEPER_SEEDS']=json.dumps(nodes.endpoints)
                else:
                    (directory/(stage+'-eviction.json')).write_text(json.dumps(cold_files(case)))
                call(action,stage+'-cold',BENCH_SAMPLES=samples,BENCH_WARM_SCAN='false')
                call(action,stage+'-warm',BENCH_SAMPLES=1000000 if action=='random' else 20000,BENCH_WARM_SCAN='true')
    finally:
        if nodes:nodes.close()
        memory={k:(group/k).read_text() for k in ('memory.limit_in_bytes','memory.max_usage_in_bytes','memory.failcnt','memory.oom_control','cgroup.procs')}
        (directory/'memory.json').write_text(json.dumps(memory))
        if memory['cgroup.procs'].strip():raise RuntimeError('read group has live processes')
        group.rmdir()
        if int(memory['memory.failcnt']):raise RuntimeError('read memory limit reached')
(out/'complete.json').write_text(json.dumps(dict(host=a.host,rows=65536,cache_bytes=128*1024**2,keeper_cache_bytes=1024**3,aggregate_memory_bytes=8*1024**3,diagnostic=a.only_base_range,variants=variants)))
