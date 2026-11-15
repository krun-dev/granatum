#!/usr/bin/env python3
"""Serial paired single-node cases; run this independently on each NVMe host.
Credentials are read only from stdin. Both binaries use the same benchmark code.
"""
import argparse
import hashlib
import importlib.util
import json
import os
import signal
from pathlib import Path
import subprocess
import sys
import threading
import time
import uuid

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--root', type=Path, required=True)
p.add_argument('--host', required=True)
p.add_argument('--slot', type=int, required=True)
p.add_argument('--seconds', type=int, default=60)
p.add_argument('--warm-seconds', type=int, default=5, help='diagnostic warmup override; formal trials use 5')
p.add_argument('--smoke', action='store_true')
p.add_argument('--perf', action='store_true', help='record CPU stacks; diagnostic only')
p.add_argument('--sync-trace', action='store_true', help='record fsync/fdatasync syscalls; diagnostic only')
p.add_argument('--file-trace', action='store_true', help='observe atomic local file replacements; diagnostic only')
p.add_argument('--snapshot-logs', type=int, help='diagnostic only: override local Raft snapshot cadence')
p.add_argument('--commit-trace', action='store_true', help='capture bounded per-commit diagnostic spans')
p.add_argument('--cache-mib', type=int, default=128, help='Compute shared cache; nondefault runs are diagnostic')
p.add_argument('--memory-gib', type=int, default=8, help='Aggregate cgroup limit; nondefault runs are diagnostic')
p.add_argument('--case', action='append')
p.add_argument('--variant', action='append', choices=['main','delta','sqlite'])
a = p.parse_args()
if a.perf and a.sync_trace: p.error('choose one profiler per diagnostic run')
if a.warm_seconds < 0: p.error('--warm-seconds must be nonnegative')
if a.cache_mib <= 0: p.error('--cache-mib must be positive')
if a.memory_gib <= 0: p.error('--memory-gib must be positive')
secret = json.load(sys.stdin)
spec = importlib.util.spec_from_file_location('keeper_nodes', str(a.root/'keeper-test-cluster.py'))
nodes_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(nodes_module)
out = a.root/('smoke-' if a.smoke else 'paired-')/uuid.uuid4().hex[:10]
out.mkdir(parents=True)
env = {k:v for k,v in os.environ.items() if not k.lower().endswith('_proxy')}
env.update(S3_ACCESS_KEY_ID=secret['ak'], S3_SECRET_ACCESS_KEY=secret['sk'],
           S3_ENDPOINT=secret['endpoint_lan'], S3_BUCKET=secret['bucket'],
           S3_REGION=secret['region'], S3_VIRTUAL_HOST_STYLE='true', LC_ALL='C',
           GRANATUM_BASE_DISK_CACHE_BYTES=str(1024**3),
           GRANATUM_JOURNAL_DISK_CACHE_BYTES=str(256*1024**2),
           GRANATUM_JOURNAL_BACKLOG_BYTES=str(128*1024**2),
           GRANATUM_ARCHIVE_BATCH_BYTES=str(64*1024**2),
           GRANATUM_KEEPER_RPC_MAX_CONNECTIONS='512',
           BENCH_CACHE_BYTES=str(a.cache_mib*1024**2), BENCH_REGIONS='1',
           BENCH_BACKGROUND='true', BENCH_ARCHIVE_INTERVAL_MS='10000',
           BENCH_WARM_SECONDS='1' if a.smoke else str(a.warm_seconds),
           BENCH_SECONDS='2' if a.smoke else str(a.seconds))
if a.commit_trace:
    env['GRANATUM_BENCH_COMMIT_TRACE']='1'
    env['GRANATUM_BENCH_COMMIT_TRACE_EVENTS']='1048576'
if a.snapshot_logs is not None:
    if a.snapshot_logs <= 0: p.error('--snapshot-logs must be positive')
    env['GRANATUM_RAFT_SNAPSHOT_LOGS']=str(a.snapshot_logs)
cases = [('counter-b%d-w%d'%(b,w), dict(rows=1024, batch=b, writers=w, blob_bytes=1024, mutation='counter'))
         for b in (1,10,100,1000) for w in (1,32)]
cases += [('%s-%dk-w%d'%(m,size//1024,w), dict(rows=32, batch=1, writers=w, blob_bytes=size, mutation=m))
          for m in ('partial','replace','compressible') for size in (65536,1048576) for w in (1,8)]
if a.case:
    cases = [(n,c) for n,c in cases if n in a.case]
if not cases: raise RuntimeError('no selected cases')
builds = {n: hashlib.sha256((a.root/n).read_bytes()).hexdigest() for n in ('main','delta')}
metadata = dict(host=a.host, slot=a.slot, builds=builds, cases=cases, cache_bytes=a.cache_mib*1024**2,
                keeper_cache_bytes=1024**3, sqlite_synchronous='FULL', replicas=1,
                aggregate_memory_bytes=a.memory_gib*1024**3,
                variants=a.variant or ['main','delta','sqlite'], commit_trace=a.commit_trace,
                perf=a.perf, sync_trace=a.sync_trace, file_trace=a.file_trace, snapshot_logs=a.snapshot_logs, endpoint='internal TOS', seconds=env['BENCH_SECONDS'], warm_seconds=env['BENCH_WARM_SECONDS'], status='running')
(out/'run.json').write_text(json.dumps(metadata,indent=2))
launcher = out/'launch'
launcher.write_text('''#!/usr/bin/python3
import os, sys
from pathlib import Path
group = os.environ.get('BENCH_MEMORY_CGROUP')
if group: (Path(group)/'cgroup.procs').write_text(str(os.getpid()))
binary = os.environ['BENCH_BINARY']
os.execv(binary,[binary]+sys.argv[1:])
''')
launcher.chmod(0o755)
print(str(out), flush=True)

def monitor(stop, path, nodes, process, group):
    with path.open('w') as stream:
        while not stop.wait(1):
            sample = dict(time=time.monotonic())
            try:
                sample['cgroup'] = {k:int((group/k).read_text()) for k in ('memory.usage_in_bytes','memory.max_usage_in_bytes','memory.failcnt')}
                for name,pid in [('compute',process.pid)]+([('keeper',nodes.children[0].pid)] if nodes else []):
                    d = Path('/proc')/str(pid)
                    sample[name] = dict(status=(d/'status').read_text(), io=(d/'io').read_text(), stat=(d/'stat').read_text())
                if nodes:
                    stat = nodes.diagnostic(0,'stats',timeout=4)
                    sample['stats'] = {k:stat[k] for k in ('journal','journal_local_bytes','state_memory_bytes','process_usage','archiver','s3_http','archive_reads') if k in stat}
                stream.write(json.dumps(sample)+'\n'); stream.flush()
            except (OSError, RuntimeError, subprocess.TimeoutExpired):
                pass

def run(name, workload, variant):
    directory = out/(name+'-'+variant)
    directory.mkdir()
    binary = str(a.root/('main' if variant=='sqlite' else variant))
    backend = 'native' if variant=='sqlite' else 'granatum'
    nonce = uuid.uuid4().hex
    settings = dict(env, BENCH_CLUSTER_ID='snapshot-log-'+nonce,
                    S3_ROOT='dev/benchmark/granatum/snapshot-log-'+nonce)
    group = Path('/sys/fs/cgroup/memory')/('granatum-snapshot-log-'+nonce)
    group.mkdir()
    (group/'memory.limit_in_bytes').write_text(str(metadata['aggregate_memory_bytes']))
    if (group/'memory.memsw.limit_in_bytes').exists():
        (group/'memory.memsw.limit_in_bytes').write_text(str(metadata['aggregate_memory_bytes']))
    settings.update(BENCH_BINARY=binary, BENCH_MEMORY_CGROUP=str(group))
    if a.commit_trace: settings['GRANATUM_BENCH_COMMIT_TRACE_FILE']=str(directory/'trace.json')
    settings.update({'BENCH_'+k.upper():str(v) for k,v in workload.items()})
    nodes, process, thread = None, None, None
    stop = threading.Event()
    profiles = []
    profile_logs = []
    file_observer = None
    try:
        if variant != 'sqlite':
            nodes = nodes_module.Nodes(str(launcher),directory/'keepers',1,settings['BENCH_CLUSTER_ID'],settings)
            settings['BENCH_KEEPER_SEEDS']=json.dumps(nodes.endpoints)
            if a.file_trace:
                log=(directory/'file-events.log').open('w'); profile_logs.append(log)
                file_observer = subprocess.Popen([sys.executable,str(a.root/'file_events.py'),str(directory/'keepers/node-1/keeper/regions/1'),str(directory/'file-events.jsonl')],stdout=log,stderr=log)
                profiles.append(file_observer)
        with (directory/'stdout.json').open('w') as stdout, (directory/'stderr.log').open('w') as stderr:
            process = subprocess.Popen([str(launcher),'benchmark',backend,'multidb',str(directory/'compute')], env=settings,stdout=stdout,stderr=stderr)
            if a.perf or a.sync_trace:
                for label,pid in [('compute',process.pid)]+([('keeper',nodes.children[0].pid)] if nodes else []):
                    log=(directory/(label+'-perf.log')).open('w'); profile_logs.append(log)
                    events = ['-e','syscalls:sys_enter_fsync','-e','syscalls:sys_exit_fsync','-e','syscalls:sys_enter_fdatasync','-e','syscalls:sys_exit_fdatasync'] if a.sync_trace else ['-F','199','-e','cpu-clock:u','--call-graph','dwarf,16384']
                    profiles.append(subprocess.Popen(['perf','record','--clockid','mono',*events,'-p',str(pid),'-o',str(directory/(label+'.perf'))],stdout=log,stderr=log))
            thread = threading.Thread(target=monitor,args=(stop,directory/'series.jsonl',nodes,process,group),daemon=True)
            thread.start()
            if process.wait(timeout=1800):
                raise RuntimeError('benchmark failed: '+str(directory/'stderr.log'))
        if nodes and a.commit_trace:
            dump=nodes.diagnostic(0,'commit-trace-file',timeout=60)
            assert dump['path']==str(directory/'trace.json')
        result = json.loads((directory/'stdout.json').read_text())
        if a.commit_trace and variant != 'sqlite':
            (directory/'compute-trace.json').write_text(json.dumps(result.pop('commit_trace')))
        else:
            result.pop('commit_trace',None)
        assert result['validation'] and result['batch']==workload['batch']
        assert result['blob_bytes']==workload['blob_bytes'] and result['mutation']==workload['mutation']
        result.update(case=name,variant=variant,host=a.host,path=str(directory),binary_sha256=builds['main' if variant=='sqlite' else variant])
        with (out/'samples.jsonl').open('a') as f: f.write(json.dumps(result)+'\n')
        print('{} {} {:.1f} TPS p99 {:.3f} p999 {:.3f}'.format(name,variant,result['tps'],result['latency_ms']['p99'],result['latency_ms']['p999']),flush=True)
    finally:
        stop.set()
        for profile in profiles:
            if profile.poll() is None: profile.send_signal(signal.SIGINT)
            profile.wait(timeout=30)
        for log in profile_logs: log.close()
        if thread: thread.join(timeout=6)
        if process and process.poll() is None:
            process.terminate()
            try: process.wait(timeout=10)
            except subprocess.TimeoutExpired: process.kill(); process.wait()
        if nodes: nodes.close()
        memory = {k:(group/k).read_text() for k in ('memory.limit_in_bytes','memory.max_usage_in_bytes','memory.failcnt','memory.stat','memory.oom_control','cgroup.procs')}
        (directory/'memory.json').write_text(json.dumps(memory,indent=2))
        if memory['cgroup.procs'].strip(): raise RuntimeError('owned memory group still has live processes')
        group.rmdir()
        if int(memory['memory.failcnt']) != 0: raise RuntimeError('memory limit was reached; result is not an unrestricted throughput comparison')
        if file_observer and file_observer.returncode != 0:
            raise RuntimeError('file observer failed; inspect '+str(directory/'file-events.log'))

try:
    for i,(name,workload) in enumerate(cases):
        variants = ['main','delta','sqlite']
        shift = (i+a.slot)%3
        for variant in variants[shift:]+variants[:shift]:
            if a.variant and variant not in a.variant: continue
            run(name,workload,variant)
    metadata['status']='complete'
except BaseException as error:
    metadata.update(status='failed',error=str(error))
    raise
finally:
    (out/'run.json').write_text(json.dumps(metadata,indent=2))
