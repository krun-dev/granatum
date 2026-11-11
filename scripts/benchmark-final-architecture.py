#!/usr/bin/env python3
"""Equal aggregate cgroup memory; independent cold/warm stages; five paired rounds.
Runs only in the task-owned Linux benchmark fixture. Credentials stay in env.
The binary launcher must join BENCH_CGROUP before exec, on every host.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import fcntl
import shutil

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--harness', required=True)
p.add_argument('--binary', required=True)
p.add_argument('--binary-artifact', required=True)
p.add_argument('--source', required=True)
p.add_argument('--out', type=Path, required=True)
p.add_argument('--smoke', action='store_true')
p.add_argument('--core-only', action='store_true', help='Read/write host calibration without mixed stages')
p.add_argument('--rounds', type=int, default=5)
p.add_argument('--seconds', type=int, default=60)
p.add_argument('--rows', type=int, default=262144)
p.add_argument('--topologies', nargs='+', choices=['sqlite','single','three'], default=['sqlite','single','three'])
p.add_argument('--host', choices=['10.132.0.5','10.132.0.6','10.132.0.7'], default='10.132.0.5')
p.add_argument('--first-round', type=int, default=1)
a = p.parse_args()
sys.path.insert(0, a.harness)
import runner
from keeper_nodes import Nodes
from storage import prepare, cleanup, client
spec = importlib.util.spec_from_file_location('remote_nodes', str(Path(__file__).with_name('performance-remote-cluster.py')))
remote = importlib.util.module_from_spec(spec)
spec.loader.exec_module(remote)
RemoteNodes = remote.remote_nodes_type(Nodes)
RemoteNodes.hosts = ['10.132.0.5', '10.132.0.6', '10.132.0.7']
RemoteNodes.ssh_user = 'root'
RemoteNodes.keeper_port = 29761
runner.ROOT = a.out.resolve()
runner.ROOT.mkdir(parents=True, exist_ok=False)
runner.BINARY = str(Path(a.binary).resolve())
os.umask(0o077)
signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
SSH = ['ssh','-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','UserKnownHostsFile=/root/granatum-bench-20261105-3host/known_hosts']


def host_code(host, code):
    if host == a.host:
        return subprocess.check_output([sys.executable,'-c',code], universal_newlines=True).strip()
    return subprocess.check_output(SSH+['root@'+host,'python3','-c',__import__('shlex').quote(code)], universal_newlines=True).strip()


class Matrix(runner.Matrix):
    warm = False
    topology = 'sqlite'
    extra = {}
    groups = []

    def granatum_env(self, case):
        env = super().granatum_env(case)
        env.setdefault('GRANATUM_BASE_DISK_CACHE_BYTES', '1073741824')
        env.update(BENCH_CACHE_BYTES=str(512*1024**2), GRANATUM_PAGE_CACHE_RAM_BYTES=str(512*1024**2),
                   BENCH_WARM_SCAN=str(self.warm).lower(), BENCH_ARCHIVE_INTERVAL_MS='1000',
                   GRANATUM_ARCHIVE_INTERVAL_MS='1000', BENCH_CGROUP=self.group,
                   BENCH_SEED=str(0xf6371aab6c92041d ^ self.round_no),
                   GRANATUM_COMPUTE_MMAP_BYTES='0',
                   S3_ROOT=self.private['prefix']+'/'+case.parent.name)
        env.update(self.extra)
        return env

    def sqlite_call(self, *args, **kwargs):
        before = self.keeper_stats() if self.nodes else None
        result = super().sqlite_call(*args, **kwargs)
        if self.nodes:
            after = self.keeper_stats()
            result['s3_http_total'] = {key:value-before['s3_http'].get(key,0)
                                      for key,value in after['s3_http'].items()}
        return result

    def keeper_stats(self):
        stats = [json.loads(self.nodes.admin(i, {'benchmark': {'operation': 'stats'}})['benchmark']) for i in range(self.nodes.count)]
        # Read routing may land on any Keeper; sum physical source counters.
        first = stats[0]
        for field in ('range_bytes', 'base_range_requests'):
            first['archive_reads'][field] = sum(s['archive_reads'][field] for s in stats)
        first['archive_reads']['fast_cache']['active'] = sum(s['archive_reads'].get('fast_cache',{}).get('active',0) for s in stats)
        for key in list(first['s3_http']):
            first['s3_http'][key] = sum(s['s3_http'].get(key,0) for s in stats)
        return first

    def cgroups(self, topology, round_no):
        self.group = '/sys/fs/cgroup/memory/granatum-final-'+self.private['run_id']+'-'+str(round_no)+'-'+topology
        self.groups = []
        limits = [4*1024**3] if topology != 'three' else [2*1024**3,1024**3,1024**3]
        for host, limit in zip(RemoteNodes.hosts if topology=='three' else [a.host], limits):
            code = "from pathlib import Path; p=Path(%r); p.mkdir(); (p/'memory.limit_in_bytes').write_text(%r); (p/'memory.memsw.limit_in_bytes').write_text(%r) if (p/'memory.memsw.limit_in_bytes').exists() else None; print((p/'memory.limit_in_bytes').read_text())" % (self.group,str(limit),str(limit))
            actual = int(host_code(host,code))
            if actual != limit: raise RuntimeError('cgroup limit not applied')
            self.groups.append((host,limit))

    def close_groups(self, topology, round_no):
        usage = []
        oom_kills = 0
        for host, limit in self.groups:
            code = "from pathlib import Path; import json; p=Path(%r); print(json.dumps({k:(p/k).read_text().strip() for k in ['memory.limit_in_bytes','memory.max_usage_in_bytes','memory.failcnt','memory.memsw.failcnt','memory.oom_control','memory.stat','cgroup.procs'] if (p/k).exists()}))" % self.group
            stat = json.loads(host_code(host,code))
            usage.append(dict(host=host,limit=limit,stats=stat))
            oom = dict(line.split() for line in stat.get('memory.oom_control','').splitlines())
            oom_kills += int(oom.get('oom_kill',0))
            if stat['cgroup.procs']: raise RuntimeError('owned cgroup still contains live processes')
            if int(stat['memory.max_usage_in_bytes']) == 0:
                raise RuntimeError('binary launcher did not attach to the memory cgroup')
            host_code(host,"from pathlib import Path; Path(%r).rmdir()" % self.group)
        with (self.directory/'memory.jsonl').open('a') as f:
            f.write(json.dumps(dict(topology=topology,round=round_no,hosts=usage))+'\n')
        self.groups=[]
        if oom_kills: raise RuntimeError('owned cgroups recorded %d OOM kills'%oom_kills)

    def clear_compute(self, case):
        found = 0
        for limits in case.rglob('LIMITS'):
            directory = limits.parent
            directory.resolve().relative_to(self.directory.resolve())
            if any(x.is_symlink() for x in directory.rglob('*')): raise RuntimeError('symlink cache')
            with (directory/'CONTROL').open('r+b') as lock:
                fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
                for owner in (directory/'owners').iterdir():
                    with owner.open('r+b') as owner_lock: fcntl.flock(owner_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
                for extent in (directory/'extents').iterdir():
                    if not re.fullmatch(r'[0-9a-f]{32}-[0-9a-f]{8}-[0-9a-f]{16}\.(data|proof|part)',extent.name): raise RuntimeError('unknown cache entry')
                    with extent.open('r+b') as extent_lock:
                        fcntl.flock(extent_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
                        extent.unlink()
            found += 1
        if not found: raise RuntimeError('cold cache was not found')

    def one(self, topology, round_no):
        self.topology=topology
        self.round_no=round_no
        self.cgroups(topology,round_no)
        engine='sqlite' if topology=='sqlite' else 'granatum'
        label=dict(sqlite='SQLite',single='Granatum-1',three='Granatum-3')[topology]
        case=self.directory/('run-%s-%d'%(topology,round_no))/'compute'
        case.parent.mkdir()
        self.warm=False
        self.extra={}
        def record(stage,result):
            result['topology']=topology
            self.record(label,stage,round_no,result)
        try:
            if engine=='granatum':
                node_type=RemoteNodes if topology=='three' else Nodes
                self.nodes=node_type(runner.BINARY,case.parent/'keepers',3 if topology=='three' else 1,'sql-unified-'+self.directory.name,self.granatum_env(case))
            record('load',self.sqlite_call(engine,'init',case))
            if self.nodes: self.sqlite_call(engine,'random',case,1)
            record('archive',self.sqlite_call(engine,'archive',case))
            if self.nodes: record('compact',self.sqlite_call(engine,'compact',case))
            for action,count in [('random',self.status['points']),('range',self.status['ranges'])]:
                self.warm=False
                if self.nodes:
                    self.nodes.stop()
                    self.clear_compute(case)
                    if self.nodes.remote: self.nodes.clear_object_cache()
                    else:
                        for name in ('object-cache-v1','base-fast-cache-v1'):
                            cache=self.nodes.root/'node-1'/name
                            if cache.exists(): shutil.rmtree(str(cache))
                    self.nodes.start(False)
                else: self.advisory_evict([case], 'cold '+action)
                result=self.sqlite_call(engine,action,case,count)
                if self.nodes and result['keeper_base_requests_total']<=0: raise RuntimeError('cold read did not reach object storage')
                record('cold_'+action,result)
                self.warm=True
                result=self.sqlite_call(engine,action,case,count)
                if self.nodes and result['measured_after']['page_rpc_calls']!=result['measured_before']['page_rpc_calls']: raise RuntimeError('warm read used RPC')
                record('warm_'+action,result)
            if self.nodes: self.nodes.restart(True)
            self.warm=True
            for batch in (1,10,100):
                variants = [True,False] if engine=='granatum' else [True]
                if round_no%2==0: variants.reverse()
                for enabled in variants:
                    self.extra={'BENCH_COMMIT_CACHE':str(enabled).lower()}
                    record(('write_' if enabled else 'admission_off_write_')+str(batch),self.sqlite_call(engine,'writes',case,self.status['transactions_per_batch'],batch))
            if a.core_only: return
            for pct in (1,10,100):
                self.extra=dict(BENCH_SECONDS=str(1 if a.smoke else a.seconds),BENCH_WRITE_PCT='10',BENCH_HOT_ROWS=str(max(1,self.rows*pct//100)))
                record('mixed_hot_'+str(pct),self.sqlite_call(engine,'mixed',case,20 if a.smoke else 1000,1))
            self.extra=dict(BENCH_SECONDS=str(2 if a.smoke else a.seconds),BENCH_LONG_READER_SECONDS=str(1 if a.smoke else 10),BENCH_WRITE_PCT='10',BENCH_HOT_ROWS='1')
            result=self.sqlite_call(engine,'mixed',case,20 if a.smoke else 1000,1)
            if not result['long_reader_cycles']: raise RuntimeError('long reader did not complete a snapshot cycle')
            record('long_reader',result)
        finally:
            if self.nodes: self.nodes.close();self.nodes=None
            self.close_groups(topology,round_no)

    def execute(self):
        try:
            for round_no in range(a.first_round,a.first_round+(1 if a.smoke else a.rounds)):
                order=['sqlite','single','three'] if round_no%2 else ['three','single','sqlite']
                for topology in order:
                    if topology in a.topologies: self.one(topology,round_no)
            self.status['status']='complete'
        except BaseException as e:
            self.status.update(status='failed',error=self.redact(str(e)))
            raise
        finally: self.save()

m=Matrix(a.smoke,a.topologies,a.rows,True,a.binary_artifact,a.source,
         dict(disk_bytes=512*1024**2,window_bytes=8*1024**2,gets_per_second=32))
m.status.update(protocol='final-architecture-v1',core_only=a.core_only,aggregate_memory_bytes=4*1024**3,
    compute_ram_bytes=512*1024**2,compute_l2_bytes=512*1024**2,sqlite_pager_bytes=2000*1024,
    rounds=1 if a.smoke else a.rounds,mixed_seconds=a.seconds,
    topology_hosts=RemoteNodes.hosts if 'three' in a.topologies else [a.host],first_round=a.first_round,
    cold_method='owned caches removed; per-file fadvise for SQLite',
    warm_method='full scan plus cache drain in measured process, excluded from SQL time')
prepared=False
try:
    prepare(m.private);prepared=True
    m.execute()
finally:
    if m.nodes: m.nodes.close()
    if prepared:
        cleanup(m.private)
        if client(m.private).list_objects_v2(Bucket=m.private['bucket'],Prefix=m.private['prefix']+'/',MaxKeys=1).get('KeyCount',0): raise RuntimeError('S3 cleanup incomplete')
        m.status['object_cleanup']='verified empty'
    m.save()
