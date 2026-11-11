#!/usr/bin/env python3
"""One isolated Linux SQLite/Granatum matrix using database-benchmarks' workload.

Credentials come from its existing S3/AWS environment contract. Requires the
pinned database-benchmarks harness; never changes global OS caches or services.
"""
import argparse
import datetime
import json
import fcntl
import re
import os
from pathlib import Path
import shutil
import signal
import sys
import time

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--harness', type=Path, required=True)
p.add_argument('--binary', type=Path, required=True)
p.add_argument('--binary-artifact', type=Path, required=True)
p.add_argument('--source', required=True)
p.add_argument('--out', type=Path, required=True)
p.add_argument('--smoke', action='store_true')
a = p.parse_args()
sys.path.insert(0, str(a.harness.resolve()))
import runner
from keeper_nodes import Nodes
from storage import prepare, cleanup, client

runner.ROOT = a.out.resolve()
runner.ROOT.mkdir(parents=True, exist_ok=False)
runner.BINARY = str(a.binary.resolve())
os.umask(0o077)
signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))


class ReadWriteMatrix(runner.Matrix):
    warm = False

    def granatum_env(self, case):
        env = super().granatum_env(case)
        env.setdefault('GRANATUM_BASE_DISK_CACHE_BYTES', '1073741824')
        env.update(BENCH_CACHE_BYTES=str(512*1024**2),
                   GRANATUM_PAGE_CACHE_RAM_BYTES=str(512*1024**2),
                   BENCH_WARM_SCAN=str(self.warm).lower(),
                   BENCH_ARCHIVE_INTERVAL_MS='1000', GRANATUM_ARCHIVE_INTERVAL_MS='1000')
        return env

    def clear_compute_cache(self, case):
        # All Compute invocations have exited; only this new run's known cache
        # files may be removed. Keeper authoritative state is never removed.
        cleared = []
        for limits in case.rglob('LIMITS'):
            directory = limits.parent
            directory.resolve().relative_to(self.directory.resolve())
            if any(x.is_symlink() for x in [directory] + list(directory.parents)):
                raise RuntimeError('symlink in owned node cache')
            if {x.name for x in directory.iterdir()} != {'CONTROL', 'LIMITS', 'owners', 'extents'}:
                raise RuntimeError('unknown entry in disposable node cache')
            if any(x.is_symlink() for x in directory.rglob('*')):
                raise RuntimeError('symlink inside disposable node cache')
            config = json.loads(limits.read_text())
            if config['page_size'] != 4096:
                raise RuntimeError('unexpected cache page size')
            with (directory/'CONTROL').open('r+b') as control:
                fcntl.flock(control, fcntl.LOCK_EX | fcntl.LOCK_NB)
                for owner in (directory/'owners').iterdir():
                    if not re.fullmatch(r'[0-9]+-[0-9]+-[0-9]+\.owner', owner.name):
                        raise RuntimeError('unknown node cache owner')
                    with owner.open('r+b') as lock:
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                for extent in (directory/'extents').iterdir():
                    if not re.fullmatch(r'[0-9a-f]{32}-[0-9a-f]{8}-[0-9a-f]{16}\.(data|proof|part)', extent.name):
                        raise RuntimeError('unknown sealed extent')
                    with extent.open('r+b') as lock:
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        extent.unlink()
            cleared.append(str(directory.relative_to(self.directory)))
        if not cleared:
            raise RuntimeError('cold run found no node cache; cache clearing was not verified')
        with (self.directory / 'cache-preparation.jsonl').open('a') as f:
            f.write(json.dumps(dict(method='clear owned Compute candidate files', directories=cleared))+'\n')

    def run_sqlite_family(self, engine):
        case = self.directory / engine / 'compute'
        case.parent.mkdir()
        if engine == 'granatum':
            self.nodes = Nodes(runner.BINARY, case.parent/'keepers', 1,
                               'sql-unified-'+self.directory.name, self.granatum_env(case))
        try:
            self.record(engine, 'load', 0, self.sqlite_call(engine, 'init', case))
            if self.nodes:
                # Force the completed seed WAL into stable MAIN and reset before
                # clearing caches, so cold startup cannot re-admit the seed WAL.
                self.sqlite_call(engine, 'random', case, 1)
            self.record(engine, 'archive', 0, self.sqlite_call(engine, 'archive', case))
            if self.nodes:
                self.record(engine, 'compact', 0, self.sqlite_call(engine, 'compact', case))
            for action, count in [('random', self.status['points']), ('range', self.status['ranges'])]:
                self.warm = False
                if self.nodes:
                    self.nodes.stop()
                    self.clear_compute_cache(case)
                    for name in ('object-cache-v1', 'base-fast-cache-v1', 'journal-cache-v1'):
                        cache = self.nodes.root/'node-1'/name
                        if cache.exists(): shutil.rmtree(str(cache))
                    self.nodes.start(False)
                else:
                    self.advisory_evict([case], engine+' cold '+action)
                result = self.sqlite_call(engine, action, case, count)
                result['temperature'] = 'cold-start-sequence'
                if self.nodes and result['keeper_base_requests_total'] <= 0:
                    raise RuntimeError('cold read did not fetch authoritative Page Base')
                self.record(engine, action, 1, result)
                # Independently establish a resident working set in the measured
                # process; full scan and checkpoint are timed separately.
                self.warm = True
                result = self.sqlite_call(engine, action, case, count)
                result['temperature'] = 'warm-full-scan'
                if self.nodes:
                    before, after = result['measured_before'], result['measured_after']
                    if after['page_rpc_calls'] != before['page_rpc_calls']:
                        raise RuntimeError('warm gate still fetched pages over RPC')
                self.record(engine, action, 2, result)
            if self.nodes: self.nodes.restart(True)
            self.warm = True
            for batch in (1, 10, 100):
                for pass_number in (1, 2):
                    result = self.sqlite_call(engine, 'writes', case,
                                              self.status['transactions_per_batch'], batch)
                    result['temperature'] = 'warm-full-scan'
                    self.record(engine, 'write_'+str(batch), pass_number, result)
        finally:
            if self.nodes: self.nodes.close(); self.nodes = None
            self.warm = False


m = ReadWriteMatrix(a.smoke, ['sqlite', 'granatum'], 262144, True,
                   str(a.binary_artifact), a.source,
                   dict(disk_bytes=1024**3, window_bytes=8*1024**2, gets_per_second=32))
m.status.update(protocol='read-path-remote-v1', s3_endpoint=m.private['endpoint'], compute_l2_bytes=512*1024**2,
                compute_ram_bytes=512*1024**2, sqlite_pager_bytes=2000*1024,
                warm_method='checkpoint + full scan in same process, outside SQL timer',
                cold_method='clear owned Compute/Keeper caches; SQLite per-file advisory eviction',
                total_memory_limit=None, topology='same Linux host, one separate Keeper, internal S3')
prepared = False
try:
    prepare(m.private)
    prepared = True
    m.execute()
finally:
    if m.nodes: m.nodes.close(); m.nodes = None
    try:
        if prepared:
            cleanup(m.private)
            remaining = client(m.private).list_objects_v2(Bucket=m.private['bucket'],
                         Prefix=m.private['prefix']+'/', MaxKeys=1).get('KeyCount', 0)
            if remaining: raise RuntimeError('owned prefix is not empty after cleanup')
            m.status['object_cleanup'] = 'complete; independently verified empty'
        else:
            m.status['object_cleanup'] = 'not needed; preflight failed before owner marker'
            m.status['status'] = 'failed-storage-preflight'
    except Exception:
        m.status['object_cleanup'] = 'failed; retain private scope for retry'
        raise
    finally:
        m.save()
