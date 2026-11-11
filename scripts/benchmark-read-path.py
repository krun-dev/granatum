#!/usr/bin/env python3
"""Same-binary SQLite/Granatum read comparison. Requires an isolated S3 test prefix.

Use a new --output directory. This never deletes an existing database. Raw query
samples and before/after counters are retained in measurements.jsonl. Run only
after correctness gates, without concurrent build/test workloads on the host.
"""
import argparse
import hashlib
import json
import os
import pathlib
import platform
import subprocess
import time

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--binary', type=pathlib.Path, required=True)
p.add_argument('--output', type=pathlib.Path, required=True)
p.add_argument('--rows', type=int, default=262144)
p.add_argument('--rounds', type=int, default=5)
p.add_argument('--random-samples', type=int, default=10000)
p.add_argument('--range-samples', type=int, default=1000)
p.add_argument('--range', type=int, default=1000)
a = p.parse_args()
assert min(a.rows, a.rounds, a.random_samples, a.range_samples, a.range) > 0
out = a.output.resolve()
out.mkdir(parents=True, exist_ok=False)
binary = a.binary.resolve()
env = dict(os.environ, BENCH_CLUSTER_ID='read-path-' + str(time.time_ns()),
           BENCH_ROWS=str(a.rows), BENCH_BACKGROUND='false', BENCH_NATIVE_PERSISTENT='true',
           BENCH_CACHE_BYTES=str(512*1024*1024), BENCH_RANGE=str(a.range),
           GRANATUM_PAGE_CACHE_RAM_BYTES=str(512*1024*1024))
assert 'GRANATUM_UNSAFE_LOCAL_NO_S3' not in env, 'Use production S3 durability for this comparison'
env.setdefault('GRANATUM_BASE_DISK_CACHE_BYTES', '1073741824')
metadata = {'host': platform.platform(), 'machine': platform.machine(), 'rows': a.rows,
            'rounds': a.rounds, 'random_samples': a.random_samples, 'range_samples': a.range_samples,
            'range_rows': a.range, 'binary': str(binary), 'pager_bytes': 2000*1024,
            'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
            'cluster_id': env['BENCH_CLUSTER_ID'],
            'base_disk_cache_bytes': int(env['GRANATUM_BASE_DISK_CACHE_BYTES']),
            's3_root': env.get('S3_ROOT', 'granatum'),
            'resource_limit': 'No process/container memory cap; report observed configuration, not equal-memory certification'}
(out/'environment.json').write_text(json.dumps(metadata, indent=2)+'\n')

def run(backend, action, mode, round_no, overrides=None):
    selected = dict(env, **(overrides or {}))
    tag = f'{mode}-{round_no}-{backend}-{action}'
    print(tag, flush=True)
    with (out/(tag+'.stderr')).open('w') as err:
        result = subprocess.run([str(binary), 'benchmark', backend, action, str(out/backend)],
                                env=selected, stdout=subprocess.PIPE, stderr=err, text=True, check=True)
    record = json.loads(result.stdout.strip().splitlines()[-1])
    record.update(mode=mode, round=round_no)
    with (out/'measurements.jsonl').open('a') as f:
        f.write(json.dumps(record, separators=(',', ':'))+'\n')
    return record

for backend in ('native', 'granatum'):
    # Seeding exceeds the 128 MiB durable backlog limit. Archive while loading,
    # then explicitly drain/compact before disabling background work for reads.
    run(backend, 'init', 'setup', 0, {'BENCH_BACKGROUND': 'true',
                                    'BENCH_ARCHIVE_INTERVAL_MS': '1000'})
    run(backend, 'archive', 'setup', 0)
    if backend == 'granatum': run(backend, 'compact', 'setup', 0)

for mode, cache, ram, warm in [('ram', 512, 512, True), ('l2', 512, 0, True),
                              ('restart-l2', 512, 0, False), ('small-cache', 4, 4, True)]:
    settings = {'BENCH_CACHE_BYTES': str(cache*1024*1024),
                'GRANATUM_PAGE_CACHE_RAM_BYTES': str(ram*1024*1024),
                'BENCH_WARM_SCAN': str(warm).lower()}
    for round_no in range(1, a.rounds+1):
        order = ('native', 'granatum') if round_no % 2 else ('granatum', 'native')
        for action, samples in [('random', a.random_samples), ('range', a.range_samples)]:
            for backend in order:
                run(backend, action, mode, round_no, dict(settings, BENCH_SAMPLES=str(samples)))
print('completed', out, flush=True)
