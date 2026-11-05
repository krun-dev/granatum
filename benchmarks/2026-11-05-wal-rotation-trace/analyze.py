"""Recompute the single-round end-to-end comparison and exclusive rotation spans."""
import gzip
import json
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent
with gzip.open(ROOT / '256mib/samples.jsonl.gz', 'rt') as source:
    records = [json.loads(line) for line in source]
result = {}
for batch in (10, 100):
    stage = f'write_{batch}'
    current = next(r for r in records if r.get('topology') == 'one' and r['stage'] == stage)
    native = [r for r in records if r.get('topology') == 'native' and r['stage'] == stage]
    latency = {k: v for k, v in current['latency'].items() if k != 'samples_ms'}
    before, after = current['measured_before'], current['measured_after']
    assert current['validation'] and all(r['validation'] for r in native)
    assert after['connection_maintenance']['archive_work_ms'] == 0
    phases = ('close', 'get_view', 'switch_rpc', 'install_view', 'local_sync', 'reopen')
    traces = after['wal_rotation_traces']['samples'][len(before['wal_rotation_traces']['samples']):]
    assert after['wal_rotation_traces']['dropped'] == 0
    for sample in traces:
        assert sample['completed'] and sample['rotated'] and sample['keeper_switched']
        assert abs(sum(sample[p]['ms'] for p in phases) + sample['unaccounted_ms'] - sample['total_ms']) < 1e-6
    native_tps = statistics.median(r['latency']['wall_ops_per_second'] for r in native)
    keeper_before, keeper_after = before['keeper_nodes'][0], after['keeper_nodes'][0]
    timings = {
        phase: (sample['ms'] - keeper_before['timing'][phase]['ms']) / latency['count']
        for phase, sample in keeper_after['timing'].items()
    }
    result[stage] = dict(
        current=latency, row_updates=batch * latency['count'],
        sqlite_historical_tps=native_tps,
        sqlite_historical_wall_seconds=latency['count'] / native_tps,
        time_ratio=native_tps / latency['wall_ops_per_second'],
        rotations=traces, keeper_inclusive_ms_per_tx=timings,
        keeper_range_reads=keeper_after['archive_reads']['range_requests'] - keeper_before['archive_reads']['range_requests'],
    )
(ROOT / 'analysis.json').write_text(json.dumps(result, indent=2) + '\n')
print(json.dumps({k: {x: v[x] for x in ('current', 'sqlite_historical_tps', 'time_ratio', 'row_updates')} for k, v in result.items()}, indent=2))
