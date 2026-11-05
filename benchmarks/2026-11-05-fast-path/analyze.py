#!/usr/bin/env python3
"""Recompute query and fully drained costs from raw samples, without double-counting Keepers."""
import gzip
import json
from pathlib import Path
import statistics

ROOT = Path(__file__).resolve().parent


def total(nodes, category, field):
    return sum(node.get(category, {}).get(field, 0) for node in nodes)


def metrics(record):
    before = record['keeper_before_process']
    after = record['after']['keeper_nodes']
    drained = record['keeper_after_drain']
    query_before, query_after = record['measured_before'], record['measured_after']
    result = dict(
        first_sql_ms=record['latency']['samples_ms'][0],
        startup_ms=record['startup_ms'],
        process_ms=record['process_wall_seconds'] * 1000,
        drain_ms=record['background_drain_seconds'] * 1000,
        qps=record['latency']['wall_ops_per_second'],
        p50_ms=record['latency']['p50_ms'], p99_ms=record['latency']['p99_ms'], max_ms=record['latency']['max_ms'],
        query_get=query_after['s3_http']['get'] - query_before['s3_http']['get'],
        drained_get=record['process_s3_http']['get'] + total(drained, 's3_http', 'get') - total(after, 's3_http', 'get'),
        drained_head=record['process_s3_http']['head'] + total(drained, 's3_http', 'head') - total(after, 's3_http', 'head'),
        drained_mib=(record['after']['archive_reads']['range_bytes'] - total(before, 'archive_reads', 'range_bytes')
                     + total(drained, 'archive_reads', 'range_bytes') - total(after, 'archive_reads', 'range_bytes')) / 1048576,
    )
    for key in ('gets', 'bytes', 'early_returns', 'joined', 'failures', 'corruptions', 'install_failures', 'evictions'):
        result['fast_' + key] = sum(n['archive_reads']['fast_cache'][key] for n in drained) - sum(n['archive_reads']['fast_cache'][key] for n in before)
    result['base_requests'] = total(drained, 'archive_reads', 'base_range_requests') - total(before, 'archive_reads', 'base_range_requests')
    return result


def main():
    groups = {}
    for source in sorted(ROOT.glob('*/samples.jsonl.gz')):
        if source.parent.name.startswith('smoke'):
            continue
        with gzip.open(source, 'rt') as stream:
            for line in stream:
                record = json.loads(line)
                if record['stage'].startswith('cold_'):
                    groups.setdefault((source.parent.name, record['topology'], record['stage']), []).append(metrics(record))
    output = []
    for (phase, topology, stage), records in sorted(groups.items()):
        group = dict(phase=phase, topology=topology, stage=stage, repeats=len(records))
        for key in records[0]:
            values = [r[key] for r in records]
            group[key] = dict(median=statistics.median(values), min=min(values), max=max(values), values=values)
        output.append(group)
    (ROOT / 'comparison.json').write_text(json.dumps(dict(groups=output), indent=2) + '\n')
    for group in output:
        if group['stage'] in ('cold_point', 'cold_range_1000'):
            print(group['phase'], group['topology'], group['stage'],
                  {k: round(group[k]['median'], 3) for k in ('first_sql_ms', 'startup_ms', 'qps', 'process_ms', 'drained_get', 'drained_mib', 'drain_ms')})


if __name__ == '__main__':
    main()
