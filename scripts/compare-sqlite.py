#!/usr/bin/env python3
"""Compare selected Keeper topologies with optional native SQLite; Docker MinIO by default."""
import argparse
import csv
import datetime
import hashlib
import gzip
import importlib.util
import json
import os
from pathlib import Path
import platform
import signal
import shutil
import statistics
import subprocess
import threading
import time
import urllib.request
from urllib.parse import urlsplit
import uuid

PROJECT = Path(__file__).resolve().parent.parent


def module(filename, name):
    spec = importlib.util.spec_from_file_location(name, PROJECT / 'scripts' / filename)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def summary(root, records):
    groups = {}
    for record in records:
        if 'latency' in record:
            groups.setdefault((record['topology'], record['stage']), []).append(record)
    rows = []
    for (topology, stage), group in groups.items():
        item = dict(topology=topology, stage=stage, repeats=len(group))
        for key in ('p50_ms', 'p99_ms', 'wall_ops_per_second'):
            values = [r['latency'][key] for r in group]
            item[key] = statistics.median(values)
            item[key + '_min'] = min(values)
            item[key + '_max'] = max(values)
        rows.append(item)
    if rows:
        with (root / 'summary.csv').open('w', newline='') as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator='\n')
            writer.writeheader()
            writer.writerows(rows)
    lines = ['# Granatum vs native SQLite', '',
             'Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.', '',
             '| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |',
             '| --- | --- | ---: | ---: | ---: | ---: |']
    for row in rows:
        lines.append('| {topology} | {stage} | {repeats} | {p50_ms:.5f} | {p99_ms:.5f} | {wall_ops_per_second:.2f} |'.format(**row))
    (root / 'summary.md').write_text('\n'.join(lines) + '\n')


def clear_compute_page_cache(root, case):
    """Drop the Compute node-pages disk cache the way benchmark-final-architecture.py does.

    Page cache keys are immutable page versions, so a Keeper restart alone no
    longer invalidates them; cold stages must explicitly remove the extents."""
    import fcntl
    import re
    found = 0
    for limits in case.rglob('LIMITS'):
        directory = limits.parent
        directory.resolve().relative_to(root.resolve())
        if any(x.is_symlink() for x in directory.rglob('*')):
            raise RuntimeError('symlink cache')
        with (directory / 'CONTROL').open('r+b') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for owner in (directory / 'owners').iterdir():
                with owner.open('r+b') as owner_lock:
                    fcntl.flock(owner_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for extent in (directory / 'extents').iterdir():
                if not re.fullmatch(r'[0-9a-f]{32}-[0-9a-f]{8}-[0-9a-f]{16}\.(data|proof|part)', extent.name):
                    raise RuntimeError('unknown cache entry')
                with extent.open('r+b') as extent_lock:
                    fcntl.flock(extent_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    extent.unlink()
        found += 1
    if not found:
        raise RuntimeError('cold cache was not found')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--remote-keepers', nargs=3, help='three hosts for topology three; one remains local')
    parser.add_argument('--keeper-port', type=int, default=29451)
    parser.add_argument('--base-disk-cache-mib', type=int, default=1024,
                        help='Keeper immutable Base object cache in MiB; zero disables it')
    parser.add_argument('--cache-reuse-probes', action='store_true',
                        help='clear disk cache per cold stage; repeat with fresh Compute and restarted Keepers')
    parser.add_argument('--fast-window-mib', type=int, default=0, choices=[0, 1, 2, 4, 8])
    parser.add_argument('--fast-gets-per-second', type=int, default=32)
    parser.add_argument('--ssh-user', default='root')
    parser.add_argument('--binary', type=Path, default=PROJECT / 'target/release/granatum')
    parser.add_argument('--output', type=Path, default=PROJECT / 'benchmarks/results')
    parser.add_argument('--rows', type=int, default=65536, help='1024-byte payload per row (default: 65536)')
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--write-batches', type=int, nargs='+', choices=[1, 10, 100], default=[1, 10, 100])
    parser.add_argument('--raft-append', choices=['serial', 'parallel'], help='set Keeper Raft append mode')
    parser.add_argument('--raft-stream', choices=['unary', 'stream'], help='set Keeper Raft peer replication transport')
    parser.add_argument('--stagger-append-ack-ms', type=int, default=0, help='delay selected follower acknowledgements in benchmark builds')
    parser.add_argument('--commit-trace', action='store_true', help='capture Keeper commit timings after write stages')
    parser.add_argument('--writes-only', action='store_true', help='stop after writes; retain load and hot-read preparation')
    parser.add_argument('--native-baseline', type=Path, help='reuse native samples.jsonl[.gz], never run native with this option')
    parser.add_argument('--rotation-stress', action='store_true', help='extra 100-row write transactions to exercise rotation and background archiving')
    parser.add_argument('--stress-samples', type=int, default=1000, help='transaction count for --rotation-stress')
    parser.add_argument('--archive-interval-ms', type=int, default=10000, help='background archive interval; production default 10000')
    parser.add_argument('--archive-target-mib', type=int, default=64, help='background archive target; production default 64')
    parser.add_argument('--journal-backlog-mib', type=int, default=128)
    parser.add_argument('--archive-batch-mib', type=int, default=64)
    parser.add_argument('--recovery-interval-ms', type=int, default=250)
    parser.add_argument('--recovery-checkpoint-ms', type=int, default=60000)
    parser.add_argument('--recovery-queue-mib', type=int, default=64)
    parser.add_argument('--recovery-catchup-batches', type=int, default=2)
    parser.add_argument('--admission-wait-ms', type=int, default=20000)
    parser.add_argument('--admission-poll-ms', type=int, default=25)
    parser.add_argument('--topologies', nargs='+', choices=['native', 'one', 'three'], default=['native', 'three'])
    parser.add_argument('--wal-rotate-mib', type=int, default=64)
    parser.add_argument('--wal-idle-mib', type=int, default=16)
    parser.add_argument('--wal-idle-ms', type=int, default=1000)
    parser.add_argument('--wal-capacity-mib', type=int, default=128)
    parser.add_argument('--smoke', action='store_true', help='1024 rows, one repeat, reduced sample counts')
    parser.add_argument('--endpoint', help='existing S3 endpoint; omit to start disposable Docker MinIO')
    parser.add_argument('--bucket', help='existing bucket, required with --endpoint')
    parser.add_argument('--region', default='us-east-1')
    parser.add_argument('--virtual-host-style', action='store_true')
    parser.add_argument('--minio-image', help='use an existing image instead of building pinned MinIO')
    args = parser.parse_args()
    if args.base_disk_cache_mib < 0:
        parser.error('--base-disk-cache-mib must be nonnegative')
    if args.fast_window_mib and args.base_disk_cache_mib * 15 < args.fast_window_mib * 16:
        parser.error('fast window requires sufficient disk cache budget')
    if not 1 <= args.fast_gets_per_second <= 1000:
        parser.error('fast GET rate must be between 1 and 1000')
    if not (1 <= args.archive_interval_ms <= 3600000 and 1 <= args.archive_target_mib <= 64 and args.stress_samples >= 1):
        parser.error('invalid background archive interval/target or stress sample count')
    if not (1 <= args.archive_batch_mib <= 64 and args.archive_batch_mib <= args.journal_backlog_mib <= 128
            and args.archive_target_mib <= args.journal_backlog_mib
            and 10 <= args.recovery_interval_ms <= 3600000 and 1 <= args.recovery_checkpoint_ms <= 3600000
            and 0 <= args.recovery_queue_mib <= 256 and 1 <= args.recovery_catchup_batches <= 16
            and 1 <= args.admission_poll_ms <= 1000 and args.admission_poll_ms <= args.admission_wait_ms <= 25000):
        parser.error('invalid journal admission or independent recovery settings')
    if not (1 <= args.wal_idle_mib <= args.wal_rotate_mib <= 64 and 2 * args.wal_rotate_mib <= args.wal_capacity_mib <= 128 and 0 <= args.wal_idle_ms <= 86400000):
        parser.error('invalid WAL maintenance thresholds/capacity')
    if args.native_baseline and 'native' in args.topologies:
        parser.error('--native-baseline requires --topologies one and/or three')
    if args.rows < 1024 or args.repeats < 1:
        parser.error('--rows must be >= 1024; --repeats must be >= 1')
    if bool(args.endpoint) != bool(args.bucket):
        parser.error('--endpoint and --bucket must be provided together')
    if args.endpoint:
        parsed = urlsplit(args.endpoint)
        if parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username or parsed.password:
            parser.error('--endpoint must be an HTTP(S) URL without credentials')
        if not all(os.environ.get(key) for key in ('S3_ACCESS_KEY_ID', 'S3_SECRET_ACCESS_KEY')):
            parser.error('set S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY for external storage')
    if args.smoke:
        args.rows, args.repeats = 1024, 1
    binary = args.binary.resolve()
    if not binary.is_file():
        parser.error('binary missing; use ./scripts/compare-sqlite.sh to build first')
    os.umask(0o077)
    run_id = 'run-' + datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ-') + uuid.uuid4().hex
    root = args.output.resolve() / run_id
    root.mkdir(parents=True, exist_ok=False)
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(('BENCH_', 'GRANATUM_', 'S3_', 'AWS_')) and not k.lower().endswith('_proxy')}
    env.update(BENCH_NATIVE_PERSISTENT='true', BENCH_BACKGROUND='true', BENCH_ROTATE_BYTES=str(args.wal_rotate_mib * 1024 * 1024),
               GRANATUM_BASE_DISK_CACHE_BYTES=str(args.base_disk_cache_mib * 1024 * 1024),
               GRANATUM_BASE_FAST_WINDOW_BYTES=str(args.fast_window_mib * 1024 * 1024),
               GRANATUM_BASE_FAST_GETS_PER_SECOND=str(args.fast_gets_per_second),
               BENCH_ARCHIVE_INTERVAL_MS=str(args.archive_interval_ms),
               GRANATUM_WAL_IDLE_ROTATION_BYTES=str(args.wal_idle_mib * 1024 * 1024),
               GRANATUM_WAL_IDLE_ROTATION_MS=str(args.wal_idle_ms),
               GRANATUM_MAX_COMPUTE_WAL_BYTES=str(args.wal_capacity_mib * 1024 * 1024),
               GRANATUM_ARCHIVE_INTERVAL_MS=str(args.archive_interval_ms),
               GRANATUM_ARCHIVE_TARGET_BYTES=str(args.archive_target_mib * 1024 * 1024),
               GRANATUM_JOURNAL_BACKLOG_BYTES=str(args.journal_backlog_mib * 1024 * 1024),
               GRANATUM_ARCHIVE_BATCH_BYTES=str(args.archive_batch_mib * 1024 * 1024),
               GRANATUM_RECOVERY_INTERVAL_MS=str(args.recovery_interval_ms),
               GRANATUM_RECOVERY_CHECKPOINT_INTERVAL_MS=str(args.recovery_checkpoint_ms),
               GRANATUM_RECOVERY_QUEUE_BYTES=str(args.recovery_queue_mib * 1024 * 1024),
               GRANATUM_RECOVERY_CATCHUP_BATCHES=str(args.recovery_catchup_batches),
               GRANATUM_ARCHIVE_ADMISSION_WAIT_MS=str(args.admission_wait_ms),
               GRANATUM_ARCHIVE_ADMISSION_POLL_MS=str(args.admission_poll_ms),
               GRANATUM_COMPACTION_INTERVAL_MS='0')
    env.update(S3_ACCESS_KEY_ID=os.environ['S3_ACCESS_KEY_ID'] if args.endpoint else 'granatum-test',
               S3_SECRET_ACCESS_KEY=os.environ['S3_SECRET_ACCESS_KEY'] if args.endpoint else uuid.uuid4().hex,
               S3_REGION=args.region, S3_VIRTUAL_HOST_STYLE=str(args.virtual_host_style).lower())
    secrets = (env['S3_ACCESS_KEY_ID'], env['S3_SECRET_ACCESS_KEY'])

    if args.raft_stream:
        env['GRANATUM_RAFT_STREAM_APPEND'] = '1' if args.raft_stream == 'stream' else '0'
    if args.stagger_append_ack_ms:
        env['GRANATUM_BENCH_STAGGER_APPEND_ACK_MS'] = str(args.stagger_append_ack_ms)
    if args.commit_trace:
        env['GRANATUM_BENCH_COMMIT_TRACE'] = '1'
    if args.raft_append:
        env['GRANATUM_RAFT_PARALLEL_APPEND'] = '1' if args.raft_append == 'parallel' else '0'

    def redact(text):
        for secret in secrets:
            text = text.replace(secret, '[redacted]')
        return text

    provenance = PROJECT / '.benchmark-source.json'
    source_info = json.loads(provenance.read_text()) if provenance.exists() else dict(
        git_commit=subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=PROJECT, universal_newlines=True).strip(),
        git_status=subprocess.check_output(['git', 'status', '--short'], cwd=PROJECT, universal_newlines=True),
        patch=subprocess.check_output(['git', 'diff', '--', 'src', 'build.rs', 'Cargo.toml', 'Cargo.lock'], cwd=PROJECT, universal_newlines=True))
    metadata = dict(status='running', run_id=run_id, rows=args.rows, repeats=args.repeats, smoke=args.smoke,
                    write_batches=args.write_batches, writes_only=args.writes_only,
                    raft_append=args.raft_append, raft_stream=args.raft_stream,
                    stagger_append_ack_ms=args.stagger_append_ack_ms, commit_trace=args.commit_trace,
                    started_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                    topologies=args.topologies, wal_rotate_mib=args.wal_rotate_mib, wal_idle_mib=args.wal_idle_mib, wal_idle_ms=args.wal_idle_ms, wal_capacity_mib=args.wal_capacity_mib, same_host=not bool(args.remote_keepers), http_layer=False,
                    remote_keepers=args.remote_keepers, keeper_port=args.keeper_port,
                    topology_hosts={'native':['10.132.0.5'],'one':['10.132.0.5'],'three':args.remote_keepers},
                    background_archive=True, archive_interval_ms=args.archive_interval_ms, archive_target_mib=args.archive_target_mib,
                    journal_backlog_mib=args.journal_backlog_mib, archive_batch_mib=args.archive_batch_mib,
                    recovery_interval_ms=args.recovery_interval_ms, recovery_checkpoint_ms=args.recovery_checkpoint_ms,
                    recovery_queue_mib=args.recovery_queue_mib, recovery_catchup_batches=args.recovery_catchup_batches,
                    admission_wait_ms=args.admission_wait_ms, admission_poll_ms=args.admission_poll_ms,
                    foreground_manual_archive=False, stress_samples=args.stress_samples if args.rotation_stress else 0,
                    background_compaction=False,
                    storage='external S3' if args.endpoint else 'Docker MinIO (local functional comparison)',
                    s3_root='dev/benchmark/granatum/' + run_id, endpoint=args.endpoint, bucket=args.bucket,
                    region=args.region, virtual_host_style=args.virtual_host_style,
                    os=platform.platform(), architecture=platform.machine(), logical_cpus=os.cpu_count(),
                    os_page_cache='not flushed', sqlite_pager_kib=2000, granatum_page_cache_bytes=4194304,
                    base_disk_cache_bytes=args.base_disk_cache_mib * 1024 * 1024,
                    fast_window_bytes=args.fast_window_mib * 1024 * 1024,
                    fast_gets_per_second=args.fast_gets_per_second,
                    cache_reuse_probes=args.cache_reuse_probes,
                    binary_sha256=os.environ.get('BENCH_BINARY_SHA256', sha256(binary)),
                    sqlite_c_sha256=sha256(PROJECT / 'vendor/sqlite/sqlite3.c'),
                    sqlite_h_sha256=sha256(PROJECT / 'vendor/sqlite/sqlite3.h'),
                    runner_sha256=sha256(Path(__file__)),
                    git_commit=source_info['git_commit'], git_status=source_info['git_status'], source_files_sha256=source_info.get('files'))
    (root / 'source.patch').write_text(source_info['patch'])
    runner_copy = root / 'runner'
    runner_copy.mkdir()
    for name in ('compare-sqlite.sh', 'compare-sqlite.py', 'keeper-test-cluster.py', 'create-s3-bucket.py', 'benchmark-minio.Dockerfile', 'performance-remote-cluster.py', 'performance-remote-node.py'):
        shutil.copyfile(PROJECT / 'scripts' / name, runner_copy / name)
    if Path('/proc/cpuinfo').exists():
        metadata['cpu_model'] = next((line.split(':', 1)[1].strip()
                                      for line in Path('/proc/cpuinfo').read_text().splitlines()
                                      if line.startswith('model name')), 'unknown')
        metadata['memory'] = Path('/proc/meminfo').read_text().splitlines()[0]
    elif platform.system() == 'Darwin':
        for field, key in [('cpu_model', 'machdep.cpu.brand_string'), ('memory_bytes', 'hw.memsize')]:
            metadata[field] = subprocess.check_output(['sysctl', '-n', key], universal_newlines=True).strip()
    metadata['filesystem'] = subprocess.check_output(['df', '-P', str(root)], universal_newlines=True)
    (root / 'run.json').write_text(json.dumps(metadata, indent=2) + '\n')
    print('Results: ' + str(root), flush=True)
    nodes, container = None, None
    records = []
    if args.native_baseline:
        aliases = {'hot': 'hot_point', 'pager_cold_point': 'cold_point', 'pager_cold_range_1000': 'cold_range_1000'}
        aliases.update({'write_batch_' + str(n): 'write_' + str(n) for n in (1, 10, 100)})
        opener = gzip.open if args.native_baseline.suffix == '.gz' else open
        with opener(str(args.native_baseline), 'rt') as source:
            historical = [json.loads(line) for line in source if line.strip()]
        for record in historical:
            if record.get('rows') != args.rows or record.get('backend') != 'native':
                continue
            if record.get('sqlite_sourceid'):
                metadata['baseline_sqlite_sourceid'] = record['sqlite_sourceid']
            if record.get('stage') in aliases and 'latency' in record and record.get('validation'):
                record.update(topology='native', original_stage=record['stage'], reused_baseline=True)
                record['stage'] = aliases[record['stage']]
                records.append(record)
        if not records:
            raise RuntimeError('no matching validated native baseline samples')
        metadata['native_baseline_sha256'] = sha256(args.native_baseline)
        metadata['native_baseline_samples'] = len(records)
        shutil.copyfile(args.native_baseline, root / ('native-baseline' + ''.join(args.native_baseline.suffixes)))
        with (root / 'samples.jsonl').open('w') as out:
            for record in records:
                out.write(json.dumps(record) + '\n')
    started = time.monotonic()
    nodes_type = module('keeper-test-cluster.py', 'raft_performance').Nodes

    local_nodes_type = nodes_type
    remote_nodes_type = None
    if args.remote_keepers:
        remote_nodes_type = module('performance-remote-cluster.py', 'remote_cluster').remote_nodes_type(local_nodes_type)
        remote_nodes_type.hosts = args.remote_keepers
        remote_nodes_type.keeper_port = args.keeper_port
        remote_nodes_type.ssh_user = args.ssh_user

    def execute(mode, stage, action, case, repeat, samples=1, **settings):
        current = dict(env, BENCH_ROWS=str(args.rows), BENCH_SAMPLES=str(samples), BENCH_BATCH='1')
        current.update({k: str(v) for k, v in settings.items()})
        if nodes:
            current['BENCH_KEEPER_SEEDS'] = json.dumps(nodes.endpoints)
        print('{} repeat {}: {}'.format(mode, repeat + 1, stage), flush=True)
        command = [str(binary), 'benchmark', 'native' if mode == 'native' else 'granatum', action, str(case)]
        keeper_before_process = [nodes.diagnostic(i, 'stats') for i in range(nodes.count)] if nodes else []
        t = time.monotonic()
        backlog_samples = []
        monitor_stop = threading.Event()
        def monitor_backlog():
            while not monitor_stop.wait(2):
                try:
                    for i in range(nodes.count):
                        stats = nodes.diagnostic(i, 'stats')
                        if stats['leader'] == stats['node_id']:
                            backlog_samples.append(dict(seconds=time.monotonic() - t,
                                unarchived_bytes=stats['journal']['unarchived_bytes'],
                                journal_local_bytes=stats['journal_local_bytes'], archiver=stats['archiver']))
                except Exception as error:
                    backlog_samples.append(dict(seconds=time.monotonic() - t, error=redact(str(error))))
        monitor = threading.Thread(target=monitor_backlog) if nodes and action in ('init', 'writes') else None
        process = subprocess.Popen(command, env=current, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        if monitor:
            monitor.start()
        try:
            stdout, stderr = process.communicate(timeout=600)
        except BaseException:
            process.kill()
            process.communicate()
            raise
        finally:
            monitor_stop.set()
            if monitor:
                monitor.join()
            if monitor:
                (case.parent / (stage + '.backlog.json')).write_text(redact(json.dumps(backlog_samples)) + '\n')
        (case.parent / (stage + '.stderr.log')).write_text(redact(stderr))
        if process.returncode:
            raise RuntimeError('{} {}: {}'.format(mode, stage, redact(stderr[-2000:])))
        record = json.loads(stdout)
        process_wall_seconds = time.monotonic() - t
        if nodes and action == 'writes' and args.commit_trace:
            traces = [nodes.diagnostic(i, 'commit-trace') for i in range(nodes.count)]
            if any(not trace['enabled'] for trace in traces):
                raise RuntimeError('Keeper commit trace was not enabled')
            (case.parent / (stage + '.commit-trace.json')).write_text(json.dumps(traces) + '\n')
        if nodes and action in ('random', 'range'):
            sampled = [nodes.diagnostic(i, 'stats') for i in range(nodes.count)]
            record['keeper_after_query'] = sampled
            record['keeper_http_through_query'] = {
                key: sum(item.get('s3_http', {}).get(key, 0) for item in sampled)
                     - sum(item.get('s3_http', {}).get(key, 0) for item in keeper_before_process)
                for key in sampled[0].get('s3_http', {})}
            record['keeper_base_bytes_through_query'] = sum(item.get('archive_reads', {}).get('range_bytes', 0) for item in sampled) - sum(item.get('archive_reads', {}).get('range_bytes', 0) for item in keeper_before_process)
        record['keeper_before_process'] = keeper_before_process
        if 'after' in record and 's3_http' in record['after']:
            record['process_s3_http'] = {key: value - sum(item.get('s3_http', {}).get(key, 0) for item in keeper_before_process)
                                         for key, value in record['after']['s3_http'].items()}
        if action in ('init', 'hot', 'writes', 'random', 'range') and not record.get('validation'):
            raise RuntimeError('missing SQL validation: ' + stage)
        if action == 'init':
            sourceid = record['sqlite_sourceid']
            if metadata.setdefault('sqlite_sourceid', sourceid) != sourceid:
                raise RuntimeError('SQLite source IDs differ')
        if mode != 'native' and stage.startswith('cold_'):
            before, after = record['measured_before'], record['measured_after']
            region = before['region']
            if region['archived_lsn'] != region['commit_lsn'] or not region['base_lsn']:
                raise RuntimeError('cold stage requires fully archived Page Base')
            process_base_requests = record['after']['archive_reads']['base_range_requests'] - sum(
                item.get('archive_reads', {}).get('base_range_requests', 0) for item in keeper_before_process)
            record['process_base_requests'] = process_base_requests
            first_cold = stage in ('cold_point', 'cold_range_1000')
            if first_cold and (args.cache_reuse_probes or not args.base_disk_cache_mib) and process_base_requests <= 0:
                raise RuntimeError('cold stage did not read Page Base from S3')
        record.update(topology=mode, stage=stage, repeat=repeat, rows=args.rows,
                      backlog_samples=backlog_samples,
                      process_wall_seconds=process_wall_seconds)
        records.append(record)
        with (root / 'samples.jsonl').open('a') as out:
            out.write(redact(json.dumps(record)) + '\n')

    try:
        if not args.endpoint:
            if not args.minio_image:
                args.minio_image = 'granatum-benchmark-minio:20250907'
                subprocess.run(['docker', 'build', '-t', args.minio_image, '-'],
                               input=(PROJECT / 'scripts/benchmark-minio.Dockerfile').read_text(),
                               universal_newlines=True, check=True)
            container = 'granatum-compare-' + uuid.uuid4().hex
            docker_env = dict(os.environ, MINIO_ROOT_USER=env['S3_ACCESS_KEY_ID'], MINIO_ROOT_PASSWORD=env['S3_SECRET_ACCESS_KEY'])
            subprocess.run(['docker', 'run', '--detach', '--rm', '--name', container,
                            '-p', '127.0.0.1::9000', '-e', 'MINIO_ROOT_USER', '-e', 'MINIO_ROOT_PASSWORD',
                            args.minio_image, 'server', '/data'], env=docker_env, check=True, stdout=subprocess.DEVNULL)
            port = subprocess.check_output(['docker', 'port', container, '9000/tcp'], universal_newlines=True).strip().split(':')[-1]
            args.endpoint, args.bucket = 'http://127.0.0.1:' + port, 'granatum-compare'
            env['S3_VIRTUAL_HOST_STYLE'] = 'false'
            env['S3_REGION'] = 'us-east-1'
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            for _ in range(60):
                try:
                    with opener.open(args.endpoint + '/minio/health/ready', timeout=1):
                        break
                except OSError:
                    time.sleep(0.5)
            else:
                raise RuntimeError('MinIO readiness timed out')
            bucket_module = module('create-s3-bucket.py', 'create_bucket')
            # Bucket provisioning uses the same direct connection as the benchmark.
            bucket_module.urllib.request.install_opener(opener)
            bucket_module.create_bucket(args.endpoint, args.bucket, *secrets, 'us-east-1')
            metadata['minio_image_id'] = subprocess.check_output(['docker', 'inspect', '--format', '{{.Image}}', container], universal_newlines=True).strip()
        env.update(S3_ENDPOINT=args.endpoint, S3_BUCKET=args.bucket)
        metadata.update(endpoint=args.endpoint, bucket=args.bucket, region=env['S3_REGION'],
                        virtual_host_style=env['S3_VIRTUAL_HOST_STYLE'] == 'true')
        (root / 'run.json').write_text(json.dumps(metadata, indent=2) + '\n')
        env['S3_ROOT'] = metadata['s3_root'] + '/preflight'
        execute('native', 'protocol_preflight', 'preflight', root / 'probe', 0)
        for repeat in range(args.repeats):
            for mode in (args.topologies if repeat % 2 == 0 else list(reversed(args.topologies))):
                case = root / '{}-{}'.format(mode, repeat) / 'compute'
                case.parent.mkdir()
                env.update(S3_ROOT=metadata['s3_root'] + '/{}-{}'.format(mode, repeat),
                           BENCH_CLUSTER_ID=run_id + '-{}-{}'.format(mode, repeat))
                if mode != 'native':
                    selected_nodes_type = remote_nodes_type if mode == 'three' and remote_nodes_type else local_nodes_type
                    nodes = selected_nodes_type(str(binary), case.parent / 'keepers', 1 if mode == 'one' else 3, env['BENCH_CLUSTER_ID'], env)
                execute(mode, 'load', 'init', case, repeat)
                execute(mode, 'hot_point', 'hot', case, repeat, 100 if args.smoke else 10000)
                for batch in args.write_batches:
                    execute(mode, 'write_' + str(batch), 'writes', case, repeat, 20 if args.smoke else (100 if batch == 100 else 1000), BENCH_BATCH=batch)
                if args.writes_only:
                    if nodes:
                        nodes.close()
                        nodes = None
                    continue
                execute(mode, 'checkpoint_or_archive', 'archive', case, repeat)
                if nodes:
                    execute(mode, 'compact', 'compact', case, repeat)
                    execute(mode, 'drain', 'archive', case, repeat)
                for stage, action, count in [('cold_point', 'random', 20 if args.smoke else 500),
                                             ('cold_range_1000', 'range', 2 if args.smoke else 20)]:
                    if nodes:
                        if args.cache_reuse_probes:
                            nodes.stop()
                            nodes.clear_object_cache()
                            nodes.start(False)
                        else:
                            nodes.restart(False)
                        clear_compute_page_cache(root, case)
                    execute(mode, stage, action, case, repeat, count, BENCH_ROTATE_BYTES=1, GRANATUM_WAL_IDLE_ROTATION_BYTES=1, BENCH_RANGE=1000)
                    if nodes and args.cache_reuse_probes:
                        execute(mode, stage + '_compute_restart', action, case, repeat, count, BENCH_ROTATE_BYTES=1, GRANATUM_WAL_IDLE_ROTATION_BYTES=1, BENCH_RANGE=1000)
                        nodes.restart(False)
                        execute(mode, stage + '_keeper_restart', action, case, repeat, count, BENCH_ROTATE_BYTES=1, GRANATUM_WAL_IDLE_ROTATION_BYTES=1, BENCH_RANGE=1000)
                if args.rotation_stress and mode != 'native':
                    nodes.restart(True)
                    execute(mode, 'rotation_stress', 'writes', case, repeat, args.stress_samples, BENCH_BATCH=100)
                if nodes:
                    nodes.close()
                    nodes = None
        metadata['status'] = 'complete'
    except (Exception, KeyboardInterrupt) as error:
        metadata.update(status='failed', error=redact(str(error) or type(error).__name__))
        print(metadata['error'], flush=True)
    finally:
        try:
            if nodes:
                nodes.close()
        finally:
            if container:
                cleanup = subprocess.run(['docker', 'rm', '-f', '-v', container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                metadata['local_minio_removed'] = cleanup.returncode == 0
            metadata.update(wall_seconds=time.monotonic() - started,
                            finished_utc=datetime.datetime.now(datetime.timezone.utc).isoformat())
            (root / 'run.json').write_text(json.dumps(metadata, indent=2) + '\n')
            summary(root, records)
    print('Status: {}; report: {}'.format(metadata['status'], root / 'summary.md'))
    return 0 if metadata['status'] == 'complete' else 1


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    raise SystemExit(main())
