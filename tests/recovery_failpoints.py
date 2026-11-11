#!/usr/bin/env python3
"""在独立 S3 prefix 内验证请求回执和 RecoveryRoot 的进程崩溃边界。"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

binary = str(Path(sys.argv[1]).resolve())
assert os.environ.get('S3_BUCKET'), 'requires an isolated test S3 bucket'
base_env = dict(os.environ, GRANATUM_ARCHIVE_INTERVAL_MS='0', GRANATUM_COMPACTION_INTERVAL_MS='0')
base_env.setdefault('GRANATUM_BASE_DISK_CACHE_BYTES', '1073741824')
base_env.pop('GRANATUM_UNSAFE_LOCAL_NO_S3', None)
base_env.pop('GRANATUM_FAILPOINT', None)
prefix = f'recovery-failpoints-{time.time_ns()}'

def run(args, env, expected=0):
    result = subprocess.run([binary, *map(str, args)], env=env, text=True, capture_output=True)
    assert result.returncode == expected, (args[0], result.returncode, result.stdout[-2000:], result.stderr[-2000:])
    return result.stdout

def request(directory, env, statements):
    key = run(['request-key'], env).strip()
    path = directory / f'{key}.json'
    path.write_text(json.dumps({'key': key, 'statements': [{'sql': s, 'params': []} for s in statements]}))
    return path

with tempfile.TemporaryDirectory(prefix='granatum-recovery-crashes-') as temporary:
    # Honor the platform/TMPDIR default, then canonicalize macOS /var or /tmp
    # aliases before passing paths through Granatum's symlink checks.
    directory = Path(temporary).resolve()
    points = ['recovery-after-checkpoint', 'recovery-after-prepare', 'recovery-after-root-object', 'recovery-after-root-cas', 'recovery-after-confirm']
    for point in points:
        case = directory / point
        case.mkdir()
        source = case / 'source'
        destination = case / 'destination'
        env = dict(base_env, S3_ROOT=f'{prefix}/{point}', CLUSTER_ID='source', DB_ID=point)
        path = request(case, env, ['CREATE TABLE data(value INTEGER)', 'INSERT INTO data VALUES(1)'])
        assert not json.loads(run(['sql-request', source, path], env))['replayed']
        run(['recovery-checkpoint', source], dict(env, GRANATUM_FAILPOINT=point), 86)
        run(['recovery-checkpoint', source], env)
        shutil.rmtree(source)
        probe = subprocess.run([binary, 'status', str(source)], env=env, text=True, capture_output=True)
        assert probe.returncode != 0 and 'explicit S3-only restore' in probe.stderr, probe.stderr
        target_env = dict(env, CLUSTER_ID='recovered')
        run(['restore-region', destination, 'source'], target_env)
        replay = json.loads(run(['sql-request', destination, path], target_env))
        assert replay['replayed'] and replay['receipt']['had_wal'], replay
        query = request(case, target_env, ['SELECT count(*) FROM data'])
        result = json.loads(run(['sql-request', destination, query], target_env))
        assert result['results'][0]['rows'] == [[{'type': 'integer', 'value': 1}]], result
    # Permanent loss before the first RECOVERY_ROOT CAS still recovers adopted g0 data.
    case = directory / 'first-root-never-published'
    case.mkdir()
    source = case / 'source'
    env = dict(base_env, S3_ROOT=f'{prefix}/first-root-never-published', CLUSTER_ID='source', DB_ID='first-root-never-published')
    path = request(case, env, ['CREATE TABLE data(value INTEGER)', 'INSERT INTO data VALUES(1)'])
    run(['sql-request', source, path], env)
    run(['recovery-checkpoint', source], dict(env, GRANATUM_FAILPOINT='recovery-after-prepare'), 86)
    shutil.rmtree(source)
    target_env = dict(env, CLUSTER_ID='recovered')
    run(['restore-region', case / 'destination', 'source'], target_env)
    assert json.loads(run(['sql-request', case / 'destination', path], target_env))['replayed']
    for point in ['request-after-commit', 'request-after-receipt', 'state-before-commit', 'state-after-commit']:
        case = directory / point
        case.mkdir()
        source = case / 'source'
        env = dict(base_env, S3_ROOT=f'{prefix}/{point}', CLUSTER_ID='source', DB_ID=point)
        path = request(case, env, ['CREATE TABLE data(value INTEGER)', 'INSERT INTO data VALUES(1)'])
        run(['sql-request', source, path], dict(env, GRANATUM_FAILPOINT=point), 86)
        assert json.loads(run(['sql-request', source, path], env))['replayed']
        query = request(case, env, ['SELECT count(*) FROM data'])
        assert json.loads(run(['sql-request', source, query], env))['results'][0]['rows'] == [[{'type': 'integer', 'value': 1}]]
print('granatum: 5 RecoveryRoot, first-root permanent loss and 4 request/file-apply crash boundaries passed')
