#!/usr/bin/env python3
"""Run both build flavors against each Keeper flavor; no S3 is needed."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time


def check(default, benchmark):
    binaries = [Path(default).resolve(), Path(benchmark).resolve()]
    env = {k: v for k, v in os.environ.items() if not k.startswith(('S3_', 'GRANATUM_', 'BENCH_'))}
    env.update(GRANATUM_UNSAFE_LOCAL_NO_S3='1', GRANATUM_BASE_DISK_CACHE_BYTES='1073741824',
               GRANATUM_ARCHIVE_INTERVAL_MS='0', GRANATUM_COMPACTION_INTERVAL_MS='0', CLUSTER_ID='feature-wire')
    identity = dict(tenant_id='tenant-default', db_id='db-000001', timeline_id='main',
                    storage_shard_id=1, shard_incarnation=1, placement_epoch=1)
    group = {'region': {'region_id': 1, 'incarnation': 1}}
    for server_index, server in enumerate(binaries):
        with tempfile.TemporaryDirectory(prefix='granatum-feature-wire-') as directory:
            root = Path(directory)
            with socket.socket() as guard:
                guard.bind(('127.0.0.1', 0))
                address = '127.0.0.1:{}'.format(guard.getsockname()[1])
            endpoint = 'tcp://' + address
            config = root / 'keeper.json'
            config.write_text(json.dumps(dict(node_id=1, listen=address, advertise=endpoint,
                                             initial_members={1: endpoint}, regions=[identity], bootstrap=True)))
            admin = root / 'admin.json'
            admin.write_text(json.dumps(dict(group=group, action='status')))
            seeds = root / 'seeds.json'
            seeds.write_text(json.dumps([endpoint]))

            def call(binary, *args, **kwargs):
                return subprocess.run([str(binary)] + list(map(str, args)), env=env,
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                      universal_newlines=True, timeout=30, **kwargs)

            with (root / 'keeper.log').open('w') as log:
                child = subprocess.Popen([str(server), 'keeper-node', str(root / 'keeper'), 'feature-wire', str(config)],
                                         env=env, stdout=log, stderr=log)
                try:
                    until = time.monotonic() + 20
                    while True:
                        status = call(server, 'raft-admin', endpoint, 'feature-wire', admin)
                        if status.returncode == 0 and json.loads(status.stdout)['leader'] == 1:
                            break
                        assert child.poll() is None, 'Keeper exited: ' + (root / 'keeper.log').read_text()
                        assert time.monotonic() < until, status.stderr
                        time.sleep(.05)
                    for client_index, client in enumerate(binaries):
                        status = call(client, 'raft-admin', endpoint, 'feature-wire', admin)
                        assert status.returncode == 0, 'cross-feature status failed: ' + status.stderr
                        assert json.loads(status.stdout)['leader'] == 1
                        sql = root / 'work.sql'
                        sql.write_text('CREATE TABLE IF NOT EXISTS kv(id INTEGER PRIMARY KEY);\n'
                                       'INSERT INTO kv VALUES ({});\nSELECT count(*) FROM kv;\n'.format(client_index + 1))
                        output = call(client, 'remote-run', root / ('compute-' + str(client_index)), seeds, sql)
                        assert output.returncode == 0, 'cross-feature SQL failed: ' + output.stderr
                        assert str(client_index + 1) in output.stdout.splitlines(), output.stdout
                    diagnostic = call(binaries[1], 'diagnostic', endpoint, 'feature-wire', json.dumps(group), 'stats')
                    if server_index == 0:
                        assert diagnostic.returncode != 0 and 'diagnostics disabled' in diagnostic.stderr, diagnostic.stderr
                    else:
                        assert diagnostic.returncode == 0, diagnostic.stderr
                        assert json.loads(diagnostic.stdout)['node_id'] == 1
                finally:
                    child.terminate()
                    try:
                        child.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
    print('PASS: both client/server feature combinations, durable SQL, and diagnostic boundary')


if __name__ == '__main__':
    check(*sys.argv[1:])
