#!/usr/bin/env python3
"""Keeper process lifecycle shared by comparison and multihost tests."""
import json
import shutil
import socket
import subprocess
import time


class Nodes:
    remote=False
    def __init__(self, binary, root, count, cluster, env):
        self.binary, self.root, self.count, self.cluster = binary, root, count, cluster
        self.env, self.children, self.logs = dict(env), [], []
        self.env.setdefault('GRANATUM_BASE_DISK_CACHE_BYTES', '1073741824')
        self.background = False
        root.mkdir(parents=True)
        guards = [socket.socket() for _ in range(count)]
        for guard in guards:
            guard.bind(('127.0.0.1', 0))
        self.endpoints = ['tcp://127.0.0.1:{}'.format(g.getsockname()[1]) for g in guards]
        members = {i+1: endpoint for i, endpoint in enumerate(self.endpoints)}
        identity = dict(tenant_id='benchmark', db_id='kv', timeline_id='main',
                        storage_shard_id=1, shard_incarnation=1, placement_epoch=1)
        for i, endpoint in enumerate(self.endpoints):
            (root / 'node-{}.json'.format(i+1)).write_text(json.dumps(dict(
                node_id=i+1, listen=endpoint[6:], advertise=endpoint,
                initial_members=members, regions=[identity], bootstrap=i == 0)))
        for guard in guards:
            guard.close()
        try:
            self.start(self.env.get('BENCH_BACKGROUND') == 'true')
        except BaseException:
            self.close()
            raise

    def admin(self, index, action, timeout=12):
        path = self.root / 'admin.json'
        path.write_text(json.dumps(dict(group={'region': dict(region_id=1, incarnation=1)}, action=action)))
        output = subprocess.run([self.binary, 'raft-admin', self.endpoints[index], self.cluster, str(path)],
                                env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                universal_newlines=True, timeout=timeout)
        if output.returncode:
            raise RuntimeError(output.stderr[-1500:])
        return json.loads(output.stdout)

    def diagnostic(self, index, operation, timeout=12):
        group = json.dumps({'region': dict(region_id=1, incarnation=1)})
        output = subprocess.run([self.binary, 'diagnostic', self.endpoints[index], self.cluster, group, operation],
                                env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                universal_newlines=True, timeout=timeout)
        if output.returncode:
            raise RuntimeError(output.stderr[-1500:])
        return json.loads(output.stdout)

    def start(self, background):
        self.background = background
        env = dict(self.env, GRANATUM_ARCHIVE_INTERVAL_MS=self.env.get('BENCH_ARCHIVE_INTERVAL_MS', '1000') if background else '0',
                   GRANATUM_COMPACTION_INTERVAL_MS='0')
        for i in range(self.count):
            log = (self.root / 'node-{}-{}.log'.format(i+1, len(self.logs))).open('w')
            self.logs.append(log)
            self.children.append(subprocess.Popen([self.binary, 'keeper-node',
                str(self.root / 'node-{}'.format(i+1)), self.cluster,
                str(self.root / 'node-{}.json'.format(i+1))], env=env, stdout=log, stderr=log))
        until = time.monotonic() + 40
        while time.monotonic() < until:
            if any(c.poll() is not None for c in self.children):
                raise RuntimeError('Keeper exited during startup; see node logs')
            try:
                # Raft can elect a leader before Meta publishes the Region route.
                # Diagnostics use the same ready gate as normal Region traffic.
                ready = [self.diagnostic(i, 'stats') for i in range(self.count)]
                if any(s['leader'] == s['node_id'] for s in ready):
                    return
            except (RuntimeError, subprocess.TimeoutExpired):
                pass
            time.sleep(.05)
        raise RuntimeError('Keeper cluster startup timed out')

    def stop(self):
        for child in self.children:
            if child.poll() is None:
                child.terminate()
        for child in self.children:
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        self.children = []

    def restart(self, background):
        started = time.monotonic()
        self.stop()
        self.start(background)
        return time.monotonic() - started

    def clear_object_cache(self):
        if self.children:
            raise RuntimeError('stop Keepers before clearing disposable cache')
        for i in range(self.count):
            for name in ('object-cache-v1', 'base-fast-cache-v1', 'journal-cache-v1'):
                path = self.root / 'node-{}'.format(i + 1) / name
                if path.exists():
                    if path.is_symlink():
                        raise RuntimeError('refusing symlink cache path')
                    shutil.rmtree(str(path))

    def close(self):
        self.stop()
        for log in self.logs:
            log.close()
