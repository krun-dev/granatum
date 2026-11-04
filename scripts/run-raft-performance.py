#!/usr/bin/env python3
"""Compare native SQLite and independent one/three-voter Keeper processes on real TOS."""
import argparse
import datetime
import getpass
import json
import os
from pathlib import Path
import resource
import socket
import subprocess
import threading
import time
import uuid
from urllib.parse import urlsplit


def process_stats(pid):
    try:
        fields = Path('/proc/{}/stat'.format(pid)).read_text().rsplit(')', 1)[1].split()
        ticks = os.sysconf('SC_CLK_TCK')
        result = dict(cpu_user_seconds=int(fields[11]) / ticks,
                      cpu_system_seconds=int(fields[12]) / ticks)
        for line in Path('/proc/{}/io'.format(pid)).read_text().splitlines():
            key, value = line.split(':', 1)
            result[key] = int(value)
        for line in Path('/proc/{}/status'.format(pid)).read_text().splitlines():
            key, value = line.split(':', 1)
            if key in ('VmRSS', 'VmHWM', 'Threads', 'voluntary_ctxt_switches', 'nonvoluntary_ctxt_switches'):
                result[key] = int(value.split()[0])
        return result
    except (OSError, ValueError, IndexError):
        return {}


class Nodes:
    remote=False
    def __init__(self, binary, root, count, cluster, env):
        self.binary, self.root, self.count, self.cluster = binary, root, count, cluster
        self.env, self.children, self.logs = dict(env), [], []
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
            self.start(False)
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

    def start(self, background):
        self.background = background
        env = dict(self.env, GRANATUM_ARCHIVE_INTERVAL_MS='1000' if background else '0',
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
                ready = [self.admin(i, {'benchmark': {'operation': 'stats'}}) for i in range(self.count)]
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

    def close(self):
        self.stop()
        for log in self.logs:
            log.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary', type=Path, required=True)
    p.add_argument('--workdir', type=Path, required=True)
    p.add_argument('--bucket', required=True)
    p.add_argument('--endpoint', default='https://tos-s3-cn-beijing.ivolces.com')
    p.add_argument('--allow-local-test-endpoint', action='store_true')
    p.add_argument('--rows', nargs='+', type=int, default=[65536, 262144])
    p.add_argument('--repeats', type=int, default=3)
    p.add_argument('--smoke', action='store_true')
    p.add_argument('--remote-keepers',nargs=3,help='private host addresses for three independent Keeper machines; root SSH on port 22')
    p.add_argument('--keeper-port',type=int,default=31080)
    p.add_argument('--ssh-user',default='root')
    p.add_argument('--topologies',nargs='+',choices=['native','one','three'],default=['native','one','three'])
    p.add_argument('--start-repeat',type=int,default=0)
    p.add_argument('--profile', action='store_true', help='collect separate perf samples after measured scenarios')
    a = p.parse_args()
    endpoint=urlsplit(a.endpoint)
    local=a.allow_local_test_endpoint and endpoint.hostname in ('127.0.0.1','localhost') and endpoint.scheme=='http'
    if not local and a.endpoint!='https://tos-s3-cn-beijing.ivolces.com':
        p.error('use the selected private TOS endpoint or explicitly enable a loopback test endpoint')
    if a.start_repeat<0 or not 1<=a.keeper_port<=65535:p.error('invalid repeat offset or Keeper port')
    if a.remote_keepers and a.profile:p.error('perf attachment is only supported for same-host runs')
    if min(a.rows + [a.repeats]) < 1:
        p.error('positive sizes/repeats required')
    if a.smoke:
        a.rows, a.repeats = [1024], 1
    os.umask(0o077)
    ak = os.environ.get('S3_ACCESS_KEY_ID') or getpass.getpass('S3 access key (hidden): ')
    sk = os.environ.get('S3_SECRET_ACCESS_KEY') or getpass.getpass('S3 secret key (hidden): ')
    if not ak or not sk:
        p.error('credentials required')
    run_id = 'run-' + datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ-') + uuid.uuid4().hex
    root = a.workdir / run_id
    root.mkdir(parents=True)
    binary = str(a.binary.resolve())
    prefix = 'dev/sqlite/perf/' + run_id
    env = dict(os.environ)
    for key in list(env):
        if key.lower().endswith('_proxy') or key.startswith('BENCH_') or key == 'GRANATUM_UNSAFE_LOCAL_NO_S3':
            env.pop(key)
    env.update(S3_ENDPOINT=a.endpoint, S3_REGION='us-east-1' if local else 'cn-beijing',
               S3_BUCKET=a.bucket, S3_VIRTUAL_HOST_STYLE='false' if local else 'true',
               S3_ACCESS_KEY_ID=ak, S3_SECRET_ACCESS_KEY=sk,
               GRANATUM_ARCHIVE_INTERVAL_MS='0', GRANATUM_COMPACTION_INTERVAL_MS='0')
    meta = dict(run_id=run_id, endpoint=env['S3_ENDPOINT'], bucket=a.bucket, s3_root=prefix,
                rows=a.rows, repeats=a.repeats, status='running', smoke=a.smoke,
                topologies=a.topologies, http_layer=False, same_host=not bool(a.remote_keepers),
                keeper_hosts=a.remote_keepers,repeat_start=a.start_repeat,
                independent_keeper_processes=True, sqlite_pager_kib=2000,
                granatum_page_cache_bytes=4*1024*1024, synchronous='FULL',
                os_page_cache='not flushed', profile=a.profile)
    meta['native_persistent_connection']=True
    meta['clock_ticks_per_second']=os.sysconf('SC_CLK_TCK')
    metadata = root / 'run.json'
    metadata.write_text(json.dumps(meta, indent=2))
    print(json.dumps(dict(run_directory=str(root), s3_root=prefix)), flush=True)
    nodes = None

    def redact(value):
        return value.replace(ak, '[redacted]').replace(sk, '[redacted]')

    def execute(mode, action, case, stage, rows, repeat, profiling=False, **settings):
        nonlocal nodes
        run_env = dict(env, S3_ROOT=prefix + '/{}-{}-{}'.format(rows, repeat, mode),
                       BENCH_CLUSTER_ID=run_id + '-{}-{}-{}'.format(rows, repeat, mode),
                       BENCH_ROWS=str(rows), BENCH_SAMPLES='20' if a.smoke else '500',
                       BENCH_BACKGROUND='false', BENCH_ROTATE_BYTES='1048576')
        run_env['BENCH_NATIVE_PERSISTENT']='true'
        run_env.update({k: str(v) for k,v in settings.items()})
        restart_seconds = 0
        if mode != 'native':
            background = run_env['BENCH_BACKGROUND'] == 'true'
            if nodes is None:
                node_type=Nodes
                if mode=='three' and a.remote_keepers:
                    import importlib.util
                    spec=importlib.util.spec_from_file_location('performance_remote_cluster',Path(__file__).with_name('performance-remote-cluster.py'))
                    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
                    node_type=module.remote_nodes_type(Nodes)
                    node_type.hosts=a.remote_keepers;node_type.keeper_port=a.keeper_port;node_type.ssh_user=a.ssh_user
                nodes = node_type(binary, case.parent / 'keepers', 1 if mode == 'one' else 3,
                              run_env['BENCH_CLUSTER_ID'], run_env)
            if background != nodes.background or stage.startswith(('segment_', 'base_')):
                restart_seconds = nodes.restart(background)
            run_env['BENCH_KEEPER_SEEDS'] = json.dumps(nodes.endpoints)
        print(json.dumps(dict(starting=stage, topology=mode, rows=rows, repeat=repeat)), flush=True)
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        node_before = [process_stats(c.pid) for c in nodes.children] if nodes and not nodes.remote else []
        started = time.monotonic()
        process = subprocess.Popen([binary, 'benchmark', 'native' if mode == 'native' else 'granatum', action, str(case)],
            env=run_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        perf = None
        perf_path = root / '{}-{}-{}-{}.perf.data'.format(mode, rows, repeat, stage)
        if profiling:
            pids = [process.pid] + ([c.pid for c in nodes.children] if nodes else [])
            perf = subprocess.Popen(['perf','record','-e','cpu-clock:u','-F','199','--call-graph','dwarf',
                '-p',','.join(map(str,pids)),'-o',str(perf_path)],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
        stop = threading.Event()
        high_water = [0]
        group_high_water = [0]
        def monitor():
            while not stop.is_set():
                current = process_stats(process.pid)
                high_water[0] = max(high_water[0], current.get('VmHWM',0))
                group_high_water[0] = max(group_high_water[0], current.get('VmRSS',0) +
                    sum(process_stats(c.pid).get('VmRSS',0) for c in nodes.children) if nodes else current.get('VmRSS',0))
                stop.wait(.02)
        monitor_thread=threading.Thread(target=monitor,daemon=True);monitor_thread.start()
        try:
            stdout, stderr = process.communicate(timeout=3600)
        except BaseException:
            process.kill()
            process.communicate()
            raise
        finally:
            stop.set();monitor_thread.join()
            if perf:
                perf.send_signal(2)
                _, perf_error=perf.communicate(timeout=20)
                (perf_path.with_suffix('.log')).write_text(redact(perf_error.decode(errors='replace')))
        node_after = [process_stats(c.pid) for c in nodes.children] if nodes and not nodes.remote else []
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        with (root / 'commands.log').open('a') as log:
            log.write(json.dumps(dict(stage=stage, topology=mode, rows=rows, repeat=repeat,
                returncode=process.returncode, stdout=redact(stdout), stderr=redact(stderr)))+'\n')
        if process.returncode:
            raise RuntimeError('{} {}: {}'.format(mode,stage,redact(stderr[-1800:])))
        result = json.loads(stdout)
        result.update(topology=mode, stage=stage, rows=rows, repeat=repeat, profiled=profiling,
            process_wall_seconds=time.monotonic()-started, keeper_restart_seconds=restart_seconds,
            cpu_user_seconds=after.ru_utime-before.ru_utime, cpu_system_seconds=after.ru_stime-before.ru_stime,
            sampled_peak_rss_kib=high_water[0], settings=settings,
            sampled_group_peak_rss_kib=None if nodes and nodes.remote else group_high_water[0],
            group_rss_scope='unavailable across hosts' if nodes and nodes.remote else 'compute and all Keepers',
            keeper_process_before=node_before,keeper_process_after=node_after)
        if mode != 'native' and stage.startswith(('segment_','base_')):
            region=result['measured_before']['region']
            if region['archived_lsn']!=region['commit_lsn']:
                raise RuntimeError('cold stage is not fully archived')
            if not a.smoke:
                b, e = result['measured_before']['archive_reads'], result['measured_after']['archive_reads']
                if e['range_requests']<=b['range_requests']:
                    raise RuntimeError('cold stage did not issue real S3 page ranges')
                if stage.startswith('base_') and (not region['base_lsn'] or e['base_range_requests']<=b['base_range_requests']):
                    raise RuntimeError('Base cold stage did not use Page Base')
        with (root / 'samples.jsonl').open('a') as log:
            log.write(redact(json.dumps(result))+'\n')
        print(json.dumps(dict(finished=stage,topology=mode,rows=rows,repeat=repeat,
            p50_ms=result.get('latency',{}).get('p50_ms'),wall_seconds=result['process_wall_seconds'])),flush=True)
        if profiling:
            with perf_path.with_suffix('.txt').open('w') as out:
                subprocess.run(['perf','report','--stdio','--no-children','--sort','pid,comm,symbol',
                                '-i',str(perf_path)],stdout=out,stderr=subprocess.STDOUT,timeout=60)
        return result

    try:
        execute('native','preflight',root/'probe','protocol_preflight',1,0)
        for rows in a.rows:
            for repeat in range(a.start_repeat,a.start_repeat+a.repeats):
                order=list(a.topologies)
                order=order[repeat%len(order):]+order[:repeat%len(order)]
                for mode in order:
                    case=root/'{}-{}-{}'.format(rows,repeat,mode)/'compute'
                    execute(mode,'init',case,'load',rows,repeat)
                    execute(mode,'tail',case,'tail',rows,repeat,BENCH_ROTATE_BYTES=1)
                    execute(mode,'hot',case,'hot',rows,repeat,BENCH_SAMPLES=100 if a.smoke else 10000)
                    for batch in (1,10,100):
                        execute(mode,'writes',case,'write_batch_{}'.format(batch),rows,repeat,
                            BENCH_BATCH=batch,BENCH_SAMPLES=20 if a.smoke else (100 if batch==100 else 1000))
                    for background in (False,True):
                        for pct in (10,50):
                            execute(mode,'archive',case,'drain_before_mixed',rows,repeat)
                            execute(mode,'mixed',case,'mixed_{}_background_{}'.format(pct,background),rows,repeat,
                                BENCH_WRITE_PCT=pct,BENCH_BACKGROUND=str(background).lower())
                    execute(mode,'archive',case,'drain_before_segment',rows,repeat)
                    execute(mode,'random',case,'segment_random',rows,repeat,BENCH_ROTATE_BYTES=1)
                    for length in (100,1000):
                        execute(mode,'range',case,'segment_range_{}'.format(length),rows,repeat,
                            BENCH_ROTATE_BYTES=1,BENCH_RANGE=length,BENCH_SAMPLES=2 if a.smoke else 20)
                    execute(mode,'compact',case,'compaction',rows,repeat)
                    execute(mode,'archive',case,'drain_after_compaction',rows,repeat)
                    execute(mode,'random',case,'base_random',rows,repeat,BENCH_ROTATE_BYTES=1)
                    execute(mode,'range',case,'base_range_1000',rows,repeat,BENCH_ROTATE_BYTES=1,
                            BENCH_RANGE=1000,BENCH_SAMPLES=2 if a.smoke else 20)
                    if a.profile and repeat==0 and rows==a.rows[0] and mode!='native':
                        execute(mode,'writes',case,'profile_write_batch_1',rows,repeat,profiling=True,
                                BENCH_BATCH=1,BENCH_SAMPLES=1000,BENCH_START_DELAY_MS=1000)
                    if nodes:
                        nodes.close();nodes=None
        meta['status']='complete'
    except Exception as error:
        meta.update(status='failed',error=redact(str(error)))
        print(json.dumps(dict(error=meta['error'])),flush=True)
    finally:
        if nodes:
            nodes.close()
        meta['finished_utc']=datetime.datetime.now(datetime.timezone.utc).isoformat()
        metadata.write_text(json.dumps(meta,indent=2)+'\n')
    return 0 if meta['status']=='complete' else 1


if __name__=='__main__':
    raise SystemExit(main())
