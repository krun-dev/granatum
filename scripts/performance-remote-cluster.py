"""SSH control plane for the existing Raft benchmark; SQL/Raft use direct TCP."""
import json
from pathlib import Path
import subprocess
import time


def remote_nodes_type(base):
    class RemoteNodes(base):
        remote=True
        def clear_object_cache(self):
            if self.children:
                raise RuntimeError('stop remote Keepers before clearing disposable cache')
            helper=str(Path(__file__).with_name('performance-remote-node.py').resolve())
            for i,host in enumerate(self.hosts):
                settings=dict(operation='clear_object_cache',root=str(self.root/'node-{}'.format(i+1)))
                subprocess.run(['ssh','-o','BatchMode=yes','-o','ConnectTimeout=6','-o','StrictHostKeyChecking=yes','-o','UserKnownHostsFile=/root/granatum-bench-20261105-3host/known_hosts',self.ssh_user+'@'+host,'python3',helper],input=json.dumps(settings)+'\n',universal_newlines=True,check=True)
        def start(self,background):
            self.background=background
            self.endpoints=['tcp://{}:{}'.format(host,self.keeper_port) for host in self.hosts]
            members={i+1:endpoint for i,endpoint in enumerate(self.endpoints)}
            env={k:v for k,v in self.env.items() if k.startswith(('S3_', 'GRANATUM_')) or k == 'BENCH_CGROUP'}
            env.update(GRANATUM_ARCHIVE_INTERVAL_MS=self.env.get('BENCH_ARCHIVE_INTERVAL_MS', '1000') if background else '0',GRANATUM_COMPACTION_INTERVAL_MS=self.env.get('GRANATUM_COMPACTION_INTERVAL_MS', '0') if background else '0')
            helper=str(Path(__file__).with_name('performance-remote-node.py').resolve())
            for i,host in enumerate(self.hosts):
                config=json.loads((self.root/'node-{}.json'.format(i+1)).read_text())
                config.update(listen=host+':'+str(self.keeper_port),advertise=self.endpoints[i],initial_members=members)
                log=(self.root/'ssh-node-{}-{}.log'.format(i+1,len(self.logs))).open('w')
                self.logs.append(log)
                child=subprocess.Popen(['ssh','-o','BatchMode=yes','-o','ConnectTimeout=6','-o','StrictHostKeyChecking=yes','-o','UserKnownHostsFile=/root/granatum-bench-20261105-3host/known_hosts',self.ssh_user+'@'+host,'python3',helper],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=log,universal_newlines=True)
                self.children.append(child)
                child.stdin.write(json.dumps(dict(binary=self.binary,root=str(self.root/'node-{}'.format(i+1)),cluster=self.cluster,config=config,environment=env))+'\n');child.stdin.flush()
                ready=child.stdout.readline()
                if not ready:raise RuntimeError('remote Keeper helper exited; see SSH log')
                json.loads(ready)
            until=time.monotonic()+40
            while time.monotonic()<until:
                if any(c.poll() is not None for c in self.children):raise RuntimeError('remote Keeper exited during startup')
                try:
                    statuses=[self.admin(i,{'benchmark':{'operation':'stats'}}) for i in range(self.count)]
                    leaders = {s['leader'] for s in statuses}
                    if len(leaders) == 1 and next(iter(leaders)) is not None and any(s['leader']==s['node_id'] for s in statuses):
                        with (self.root/'cluster-starts.jsonl').open('a') as audit:
                            audit.write(json.dumps(dict(hosts=self.hosts, endpoints=self.endpoints, statuses=statuses, background=background, archive_interval_ms=env['GRANATUM_ARCHIVE_INTERVAL_MS']))+'\n')
                        return
                except (RuntimeError,subprocess.TimeoutExpired):pass
                time.sleep(.05)
            raise RuntimeError('remote Keeper startup timed out')
        def stop(self):
            for child in self.children:
                if child.poll() is None:
                    try:child.stdin.write('stop\n');child.stdin.flush();child.stdin.close()
                    except (BrokenPipeError,OSError):pass
            for child in self.children:
                try:child.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    child.kill();child.wait()
                if child.stdout:child.stdout.close()
            self.children=[]
    return RemoteNodes
