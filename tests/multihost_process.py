#!/usr/bin/env python3
"""Real-host Raft SQL, leader SIGKILL, quorum writes and all-node restart.

Use only dedicated private benchmark hosts. Credentials are supplied through
S3 environment variables; every object belongs to the recorded UUID run root.
"""
import argparse
import datetime
import importlib.util
import json
import os
from pathlib import Path
import shlex
import subprocess
import time
import uuid


def module(path,name):
    spec=importlib.util.spec_from_file_location(name,path)
    value=importlib.util.module_from_spec(spec);spec.loader.exec_module(value)
    return value


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary',type=Path,required=True)
    p.add_argument('--workdir',type=Path,required=True)
    p.add_argument('--hosts',nargs=3,required=True)
    p.add_argument('--keeper-port',type=int,default=31080)
    a=p.parse_args()
    if os.environ.get('S3_ENDPOINT')!='https://tos-s3-cn-beijing.ivolces.com':p.error('private TOS endpoint required')
    os.umask(0o077)
    run_id='run-'+datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ-')+uuid.uuid4().hex
    root=a.workdir/run_id;root.mkdir(parents=True)
    meta=dict(run_id=run_id,endpoint=os.environ['S3_ENDPOINT'],bucket=os.environ['S3_BUCKET'],s3_root='dev/sqlite/perf/'+run_id,status='running',scenario='three-host SQL, SIGKILL failover and restart')
    metadata=root/'run.json';metadata.write_text(json.dumps(meta,indent=2))
    env=dict(os.environ,S3_ROOT=meta['s3_root'],CLUSTER_ID=run_id,TENANT_ID='benchmark',DB_ID='kv',TIMELINE_ID='main',STORAGE_SHARD_ID='1',SHARD_INCARNATION='1',PLACEMENT_EPOCH='1',GRANATUM_ARCHIVE_INTERVAL_MS='0',GRANATUM_COMPACTION_INTERVAL_MS='0')
    env.pop('GRANATUM_UNSAFE_LOCAL_NO_S3',None)
    env.setdefault('GRANATUM_BASE_DISK_CACHE_BYTES', '1073741824')
    scripts=Path(__file__).resolve().parents[1]/'scripts'
    base=module(scripts/'keeper-test-cluster.py','raft_benchmark_nodes')
    remote=module(scripts/'performance-remote-cluster.py','raft_remote_nodes')
    cls=remote.remote_nodes_type(base.Nodes);cls.hosts=a.hosts;cls.keeper_port=a.keeper_port;cls.ssh_user='root'
    binary=str(a.binary.resolve());nodes=None;sequence=0
    def leader():
        until=time.monotonic()+30
        while time.monotonic()<until:
            for i in range(3):
                try:
                    current=nodes.admin(i,'read_status',timeout=5)
                    if current['leader']==current['node_id'] and len(current['voters'])==3:return i
                except (RuntimeError,subprocess.TimeoutExpired,ValueError):pass
            time.sleep(.05)
        raise AssertionError('no quorum-backed Region leader')
    def sql(statement):
        nonlocal sequence
        sequence+=1;path=root/('query-{}.sql'.format(sequence));path.write_text(statement)
        result=subprocess.run([binary,'remote-run',str(root/('compute-'+str(sequence))),str(root/'seeds.json'),str(path)],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=45)
        if result.returncode:raise AssertionError('remote SQL failed: '+result.stderr[-1200:])
        return result.stdout
    try:
        nodes=cls(binary,root/'keepers',3,run_id,env)
        (root/'seeds.json').write_text(json.dumps(nodes.endpoints))
        leader()
        sql("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT); BEGIN; WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<200) INSERT INTO items SELECT x,printf('value-%d',x) FROM n; COMMIT;")
        assert 'verified|200|20100' in sql("SELECT 'verified|'||count(*)||'|'||sum(id) FROM items;")
        killed=leader();victim=str(root/'keepers'/('node-'+str(killed+1)))
        code="import os,signal; from pathlib import Path; target="+repr(victim)+"\nfound=[]\nfor p in Path('/proc').iterdir():\n if not p.name.isdigit():continue\n try:\n  args=(p/'cmdline').read_bytes().decode(errors='replace').split('\\0')\n  if 'keeper-node' in args and target in args:found.append(int(p.name))\n except OSError:pass\nassert len(found)==1,found\nos.kill(found[0],signal.SIGKILL)"
        subprocess.run(['ssh','-o','BatchMode=yes','-o','StrictHostKeyChecking=no','-o','UserKnownHostsFile=/dev/null','root@'+a.hosts[killed],'python3','-c',shlex.quote(code)],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=10)
        elected=leader();assert elected!=killed
        assert 'verified|200|20100' in sql("SELECT 'verified|'||count(*)||'|'||sum(id) FROM items;")
        sql("INSERT INTO items VALUES(201,'after-failover');")
        nodes.restart(False)
        leader()
        assert 'verified|201|20301' in sql("SELECT 'verified|'||count(*)||'|'||sum(id) FROM items;")
        assert 'integrity|ok' in sql("SELECT 'integrity|'||integrity_check FROM pragma_integrity_check;")
        meta.update(status='complete',killed_node=killed+1,new_leader=elected+1,validation='200 acknowledged rows survived SIGKILL; quorum accepted row 201; all-node restart recovered count/sum; integrity_check ok')
    except Exception as e:
        meta.update(status='failed',error=str(e));raise
    finally:
        if nodes:nodes.close()
        meta['finished_utc']=datetime.datetime.now(datetime.timezone.utc).isoformat()
        metadata.write_text(json.dumps(meta,indent=2)+'\n')
    print(json.dumps(dict(status='complete',scenario=meta['scenario'])))


if __name__=='__main__':main()
