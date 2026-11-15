#!/usr/bin/env python3
"""Verify 1 MiB raw and compressible replacements after apply crashes and TOS restore.

Requires the usual S3 environment. Uses a private prefix and temporary roots.
Times are diagnostic wall times on the correctness host, not NVMe benchmarks.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

binary=str(Path(sys.argv[1]).resolve())
output=Path(sys.argv[2])
assert os.environ.get('S3_BUCKET')
base={k:v for k,v in os.environ.items() if not k.startswith('GRANATUM_FAILPOINT')}
base.pop('GRANATUM_UNSAFE_LOCAL_NO_S3',None)
base.update(GRANATUM_BASE_DISK_CACHE_BYTES=str(1024**3),
            GRANATUM_ARCHIVE_INTERVAL_MS='0',GRANATUM_COMPACTION_INTERVAL_MS='0',
            GRANATUM_RAFT_SNAPSHOT_LOGS='1000000')
prefix='page-large-recovery-'+uuid.uuid4().hex
# Independent deterministic pseudorandom blocks; do not accidentally make the
# supposedly incompressible BLOB a repetition of one small pattern.
def noise(seed):
    return b''.join(hashlib.sha256((seed+str(i)).encode()).digest() for i in range(32768))
new=noise('new')
checks=[]
with tempfile.TemporaryDirectory(prefix='granatum-large-recovery-') as temporary:
    root=Path(temporary).resolve()
    for point in ['state-before-commit','state-after-commit']:
        case=root/point;case.mkdir()
        source=case/'source';restarted=case/'restarted';restored=case/'restored'
        env=dict(base,S3_ROOT=prefix+'/'+point,CLUSTER_ID='source',DB_ID=point,STORAGE_SHARD_ID='41')
        durations={}
        def call(label,args,current=env,expected=0):
            start=time.monotonic()
            result=subprocess.run([binary]+list(map(str,args)),env=current,text=True,
                                  stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=180)
            durations[label]=time.monotonic()-start
            assert result.returncode==expected,(label,result.returncode,result.stderr[-1500:])
            return json.loads(result.stdout) if result.returncode==0 else None
        # Start from an empty durable checkpoint: a startup failpoint must not
        # fire while replaying an older load transaction, before our update.
        call('initialize',['status',source])
        key=subprocess.check_output([binary,'request-key'],env=env,text=True).strip()
        update=case/'update.json'
        statements=["CREATE TABLE kv(id INTEGER PRIMARY KEY,payload BLOB)",
                    "INSERT INTO kv VALUES(1,randomblob(1048576)),(2,CAST(replace(hex(zeroblob(1048576)),'00','U') AS BLOB))",
                    "UPDATE kv SET payload=X'"+new.hex()+"' WHERE id=1",
                    "UPDATE kv SET payload=zeroblob(1048576) WHERE id=2"]
        update.write_text(json.dumps(dict(key=key,statements=[dict(sql=s,params=[]) for s in statements])))
        call('crash',['sql-request',source,update],dict(env,GRANATUM_FAILPOINT=point),86)
        shutil.copytree(source/'keeper',restarted/'keeper')
        marker='.granatum-runtime-identity.json'
        shutil.copyfile(source/marker,restarted/marker)
        verify=case/'verify.sql'
        verify.write_text("SELECT granatum_assert((SELECT count(*) FROM kv)=2,'row count'); SELECT granatum_assert((SELECT payload FROM kv WHERE id=1)=X'"+new.hex()+"','random large payload'); SELECT granatum_assert((SELECT payload FROM kv WHERE id=2)=zeroblob(1048576),'compressible large payload');")
        replay=call('raft_replay_and_first_full_read',['run',restarted,verify])
        call('archive',['journal-archive',restarted])
        call('checkpoint',['recovery-checkpoint',restarted])
        target=dict(env,CLUSTER_ID='recovered')
        call('tos_restore',['restore-region',restored,'source'],target)
        read=call('restored_first_full_read',['run',restored,verify],target)
        checks.append(dict(boundary=point,payload_bytes_each=1048576,result='passed',
                           wall_seconds=durations,raft_first_read=replay,tos_first_read=read))
output.write_text(json.dumps(dict(binary_sha256=hashlib.sha256(Path(binary).read_bytes()).hexdigest(),
                                 checks=checks),indent=2)+'\n')
print('PASS: 1 MiB random + compressible replacements, both apply boundaries, empty Compute replay and TOS restore')
