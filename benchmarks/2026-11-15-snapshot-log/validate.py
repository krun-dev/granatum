#!/usr/bin/env python3
"""Remote process recovery gates. TOS credentials are read only from stdin."""
import argparse,json,os,subprocess,sys
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument('--binary',required=True);p.add_argument('--source',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
secret=json.load(sys.stdin)
a.output.mkdir(parents=True,exist_ok=True)
env={k:v for k,v in os.environ.items() if not k.lower().endswith('_proxy') and not k.startswith('GRANATUM_FAILPOINT')}
env.update(S3_ACCESS_KEY_ID=secret['ak'],S3_SECRET_ACCESS_KEY=secret['sk'],S3_ENDPOINT=secret['endpoint_lan'],S3_BUCKET=secret['bucket'],S3_REGION=secret['region'],S3_VIRTUAL_HOST_STYLE='true',GRANATUM_BASE_DISK_CACHE_BYTES=str(1024**3),GRANATUM_BIN=a.binary,PATH=str(Path(sys.executable).parent)+':'+env['PATH'])
env.pop('GRANATUM_UNSAFE_LOCAL_NO_S3',None)
local={k:v for k,v in env.items() if not k.startswith('S3_')}
checks=[('recovery-crashes',[sys.executable,str(a.source/'tests/recovery_failpoints.py'),a.binary],env),('three-process-tos',[sys.executable,str(a.source/'tests/multinode_process.py'),a.binary,'--s3'],env),('journal-crashes',['bash',str(a.source/'scripts/test-journal-failpoints.sh')],env),('compute-crashes',['bash',str(a.source/'scripts/test-failpoints.sh')],local),('large-apply-recovery',[sys.executable,str(a.source/'benchmarks/2026-11-15-page-delta/large_recovery.py'),a.binary,str(a.output/'large-recovery.json')],env)]
results=[]
for name,cmd,e in checks:
    with (a.output/(name+'.log')).open('w') as f:
        r=subprocess.run(cmd,cwd=a.source,env=e,stdout=f,stderr=subprocess.STDOUT,timeout=900)
    results.append(dict(name=name,returncode=r.returncode))
    (a.output/'results.json').write_text(json.dumps(results,indent=2)+'\n')
    print(name,r.returncode,flush=True)
    if r.returncode:sys.exit(r.returncode)
