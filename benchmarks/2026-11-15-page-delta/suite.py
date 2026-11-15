import argparse,hashlib,json,subprocess,sys
from pathlib import Path
p=argparse.ArgumentParser(description='Run one host of the paired matrix, reads and follow-up diagnostics.')
p.add_argument('--root',type=Path,required=True)
p.add_argument('--host',required=True)
p.add_argument('--slot',type=int,choices=(0,1,2),required=True)
p.add_argument('--candidate-sha256',required=True)
p.add_argument('--skip-preflight',action='store_true')
a=p.parse_args()
secret=sys.stdin.buffer.read()
root,host,slot,expected=a.root,a.host,a.slot,a.candidate_sha256
assert hashlib.sha256((root/'delta').read_bytes()).hexdigest()==expected
cases=[
 ['counter-b1-w1','counter-b1-w32','counter-b10-w32','counter-b100-w32','counter-b1000-w32','partial-64k-w1','compressible-64k-w1'],
 ['counter-b10-w1','counter-b100-w1','counter-b1000-w1','partial-1024k-w1','replace-64k-w1','replace-1024k-w1','compressible-1024k-w1'],
 ['partial-64k-w8','partial-1024k-w8','replace-64k-w8','replace-1024k-w8','compressible-64k-w8','compressible-1024k-w8']][slot]
def writes(label,selected,seconds=60,extra=()):
 print(label,flush=True)
 args=['python3',str(root/'runner.py'),'--root',str(root),'--host',host,'--slot',str(slot),'--seconds',str(seconds)]
 for case in selected:args += ['--case',case]
 subprocess.run(args+list(extra),input=secret,check=True)
if slot==2 and not a.skip_preflight:
 writes('High-compression archive regression check',['compressible-64k-w8','compressible-1024k-w8'],30,['--variant','delta'])
writes('Formal matrix',cases)
print('Cold / warm reads',flush=True)
subprocess.run(['python3',str(root/'reads.py'),'--root',str(root),'--host',host,'--slot',str(slot)],input=secret,check=True)
slot=(slot+1)%3
writes('Repeated large working set',['partial-1024k-w8'])
if host=='10.132.32.4':
 writes('Cache capacity diagnostic, excluded from formal results',['partial-1024k-w8'],30,['--variant','main','--variant','delta','--cache-mib','384'])
if host=='10.132.16.74':
 writes('Commit tail diagnostic, excluded from formal results',['counter-b1000-w32'],30,['--variant','main','--variant','delta','--commit-trace'])
print('SUITE COMPLETE',flush=True)
