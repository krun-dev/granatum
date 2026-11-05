#!/usr/bin/env python3
"""Run one owned Keeper over SSH; credentials arrive only through stdin."""
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time


def main():
    os.umask(0o077)
    settings=json.loads(sys.stdin.readline())
    root=Path(settings['root'])
    root.mkdir(parents=True,exist_ok=True)
    config=root.parent/(root.name+'.json')
    config.write_text(json.dumps(settings['config']))
    env=dict(os.environ)
    for key in list(env):
        if key.lower().endswith('_proxy') or key=='GRANATUM_UNSAFE_LOCAL_NO_S3':env.pop(key)
    env.update(settings['environment'])
    def stop(unused_signum,unused_frame):
        raise SystemExit(0)
    for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT):
        signal.signal(sig,stop)
    with (root.parent/(root.name+'-remote.log')).open('a') as log:
        child=subprocess.Popen([settings['binary'],'keeper-node',str(root),settings['cluster'],str(config)],env=env,stdout=log,stderr=log)
        try:
            print(json.dumps(dict(pid=child.pid)),flush=True)
            while child.poll() is None:
                ready,_,_=select.select([sys.stdin],[],[],.1)
                if ready:
                    sys.stdin.readline()
                    break
            return child.returncode or 0
        finally:
            if child.poll() is None:
                child.terminate()
                try:child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill();child.wait()


if __name__=='__main__':
    raise SystemExit(main())
