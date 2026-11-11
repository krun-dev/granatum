#!/usr/bin/env python3
"""Run one owned Keeper over SSH; credentials arrive only through stdin."""
import json
import os
from pathlib import Path
import select
import shutil
import signal
import subprocess
import sys
import time


def main():
    os.umask(0o077)
    settings=json.loads(sys.stdin.readline())
    root=Path(settings['root'])
    if settings.get('operation') == 'clear_object_cache':
        # Only disposable cache below this task's generated run/node paths.
        allowed=[Path('/mnt/vdb/granatum-bench-20261105-cold-cache'), Path('/mnt/vdb/granatum-read-path-20261105'), Path('/mnt/vdb/granatum-refactor')]
        if not any(expected in root.parents for expected in allowed) or not root.name.startswith('node-') or root.parent.name != 'keepers' or not any(p.name.startswith('run-') for p in root.parents):
            raise RuntimeError('cache path is outside owned benchmark run')
        for name in ('object-cache-v1', 'base-fast-cache-v1', 'journal-cache-v1'):
            path=root/name
            if path.exists():
                if any(p.is_symlink() for p in [path]+list(path.parents)):
                    raise RuntimeError('refusing symlink cache path')
                shutil.rmtree(str(path))
        return 0
    root.mkdir(parents=True,exist_ok=True)
    config=root.parent/(root.name+'.json')
    config.write_text(json.dumps(settings['config']))
    env=dict(os.environ)
    for key in list(env):
        if key.lower().endswith('_proxy') or key=='GRANATUM_UNSAFE_LOCAL_NO_S3':env.pop(key)
    env.update(settings['environment'])
    env.setdefault('GRANATUM_BASE_DISK_CACHE_BYTES', '1073741824')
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
