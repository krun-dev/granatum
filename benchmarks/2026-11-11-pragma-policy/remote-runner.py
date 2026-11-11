import os, subprocess, sys
root='/mnt/vdb/granatum-pragma-20261111'
fixture='/mnt/vdb/granatum-read-path-20261105'
runtime='/root/granatum-bench-20261105-3host/runtime'
env=dict(os.environ, LC_ALL='C', CARGO_HOME=root+'/cargo-home', RUSTC=fixture+'/rustc', RUSTDOC='/mnt/vdb/granatum-consolidation-20261111/rustdoc', CARGO_BUILD_JOBS='6', CARGO_TARGET_DIR=root+'/target', CARGO_PROFILE_DEV_DEBUG='0', TMPDIR=root+'/tmp', GRANATUM_BASE_DISK_CACHE_BYTES='1073741824', GRANATUM_PAGE_CACHE_BYTES='67108864', PATH='/mnt/vdb/granatum-consolidation-20261111/python/bin:/mnt/vdb/granatum-consolidation-20261111/lint/bin:/opt/rh/devtoolset-8/root/usr/bin:'+os.environ['PATH'], RUSTFLAGS='-C link-arg=-Wl,--dynamic-linker='+runtime+'/ld-linux-x86-64.so.2 -C link-arg=-Wl,-rpath,'+runtime)
env.pop('SQLITE_DIR',None)
env.update(GRANATUM_BIN=root+'/target/debug/granatum', SQLTEST_ROOT='/mnt/vdb/granatum-consolidation-20261111/turso', SQLTEST_BIN='/mnt/vdb/granatum-consolidation-20261111/turso-target/debug/sqltest', SQLTEST_SQLITE_BIN=root+'/target/debug/examples/sqlite-shell')
command=sys.argv[2:]
with open(root+'/logs/'+sys.argv[1]+'.log','w') as log:
 result=subprocess.run(command,env=env,cwd=root+'/source',stdout=log,stderr=subprocess.STDOUT)
print('exit:',result.returncode)
with open(root+'/logs/'+sys.argv[1]+'.log') as log: print(log.read()[-7000:])
sys.exit(result.returncode)
