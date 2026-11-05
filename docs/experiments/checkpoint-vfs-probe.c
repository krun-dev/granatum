/* Design probe: exercise real upstream SQLite checkpoint callbacks.
 * cc -O2 -Ivendor/sqlite docs/experiments/checkpoint-vfs-probe.c \
 *    vendor/sqlite/sqlite3.c -lpthread -lm -o /tmp/checkpoint-vfs-probe
 * /tmp/checkpoint-vfs-probe
 * This delegates storage to the native VFS. It is not a production VFS.
 */
#include "sqlite3.h"
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

typedef struct File { sqlite3_file base; sqlite3_file *real; int flags; } File;
static sqlite3_vfs *parent;
static int enabled, active, starts, dones, syncs, writes, matched, inject_failure;
static int token_valid, token_page, token_frame;
static uint64_t token_hash;
static const char *case_name;
static sqlite3_io_methods methods;
#define F(f) ((File *)(f))
#define R(f) (F(f)->real)
#define M(f) (R(f)->pMethods)
#define IS_MAIN(f) (F(f)->flags & SQLITE_OPEN_MAIN_DB)
#define IS_WAL(f) (F(f)->flags & SQLITE_OPEN_WAL)
static uint64_t hash(const void *bytes, int n) {
    const unsigned char *p = bytes; uint64_t h = UINT64_C(14695981039346656037);
    for (int i=0; i<n; i++) h = (h ^ p[i]) * UINT64_C(1099511628211);
    return h;
}
static int close_file(sqlite3_file *f) { return M(f)->xClose(R(f)); }
static int read_file(sqlite3_file *f, void *buf, int n, sqlite3_int64 off) {
    int rc = M(f)->xRead(R(f),buf,n,off);
    if (rc==SQLITE_OK && active && IS_WAL(f) && n==4096 && off>=56 && (off-56)%4120==0) {
        unsigned char h[4];
        assert(M(f)->xRead(R(f),h,4,off-24)==SQLITE_OK);
        token_page = ((unsigned)h[0]<<24)|((unsigned)h[1]<<16)|((unsigned)h[2]<<8)|h[3];
        token_frame = (int)((off-56)/4120)+1;
        token_hash = hash(buf,n); token_valid = 1;
    }
    return rc;
}
static int write_file(sqlite3_file *f, const void *buf, int n, sqlite3_int64 off) {
    if (active && IS_MAIN(f)) {
        assert(n==4096 && off%4096==0 && token_valid);
        assert(token_page==off/4096+1 && token_hash==hash(buf,n));
        writes++; matched++; token_valid=0;
        printf("%s main_write page=%d source_frame=%d matched=1\n",case_name,token_page,token_frame);
        if (inject_failure && writes==1) {
            printf("%s injected_main_write_error\n",case_name);
            return SQLITE_IOERR_WRITE;
        }
    }
    return M(f)->xWrite(R(f),buf,n,off);
}
static int truncate_file(sqlite3_file *f, sqlite3_int64 n) { return M(f)->xTruncate(R(f),n); }
static int sync_file(sqlite3_file *f,int flags) {
    if (enabled && IS_MAIN(f)) { syncs++; printf("%s main_sync\n",case_name); }
    return M(f)->xSync(R(f),flags);
}
static int size_file(sqlite3_file *f,sqlite3_int64 *n) { return M(f)->xFileSize(R(f),n); }
static int lock_file(sqlite3_file *f,int n) { return M(f)->xLock(R(f),n); }
static int unlock_file(sqlite3_file *f,int n) { return M(f)->xUnlock(R(f),n); }
static int reserved_file(sqlite3_file *f,int *n) { return M(f)->xCheckReservedLock(R(f),n); }
static int control_file(sqlite3_file *f,int op,void *arg) {
    if (enabled && IS_MAIN(f) && op==SQLITE_FCNTL_CKPT_START) {
        active=1; token_valid=0; starts++; printf("%s ckpt_start\n",case_name);
    }
    if (enabled && IS_MAIN(f) && op==SQLITE_FCNTL_CKPT_DONE) {
        dones++; active=0; printf("%s ckpt_done\n",case_name);
    }
    return M(f)->xFileControl(R(f),op,arg);
}
static int sector_file(sqlite3_file *f) { return M(f)->xSectorSize(R(f)); }
static int device_file(sqlite3_file *f) { return M(f)->xDeviceCharacteristics(R(f)); }
static int shm_map(sqlite3_file *f,int i,int n,int ext,void volatile **p) { return M(f)->xShmMap(R(f),i,n,ext,p); }
static int shm_lock(sqlite3_file *f,int i,int n,int flags) { return M(f)->xShmLock(R(f),i,n,flags); }
static void shm_barrier(sqlite3_file *f) { M(f)->xShmBarrier(R(f)); }
static int shm_unmap(sqlite3_file *f,int del) { return M(f)->xShmUnmap(R(f),del); }
static int fetch_file(sqlite3_file *f,sqlite3_int64 off,int n,void **p) {
    *p=NULL; return M(f)->iVersion>=3 && M(f)->xFetch ? M(f)->xFetch(R(f),off,n,p):SQLITE_OK;
}
static int unfetch_file(sqlite3_file *f,sqlite3_int64 off,void *p) {
    return M(f)->iVersion>=3 && M(f)->xUnfetch ? M(f)->xUnfetch(R(f),off,p):SQLITE_OK;
}
static int open_file(sqlite3_vfs *v,const char *name,sqlite3_file *raw,int flags,int *out) {
    (void)v; File *f=F(raw); memset(f,0,sizeof(*f));
    size_t aligned=(sizeof(*f)+15)&~(size_t)15;
    f->real=(sqlite3_file *)((char *)raw+aligned); f->flags=flags;
    int rc=parent->xOpen(parent,name,f->real,flags,out);
    if (rc==SQLITE_OK) f->base.pMethods=&methods;
    return rc;
}
static void sql(sqlite3 *db,const char *s) {
    char *error=NULL; int rc=sqlite3_exec(db,s,NULL,NULL,&error);
    if (rc!=SQLITE_OK) { fprintf(stderr,"SQL failed rc=%d %s\n",rc,error?error:""); exit(1); }
    sqlite3_free(error);
}
static int scalar(sqlite3 *db,const char *s) {
    sqlite3_stmt *q=NULL; assert(sqlite3_prepare_v2(db,s,-1,&q,NULL)==SQLITE_OK);
    assert(sqlite3_step(q)==SQLITE_ROW); int n=sqlite3_column_int(q,0);
    assert(sqlite3_finalize(q)==SQLITE_OK); return n;
}
static sqlite3 *open_db(const char *path) {
    sqlite3 *db=NULL;
    assert(sqlite3_open_v2(path,&db,SQLITE_OPEN_READWRITE|SQLITE_OPEN_CREATE,"checkpoint-probe")==SQLITE_OK);
    sql(db,"PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=0; PRAGMA mmap_size=0;");
    return db;
}
static int checkpoint(sqlite3 *db,const char *label,int fail,int *log,int *backfill) {
    case_name=label; starts=dones=syncs=writes=matched=0; active=token_valid=0;
    inject_failure=fail; enabled=1;
    int rc=sqlite3_wal_checkpoint_v2(db,"main",SQLITE_CHECKPOINT_PASSIVE,log,backfill);
    enabled=active=inject_failure=0;
    printf("%s result rc=%d starts=%d dones=%d main_syncs=%d writes=%d matched=%d log=%d backfill=%d\n",
           label,rc,starts,dones,syncs,writes,matched,*log,*backfill);
    return rc;
}
int main(void) {
    parent=sqlite3_vfs_find(NULL); assert(parent);
    methods=(sqlite3_io_methods){3,close_file,read_file,write_file,truncate_file,sync_file,size_file,
        lock_file,unlock_file,reserved_file,control_file,sector_file,device_file,
        shm_map,shm_lock,shm_barrier,shm_unmap,fetch_file,unfetch_file};
    sqlite3_vfs v=*parent; v.zName="checkpoint-probe"; v.xOpen=open_file; v.pNext=NULL;
    v.szOsFile=(int)((sizeof(File)+15)&~(size_t)15)+parent->szOsFile;
    assert(sqlite3_vfs_register(&v,0)==SQLITE_OK);
    char directory[]="/tmp/granatum-checkpoint-probe-XXXXXX"; assert(mkdtemp(directory));
    char path[512]; snprintf(path,sizeof(path),"%s/test.sqlite",directory);
    sqlite3 *writer=open_db(path);
    printf("sqlite_sourceid=%s\n",sqlite3_sourceid());
    sql(writer,"CREATE TABLE t(id INTEGER PRIMARY KEY,v INTEGER NOT NULL,payload BLOB);"
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<128) INSERT INTO t SELECT x,0,zeroblob(2000) FROM n;");
    assert(sqlite3_wal_checkpoint_v2(writer,"main",SQLITE_CHECKPOINT_TRUNCATE,NULL,NULL)==SQLITE_OK);
    sql(writer,"UPDATE t SET v=v+1 WHERE id BETWEEN 1 AND 4;");
    sqlite3 *reader=open_db(path); sql(reader,"BEGIN;");
    assert(scalar(reader,"SELECT sum(v) FROM t")==4);
    sql(writer,"UPDATE t SET v=v+1 WHERE id BETWEEN 5 AND 8;");
    int log,backfill;
    assert(checkpoint(writer,"partial",0,&log,&backfill)==SQLITE_OK);
    assert(starts==1 && dones==1 && syncs==0 && matched>0 && backfill<log);
    assert(scalar(reader,"SELECT sum(v) FROM t")==4);
    assert(scalar(writer,"SELECT sum(v) FROM t")==8);
    sql(reader,"COMMIT;");
    assert(checkpoint(writer,"complete",0,&log,&backfill)==SQLITE_OK);
    assert(starts==1 && dones==1 && syncs==1 && matched>0 && backfill==log);
    sql(writer,"UPDATE t SET v=v+1 WHERE id BETWEEN 9 AND 12;");
    assert(checkpoint(writer,"failure",1,&log,&backfill)==SQLITE_IOERR);
    assert(starts==1 && dones==1 && syncs==0 && matched==1);
    assert(scalar(writer,"SELECT sum(v) FROM t")==12);
    assert(checkpoint(writer,"retry",0,&log,&backfill)==SQLITE_OK);
    assert(backfill==log);
    assert(scalar(writer,"SELECT count(*) FROM pragma_integrity_check WHERE integrity_check!='ok'")==0);
    assert(sqlite3_close(reader)==SQLITE_OK); assert(sqlite3_close(writer)==SQLITE_OK);
    char side[520]; unlink(path); snprintf(side,sizeof(side),"%s-wal",path); unlink(side);
    snprintf(side,sizeof(side),"%s-shm",path); unlink(side); assert(rmdir(directory)==0);
    assert(sqlite3_vfs_unregister(&v)==SQLITE_OK);
    puts("PASS: WAL-to-MAIN attribution, old snapshot, partial checkpoint without MAIN sync, DONE after write error, retry integrity.");
    return 0;
}
