use super::*;
use crate::sqlite::{connection::Database, vfs::RegisteredVfs};
use std::sync::atomic::{AtomicU64, Ordering};

struct Fixture {
    root: PathBuf,
    runtime: Arc<Runtime>,
    vfs: Arc<RegisteredVfs>,
    keep: bool,
}
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "granatum-native-main-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
        let runtime = Arc::new(
            Runtime::open(
                &root,
                RuntimeConfig::new_unsafe_local(identity, "native-main-test".into()).unwrap(),
            )
            .unwrap(),
        );
        let vfs = Arc::new(RegisteredVfs::new(runtime.clone()).unwrap());
        Self {
            root,
            runtime,
            vfs,
            keep: false,
        }
    }
    fn db(&self) -> Database {
        Database::open(&self.vfs).unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        if !self.keep {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}
fn seed(db: &Database) {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, payload BLOB); WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<512) INSERT INTO t SELECT i,0,zeroblob(2000) FROM n;").unwrap();
    let (log, done) = db.checkpoint().unwrap();
    assert_eq!(log, done);
    db.release_pager();
}
fn sum(db: &Database) -> i64 {
    db.query_text("SELECT sum(v) FROM t")
        .unwrap()
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn main_read_across_pages_returns_the_available_bytes_and_zero_fills_at_eof() {
    let fixture = Fixture::new();
    let db = fixture.db();
    seed(&db);
    let handle = fixture.runtime.open_main_handle();
    let size = Runtime::main_handle_size(&handle);
    let offset = size - 2 * SQLITE_PAGE_SIZE as u64;
    let mut pages = vec![0; 2 * SQLITE_PAGE_SIZE];
    assert!(
        !fixture
            .runtime
            .read_main_at(&handle, offset, &mut pages)
            .unwrap()
            .short_read
    );
    let mut out = vec![0xab; SQLITE_PAGE_SIZE + 32];
    let result = fixture
        .runtime
        .read_main_at(&handle, offset + SQLITE_PAGE_SIZE as u64 - 12, &mut out)
        .unwrap();
    assert!(result.short_read);
    assert_eq!(
        &out[..SQLITE_PAGE_SIZE + 12],
        &pages[SQLITE_PAGE_SIZE - 12..]
    );
    assert_eq!(&out[SQLITE_PAGE_SIZE + 12..], &[0; 20]);
}

#[test]
fn native_checkpoint_keeps_old_readers_and_unmodified_page_versions() {
    let f = Fixture::new();
    let writer = f.db();
    seed(&writer);
    let before = f.runtime.main.read().unwrap().pages.collect(1024);
    let pinned = f.runtime.open_main_handle();
    let reader = f.db();
    reader.exec("BEGIN").unwrap();
    assert_eq!(sum(&reader), 0);
    // Keep the old reader across dozens of writes and partial checkpoints.
    for i in 1..=24 {
        writer.exec("UPDATE t SET v=v+1 WHERE id=1").unwrap();
        let (log, done) = writer.checkpoint().unwrap();
        assert!(done < log);
        assert_eq!(sum(&reader), 0);
        assert_eq!(sum(&writer), i);
    }
    reader.exec("COMMIT").unwrap();
    let (log, done) = writer.checkpoint().unwrap();
    assert_eq!(log, done);
    assert_eq!(sum(&reader), 24);
    let after = f.runtime.main.read().unwrap().pages.collect(1024);
    let unchanged = before
        .iter()
        .filter(|(p, r)| after.get(p).is_some_and(|n| n.key == r.key))
        .count();
    assert!(
        unchanged >= before.len() - 2,
        "unchanged pages were rekeyed"
    );
    // Same MAIN handle sees current physical pages. SQLite, not VFS snapshots,
    // protects old transactions. Neither connection nor MAIN identity changes.
    assert!(Arc::ptr_eq(&pinned.main, &f.runtime.main));
    let before_reset = f.runtime.lock_state().commit_lsn;
    writer.exec("UPDATE t SET v=v+1 WHERE id=2").unwrap();
    assert!(f.runtime.region_view().unwrap().generation_start_lsn >= before_reset);
    writer.checkpoint().unwrap();
    assert_eq!(sum(&writer), 25);
    // Evict every byte: exact references must reconstruct committed history.
    f.runtime.page_cache.clear().unwrap();
    writer.release_pager();
    assert_eq!(sum(&writer), 25);
    assert_eq!(
        writer
            .query_text("PRAGMA integrity_check")
            .unwrap()
            .as_deref(),
        Some("ok")
    );
}

#[test]
fn checkpoint_failure_preserves_successful_writes_and_can_retry() {
    let f = Fixture::new();
    let writer = f.db();
    seed(&writer);
    writer
        .exec("UPDATE t SET v=1 WHERE id IN (1,9,33,80)")
        .unwrap();
    f.runtime.frames.lock().unwrap().fail_after = Some(1);
    assert!(writer.checkpoint().is_err());
    assert_eq!(sum(&writer), 4);
    let (log, done) = writer.checkpoint().unwrap();
    assert_eq!(log, done);
    f.runtime.page_cache.clear().unwrap();
    writer.release_pager();
    assert_eq!(sum(&writer), 4);
    assert_eq!(
        writer
            .query_text("PRAGMA integrity_check")
            .unwrap()
            .as_deref(),
        Some("ok")
    );
}

#[test]
fn rollback_savepoint_and_reused_frames_never_publish_uncommitted_pages() {
    let f = Fixture::new();
    let writer = f.db();
    seed(&writer);
    let start = f.runtime.lock_state().commit_lsn;
    for i in 1..=20 {
        writer
            .exec("BEGIN; UPDATE t SET v=10000; ROLLBACK;")
            .unwrap();
        assert_eq!(f.runtime.lock_state().commit_lsn, start + i - 1);
        writer.exec("BEGIN; UPDATE t SET v=v+1 WHERE id=1; SAVEPOINT s; UPDATE t SET v=50000; ROLLBACK TO s; RELEASE s; COMMIT;").unwrap();
        writer.checkpoint().unwrap();
        f.runtime.page_cache.clear().unwrap();
        writer.release_pager();
        assert_eq!(sum(&writer), i as i64);
    }
    assert_eq!(
        writer
            .query_text("PRAGMA integrity_check")
            .unwrap()
            .as_deref(),
        Some("ok")
    );
}

#[test]
fn native_autovacuum_truncate_and_regrow_do_not_resurrect_pages() {
    let f = Fixture::new();
    let writer = f.db();
    writer
        .storage_test_sql("PRAGMA auto_vacuum=FULL; VACUUM;")
        .unwrap();
    seed(&writer);
    let old_size = f.runtime.main_logical_size();
    writer.exec("DELETE FROM t WHERE id>10;").unwrap();
    writer.checkpoint().unwrap();
    assert!(f.runtime.main_logical_size() < old_size / 2);
    writer.exec("WITH RECURSIVE n(i) AS (VALUES(11) UNION ALL SELECT i+1 FROM n WHERE i<512) INSERT INTO t SELECT i,7,zeroblob(2000) FROM n;").unwrap();
    writer.checkpoint().unwrap();
    f.runtime.page_cache.clear().unwrap();
    writer.release_pager();
    assert_eq!(sum(&writer), 502 * 7);
    assert_eq!(
        writer
            .query_text("PRAGMA integrity_check")
            .unwrap()
            .as_deref(),
        Some("ok")
    );
}

#[test]
fn restart_reuses_authorized_page_versions_without_fetching_the_working_set() {
    let mut f = Fixture::new();
    {
        let db = f.db();
        seed(&db);
        db.exec("UPDATE t SET v=3 WHERE id=1").unwrap();
        db.checkpoint().unwrap();
        assert!(db.try_reset_wal().unwrap());
        db.release_pager();
        assert_eq!(sum(&db), 3);
    }
    let root = f.root.clone();
    let identity = f.runtime.identity.clone();
    f.keep = true;
    drop(f);
    let runtime = Arc::new(
        Runtime::open(
            &root,
            RuntimeConfig::new_unsafe_local(identity, "native-main-test".into()).unwrap(),
        )
        .unwrap(),
    );
    let vfs = Arc::new(RegisteredVfs::new(runtime.clone()).unwrap());
    let db = Database::open(&vfs).unwrap();
    assert_eq!(sum(&db), 3);
    assert_eq!(
        runtime.page_rpc_calls.load(Ordering::Relaxed),
        0,
        "restart fetched an already authorized L2 page"
    );
    assert!(runtime.page_cache.stats().disk_hits > 0);
    drop(db);
    drop(vfs);
    drop(runtime);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn mmap_pins_survive_checkpoint_replacement_and_cache_eviction() {
    let f = Fixture::new();
    let db = f.db();
    seed(&db);
    let handle = f.runtime.open_main_handle();
    let pointer = f
        .runtime
        .fetch_main(&handle, 0, SQLITE_PAGE_SIZE)
        .unwrap()
        .unwrap();
    let before =
        unsafe { std::slice::from_raw_parts(pointer as *const u8, SQLITE_PAGE_SIZE) }.to_vec();
    assert_eq!(
        f.runtime.fetch_main(&handle, 0, SQLITE_PAGE_SIZE).unwrap(),
        Some(pointer)
    );
    db.exec("UPDATE t SET v=123 WHERE id=1").unwrap();
    db.checkpoint().unwrap();
    f.runtime.page_cache.clear().unwrap();
    assert_eq!(
        unsafe { std::slice::from_raw_parts(pointer as *const u8, SQLITE_PAGE_SIZE) },
        before
    );
    assert!(Runtime::unfetch_main(&handle, 0, 0).is_err());
    Runtime::unfetch_main(&handle, 0, pointer).unwrap();
    Runtime::unfetch_main(&handle, 0, pointer).unwrap();
    Runtime::unfetch_main(&handle, 0, 0).unwrap();
    assert!(Runtime::unfetch_main(&handle, 0, pointer).is_err());
    assert_eq!(sum(&db), 123);
    if std::env::var_os("GRANATUM_COMPUTE_MMAP_BYTES").is_some() {
        // A backfilled WAL can still serve reads without consulting MAIN.
        // Reset it, populate the cache, then release SQLite's own pager so the
        // measured scan must use resident MAIN candidates through xFetch.
        assert!(db.try_reset_wal().unwrap());
        db.release_pager();
        assert_eq!(sum(&db), 123);
        db.release_pager();
        let pins = f.runtime.page_cache.stats().pin_acquisitions;
        assert_eq!(sum(&db), 123);
        assert!(
            f.runtime.page_cache.stats().pin_acquisitions > pins,
            "SQLite never used xFetch for the resident MAIN scan"
        );
    }
}

#[test]
fn checkpoint_advances_retention_only_after_full_backfill_and_retires_after_last_io() {
    let f = Fixture::new();
    let writer = f.db();
    seed(&writer);
    let old = f.runtime.main.read().unwrap().retained.clone().unwrap();
    let reader = f.db();
    reader.exec("BEGIN").unwrap();
    assert_eq!(sum(&reader), 0);
    writer.exec("UPDATE t SET v=7 WHERE id=1").unwrap();
    let (log, done) = writer.checkpoint().unwrap();
    assert!(done < log);
    assert_eq!(
        f.runtime
            .main
            .read()
            .unwrap()
            .retained
            .as_ref()
            .unwrap()
            .token,
        old.token
    );
    reader.exec("COMMIT").unwrap();
    let (log, done) = writer.checkpoint().unwrap();
    assert_eq!(log, done);
    let current = f.runtime.main.read().unwrap().retained.clone().unwrap();
    assert!(current.floor > old.floor);
    assert_ne!(current.token, old.token);
    let read = |token, cut| {
        f.runtime.keeper_rpc.read_pages(
            &f.runtime.keeper_endpoint,
            &f.runtime.identity,
            vec![1],
            0,
            cut,
            token,
        )
    };
    // The local Arc represents a remote foreground read or queued prefetch.
    std::thread::sleep(std::time::Duration::from_millis(150));
    assert!(read(old.token, old.floor).is_ok());
    let (token, cut) = (old.token, old.floor);
    drop(old);
    let until = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while read(token, cut).is_ok() {
        assert!(
            std::time::Instant::now() < until,
            "retired view was never released"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    f.runtime.page_cache.clear().unwrap();
    writer.release_pager();
    assert_eq!(sum(&writer), 7);
    assert!(read(current.token, current.floor).is_ok());
}

#[test]
fn restart_after_hot_updates_reuses_unchanged_pages_without_a_post_write_scan() {
    let mut f = Fixture::new();
    {
        let db = f.db();
        seed(&db);
        assert_eq!(sum(&db), 0);
        f.runtime.page_cache.drain().unwrap();
        for _ in 0..60 {
            db.exec("UPDATE t SET v=v+1 WHERE id=1").unwrap();
            db.checkpoint().unwrap();
            assert!(db.try_reset_wal().unwrap());
        }
        // No full scan stamps the unchanged pages at the final cut.
    }
    let root = f.root.clone();
    let identity = f.runtime.identity.clone();
    f.keep = true;
    drop(f);
    let runtime = Arc::new(
        Runtime::open(
            &root,
            RuntimeConfig::new_unsafe_local(identity, "native-main-test".into()).unwrap(),
        )
        .unwrap(),
    );
    let vfs = Arc::new(RegisteredVfs::new(runtime.clone()).unwrap());
    let db = Database::open(&vfs).unwrap();
    assert_eq!(sum(&db), 60);
    let calls = runtime.page_rpc_calls.load(Ordering::Relaxed);
    if cfg!(feature = "benchmarks") && std::env::var("BENCH_COMMIT_CACHE").as_deref() == Ok("false")
    {
        // The deliberately unadmitted modified page may need one read. All
        // unchanged pages must still reuse their persisted visibility proof.
        assert!(calls <= 1, "unchanged working set was fetched: {calls}");
    } else {
        assert_eq!(calls, 0, "restart fetched an already authorized L2 page");
    }
    assert!(runtime.page_cache.stats().disk_hits > 0);
    drop(db);
    drop(vfs);
    drop(runtime);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn malformed_keeper_pages_never_become_main_references() {
    use crate::keeper::rpc::{ReadPageEntry, RpcHandler, RpcRequest, RpcResponse, RpcServer};
    #[derive(Debug)]
    struct Reply(Mutex<Vec<ReadPageEntry>>);
    impl RpcHandler for Reply {
        fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
            assert!(matches!(request, RpcRequest::ReadPages { .. }));
            Ok(RpcResponse::Pages(self.0.lock().unwrap().clone()))
        }
    }
    let f = Fixture::new();
    let mut runtime = Runtime::open(
        f.root.join("malformed-replies"),
        RuntimeConfig::new_unsafe_local(f.runtime.identity.clone(), "page-validation".into())
            .unwrap(),
    )
    .unwrap();
    let replies = Arc::new(Reply(Mutex::new(Vec::new())));
    let server = RpcServer::bind("127.0.0.1:0", replies.clone()).unwrap();
    runtime.keeper_endpoint = server.endpoint().into();
    runtime.keeper_rpc = RpcClient::default();
    let pinned = runtime.open_main_handle();
    let retained = runtime.main.read().unwrap().retained.clone().unwrap();
    let base = Arc::new(BaseImage {
        head_lsn: 2,
        logical_page_count: 2,
    });
    let good = ReadPageEntry {
        page_no: 2,
        result: ReadPageResult::Found {
            source_lsn: 2,
            page: vec![7; SQLITE_PAGE_SIZE],
        },
    };
    let short = ReadPageEntry {
        page_no: 2,
        result: ReadPageResult::Found {
            source_lsn: 2,
            page: vec![7; 3],
        },
    };
    *replies.0.lock().unwrap() = vec![short];
    assert!(
        runtime
            .resolve_baseline(&pinned, &base, 2, &retained)
            .is_err(),
        "short page became a MAIN reference"
    );
    assert!(!runtime.page_cache.contains(PageKey {
        version: 2,
        page_no: 2
    }));
    let expected = PageRef {
        key: PageKey {
            version: 2,
            page_no: 2,
        },
        checksum: crate::model::objects::checksum(&vec![7; SQLITE_PAGE_SIZE]),
        read_lsn: 2,
    };
    for result in [
        ReadPageResult::Found {
            source_lsn: 1,
            page: vec![7; SQLITE_PAGE_SIZE],
        },
        ReadPageResult::Found {
            source_lsn: 2,
            page: vec![8; SQLITE_PAGE_SIZE],
        },
        ReadPageResult::NotInTail,
    ] {
        *replies.0.lock().unwrap() = vec![ReadPageEntry { page_no: 2, result }];
        assert!(runtime
            .read_references(&pinned, Some(&base), expected, &retained)
            .is_err());
    }
    for entries in [
        vec![],
        vec![good.clone(), good.clone()],
        vec![ReadPageEntry {
            page_no: 1,
            ..good.clone()
        }],
    ] {
        *replies.0.lock().unwrap() = entries;
        assert!(runtime
            .resolve_baseline(&pinned, &base, 2, &retained)
            .is_err());
    }
    let batch_base = Arc::new(BaseImage {
        head_lsn: 2,
        logical_page_count: 3,
    });
    for entries in [
        vec![
            good.clone(),
            ReadPageEntry {
                page_no: 3,
                result: ReadPageResult::Found {
                    source_lsn: 2,
                    page: vec![9; 3],
                },
            },
        ],
        vec![
            ReadPageEntry {
                page_no: 3,
                ..good.clone()
            },
            good.clone(),
        ],
    ] {
        *pinned.readahead.lock().unwrap() = ReadAhead::default();
        pinned
            .readahead
            .lock()
            .unwrap()
            .count(1, runtime.page_cache.capacity());
        *replies.0.lock().unwrap() = entries;
        assert!(runtime
            .resolve_baseline(&pinned, &batch_base, 2, &retained)
            .is_err());
        assert!(
            !runtime.page_cache.contains(expected.key),
            "invalid batch partially populated the cache"
        );
    }
    *pinned.readahead.lock().unwrap() = ReadAhead::default();
    *replies.0.lock().unwrap() = vec![good];
    assert_eq!(
        runtime
            .read_references(&pinned, Some(&base), expected, &retained)
            .unwrap(),
        vec![7; SQLITE_PAGE_SIZE]
    );
}
