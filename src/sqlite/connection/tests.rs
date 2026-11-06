use super::*;
use crate::model::protocol::WalIdentityV1;
use crate::runtime::engine::RuntimeConfig;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;

struct TestRoots(PathBuf);

impl TestRoots {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let path = std::env::temp_dir().join(format!(
            "granatum-multi-vfs-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestRoots {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn runtime_config(db_id: &str, storage_shard_id: u64) -> RuntimeConfig {
    RuntimeConfig::new_unsafe_local(
        WalIdentityV1 {
            tenant_id: "vfs-test-tenant".to_string(),
            db_id: db_id.to_string(),
            timeline_id: "main".to_string(),
            storage_shard_id,
            shard_incarnation: 1,
            placement_epoch: 1,
        },
        "vfs-test-cluster".to_string(),
    )
    .unwrap()
}

#[test]
fn temp_cache_pragma_is_allowed_only_within_the_platform_bound() {
    let authorize = |database: &CStr, value: &CStr| unsafe {
        storage_pragma_authorizer(
            ptr::null_mut(),
            ffi::SQLITE_PRAGMA,
            c"cache_size".as_ptr(),
            value.as_ptr(),
            database.as_ptr(),
            ptr::null(),
        )
    };
    assert_eq!(authorize(c"temp", c"-64"), ffi::SQLITE_OK);
    assert_eq!(authorize(c"temp", c"16"), ffi::SQLITE_OK);
    assert_eq!(authorize(c"temp", c"-65"), ffi::SQLITE_DENY);
    assert_eq!(authorize(c"temp", c"17"), ffi::SQLITE_DENY);
    assert_eq!(authorize(c"main", c"16"), ffi::SQLITE_DENY);
}

#[test]
fn two_registered_vfs_instances_do_not_cross_route_or_dangle() {
    let roots = TestRoots::new();
    let runtime_one =
        Arc::new(Runtime::open(roots.0.join("one"), runtime_config("db-one", 101)).unwrap());
    let runtime_two =
        Arc::new(Runtime::open(roots.0.join("two"), runtime_config("db-two", 102)).unwrap());
    let vfs_one = Arc::new(RegisteredVfs::new(runtime_one.clone()).unwrap());
    let vfs_two = Arc::new(RegisteredVfs::new(runtime_two.clone()).unwrap());
    assert_ne!(vfs_one.name(), vfs_two.name());

    let (writer_one_ready, wait_for_writer_one) = mpsc::channel();
    let (start_writer_one, writer_one_start) = mpsc::channel();
    let writer_one_vfs = vfs_one.clone();
    let writer_one = thread::spawn(move || -> Result<(), String> {
        let database = Database::open(&writer_one_vfs)?;
        writer_one_ready
            .send(())
            .map_err(|error| error.to_string())?;
        writer_one_start.recv().map_err(|error| error.to_string())?;
        database.exec("CREATE TABLE isolated(value TEXT); INSERT INTO isolated VALUES('one');")
    });
    let (writer_two_ready, wait_for_writer_two) = mpsc::channel();
    let (start_writer_two, writer_two_start) = mpsc::channel();
    let writer_two_vfs = vfs_two.clone();
    let writer_two = thread::spawn(move || -> Result<(), String> {
        let database = Database::open(&writer_two_vfs)?;
        writer_two_ready
            .send(())
            .map_err(|error| error.to_string())?;
        writer_two_start.recv().map_err(|error| error.to_string())?;
        database.exec("CREATE TABLE isolated(value TEXT); INSERT INTO isolated VALUES('two');")
    });
    let one_is_ready = wait_for_writer_one.recv();
    let two_is_ready = wait_for_writer_two.recv();
    let _ = start_writer_one.send(());
    let _ = start_writer_two.send(());
    one_is_ready.unwrap();
    two_is_ready.unwrap();
    let writer_one_result = writer_one.join().unwrap();
    let writer_two_result = writer_two.join().unwrap();
    assert!(
        writer_one_result.is_ok(),
        "writer one failed: {writer_one_result:?}; state={:?}",
        runtime_one.lock_state()
    );
    assert!(
        writer_two_result.is_ok(),
        "writer two failed: {writer_two_result:?}; state={:?}",
        runtime_two.lock_state()
    );

    let database_one = Database::open(&vfs_one).unwrap();
    let database_two = Database::open(&vfs_two).unwrap();
    assert_eq!(
        database_one
            .query_text("SELECT value FROM isolated")
            .unwrap(),
        Some("one".to_string())
    );
    assert_eq!(
        database_two
            .query_text("SELECT value FROM isolated")
            .unwrap(),
        Some("two".to_string())
    );
    assert_eq!(
        database_one.query_text("PRAGMA trusted_schema").unwrap(),
        Some("0".to_string())
    );
    assert!(database_one.exec("PRAGMA trusted_schema=ON").is_err());
    assert!(database_one
        .exec("ATTACH DATABASE ':memory:' AS forbidden")
        .is_err());
    assert!(database_one
        .exec("SELECT load_extension('forbidden')")
        .is_err());

    // Database owns both dependencies. Dropping the caller's handles in
    // the adversarial order cannot invalidate UDF or VFS callback data.
    drop(vfs_one);
    drop(runtime_one);
    database_one
        .exec("INSERT INTO isolated VALUES('still-alive')")
        .unwrap();
    assert_eq!(
        database_one
            .query_text("SELECT count(*) FROM isolated")
            .unwrap(),
        Some("2".to_string())
    );
    assert!(database_one
        .query_text("SELECT granatum_commit_lsn()")
        .unwrap()
        .is_some_and(|lsn| lsn.parse::<u64>().is_ok_and(|lsn| lsn > 0)));
    drop(database_one);
    drop(database_two);
    drop(vfs_two);
    drop(runtime_two);
}

#[test]
fn execution_limits_bound_sql_values_and_vm_work() {
    let roots = TestRoots::new();
    let runtime =
        Arc::new(Runtime::open(roots.0.join("limits"), runtime_config("db-limits", 103)).unwrap());
    let vfs = Arc::new(RegisteredVfs::new(runtime).unwrap());
    let limits = ExecutionLimits {
        max_value_bytes: 1_024,
        max_sql_bytes: 512,
        max_vm_steps: 1_000,
        progress_interval_ops: 1,
        max_execution_time: Duration::from_secs(10),
        ..ExecutionLimits::default()
    };
    let database = Database::open_with_limits(&vfs, limits).unwrap();

    assert_eq!(
        database.query_text("SELECT 42").unwrap(),
        Some("42".to_string())
    );
    let oversized_value = database
        .query_text("SELECT length(randomblob(2048))")
        .unwrap_err();
    assert!(
        oversized_value.contains("too big") || oversized_value.contains("rc=18"),
        "unexpected oversized-value error: {oversized_value}"
    );
    let oversized_sql = format!("SELECT 1 /*{}*/", "x".repeat(600));
    assert!(database
        .query_text(&oversized_sql)
        .unwrap_err()
        .contains("SQL text exceeds"));

    let interrupted = database
        .query_text(
            "WITH RECURSIVE count(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM count WHERE x<1000000) SELECT sum(x) FROM count",
        )
        .unwrap_err();
    assert!(
        interrupted.contains("interrupted")
            || interrupted.contains(&format!("rc={}", ffi::SQLITE_INTERRUPT)),
        "unexpected VM-budget error: {interrupted}"
    );
    assert!(interrupted.contains("SQL VM step budget exhausted"));
    // An interrupted request must not poison the next request's budget.
    assert_eq!(
        database.query_text("SELECT 7").unwrap(),
        Some("7".to_string())
    );
}

#[test]
fn progress_deadline_is_fail_closed_and_context_is_stable() {
    let limits = ExecutionLimits {
        max_execution_time: Duration::from_nanos(1),
        max_vm_steps: u64::MAX,
        progress_interval_ops: 1,
        ..ExecutionLimits::default()
    };
    let progress = Box::new(ProgressState {
        session: crate::runtime::engine::session::SessionClock::for_test(),
        active: Mutex::new(None),
        interrupt_reason: AtomicU8::new(0),
    });
    let guard = progress.arm(&limits).unwrap();
    std::thread::sleep(Duration::from_millis(1));
    let context = (&*progress as *const ProgressState)
        .cast_mut()
        .cast::<c_void>();
    assert_eq!(unsafe { progress_callback(context) }, 1);
    assert_eq!(progress.reason(), "SQL execution deadline exceeded");
    drop(guard);
    assert_eq!(unsafe { progress_callback(context) }, 1);
    assert_eq!(progress.reason(), "execution budget was not armed");
}

#[test]
fn full_request_idempotency_survives_reopen_and_no_wal() {
    use crate::model::request::*;
    let roots = TestRoots::new();
    let config = runtime_config("requests", 801);
    let key = hex::encode(new_key(now_micros().unwrap()).unwrap());
    let request = SqlRequest {
        key: key.clone(),
        statements: vec![SqlStatement {
            sql: "INSERT INTO counter VALUES (?) RETURNING value".into(),
            params: vec![SqlValue::Integer(9223372036854775807)],
        }],
    };
    {
        let runtime = Arc::new(Runtime::open(&roots.0, config.clone()).unwrap());
        let vfs = Arc::new(RegisteredVfs::new(runtime).unwrap());
        let db = Database::open(&vfs).unwrap();
        db.exec("CREATE TABLE counter(value INTEGER)").unwrap();
        let check = SqlRequest {
            key: hex::encode(new_key(now_micros().unwrap()).unwrap()),
            statements: vec![SqlStatement {
                sql: "SELECT 42; -- trailing comment".into(),
                params: vec![],
            }],
        };
        let checked = db.execute_request(&check).unwrap();
        assert!(checked.receipt.error.is_none());
        assert_eq!(checked.results[0].rows[0][0], SqlValue::Integer(42));
        let first = db.execute_request(&request).unwrap();
        assert!(!first.replayed);
        assert!(first.receipt.had_wal);
        assert_eq!(first.results[0].changed_rows, 1);
        assert_eq!(first.results[0].rows[0][0], SqlValue::Integer(i64::MAX));
        let second = db.execute_request(&request).unwrap();
        assert!(second.replayed);
        assert_eq!(first.receipt, second.receipt);
        let mut conflict = request.clone();
        conflict.statements[0].params[0] = SqlValue::Integer(1);
        assert!(db
            .execute_request(&conflict)
            .unwrap_err()
            .contains("IdempotencyConflict"));
        for sql in [
            "UPDATE counter SET value=1 WHERE 0",
            "SELECT * FROM missing_table",
            "COMMIT",
            "INSERT INTO counter VALUES (1); COMMIT",
        ] {
            let r = SqlRequest {
                key: hex::encode(new_key(now_micros().unwrap()).unwrap()),
                statements: vec![SqlStatement {
                    sql: sql.into(),
                    params: vec![],
                }],
            };
            let a = db.execute_request(&r).unwrap();
            assert!(!a.receipt.had_wal);
            let b = db.execute_request(&r).unwrap();
            assert!(b.replayed);
            assert_eq!(a.receipt, b.receipt);
        }
        let expired = SqlRequest {
            key: hex::encode(new_key(now_micros().unwrap() - RETRY_WINDOW_MICROS - 1).unwrap()),
            ..request.clone()
        };
        assert!(db
            .execute_request(&expired)
            .unwrap_err()
            .contains("IdempotencyExpired"));
        assert_eq!(
            db.query_text("SELECT count(*) FROM counter").unwrap(),
            Some("1".into())
        );
        // ATTACH must not turn one logical database into an untracked second
        // MAIN file; earlier writes in the same request must also roll back.
        let attach = SqlRequest {
            key: hex::encode(new_key(now_micros().unwrap()).unwrap()),
            statements: vec![
                SqlStatement {
                    sql: "INSERT INTO counter VALUES (2)".into(),
                    params: vec![],
                },
                SqlStatement {
                    sql: "ATTACH DATABASE ':memory:' AS aux".into(),
                    params: vec![],
                },
            ],
        };
        let rejected = db.execute_request(&attach).unwrap();
        assert!(rejected
            .receipt
            .error
            .as_deref()
            .unwrap()
            .contains("not authorized"));
        assert!(!rejected.receipt.had_wal);
        let retry = db.execute_request(&attach).unwrap();
        assert!(retry.replayed);
        assert_eq!(retry.receipt, rejected.receipt);
        assert_eq!(
            db.query_text("SELECT count(*) FROM counter").unwrap(),
            Some("1".into())
        );
    }
    {
        let runtime = Arc::new(Runtime::open(&roots.0, config).unwrap());
        let vfs = Arc::new(RegisteredVfs::new(runtime).unwrap());
        let db = Database::open(&vfs).unwrap();
        assert!(db.execute_request(&request).unwrap().replayed);
        assert_eq!(
            db.query_text("SELECT count(*) FROM counter").unwrap(),
            Some("1".into())
        );
    }
}

#[test]
fn concurrent_identical_sql_requests_execute_once() {
    use crate::model::request::*;
    let roots = TestRoots::new();
    let runtime =
        Arc::new(Runtime::open(&roots.0, runtime_config("concurrent-requests", 802)).unwrap());
    let vfs = Arc::new(RegisteredVfs::new(runtime).unwrap());
    {
        let db = Database::open(&vfs).unwrap();
        db.exec("CREATE TABLE data(value INTEGER)").unwrap();
    }
    let request = Arc::new(SqlRequest {
        key: hex::encode(new_key(now_micros().unwrap()).unwrap()),
        statements: vec![SqlStatement {
            sql: "INSERT INTO data VALUES(1)".into(),
            params: vec![],
        }],
    });
    let barrier = Arc::new(std::sync::Barrier::new(4));
    let mut workers = Vec::new();
    for _ in 0..4 {
        let vfs = vfs.clone();
        let request = request.clone();
        let barrier = barrier.clone();
        workers.push(thread::spawn(move || {
            barrier.wait();
            let db = Database::open(&vfs).unwrap();
            db.execute_request(&request).unwrap().replayed
        }));
    }
    assert_eq!(
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .filter(|replayed| !*replayed)
            .count(),
        1
    );
    let db = Database::open(&vfs).unwrap();
    assert_eq!(
        db.query_text("SELECT count(*) FROM data").unwrap(),
        Some("1".into())
    );
}

#[test]
fn request_context_does_not_tag_another_threads_debug_transaction() {
    use crate::model::request::*;
    let roots = TestRoots::new();
    let runtime = Arc::new(Runtime::open(&roots.0, runtime_config("request-owner", 803)).unwrap());
    let vfs = Arc::new(RegisteredVfs::new(runtime.clone()).unwrap());
    let token = RequestToken {
        id: new_key(now_micros().unwrap()).unwrap(),
        digest: request_digest(b"owner"),
    };
    *runtime.request_context.lock().unwrap() = Some((thread::current().id(), token.clone()));
    thread::spawn(move || {
        let db = Database::open(&vfs).unwrap();
        db.exec("CREATE TABLE data(value INTEGER)").unwrap();
    })
    .join()
    .unwrap();
    *runtime.request_context.lock().unwrap() = None;
    assert!(runtime.client_request_rpc(token, None).unwrap().is_none());
}
