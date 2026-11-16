use super::*;
use crate::sqlite::{connection::Database, vfs::RegisteredVfs};
#[test]
fn expired_compute_cannot_read_hot_pages_and_takeover_starts_at_lazy_head() {
    let root = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("granatum-session-handoff-{}", std::process::id()));
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let config =
        RuntimeConfig::new_unsafe_local(identity.clone(), "session-handoff".into()).unwrap();
    let a = Arc::new(Runtime::open(root.join("a"), config.clone()).unwrap());
    let av = Arc::new(RegisteredVfs::new(a.clone()).unwrap());
    let adb = Database::open(&av).unwrap();
    adb.exec("CREATE TABLE t(v); INSERT INTO t VALUES(11)")
        .unwrap();
    assert_eq!(
        adb.query_text("SELECT v FROM t").unwrap(),
        Some("11".into())
    );
    let old_epoch = a.lock_state().writer_epoch;
    let old_head = a.lock_state().commit_lsn;
    let connection = a._keeper_connection.clone();
    let mut other_db = identity.clone();
    other_db.db_id.push_str("-other");
    let wrapper = connection.for_region(&other_db).unwrap();
    assert!(!Arc::ptr_eq(&connection, &wrapper));
    assert_eq!(
        scheduler::RegionKey::from(connection.as_ref()),
        scheduler::RegionKey::from(wrapper.as_ref()),
    );
    // Stop renewal without releasing ownership, as a suspended Compute.
    a.session
        .as_ref()
        .unwrap()
        .clock
        .stopped
        .store(true, Ordering::Release);
    assert!(
        adb.query_text("SELECT v FROM t").is_err(),
        "hot pager bypassed lease fence"
    );
    let b = Arc::new(
        Runtime::open_inner(
            root.join("b"),
            config,
            runtime_resource_limits_from_env().unwrap(),
            Some(connection),
            None,
        )
        .unwrap(),
    );
    assert!(b.lock_state().writer_epoch > old_epoch);
    assert_eq!(b.lock_state().commit_lsn, old_head);
    assert_eq!(b.lock_state().last_frame, 0);
    assert_eq!(
        b.page_rpc_calls.load(Ordering::Relaxed),
        0,
        "startup downloaded pages/WAL"
    );
    let head = b.region_view().unwrap();
    assert!(matches!(
        a.keeper_rpc.rotate_wal_session(
            &a.keeper_endpoint,
            &a.identity,
            old_epoch,
            head.commit_lsn,
            head.commit_digest,
        ),
        Err(RpcError::Fenced { .. })
    ));
    let bv = Arc::new(RegisteredVfs::new(b.clone()).unwrap());
    let bdb = Database::open(&bv).unwrap();
    assert_eq!(
        bdb.query_text("SELECT v FROM t").unwrap(),
        Some("11".into())
    );
    bdb.exec("UPDATE t SET v=22").unwrap();
    assert!(adb.exec("UPDATE t SET v=33").is_err());
    assert!(adb.query_text("SELECT v FROM t").is_err());
    assert_eq!(
        bdb.query_text("SELECT v FROM t").unwrap(),
        Some("22".into())
    );
    drop(adb);
    drop(av);
    drop(a);
    drop(bdb);
    drop(bv);
    drop(b);
    std::fs::remove_dir_all(root).unwrap();
}
