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
        scheduler::RegionKey::for_stream(&connection.client, &identity),
        scheduler::RegionKey::for_stream(&wrapper.client, &other_db),
    );
    // A missed deadline alone must leave the owner available for renewal.
    a.session_clock().deadline.store(0, Ordering::Release);
    assert!(!a.requires_reopen());
    // Stop renewal without releasing ownership, as a suspended Compute.
    a.session
        .as_ref()
        .unwrap()
        .clock
        .stopped
        .store(true, Ordering::Release);
    assert!(a.requires_reopen());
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

#[test]
fn scheduled_renewal_does_not_pin_the_embedded_keeper_after_close() {
    let root = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("granatum-renewal-close-{}", std::process::id()));
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let config = RuntimeConfig::new_unsafe_local(identity, "renewal-close".into()).unwrap();
    let runtime = Runtime::open(&root, config.clone()).unwrap();
    // Keep the same reference a scheduler worker takes while inspecting a batch.
    let pending = runtime.session.as_ref().unwrap().renewal.clone();
    let host = Arc::downgrade(runtime._keeper_connection._host.as_ref().unwrap());
    drop(runtime);
    assert!(
        host.upgrade().is_none(),
        "background renewal retained the local Keeper"
    );
    let reopened = Runtime::open(&root, config).unwrap();
    assert!(pending.clock.stopped.load(Ordering::Acquire));
    drop(reopened);
    std::fs::remove_dir_all(root).unwrap();
}
