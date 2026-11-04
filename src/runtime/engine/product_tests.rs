use super::*;
use std::os::unix::fs::symlink;
use std::sync::atomic::{AtomicU64, Ordering};

#[test]
fn canonical_empty_base_is_one_wal_mode_sqlite_page() {
    let page = empty_sqlite_page();
    assert_eq!(page.len(), SQLITE_PAGE_SIZE);
    assert_eq!(&page[..16], b"SQLite format 3\0");
    assert_eq!(u16::from_be_bytes(page[16..18].try_into().unwrap()), 4096);
    assert_eq!((page[18], page[19]), (2, 2));
    assert_eq!(u32::from_be_bytes(page[28..32].try_into().unwrap()), 1);
    assert_eq!(page[100], 13);
}

#[test]
fn temp_quota_is_per_file_and_aggregate() {
    let quota = TempQuota::new(8, 10).unwrap();
    quota.resize(0, 6).unwrap();
    assert_eq!(quota.active_bytes(), 6);
    assert!(quota.resize(0, 5).is_err());
    assert!(quota.resize(6, 9).is_err());
    quota.resize(6, 4).unwrap();
    quota.resize(0, 6).unwrap();
    assert_eq!(quota.active_bytes(), 10);
    quota.release(4);
    quota.release(6);
    assert_eq!(quota.active_bytes(), 0);
}

#[test]
fn configured_compute_wal_limit_fits_protocol_record() {
    assert_eq!(bounded_quota_u64("quota", None, 4, 2, 8), Ok(4));
    assert_eq!(bounded_quota_u64("quota", Some("8"), 4, 2, 8), Ok(8));
    assert!(bounded_quota_u64("quota", Some("1"), 4, 2, 8).is_err());
    assert!(bounded_quota_u64("quota", Some("9"), 4, 2, 8).is_err());
    assert!(bounded_quota_u64("quota", Some("wat"), 4, 2, 8).is_err());
    assert!(TempQuota::new(0, 1).is_err());
    assert!(TempQuota::new(2, 1).is_err());
    assert!(TempQuota::new(1, 1).is_ok());

    let valid = RuntimeResourceLimits {
        max_compute_wal_bytes: MIN_COMPUTE_WAL_BYTES,
        wal_session_rotation_bytes: 1,
        wal_idle_rotation_bytes: 1,
        wal_idle_rotation_ms: 1000,
        max_temp_file_bytes: 1,
        max_temp_bytes: 1,
        page_cache_bytes: SQLITE_PAGE_SIZE as u64,
        page_cache_pages: 1,
    };
    assert!(valid.validate().is_ok());
    assert!(RuntimeResourceLimits {
        page_cache_pages: MAX_PAGE_CACHE_PAGES + 1,
        ..valid
    }
    .validate()
    .is_err());
    assert!(RuntimeResourceLimits {
        page_cache_bytes: MAX_PAGE_CACHE_BYTES + 1,
        ..valid
    }
    .validate()
    .is_err());
}

#[test]
fn production_storage_policy_fails_closed_without_s3() {
    let identity = WalIdentityV1 {
        tenant_id: "tenant".to_string(),
        db_id: "database".to_string(),
        timeline_id: "main".to_string(),
        storage_shard_id: 1,
        shard_incarnation: 1,
        placement_epoch: 1,
    };
    let production = RuntimeConfig::new(identity.clone(), "cluster".to_string()).unwrap();
    assert_eq!(production.storage_policy, StoragePolicy::S3Required);
    assert!(validate_storage_policy_configuration(production.storage_policy, false).is_err());
    assert!(validate_storage_policy_configuration(production.storage_policy, true).is_ok());

    let unsafe_local = RuntimeConfig::new_unsafe_local(identity, "cluster".to_string()).unwrap();
    assert_eq!(unsafe_local.storage_policy, StoragePolicy::UnsafeLocal);
    assert!(validate_storage_policy_configuration(unsafe_local.storage_policy, false).is_ok());
    assert!(validate_storage_policy_configuration(unsafe_local.storage_policy, true).is_err());
}

#[test]
fn direct_runtime_identity_marker_fences_root_reuse() {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let root = std::env::temp_dir().join(format!(
        "granatum-runtime-identity-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let first = WalIdentityV1 {
        tenant_id: "tenant".to_string(),
        db_id: "first".to_string(),
        timeline_id: "main".to_string(),
        storage_shard_id: 1,
        shard_incarnation: 1,
        placement_epoch: 1,
    };
    let mut second = first.clone();
    second.db_id = "second".to_string();

    ensure_direct_runtime_identity(&root, &first).unwrap();
    ensure_direct_runtime_identity(&root, &first).unwrap();
    assert!(ensure_direct_runtime_identity(&root, &second)
        .unwrap_err()
        .contains("another database identity"));
    fs::remove_file(root.join(DIRECT_IDENTITY_MARKER)).unwrap();
    fs::remove_dir(root).unwrap();
}

#[test]
fn runtime_open_rejects_disposable_path_symlinks() {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let suffix = NEXT.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!(
        "granatum-runtime-layout-{}-{suffix}",
        std::process::id()
    ));
    let external = std::env::temp_dir().join(format!(
        "granatum-runtime-layout-external-{}-{suffix}",
        std::process::id()
    ));
    fs::create_dir(&root).unwrap();
    fs::create_dir(&external).unwrap();
    fs::write(external.join("sentinel"), b"keep").unwrap();
    symlink(&external, root.join("compute")).unwrap();

    let error = prepare_runtime_directories(&root).unwrap_err();
    assert!(error.contains("compute path must be a real directory"));
    assert_eq!(fs::read(external.join("sentinel")).unwrap(), b"keep");

    fs::remove_file(root.join("compute")).unwrap();
    prepare_runtime_directories(&root).unwrap();
    symlink(
        external.join("sentinel"),
        root.join("wal-service/state.tmp"),
    )
    .unwrap();
    let error = prepare_runtime_directories(&root).unwrap_err();
    assert!(error.contains("Runtime state temporary path must be absent or a regular file"));
    assert_eq!(fs::read(external.join("sentinel")).unwrap(), b"keep");

    fs::remove_file(root.join("wal-service/state.tmp")).unwrap();
    fs::remove_dir(root.join("wal-service")).unwrap();
    fs::remove_dir(root.join("page-server")).unwrap();
    fs::remove_dir(root.join("compute")).unwrap();
    fs::remove_dir(&root).unwrap();
    fs::remove_file(external.join("sentinel")).unwrap();
    fs::remove_dir(&external).unwrap();
}

#[test]
fn wal_session_transitions_retain_versioned_pages_without_serving_stale_main() {
    use crate::sqlite::{connection::Database, vfs::RegisteredVfs};
    let root = std::env::temp_dir().join(format!("granatum-session-cache-{}", std::process::id()));
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let config = RuntimeConfig::new_unsafe_local(identity, "session-cache".into()).unwrap();
    let runtime = Arc::new(Runtime::open(&root, config).unwrap());
    let vfs = Arc::new(RegisteredVfs::new(runtime.clone()).unwrap());
    let old = runtime.pin_main_base();
    let mut empty = vec![0; SQLITE_PAGE_SIZE];
    runtime.read_main_at(&old, 0, &mut empty).unwrap();
    runtime.release_main_base();
    {
        let db = Database::open(&vfs).unwrap();
        db.exec("CREATE TABLE t(value); INSERT INTO t VALUES (42);")
            .unwrap();
    }
    let view = runtime.region_view().unwrap();
    runtime
        .keeper_rpc
        .rotate_wal_session(
            &runtime.keeper_endpoint,
            &runtime.identity,
            view.commit_lsn,
            view.commit_digest,
        )
        .unwrap();
    runtime.synchronize_from_region().unwrap();
    assert!(runtime.page_cache.contains(PageKey::new(0, 1).unwrap()));
    let current = runtime.pin_main_base();
    let mut page = vec![0; SQLITE_PAGE_SIZE];
    let cold = runtime.read_main_at(&current, 0, &mut page).unwrap();
    assert_eq!(cold.cache_misses, 1);
    assert_ne!(page, empty);
    runtime.release_main_base();
    // Rebuilding the same authoritative session must retain its warm MAIN.
    runtime.synchronize_from_region().unwrap();
    let warm = runtime.pin_main_base();
    let mut reread = vec![0; SQLITE_PAGE_SIZE];
    assert_eq!(
        runtime
            .read_main_at(&warm, 0, &mut reread)
            .unwrap()
            .cache_hits,
        1
    );
    assert_eq!(reread, page);
    runtime.release_main_base();
    // An old pinned image keeps its exact version even after the transition.
    runtime.read_main_at(&old, 0, &mut reread).unwrap();
    assert_eq!(reread, empty);
    {
        let db = Database::open(&vfs).unwrap();
        assert_eq!(
            db.query_text("SELECT value FROM t").unwrap(),
            Some("42".into())
        );
    }
    drop(vfs);
    drop(runtime);
    fs::remove_dir_all(root).unwrap();
}
