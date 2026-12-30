use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Barrier};
use std::thread;

struct TestRoot(PathBuf);

impl TestRoot {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let root = std::env::temp_dir().join(format!(
            "granatum-runtime-manager-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        Self(root)
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn identity(db: &str) -> WalIdentityV1 {
    WalIdentityV1 {
        tenant_id: "manager-tests".to_string(),
        db_id: db.to_string(),
        timeline_id: "main".to_string(),
        storage_shard_id: 71,
        shard_incarnation: 1,
        placement_epoch: 1,
    }
}

fn config(max_active: usize) -> RuntimeManagerConfig {
    let active = u64::try_from(max_active).unwrap();
    RuntimeManagerConfig {
        cluster_id: "manager-test-cluster".to_string(),
        storage_policy: StoragePolicy::UnsafeLocal,
        archive: crate::keeper::node::ArchiveConfig {
            compaction_interval: std::time::Duration::ZERO,
            interval: std::time::Duration::ZERO,
            ..Default::default()
        },
        max_active_runtimes: max_active,
        wal_session_rotation_bytes: 64 * 1024,
        wal_idle_rotation_bytes: 1,
        wal_idle_rotation_ms: 1000,
        node_page_cache_bytes: active * 4096 * 4,
        node_page_cache_pages: max_active * 4,
        node_compute_wal_bytes: active * 128 * 1024,
        node_temp_file_bytes: active * 1024 * 1024,
        node_temp_bytes: active * 2 * 1024 * 1024,
    }
}

#[test]
fn multiple_regions_register_concurrently_run_sql_and_reopen_together() {
    let root = TestRoot::new();
    let first = identity("region-first");
    let mut second = identity("region-second");
    second.storage_shard_id = 72;
    second.shard_incarnation = 3;
    let manager = RuntimeManager::open(&root.0, config(4), first.clone()).unwrap();
    manager
        .acquire(first.clone())
        .unwrap()
        .open_database()
        .unwrap()
        .exec("CREATE TABLE data(value INTEGER); INSERT INTO data VALUES(100)")
        .unwrap();
    assert!(manager.acquire(second.clone()).is_err());
    assert!(!root.0.join("keeper/regions/72").exists());
    let barrier = Arc::new(Barrier::new(5));
    let workers = (0..4)
        .map(|_| {
            let manager = manager.clone();
            let identity = second.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                manager.register_region(identity).unwrap();
            })
        })
        .collect::<Vec<_>>();
    barrier.wait();
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(manager.hosted_regions(), vec![71, 72]);
    manager
        .acquire(second.clone())
        .unwrap()
        .open_database()
        .unwrap()
        .exec("CREATE TABLE data(value INTEGER); INSERT INTO data VALUES(200)")
        .unwrap();
    let workers = [first.clone(), second.clone()]
        .into_iter()
        .map(|identity| {
            let manager = manager.clone();
            thread::spawn(move || {
                let database = manager.acquire(identity).unwrap().open_database().unwrap();
                for _ in 0..8 {
                    database.exec("UPDATE data SET value=value+1").unwrap();
                }
            })
        })
        .collect::<Vec<_>>();
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(manager.active_runtimes(), 2);
    for region in [71, 72] {
        assert!(root
            .0
            .join(format!("keeper/regions/{region}/state.checkpoint"))
            .is_file());
    }
    drop(manager);
    // Either Region can bootstrap the node; every registered group is recovered.
    let manager = RuntimeManager::open(&root.0, config(4), second.clone()).unwrap();
    assert_eq!(manager.hosted_regions(), vec![71, 72]);
    for (id, expected) in [(first, "108"), (second, "208")] {
        assert_eq!(
            manager
                .acquire(id)
                .unwrap()
                .open_database()
                .unwrap()
                .query_text("SELECT value FROM data")
                .unwrap(),
            Some(expected.into())
        );
    }
}

#[test]
fn runtime_budget_and_eviction_are_shared_across_regions() {
    let root = TestRoot::new();
    let first = identity("budget-first");
    let mut second = identity("budget-second");
    second.storage_shard_id = 72;
    let manager = RuntimeManager::open(&root.0, config(1), first.clone()).unwrap();
    manager.register_region(second.clone()).unwrap();
    let lease = manager.acquire(first.clone()).unwrap();
    lease
        .open_database()
        .unwrap()
        .exec("CREATE TABLE saved(value); INSERT INTO saved VALUES(7)")
        .unwrap();
    assert!(matches!(
        manager.acquire(second.clone()),
        Err(RuntimeManagerError::ResourceExhausted)
    ));
    drop(lease);
    let other = manager.acquire(second).unwrap();
    assert_eq!(manager.active_runtimes(), 1);
    assert!(matches!(
        manager.acquire(first.clone()),
        Err(RuntimeManagerError::ResourceExhausted)
    ));
    drop(other);
    assert_eq!(
        manager
            .acquire(first)
            .unwrap()
            .open_database()
            .unwrap()
            .query_text("SELECT value FROM saved")
            .unwrap(),
        Some("7".into())
    );
    assert_eq!(manager.hosted_regions(), vec![71, 72]);
}

#[test]
fn region_incarnation_and_database_placement_cannot_be_changed_by_acquire() {
    let root = TestRoot::new();
    let first = identity("placement");
    let mut second = identity("second");
    second.storage_shard_id = 72;
    let manager = RuntimeManager::open(&root.0, config(1), first.clone()).unwrap();
    manager.register_region(second.clone()).unwrap();
    let mut stale = second.clone();
    stale.shard_incarnation = 2;
    assert!(manager.register_region(stale.clone()).is_err());
    assert!(manager.acquire(stale).is_err());
    // Evict the first Runtime, then reject moving the same logical stream to another Region.
    drop(manager.acquire(second).unwrap());
    let mut moved = first.clone();
    moved.storage_shard_id = 72;
    assert!(matches!(
        manager.acquire(moved),
        Err(RuntimeManagerError::IdentityConflict(_))
    ));
    assert_eq!(
        manager.acquire(first).unwrap().identity().storage_shard_id,
        71
    );
}

#[test]
fn cached_remote_runtime_needs_no_keeper_round_trip_but_writes_still_need_durability() {
    let keeper_root = TestRoot::new();
    let compute_root = TestRoot::new();
    let id = identity("cached-remote");
    let host = crate::keeper::node::KeeperHost::start(
        &keeper_root.0,
        "manager-test-cluster".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    let manager = RuntimeManager::open_remote(
        &compute_root.0,
        config(2),
        id.clone(),
        vec![host.endpoint().to_string()],
    )
    .unwrap();
    let first = manager.acquire_owner(id.clone()).unwrap();
    let database = first.open_database().unwrap();
    database
        .exec("CREATE TABLE data(value); INSERT INTO data VALUES(1)")
        .unwrap();
    drop(host);

    let cached = manager.acquire_owner(id.clone()).unwrap();
    assert!(cached.same_instance(&first));
    let mut changed = id;
    changed.placement_epoch += 1;
    assert!(matches!(
        manager.acquire_owner(changed),
        Err(RuntimeManagerError::IdentityConflict(_))
    ));
    assert!(database.exec("INSERT INTO data VALUES(2)").is_err());
}

#[test]
fn cached_remote_runtime_cannot_bypass_keeper_writer_fencing() {
    let keeper_root = TestRoot::new();
    let old_root = TestRoot::new();
    let new_root = TestRoot::new();
    let id = identity("cached-fencing");
    let host = crate::keeper::node::KeeperHost::start(
        &keeper_root.0,
        "manager-test-cluster".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    let seeds = vec![host.endpoint().to_string()];
    let old =
        RuntimeManager::open_remote(&old_root.0, config(2), id.clone(), seeds.clone()).unwrap();
    let lease = old.acquire_owner(id.clone()).unwrap();
    let database = lease.open_database().unwrap();
    database
        .exec("CREATE TABLE data(value); INSERT INTO data VALUES(1)")
        .unwrap();
    let head = lease.runtime().region_view().unwrap();
    crate::keeper::rpc::RpcClient::default()
        .call(
            host.endpoint(),
            crate::keeper::rpc::RpcRequest::WriterSession {
                identity: id.clone(),
                owner: head.writer_owner,
                release: true,
                expected_epoch: Some(head.writer_epoch),
            },
        )
        .unwrap();
    let next = RuntimeManager::open_remote(&new_root.0, config(2), id.clone(), seeds).unwrap();
    assert!(
        next.acquire_owner(id.clone())
            .unwrap()
            .runtime()
            .region_view()
            .unwrap()
            .writer_epoch
            > head.writer_epoch
    );
    let next_database = next
        .acquire_owner(id.clone())
        .unwrap()
        .open_database()
        .unwrap();
    next_database.exec("UPDATE data SET value=2").unwrap();

    assert!(old.acquire_owner(id).unwrap().same_instance(&lease));
    assert!(database.exec("UPDATE data SET value=3").is_err());
    assert_eq!(
        next_database.query_text("SELECT value FROM data").unwrap(),
        Some("2".into())
    );
}

#[test]
fn missing_registered_region_store_is_not_recreated_on_restart() {
    let root = TestRoot::new();
    let first = identity("missing-first");
    let mut second = identity("missing-second");
    second.storage_shard_id = 72;
    let manager = RuntimeManager::open(&root.0, config(2), first.clone()).unwrap();
    manager.register_region(second.clone()).unwrap();
    manager
        .acquire(second.clone())
        .unwrap()
        .open_database()
        .unwrap()
        .exec("CREATE TABLE saved(value); INSERT INTO saved VALUES(9)")
        .unwrap();
    drop(manager);
    let path = root.0.join("keeper/regions/72/state.checkpoint");
    let parked = path.with_extension("parked");
    fs::rename(&path, &parked).unwrap();
    let error = RuntimeManager::open(&root.0, config(2), first.clone()).unwrap_err();
    assert!(
        error.to_string().contains("missing its durable Raft store"),
        "{error}"
    );
    assert!(!path.exists());
    assert!(parked.is_file());
    fs::rename(parked, path).unwrap();
    let manager = RuntimeManager::open(&root.0, config(2), first).unwrap();
    assert_eq!(
        manager
            .acquire(second)
            .unwrap()
            .open_database()
            .unwrap()
            .query_text("SELECT value FROM saved")
            .unwrap(),
        Some("9".into())
    );
}

#[test]
fn concurrent_same_stream_opens_one_runtime() {
    let root = TestRoot::new();
    let stream = identity("same");
    let manager = RuntimeManager::open(&root.0, config(4), stream.clone()).unwrap();
    let barrier = Arc::new(Barrier::new(5));
    let (sender, receiver) = mpsc::channel();
    let mut threads = Vec::new();
    for _ in 0..4 {
        let manager = manager.clone();
        let stream = stream.clone();
        let barrier = barrier.clone();
        let sender = sender.clone();
        threads.push(thread::spawn(move || {
            barrier.wait();
            let lease = manager.acquire(stream).unwrap();
            sender.send(lease).unwrap();
        }));
    }
    barrier.wait();
    let leases: Vec<_> = (0..4).map(|_| receiver.recv().unwrap()).collect();
    for thread in threads {
        thread.join().unwrap();
    }
    assert!(leases.iter().all(|lease| lease.same_instance(&leases[0])));
    assert_eq!(manager.active_runtimes(), 1);
}

#[test]
fn streams_share_keeper_but_keep_sqlite_state_isolated() {
    let root = TestRoot::new();
    let first = identity("first");
    let mut second = identity("second");
    second.placement_epoch = 2;
    let manager = RuntimeManager::open(&root.0, config(2), first.clone()).unwrap();
    let first = manager.acquire(first).unwrap();
    let second = manager.acquire(second).unwrap();
    first
        .open_database()
        .unwrap()
        .exec("CREATE TABLE isolated(value); INSERT INTO isolated VALUES('first')")
        .unwrap();
    second
        .open_database()
        .unwrap()
        .exec("CREATE TABLE isolated(value); INSERT INTO isolated VALUES('second')")
        .unwrap();
    assert_eq!(
        first
            .open_database()
            .unwrap()
            .query_text("SELECT value FROM isolated")
            .unwrap(),
        Some("first".to_string())
    );
    assert_eq!(
        second
            .open_database()
            .unwrap()
            .query_text("SELECT value FROM isolated")
            .unwrap(),
        Some("second".to_string())
    );
    assert_eq!(
        first.runtime().region_view().unwrap().identity,
        *first.identity()
    );
    assert_eq!(
        second.runtime().region_view().unwrap().identity,
        *second.identity()
    );
}

#[test]
fn reopen_waits_for_eviction_to_finish_purging_its_scratch() {
    use std::time::Duration;

    let root = TestRoot::new();
    let first = identity("first");
    let manager = RuntimeManager::open(&root.0, config(2), first.clone()).unwrap();
    let db = manager
        .acquire(first.clone())
        .unwrap()
        .open_database()
        .unwrap();
    db.exec("CREATE TABLE retained(v); INSERT INTO retained VALUES (41)")
        .unwrap();
    drop(db);
    drop(manager.acquire(identity("spare")).unwrap());

    let (purging, started) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let (reopened, result) = mpsc::channel();
    thread::scope(|scope| {
        let eviction = manager.clone();
        scope.spawn(move || {
            eviction
                .acquire_with_purge(identity("replacement"), |scratch| {
                    purging.send(()).unwrap();
                    paused.recv_timeout(Duration::from_secs(10)).unwrap();
                    purge_disposable_scratch(scratch)
                })
                .unwrap();
        });
        started.recv_timeout(Duration::from_secs(10)).unwrap();
        scope.spawn(|| reopened.send(manager.acquire(first)).unwrap());
        let premature = result.recv_timeout(Duration::from_millis(250));
        resume.send(()).unwrap();
        assert!(matches!(premature, Err(mpsc::RecvTimeoutError::Timeout)));
        let lease = result
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap();
        let db = lease.open_database().unwrap();
        assert_eq!(
            db.query_text("SELECT v FROM retained").unwrap(),
            Some("41".into())
        );
    });
}

#[test]
fn capacity_evicts_only_idle_runtime_and_lease_blocks_eviction() {
    let root = TestRoot::new();
    let first = identity("first");
    let second = identity("second");
    let manager = RuntimeManager::open(&root.0, config(1), first.clone()).unwrap();
    let live = manager.acquire(first.clone()).unwrap();
    live.open_database()
        .unwrap()
        .exec("CREATE TABLE durable(value); INSERT INTO durable VALUES(42)")
        .unwrap();
    assert_eq!(
        manager.acquire(second.clone()).unwrap_err(),
        RuntimeManagerError::ResourceExhausted
    );
    let first_digest = hex::encode(StreamKeyV1::from(&first).digest());
    let first_scratch = root
        .0
        .join("scratch/v1")
        .join(&first_digest[..2])
        .join(first_digest);
    drop(live);
    let second_lease = manager.acquire(second).unwrap();
    assert_eq!(manager.active_runtimes(), 1);
    assert!(!first_scratch.join("compute").exists());
    assert!(!first_scratch.join("page-server").exists());
    assert!(!first_scratch.join("wal-service").exists());
    drop(second_lease);
    let reopened = manager.acquire(first).unwrap();
    assert_eq!(reopened.identity().db_id, "first");
    assert_eq!(
        reopened
            .open_database()
            .unwrap()
            .query_text("SELECT value FROM durable")
            .unwrap(),
        Some("42".to_string())
    );
}

#[test]
fn cache_borrows_full_node_budget_while_wal_and_temp_keep_hard_limits() {
    let root = TestRoot::new();
    let bootstrap = identity("budget");
    let configuration = config(4);
    let manager = RuntimeManager::open(&root.0, configuration.clone(), bootstrap.clone()).unwrap();
    let lease = manager.acquire(bootstrap).unwrap();
    let status = lease.runtime().status();
    assert_eq!(
        status.page_cache_max_bytes,
        configuration.node_page_cache_bytes
    );
    assert_eq!(
        status.page_cache_max_pages,
        configuration.node_page_cache_pages as u64
    );
    assert!(status.max_compute_wal_bytes * 4 <= configuration.node_compute_wal_bytes);
    assert!(status.max_temp_file_bytes * 4 <= configuration.node_temp_file_bytes);
    assert!(status.max_temp_bytes * 4 <= configuration.node_temp_bytes);
}

#[test]
fn invalid_or_oversized_node_budgets_fail_before_allocation() {
    let mut configuration = config(1);
    configuration.node_page_cache_pages = MAX_PAGE_CACHE_PAGES + 1;
    assert!(matches!(
        configuration.per_runtime_limits(),
        Err(RuntimeManagerError::Invalid(_))
    ));

    let mut configuration = config(1);
    configuration.node_page_cache_bytes = MAX_PAGE_CACHE_BYTES + 1;
    assert!(matches!(
        configuration.per_runtime_limits(),
        Err(RuntimeManagerError::Invalid(_))
    ));

    let mut configuration = config(MAX_ACTIVE_RUNTIMES);
    configuration.max_active_runtimes = MAX_ACTIVE_RUNTIMES + 1;
    assert!(matches!(
        configuration.per_runtime_limits(),
        Err(RuntimeManagerError::Invalid(_))
    ));
}

#[test]
fn marker_conflict_and_second_node_owner_fail_closed() {
    let root = TestRoot::new();
    let bootstrap = identity("owner");
    let manager = RuntimeManager::open(&root.0, config(2), bootstrap.clone()).unwrap();
    let second = RuntimeManager::open(&root.0, config(2), bootstrap.clone()).unwrap_err();
    assert!(second.to_string().contains("live RuntimeManager"));

    let lease = manager.acquire(bootstrap.clone()).unwrap();
    let digest = hex::encode(StreamKeyV1::from(&bootstrap).digest());
    let marker = root
        .0
        .join("scratch/v1")
        .join(&digest[..2])
        .join(digest)
        .join("identity.json");
    drop(manager);
    let while_lease = RuntimeManager::open(&root.0, config(2), bootstrap.clone()).unwrap_err();
    assert!(while_lease.to_string().contains("live RuntimeManager"));
    drop(lease);
    let mut wrong = bootstrap.clone();
    wrong.placement_epoch = 2;
    fs::write(
        marker,
        serde_json::to_vec(&IdentityMarkerV1 {
            format_version: IDENTITY_MARKER_VERSION,
            identity: wrong,
        })
        .unwrap(),
    )
    .unwrap();
    let error = RuntimeManager::open(&root.0, config(2), bootstrap).unwrap_err();
    assert!(matches!(error, RuntimeManagerError::IdentityConflict(_)));
}

#[cfg(unix)]
#[test]
fn scratch_prefix_symlink_is_rejected_without_touching_target() {
    use std::os::unix::fs::symlink;

    let root = TestRoot::new();
    let external = TestRoot::new();
    let bootstrap = identity("symlink");
    let digest = hex::encode(StreamKeyV1::from(&bootstrap).digest());
    fs::create_dir_all(root.0.join("scratch/v1")).unwrap();
    fs::write(external.0.join("sentinel"), b"keep").unwrap();
    symlink(&external.0, root.0.join("scratch/v1").join(&digest[..2])).unwrap();

    let error = RuntimeManager::open(&root.0, config(1), bootstrap).unwrap_err();
    assert!(error.to_string().contains("real directory"));
    assert_eq!(fs::read(external.0.join("sentinel")).unwrap(), b"keep");
}

#[cfg(unix)]
#[test]
fn eviction_does_not_follow_nested_scratch_symlinks() {
    use std::os::unix::fs::symlink;

    let database_root = TestRoot::new();
    let external = TestRoot::new();
    fs::write(database_root.0.join("identity.json"), b"marker").unwrap();
    fs::create_dir(database_root.0.join("compute")).unwrap();
    fs::write(external.0.join("sentinel"), b"keep").unwrap();
    symlink(
        &external.0,
        database_root.0.join("compute").join("external"),
    )
    .unwrap();

    purge_disposable_scratch(&database_root.0).unwrap();
    assert_eq!(fs::read(external.0.join("sentinel")).unwrap(), b"keep");
    assert!(!database_root.0.join("compute").exists());
    assert!(database_root.0.join("identity.json").exists());
}
#[test]
fn region_journal_archives_two_databases_resumes_exact_pending_and_recovers_sql() {
    journal_roundtrip(
        Box::new(crate::storage::objects::TestStore::default()),
        StoragePolicy::UnsafeLocal,
    );
}

#[test]
#[ignore = "requires configured S3 endpoint and an isolated S3_ROOT"]
fn region_journal_s3_roundtrip_recovers_two_databases() {
    journal_roundtrip(
        Box::new(crate::storage::s3::S3Store::from_env().unwrap()),
        StoragePolicy::S3Required,
    );
}

#[test]
#[ignore = "requires configured S3 endpoint and an isolated S3_ROOT"]
fn region_journal_s3_roundtrip_recovers_multiple_regions() {
    use crate::formats::journal;
    let store = crate::storage::s3::S3Store::from_env().unwrap();
    let configuration = || {
        let mut settings = config(2);
        settings.cluster_id = "manager-multi-region-s3".into();
        settings.storage_policy = StoragePolicy::S3Required;
        settings
    };
    let first = identity("wire-first-region");
    let mut second = identity("wire-second-region");
    second.storage_shard_id = 72;
    second.shard_incarnation = 2;
    let source = TestRoot::new();
    let destination = TestRoot::new();
    let manager = RuntimeManager::open(&source.0, configuration(), first.clone()).unwrap();
    manager.register_region(second.clone()).unwrap();
    for (id, value) in [(&first, 11), (&second, 22)] {
        manager
            .acquire(id.clone())
            .unwrap()
            .open_database()
            .unwrap()
            .exec(&format!(
                "BEGIN; CREATE TABLE data(value INTEGER); INSERT INTO data VALUES({value}); COMMIT"
            ))
            .unwrap();
    }
    assert_eq!(manager.archive_journal(71).unwrap().unwrap().revision, 1);
    assert_eq!(
        manager
            .acquire(second.clone())
            .unwrap()
            .runtime()
            .region_view()
            .unwrap()
            .archived_lsn,
        0
    );
    assert_eq!(manager.archive_journal(72).unwrap().unwrap().revision, 1);
    for id in [&first, &second] {
        let lease = manager.acquire(id.clone()).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while lease.runtime().journal_local_bytes().unwrap() != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "confirmed Region Journal not pruned"
            );
            thread::sleep(std::time::Duration::from_millis(1));
        }
        let view = lease.runtime().region_view().unwrap();
        assert_eq!(view.archived_lsn, view.commit_lsn);
    }
    drop(manager);
    fs::remove_dir_all(&source.0).unwrap();
    let recovery_configuration = || {
        let mut c = configuration();
        c.cluster_id.push_str("-diagnostic");
        c
    };
    // Replay authority before any Compute can acquire a new writer epoch.
    let recovered = crate::keeper::node::KeeperHost::start(
        &destination.0,
        recovery_configuration().cluster_id,
        first.clone(),
        crate::keeper::node::KeeperInitialization::New,
    )
    .unwrap();
    recovered.register_region(second.clone()).unwrap();
    for id in [&first, &second] {
        let namespace = journal::Namespace {
            cluster_id: configuration().cluster_id,
            region_id: id.storage_shard_id,
            incarnation: id.shard_incarnation,
        };
        assert_eq!(
            crate::storage::replay::replay_archive(&store, &namespace, |event| recovered
                .replay_journal_event(event))
            .unwrap()
            .0,
            1
        );
    }
    drop(recovered);
    let recovered =
        RuntimeManager::open(&destination.0, recovery_configuration(), second.clone()).unwrap();
    assert_eq!(recovered.hosted_regions(), vec![71, 72]);
    for (id, expected) in [(first, "11"), (second, "22")] {
        assert_eq!(
            recovered
                .acquire(id)
                .unwrap()
                .open_database()
                .unwrap()
                .query_text("SELECT value FROM data")
                .unwrap(),
            Some(expected.into())
        );
    }
}

#[test]
#[ignore = "requires configured S3 endpoint and an isolated S3_ROOT"]
fn region_journal_s3_roundtrip_three_layer_background_reads_survive_restart() {
    let configuration = || {
        let mut settings = config(2);
        settings.cluster_id = "manager-three-layer-s3".into();
        settings.storage_policy = StoragePolicy::S3Required;
        settings.wal_session_rotation_bytes = 1;
        settings.archive = crate::keeper::node::ArchiveConfig {
            compaction_interval: std::time::Duration::ZERO,
            interval: std::time::Duration::from_millis(50),
            target_bytes: 64 * 1024,
        };
        settings
    };
    let root = TestRoot::new();
    let first = identity("three-layer-first");
    let mut second = identity("three-layer-second");
    second.storage_shard_id = 72;
    let manager = RuntimeManager::open(&root.0, configuration(), first.clone()).unwrap();
    manager.register_region(second.clone()).unwrap();
    for id in [&first, &second] {
        manager.acquire(id.clone()).unwrap().open_database().unwrap().exec(
                "BEGIN; CREATE TABLE data(value TEXT); INSERT INTO data VALUES('initial'); CREATE TABLE payload(value BLOB); INSERT INTO payload VALUES(zeroblob(16384)); COMMIT"
            ).unwrap();
    }
    let wait = |manager: &RuntimeManager, id: &WalIdentityV1| {
        let lease = manager.acquire(id.clone()).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let view = lease.runtime().region_view().unwrap();
            if view.archived_lsn == view.commit_lsn && view.commit_lsn > 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "background archive stalled: {:?}",
                lease.runtime().archive_status()
            );
            thread::sleep(std::time::Duration::from_millis(5));
        }
    };
    for id in [&first, &second] {
        wait(&manager, id);
    }
    let lease = manager.acquire(first.clone()).unwrap();
    let reader = lease.open_database().unwrap(); // rotates into an archived fixed MAIN view.
    reader.exec("BEGIN").unwrap();
    assert_eq!(
        reader.query_text("SELECT value FROM data").unwrap(),
        Some("initial".into())
    );
    let writer = lease.open_database().unwrap();
    writer.exec("UPDATE data SET value='later'").unwrap();
    wait(&manager, &first);
    assert_eq!(
        reader.query_text("SELECT value FROM data").unwrap(),
        Some("initial".into())
    );
    reader.exec("COMMIT").unwrap();
    drop(reader);
    drop(writer);
    drop(lease);
    for id in [&first, &second] {
        let lease = manager.acquire(id.clone()).unwrap();
        let database = lease.open_database().unwrap(); // releases the archived previous local WAL session.
        assert_eq!(
            database
                .query_text("SELECT length(value) FROM payload")
                .unwrap(),
            Some("16384".into())
        );
        drop(database);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while lease.runtime().keeper_metrics().unwrap().retained_records != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "archived local WAL was not pruned"
            );
            thread::sleep(std::time::Duration::from_millis(5));
        }
    }
    drop(manager);
    // Force a remote read after losing disposable Compute and Keeper caches.
    fs::remove_dir_all(root.0.join("scratch")).unwrap();
    fs::remove_dir_all(root.0.join("node-pages")).unwrap();
    fs::remove_dir_all(root.0.join("journal-cache-v1")).unwrap();
    let manager = RuntimeManager::open(&root.0, configuration(), second.clone()).unwrap();
    for (id, expected) in [(first, "later"), (second, "initial")] {
        let lease = manager.acquire(id).unwrap();
        assert_eq!(
            lease.runtime().keeper_metrics().unwrap().retained_records,
            0
        );
        assert_eq!(
            lease
                .open_database()
                .unwrap()
                .query_text("SELECT value FROM data")
                .unwrap(),
            Some(expected.into())
        );
        assert!(lease.runtime().archive_read_stats().range_requests > 0);
    }
}

fn journal_roundtrip(
    objects: Box<dyn crate::storage::objects::ObjectStore>,
    storage_policy: StoragePolicy,
) {
    use crate::formats::journal::{self};
    use crate::storage::objects::ObjectStore;
    use std::sync::atomic::AtomicBool;
    struct LoseCommitResponse {
        store: Box<dyn ObjectStore>,
        fail: AtomicBool,
    }
    impl ObjectStore for LoseCommitResponse {
        fn cache_namespace(&self) -> Option<String> {
            self.store.cache_namespace()
        }
        fn compare_and_swap(
            &self,
            key: &str,
            expected: Option<&[u8]>,
            bytes: &[u8],
        ) -> Result<bool, String> {
            self.store.compare_and_swap(key, expected, bytes)
        }
        fn read_range(
            &self,
            key: &str,
            size: u64,
            offset: u64,
            length: u64,
        ) -> Result<Vec<u8>, String> {
            self.store.read_range(key, size, offset, length)
        }
        fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
            self.store.put_immutable(key, bytes)?;
            if key.contains("/archive-commits/") && self.fail.swap(false, Ordering::SeqCst) {
                return Err("injected lost commit PUT response".into());
            }
            Ok(())
        }
        fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
            self.store.read_optional(key, limit)
        }
    }
    let configuration = || {
        let mut c = config(2);
        c.storage_policy = storage_policy;
        c
    };
    let source = TestRoot::new();
    let destination = TestRoot::new();
    let first = identity("journal-first");
    let second = identity("journal-second");
    let store = Arc::new(LoseCommitResponse {
        store: objects,
        fail: AtomicBool::new(true),
    });
    let manager = RuntimeManager::open(&source.0, configuration(), first.clone()).unwrap();
    // S3Required already binds the real store and owns its cache directory.
    // PUT failure injection is passed explicitly to archive_journal_to below.
    if matches!(storage_policy, StoragePolicy::UnsafeLocal) {
        manager
            .inner
            .connection
            .bind_archive_store(store.clone())
            .unwrap();
    }
    for (id, value) in [(&first, "first"), (&second, "second")] {
        manager
            .acquire(id.clone())
            .unwrap()
            .open_database()
            .unwrap()
            .exec(&format!(
                "CREATE TABLE data(value TEXT); INSERT INTO data VALUES('{value}')"
            ))
            .unwrap();
    }
    let before = manager
        .acquire(first.clone())
        .unwrap()
        .runtime()
        .region_view()
        .unwrap();
    assert!(manager
        .inner
        .connection
        .archive_journal_to(store.as_ref())
        .unwrap_err()
        .contains("lost commit"));
    assert_eq!(
        manager
            .acquire(first.clone())
            .unwrap()
            .runtime()
            .region_view()
            .unwrap()
            .archived_lsn,
        0
    );
    // S3 already has the commit even though online Raft confirmation has not happened.
    let namespace = journal::Namespace {
        cluster_id: "manager-test-cluster".into(),
        region_id: 71,
        incarnation: 1,
    };
    let decided = store
        .read_optional(&namespace.commit_key(1).unwrap(), journal::MAX_COMMIT_BYTES)
        .unwrap()
        .unwrap();
    let mut recovered_before_confirm = 0;
    crate::storage::replay::replay_archive(store.as_ref(), &namespace, |_| {
        recovered_before_confirm += 1;
        Ok(())
    })
    .unwrap();
    assert!(recovered_before_confirm >= 4);
    // Foreground commits continue while the precise older archive decision remains pending.
    manager
        .acquire(first.clone())
        .unwrap()
        .open_database()
        .unwrap()
        .exec("INSERT INTO data VALUES('later')")
        .unwrap();
    drop(manager);
    let manager = RuntimeManager::open(&source.0, configuration(), first.clone()).unwrap();
    // S3Required already binds the real store and owns its cache directory.
    // PUT failure injection is passed explicitly to archive_journal_to below.
    if matches!(storage_policy, StoragePolicy::UnsafeLocal) {
        manager
            .inner
            .connection
            .bind_archive_store(store.clone())
            .unwrap();
    }
    assert_eq!(
        manager
            .inner
            .connection
            .archive_journal_to(store.as_ref())
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    assert_eq!(
        store
            .read_optional(&namespace.commit_key(1).unwrap(), journal::MAX_COMMIT_BYTES)
            .unwrap()
            .unwrap(),
        decided
    );
    let view = manager
        .acquire(first.clone())
        .unwrap()
        .runtime()
        .region_view()
        .unwrap();
    assert_eq!(view.base_lsn, 0);
    assert_eq!(view.archived_lsn, before.commit_lsn);
    assert!(view.commit_lsn > view.archived_lsn);
    assert_eq!(
        manager
            .inner
            .connection
            .archive_journal_to(store.as_ref())
            .unwrap()
            .unwrap()
            .revision,
        2
    );
    assert!(manager
        .inner
        .connection
        .archive_journal_to(store.as_ref())
        .unwrap()
        .is_none());
    let expected = manager
        .acquire(first.clone())
        .unwrap()
        .runtime()
        .region_view()
        .unwrap();
    assert_eq!(expected.base_lsn, 0);
    assert_eq!(expected.archived_lsn, expected.commit_lsn);
    {
        let first_live = manager.acquire(first.clone()).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while first_live.runtime().journal_local_bytes().unwrap() != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "confirmed journal was not pruned"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(
            first_live
                .runtime()
                .journal_state()
                .unwrap()
                .unarchived_bytes,
            0
        );
        assert_eq!(
            first_live
                .open_database()
                .unwrap()
                .query_text("SELECT count(*) FROM data")
                .unwrap(),
            Some("2".into())
        );
    }
    drop(manager);
    // Lose every local source file. The only remaining recovery material is immutable OSS.
    std::fs::remove_dir_all(&source.0).unwrap();
    let recovery_configuration = || {
        let mut c = configuration();
        c.cluster_id.push_str("-diagnostic");
        c
    };
    let recovered = crate::keeper::node::KeeperHost::start(
        &destination.0,
        recovery_configuration().cluster_id,
        first.clone(),
        crate::keeper::node::KeeperInitialization::New,
    )
    .unwrap();
    let (revision, _) =
        crate::storage::replay::replay_archive(store.as_ref(), &namespace, |event| {
            recovered.replay_journal_event(event)
        })
        .unwrap();
    assert_eq!(revision, 2);
    // Recovery completes before exposing Compute: discard the bootstrap Runtime view.
    drop(recovered);
    let recovered =
        RuntimeManager::open(&destination.0, recovery_configuration(), first.clone()).unwrap();
    assert_eq!(
        recovered
            .acquire(first.clone())
            .unwrap()
            .open_database()
            .unwrap()
            .query_text("SELECT group_concat(value, ',') FROM data")
            .unwrap(),
        Some("first,later".into())
    );
    assert_eq!(
        recovered
            .acquire(second)
            .unwrap()
            .open_database()
            .unwrap()
            .query_text("SELECT value FROM data")
            .unwrap(),
        Some("second".into())
    );
    let actual = recovered
        .acquire(first)
        .unwrap()
        .runtime()
        .region_view()
        .unwrap();
    assert_eq!(actual.commit_lsn, expected.commit_lsn);
    assert_eq!(actual.commit_digest, expected.commit_digest);
}

#[test]
#[ignore = "requires configured S3 endpoint and an isolated S3_ROOT"]
fn region_journal_s3_roundtrip_compaction_keeps_old_readers_and_reopens_from_bundles() {
    let configuration = || {
        let mut settings = config(2);
        settings.cluster_id = "manager-compaction-s3".into();
        settings.storage_policy = StoragePolicy::S3Required;
        settings.wal_session_rotation_bytes = 1;
        settings.node_compute_wal_bytes = 64 * 1024 * 1024;
        settings
    };
    let root = TestRoot::new();
    let first = identity("compaction-first");
    let mut second = identity("compaction-second");
    second.storage_shard_id = 72;
    let manager = RuntimeManager::open(&root.0, configuration(), first.clone()).unwrap();
    manager.register_region(second.clone()).unwrap();
    for id in [&first, &second] {
        manager.acquire(id.clone()).unwrap().open_database().unwrap().exec("BEGIN;CREATE TABLE data(id INTEGER PRIMARY KEY,value INTEGER,payload BLOB);WITH RECURSIVE rows(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM rows WHERE n<150) INSERT INTO data SELECT n,1,zeroblob(6000) FROM rows;COMMIT").unwrap();
        while manager
            .archive_journal(id.storage_shard_id)
            .unwrap()
            .is_some()
        {}
    }
    let lease = manager.acquire(first.clone()).unwrap();
    let reader = lease.open_database().unwrap();
    reader.exec("BEGIN").unwrap();
    assert_eq!(
        reader.query_text("SELECT sum(value) FROM data").unwrap(),
        Some("150".into())
    );
    let writer = lease.open_database().unwrap();
    writer
        .exec("UPDATE data SET value=value+1 WHERE id=1")
        .unwrap();
    while manager
        .archive_journal(first.storage_shard_id)
        .unwrap()
        .is_some()
    {}
    let before = lease.runtime().region_view().unwrap();
    let installed = manager.compact(&first).unwrap().unwrap();
    assert_eq!(installed.base_lsn, before.archived_lsn);
    assert!(installed.base_lsn > before.generation_start_lsn);
    assert_eq!(
        reader.query_text("SELECT sum(value) FROM data").unwrap(),
        Some("150".into())
    );
    assert_eq!(
        writer.query_text("SELECT sum(value) FROM data").unwrap(),
        Some("151".into())
    );
    writer
        .exec("UPDATE data SET value=value+1 WHERE id=2")
        .unwrap();
    while manager
        .archive_journal(first.storage_shard_id)
        .unwrap()
        .is_some()
    {}
    let next = manager.compact(&first).unwrap().unwrap();
    assert!(next.base_lsn > installed.base_lsn);
    assert!(manager.compact(&first).unwrap().is_none());
    assert_eq!(
        reader.query_text("SELECT sum(value) FROM data").unwrap(),
        Some("150".into())
    );
    assert_eq!(
        writer.query_text("PRAGMA integrity_check").unwrap(),
        Some("ok".into())
    );
    manager.compact(&second).unwrap().unwrap();
    reader.exec("COMMIT").unwrap();
    drop(reader);
    drop(writer);
    drop(lease);
    for id in [&first, &second] {
        while manager
            .archive_journal(id.storage_shard_id)
            .unwrap()
            .is_some()
        {}
    }
    drop(manager);
    fs::remove_dir_all(root.0.join("scratch")).unwrap();
    let manager = RuntimeManager::open(&root.0, configuration(), second.clone()).unwrap();
    for (id, sum) in [(first, "152"), (second, "150")] {
        let lease = manager.acquire(id).unwrap();
        let db = lease.open_database().unwrap();
        assert_eq!(
            db.query_text("SELECT sum(value) FROM data").unwrap(),
            Some(sum.into())
        );
        assert_eq!(
            db.query_text("PRAGMA integrity_check").unwrap(),
            Some("ok".into())
        );
        assert!(lease.runtime().region_view().unwrap().base_lsn > 0);
    }
}

#[test]
#[ignore = "requires configured S3 endpoint and an isolated S3_ROOT"]
fn region_journal_s3_roundtrip_formal_recovery_pitr_and_request_receipts() {
    use crate::formats::journal::Namespace;
    use crate::model::request::*;
    use crate::storage::recovery::*;
    let configuration = |cluster: &str| {
        let mut c = config(3);
        c.cluster_id = cluster.into();
        c.storage_policy = StoragePolicy::S3Required;
        c.wal_session_rotation_bytes = 1;
        c
    };
    let source = TestRoot::new();
    let latest_destination = TestRoot::new();
    let historical_destination = TestRoot::new();
    let first = identity("formal-recovery-one");
    let second = identity("formal-recovery-two");
    let mut third = identity("formal-recovery-other-region");
    third.storage_shard_id += 1;
    let namespace = |id: &WalIdentityV1| Namespace {
        cluster_id: "formal-source".into(),
        region_id: id.storage_shard_id,
        incarnation: id.shard_incarnation,
    };
    let store = crate::storage::s3::S3Store::from_env().unwrap();
    let request = SqlRequest {
        key: hex::encode(new_key(now_micros().unwrap()).unwrap()),
        statements: vec![SqlStatement {
            sql: "INSERT INTO data VALUES (1)".into(),
            params: vec![],
        }],
    };
    let zero = SqlRequest {
        key: hex::encode(new_key(now_micros().unwrap()).unwrap()),
        statements: vec![SqlStatement {
            sql: "UPDATE data SET value=7 WHERE 0".into(),
            params: vec![],
        }],
    };
    let source_config = configuration("formal-source");
    let manager = RuntimeManager::open(&source.0, source_config, first.clone()).unwrap();
    manager.register_region(third.clone()).unwrap();
    for id in [&first, &second, &third] {
        let db = manager
            .acquire(id.clone())
            .unwrap()
            .open_database()
            .unwrap();
        db.exec("CREATE TABLE data(value INTEGER)").unwrap();
        db.execute_request(&request).unwrap();
    }
    manager
        .acquire(first.clone())
        .unwrap()
        .open_database()
        .unwrap()
        .execute_request(&zero)
        .unwrap();
    manager.archive_journal(first.storage_shard_id).unwrap();
    manager.archive_journal(third.storage_shard_id).unwrap();
    let cut = manager
        .acquire(first.clone())
        .unwrap()
        .runtime()
        .journal_state()
        .unwrap()
        .committed_at_micros;
    // Materialize a base after the historical cut, then append a later change in the same Region.
    manager.compact(&first).unwrap();
    manager.compact(&second).unwrap();
    manager
        .acquire(first.clone())
        .unwrap()
        .open_database()
        .unwrap()
        .exec("INSERT INTO data VALUES(2)")
        .unwrap();
    manager.archive_journal(first.storage_shard_id).unwrap();
    manager
        .acquire(first.clone())
        .unwrap()
        .runtime()
        .recovery_checkpoint()
        .unwrap();
    drop(manager);
    fs::remove_dir_all(&source.0).unwrap();
    let now = now_micros().unwrap();
    let (latest, root) =
        prepare_restore(&store, &namespace(&first), "formal-latest", None, now, 60).unwrap();
    let recovered = RuntimeManager::open_recovered(
        &latest_destination.0,
        configuration("formal-latest"),
        latest,
        root,
    )
    .unwrap();
    let (extra, root) =
        prepare_restore(&store, &namespace(&third), "formal-latest", None, now, 60).unwrap();
    recovered.register_recovered_region(extra, root).unwrap();
    for (id, expected) in [(&first, "2"), (&second, "1"), (&third, "1")] {
        let db = recovered
            .acquire(id.clone())
            .unwrap()
            .open_database()
            .unwrap();
        assert_eq!(
            db.query_text("SELECT count(*) FROM data").unwrap(),
            Some(expected.into())
        );
        assert!(db.execute_request(&request).unwrap().replayed);
    }
    assert!(
        recovered
            .acquire(first.clone())
            .unwrap()
            .open_database()
            .unwrap()
            .execute_request(&zero)
            .unwrap()
            .replayed
    );
    recovered
        .acquire(first.clone())
        .unwrap()
        .open_database()
        .unwrap()
        .exec("INSERT INTO data VALUES(3)")
        .unwrap();
    recovered.archive_journal(first.storage_shard_id).unwrap();
    drop(recovered);
    let recovered = RuntimeManager::open(
        &latest_destination.0,
        configuration("formal-latest"),
        first.clone(),
    )
    .unwrap();
    assert_eq!(recovered.hosted_regions().len(), 2);
    assert_eq!(
        recovered
            .acquire(first.clone())
            .unwrap()
            .open_database()
            .unwrap()
            .query_text("SELECT count(*) FROM data")
            .unwrap(),
        Some("3".into())
    );
    drop(recovered);
    let (historical, root) = prepare_restore(
        &store,
        &namespace(&first),
        "formal-pitr",
        Some(cut),
        now,
        60,
    )
    .unwrap();
    let historical = RuntimeManager::open_recovered(
        &historical_destination.0,
        configuration("formal-pitr"),
        historical,
        root,
    )
    .unwrap();
    for id in [&first, &second] {
        let db = historical
            .acquire(id.clone())
            .unwrap()
            .open_database()
            .unwrap();
        assert_eq!(
            db.query_text("SELECT count(*) FROM data").unwrap(),
            Some("1".into())
        );
        assert!(db.execute_request(&request).unwrap().replayed);
    }
    assert!(
        historical
            .acquire(first.clone())
            .unwrap()
            .open_database()
            .unwrap()
            .execute_request(&zero)
            .unwrap()
            .replayed
    );
}

#[test]
fn competing_wal_maintenance_leaves_connections_usable_and_retries_after_release() {
    let root = TestRoot::new();
    let id = identity("checkpoint-owner");
    let mut limits = config(1);
    limits.node_compute_wal_bytes = 1024 * 1024;
    limits.wal_session_rotation_bytes = 128 * 1024;
    let manager = RuntimeManager::open(&root.0, limits, id.clone()).unwrap();
    let lease = manager.acquire(id).unwrap();
    let db = lease.open_database().unwrap();
    db.exec("CREATE TABLE t(v); INSERT INTO t VALUES(zeroblob(180000))")
        .unwrap();
    let salt = lease.runtime().lock_state().wal_salt;
    let mut maintenance = None;
    lease
        .runtime()
        .try_wal_maintenance(|| {
            let other = lease.open_database()?;
            other.exec("INSERT INTO t VALUES(1)")?;
            assert!(!lease.maintain_wal(&mut maintenance, std::time::Duration::ZERO)?);
            assert!(maintenance.is_none());
            assert_eq!(lease.runtime().lock_state().wal_salt, salt);
            Ok(true)
        })
        .unwrap();
    assert!(lease
        .maintain_wal(&mut maintenance, std::time::Duration::ZERO)
        .unwrap());
    assert_eq!(
        db.query_text("SELECT count(*) FROM t").unwrap().as_deref(),
        Some("2")
    );
}

#[test]
fn wal_maintenance_obeys_idle_and_forced_transaction_boundaries() {
    let root = TestRoot::new();
    let id = identity("maintenance");
    let mut c = config(1);
    c.node_compute_wal_bytes = 1024 * 1024;
    c.wal_session_rotation_bytes = 128 * 1024;
    c.wal_idle_rotation_bytes = 16 * 1024;
    c.wal_idle_rotation_ms = 1000;
    let manager = RuntimeManager::open(&root.0, c, id.clone()).unwrap();
    let lease = manager.acquire(id).unwrap();
    let mut db = Some(lease.open_database().unwrap());
    db.as_ref().unwrap().exec("CREATE TABLE data(id INTEGER PRIMARY KEY, v BLOB); INSERT INTO data VALUES(1,zeroblob(40000))").unwrap();
    assert!(!lease
        .maintain_wal(&mut db, std::time::Duration::from_millis(999))
        .unwrap());
    assert!(lease
        .maintain_wal(&mut db, std::time::Duration::from_millis(1000))
        .unwrap());
    // PASSIVE backfills while preserving the live WAL; SQLite resets on the next write.
    let (log, backfill) = db.as_ref().unwrap().checkpoint().unwrap();
    assert_eq!(log, backfill);
    db.as_ref()
        .unwrap()
        .exec("BEGIN; INSERT INTO data VALUES(2,zeroblob(200000))")
        .unwrap();
    assert!(!lease
        .maintain_wal(&mut db, std::time::Duration::from_secs(10))
        .unwrap());
    db.as_ref().unwrap().exec("COMMIT").unwrap();
    assert!(lease.runtime().lock_state().last_frame as u64 * 4120 > 128 * 1024);
    assert!(lease
        .maintain_wal(&mut db, std::time::Duration::ZERO)
        .unwrap());
    assert_eq!(
        db.as_ref()
            .unwrap()
            .query_text("SELECT sum(length(v)) FROM data")
            .unwrap()
            .as_deref(),
        Some("240000")
    );
    db.as_ref()
        .unwrap()
        .exec("BEGIN; UPDATE data SET v=zeroblob(300000); ROLLBACK")
        .unwrap();
    assert!(!lease
        .maintain_wal(&mut db, std::time::Duration::ZERO)
        .unwrap());
    assert_eq!(
        db.as_ref()
            .unwrap()
            .query_text("PRAGMA quick_check")
            .unwrap()
            .as_deref(),
        Some("ok")
    );
    drop(db);
    drop(lease);
    drop(manager);
    let mut c = config(1);
    c.node_compute_wal_bytes = 1024 * 1024;
    let manager = RuntimeManager::open(&root.0, c, identity("maintenance")).unwrap();
    let db = manager
        .acquire(identity("maintenance"))
        .unwrap()
        .open_database()
        .unwrap();
    assert_eq!(
        db.query_text("SELECT sum(length(v)) FROM data")
            .unwrap()
            .as_deref(),
        Some("240000")
    );
}

#[test]
fn wal_maintenance_never_resets_another_connections_snapshot() {
    let root = TestRoot::new();
    let id = identity("maintenance-reader");
    let manager = RuntimeManager::open(&root.0, config(1), id.clone()).unwrap();
    let lease = manager.acquire(id).unwrap();
    let mut writer = Some(lease.open_database().unwrap());
    writer
        .as_ref()
        .unwrap()
        .exec("CREATE TABLE data(v); INSERT INTO data VALUES(1)")
        .unwrap();
    let reader = lease.open_database().unwrap();
    reader.exec("BEGIN").unwrap();
    assert_eq!(
        reader.query_text("SELECT v FROM data").unwrap().as_deref(),
        Some("1")
    );
    writer
        .as_ref()
        .unwrap()
        .exec("UPDATE data SET v=zeroblob(70000)")
        .unwrap();
    assert!(!lease
        .maintain_wal(&mut writer, std::time::Duration::ZERO)
        .unwrap());
    let (log, backfill) = writer.as_ref().unwrap().checkpoint().unwrap();
    assert!(backfill < log, "old reader must bound checkpoint progress");
    assert_eq!(
        reader.query_text("SELECT v FROM data").unwrap().as_deref(),
        Some("1")
    );
    reader.exec("COMMIT").unwrap();
    drop(reader);
    assert!(lease
        .maintain_wal(&mut writer, std::time::Duration::ZERO)
        .unwrap());
    assert_eq!(
        writer
            .as_ref()
            .unwrap()
            .query_text("SELECT length(v) FROM data")
            .unwrap()
            .as_deref(),
        Some("70000")
    );
}

#[test]
#[ignore = "100 MiB transaction boundary integration test; run explicitly with one test thread"]
fn wal_maintenance_allows_50_to_100_mib_before_rotating() {
    let root = TestRoot::new();
    let id = identity("maintenance-large");
    let mut c = config(1);
    c.node_compute_wal_bytes = 128 * 1024 * 1024;
    c.wal_session_rotation_bytes = 64 * 1024 * 1024;
    c.wal_idle_rotation_bytes = 16 * 1024 * 1024;
    let manager = RuntimeManager::open(&root.0, c, id.clone()).unwrap();
    let lease = manager.acquire(id).unwrap();
    let mut db = Some(lease.open_database().unwrap());
    db.as_ref()
        .unwrap()
        .exec("CREATE TABLE data(v); INSERT INTO data VALUES(zeroblob(52428800))")
        .unwrap();
    assert!(!lease
        .maintain_wal(&mut db, std::time::Duration::ZERO)
        .unwrap());
    db.as_ref()
        .unwrap()
        .exec("INSERT INTO data VALUES(zeroblob(52428800))")
        .unwrap();
    assert!(lease.runtime().lock_state().last_frame as u64 * 4120 > 100 * 1024 * 1024);
    assert_eq!(
        db.as_ref()
            .unwrap()
            .query_text("SELECT sum(length(v)) FROM data")
            .unwrap()
            .as_deref(),
        Some("104857600")
    );
    assert!(lease
        .maintain_wal(&mut db, std::time::Duration::ZERO)
        .unwrap());
    // PASSIVE backfills while preserving the live WAL; SQLite resets on the next write.
    let (log, backfill) = db.as_ref().unwrap().checkpoint().unwrap();
    assert_eq!(log, backfill);
    assert_eq!(
        db.as_ref()
            .unwrap()
            .query_text("SELECT sum(length(v)) FROM data")
            .unwrap()
            .as_deref(),
        Some("104857600")
    );
}

#[test]
fn wal_rotation_recovers_resurrected_files_without_a_local_state_checkpoint() {
    // Simulate a power loss that resurrects the deleted pre-rotation files.
    // Exercise both an empty new session and commits made after the cut.
    for append_after_rotation in [false, true] {
        let root = TestRoot::new();
        let id = identity("resurrected-wal");
        let manager = RuntimeManager::open(&root.0, config(1), id.clone()).unwrap();
        let lease = manager.acquire(id.clone()).unwrap();
        let mut db = Some(lease.open_database().unwrap());
        db.as_ref().unwrap().exec("CREATE TABLE data(id INTEGER PRIMARY KEY, v BLOB); INSERT INTO data VALUES(1,zeroblob(80000))").unwrap();
        let anchor = lease.runtime().anchor_path.clone();
        let wal = PathBuf::from(format!("{}-wal", anchor.display()));
        let shm = PathBuf::from(format!("{}-shm", anchor.display()));
        let old_wal = lease
            .runtime()
            .with_mem_wal(|bytes| bytes.to_vec())
            .unwrap_or_else(|| fs::read(&wal).unwrap());
        let old_shm = fs::read(&shm).ok();
        let state = anchor
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("wal-service/state");
        assert!(
            !state.exists(),
            "Compute must not write a local state checkpoint"
        );
        assert!(lease
            .maintain_wal(&mut db, std::time::Duration::ZERO)
            .unwrap());
        assert!(!state.exists());
        if append_after_rotation {
            db.as_ref()
                .unwrap()
                .exec("INSERT INTO data VALUES(2,zeroblob(3))")
                .unwrap();
        }
        drop(db);
        drop(lease);
        drop(manager);
        fs::write(&wal, old_wal).unwrap();
        if let Some(bytes) = old_shm {
            fs::write(&shm, bytes).unwrap();
        }
        fs::write(&state, b"obsolete diagnostic state, deliberately corrupt").unwrap();
        fs::write(state.with_file_name("state.tmp"), b"torn legacy temporary").unwrap();

        let manager = RuntimeManager::open(&root.0, config(1), id.clone()).unwrap();
        let lease = manager.acquire(id).unwrap();
        let db = lease.open_database().unwrap();
        let expected = if append_after_rotation {
            "2:80003"
        } else {
            "1:80000"
        };
        assert_eq!(
            db.query_text("SELECT count(*)||':'||sum(length(v)) FROM data")
                .unwrap()
                .as_deref(),
            Some(expected)
        );
        assert_eq!(
            db.query_text("PRAGMA quick_check").unwrap().as_deref(),
            Some("ok")
        );
        assert_eq!(
            fs::read(&state).unwrap(),
            b"obsolete diagnostic state, deliberately corrupt"
        );
    }
}

#[cfg(feature = "test-failpoints")]
#[test]
#[ignore = "subprocess helper; launched only by native_checkpoint_crash_process_matrix"]
fn native_checkpoint_crash_child() {
    let root = std::env::var("GRANATUM_CHECKPOINT_CRASH_ROOT").unwrap();
    let id = identity("native-crash");
    let manager = RuntimeManager::open(root, config(1), id.clone()).unwrap();
    let lease = manager.acquire(id).unwrap();
    let db = lease.open_database().unwrap();
    db.exec("UPDATE t SET v=42").unwrap();
    db.checkpoint().unwrap();
    db.try_reset_wal().unwrap();
    panic!("armed checkpoint/reset crash point was not reached");
}

#[cfg(feature = "test-failpoints")]
#[test]
fn native_checkpoint_crash_process_matrix() {
    for point in [
        "compute-before-main-publish",
        "compute-after-main-publish",
        "compute-before-native-wal-reset",
        "compute-after-native-wal-reset",
    ] {
        for lose_cache in [false, true] {
            let root = TestRoot::new();
            let id = identity("native-crash");
            let compute;
            {
                let manager = RuntimeManager::open(&root.0, config(1), id.clone()).unwrap();
                let lease = manager.acquire(id.clone()).unwrap();
                compute = lease.runtime().anchor_path.parent().unwrap().to_path_buf();
                let db = lease.open_database().unwrap();
                db.exec("CREATE TABLE t(v INTEGER); INSERT INTO t VALUES(41)")
                    .unwrap();
            }
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "app::manager::tests::native_checkpoint_crash_child",
                    "--ignored",
                    "--nocapture",
                ])
                .env("GRANATUM_CHECKPOINT_CRASH_ROOT", &root.0)
                .env("GRANATUM_FAILPOINT", point)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(86),
                "{point}: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            if lose_cache {
                // Losing the entire disposable Compute tree also removes MAIN
                // directory, WAL and SHM, so restart cannot use a lucky WAL tail.
                fs::remove_dir_all(&compute).unwrap();
            }
            let manager = RuntimeManager::open(&root.0, config(1), id.clone()).unwrap();
            let lease = manager.acquire(id).unwrap();
            let db = lease.open_database().unwrap();
            assert_eq!(
                db.query_text("SELECT v FROM t").unwrap().as_deref(),
                Some("42")
            );
            assert_eq!(
                db.query_text("PRAGMA integrity_check").unwrap().as_deref(),
                Some("ok")
            );
        }
    }
}

#[test]
#[ignore = "subprocess helper; parent provides isolated node cache configuration"]
fn configured_node_cache_child() {
    let root = PathBuf::from(std::env::var_os("GRANATUM_MANAGER_CACHE_TEST_ROOT").unwrap());
    let a = RuntimeManager::open(root.join("a"), config(1), identity("shared-a")).unwrap();
    let b = RuntimeManager::open(root.join("b"), config(1), identity("shared-b")).unwrap();
    let la = a.acquire(identity("shared-a")).unwrap();
    let lb = b.acquire(identity("shared-b")).unwrap();
    let da = la.open_database().unwrap();
    let db = lb.open_database().unwrap();
    da.exec("CREATE TABLE data(v); INSERT INTO data VALUES(11)")
        .unwrap();
    db.exec("CREATE TABLE data(v); INSERT INTO data VALUES(22)")
        .unwrap();
    assert_eq!(
        da.query_text("SELECT v FROM data").unwrap().as_deref(),
        Some("11")
    );
    assert_eq!(
        db.query_text("SELECT v FROM data").unwrap().as_deref(),
        Some("22")
    );
    assert!(root.join("shared/LIMITS").exists());
    assert!(!root.join("a/node-pages").exists());
    assert!(!root.join("b/node-pages").exists());
    let owners = fs::read_dir(root.join("shared/owners")).unwrap().count();
    assert_eq!(
        owners, 1,
        "same-process managers did not borrow the same node pool"
    );
}

#[test]
fn configured_node_cache_is_shared_by_independent_managers() {
    let root = TestRoot::new();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "app::manager::tests::configured_node_cache_child",
            "--ignored",
            "--nocapture",
        ])
        .env("GRANATUM_MANAGER_CACHE_TEST_ROOT", &root.0)
        .env("GRANATUM_NODE_CACHE_ROOT", root.0.join("shared"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn d1_idle_writer_handoff_isolated_from_session_sql_and_runtime_eviction() {
    use crate::model::request::SqlStatement;
    let root = TestRoot::new();
    let first = identity("reuse");
    let manager = RuntimeManager::open(&root.0, config(1), first.clone()).unwrap();
    let lease = manager.acquire(first.clone()).unwrap();
    let stmt = |sql: &str| SqlStatement {
        sql: sql.into(),
        params: vec![],
    };
    let db = lease.open_database().unwrap();
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();
    let inserted = db
        .try_stateless_d1(&stmt("INSERT INTO t VALUES(42, 0)"), false)
        .unwrap()
        .unwrap();
    assert_eq!(inserted[0].last_insert_rowid, Some(42));
    lease.park_d1(db);
    thread::scope(|s| {
        s.spawn(|| {
            let db = lease.take_d1().unwrap();
            let updated = db
                .try_stateless_d1(&stmt("UPDATE t SET n=n+1 RETURNING n"), false)
                .unwrap()
                .unwrap();
            assert_eq!(updated[0].changed_rows, 1);
            assert_eq!(updated[0].last_insert_rowid, Some(0));
            for sql in [
                "PRAGMA query_only=ON",
                "CREATE TEMP TABLE x(a)",
                "SELECT total_changes()",
                "SELECT last_insert_rowid()",
                "UPDATE t SET n=17; SELECT changes()",
            ] {
                assert!(db.try_stateless_d1(&stmt(sql), false).unwrap().is_none());
                assert!(db.is_autocommit());
            }
            assert_eq!(
                db.query_text("SELECT n FROM t WHERE id=42").unwrap().as_deref(),
                Some("1")
            );
            db.exec("CREATE TABLE counters(n INTEGER DEFAULT(total_changes()), c INTEGER DEFAULT(changes()))").unwrap();
            db.exec("INSERT INTO t VALUES(45,3)").unwrap();
            let input = stmt("INSERT INTO counters DEFAULT VALUES RETURNING n,c");
            let implicit = match db.try_stateless_d1(&input, false).unwrap() {
                Some(result) => result,
                None => {
                    assert_eq!(db.query_text("SELECT total_changes()").unwrap().as_deref(), Some("0"));
                    lease.open_database().unwrap().http_atomic_batch(&[input], false).unwrap()
                }
            };
            assert_eq!(implicit[0].rows[0], vec![crate::model::request::SqlValue::Integer(0); 2]);
            lease.park_d1(db);
        })
        .join()
        .unwrap();
    });
    drop(lease);
    drop(manager.acquire(identity("evict")).unwrap());
    let reopened = manager.acquire(first).unwrap().open_database().unwrap();
    assert_eq!(
        reopened
            .query_text("SELECT n FROM t WHERE id=42")
            .unwrap()
            .as_deref(),
        Some("1")
    );
}

#[test]
fn hot_reused_d1_writer_rotates_under_pressure_without_a_maintenance_tick() {
    let root = TestRoot::new();
    let id = identity("pressure");
    {
        let manager = RuntimeManager::open(&root.0, config(1), id.clone()).unwrap();
        let lease = manager.acquire(id.clone()).unwrap();
        let db = lease.take_d1().unwrap();
        db.exec("CREATE TABLE t(n); INSERT INTO t VALUES(0)")
            .unwrap();
        lease.park_d1(db);
        // One write stream reuses the same D1 handle while other databases occupy
        // the background checkpoint worker. The test quota is 128 KiB.
        for _ in 0..128 {
            let db = lease.take_d1().unwrap();
            db.exec("UPDATE t SET n=n+1").unwrap();
            lease.park_d1(db);
        }
    }
    let recovered = RuntimeManager::open(&root.0, config(1), id.clone()).unwrap();
    let db = recovered.acquire(id).unwrap().open_database().unwrap();
    assert_eq!(
        db.query_text("SELECT n FROM t").unwrap().as_deref(),
        Some("128")
    );
}

#[test]
fn reused_d1_checkpoints_preserve_pinned_reader_and_resume_after_release() {
    let root = TestRoot::new();
    let id = identity("pressure-reader");
    let manager = RuntimeManager::open(&root.0, config(1), id.clone()).unwrap();
    let lease = manager.acquire(id).unwrap();
    let reader = lease.open_database().unwrap();
    reader
        .exec("CREATE TABLE t(n); INSERT INTO t VALUES(0)")
        .unwrap();
    reader.exec("BEGIN").unwrap();
    assert_eq!(
        reader.query_text("SELECT n FROM t").unwrap().as_deref(),
        Some("0")
    );
    let mut successes = 0;
    loop {
        let writer = lease.take_d1().unwrap();
        match writer.exec("UPDATE t SET n=n+1") {
            Ok(()) => {
                successes += 1;
                lease.park_d1(writer);
                assert!(
                    successes < 128,
                    "pinned reader must keep the hard WAL bound"
                );
            }
            Err(error) => {
                assert!(error.contains("rc=13"), "{error}");
                break;
            }
        }
    }
    assert!(successes > 0);
    assert_eq!(
        reader.query_text("SELECT n FROM t").unwrap().as_deref(),
        Some("0")
    );
    reader.exec("COMMIT").unwrap();
    let writer = lease.take_d1().unwrap();
    writer.exec("UPDATE t SET n=n+1").unwrap();
    assert_eq!(
        writer.query_text("SELECT n FROM t").unwrap(),
        Some((successes + 1).to_string())
    );
}

#[test]
fn reused_d1_rotates_when_command_accounting_fills_before_the_native_file() {
    use crate::model::protocol::MAX_CHECKPOINT_GENERATION_BYTES;
    let root = TestRoot::new();
    let id = identity("pressure-command-budget");
    let manager = RuntimeManager::open(&root.0, config(1), id.clone()).unwrap();
    let lease = manager.acquire(id).unwrap();
    let db = lease.take_d1().unwrap();
    db.exec("CREATE TABLE t(n); INSERT INTO t VALUES(0)")
        .unwrap();
    lease.park_d1(db);
    // Exercise the accounting boundary without allocating a full generation.
    let runtime = lease.runtime();
    assert!(!runtime.wal_headroom_is_low());
    runtime.lock_state().generation_command_bytes = MAX_CHECKPOINT_GENERATION_BYTES - 1;
    let db = lease.take_d1().unwrap();
    db.exec("UPDATE t SET n=n+1").unwrap();
    assert_eq!(
        db.query_text("SELECT n FROM t").unwrap().as_deref(),
        Some("1")
    );
    assert!(runtime.lock_state().generation_command_bytes < MAX_CHECKPOINT_GENERATION_BYTES / 2);
}

#[test]
fn a_generation_rejection_cannot_enter_a_reopened_sqlite_wal() {
    use crate::model::protocol::MAX_CHECKPOINT_GENERATION_BYTES;
    let root = TestRoot::new();
    let id = identity("pressure-reject");
    let manager = RuntimeManager::open(&root.0, config(1), id.clone()).unwrap();
    let lease = manager.acquire(id).unwrap();
    let writer = lease.take_d1().unwrap();
    writer
        .exec("CREATE TABLE t(n); INSERT INTO t VALUES(17)")
        .unwrap();
    // A larger request can exhaust the reserve even after checkout.
    lease.runtime().lock_state().generation_command_bytes = MAX_CHECKPOINT_GENERATION_BYTES - 1;
    assert!(writer
        .exec("UPDATE t SET n=42")
        .unwrap_err()
        .contains("rc=13"));
    drop(writer);
    let next = lease.take_d1().unwrap();
    assert_eq!(
        next.query_text("SELECT n FROM t").unwrap().as_deref(),
        Some("17")
    );
    next.exec("UPDATE t SET n=18").unwrap();
    assert_eq!(
        next.query_text("SELECT n FROM t").unwrap().as_deref(),
        Some("18")
    );
}

#[test]
fn maintenance_snapshot_only_pins_the_current_lru_entry() {
    let root = TestRoot::new();
    let first = identity("first");
    let second = identity("second");
    let manager = RuntimeManager::open(&root.0, config(2), first.clone()).unwrap();
    drop(manager.acquire(first).unwrap());
    drop(manager.acquire(second).unwrap());
    let keys = manager.resident_keys();
    assert_eq!(keys.len(), 2);
    let (working, _) = manager.maintenance_lease(&keys[0]).unwrap();
    let third = manager.acquire(identity("third")).unwrap();
    assert_eq!(manager.active_runtimes(), 2);
    assert!(manager.maintenance_lease(&keys[1]).is_none());
    assert!(manager
        .maintenance_lease(&keys[0])
        .unwrap()
        .0
        .same_instance(&working));
    drop(third);
}

#[test]
fn retired_owner_releases_idle_d1_and_can_move_between_computes() {
    let keeper = TestRoot::new();
    let a = TestRoot::new();
    let b = TestRoot::new();
    let id = identity("migrate");
    let host = crate::keeper::node::KeeperHost::start(
        &keeper.0,
        "manager-test-cluster".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    let open = |root: &Path| {
        RuntimeManager::open_remote(
            root,
            config(1),
            id.clone(),
            vec![host.endpoint().to_owned()],
        )
        .unwrap()
    };
    let first = open(&a.0);
    let free = first.inner.idle_d1_budget.available_permits();
    let lease = first.acquire_owner(id.clone()).unwrap();
    let db = lease.take_d1().unwrap();
    db.exec("CREATE TABLE t(v); INSERT INTO t VALUES(1)")
        .unwrap();
    lease.park_d1(db);
    assert_eq!(first.inner.idle_d1_budget.available_permits(), free - 1);
    assert!(first.retire_owner(&id).is_err());
    let scratch = lease.inner.scratch_root.clone();
    drop(lease);
    first.retire_owner(&id).unwrap();
    first.retire_owner(&id).unwrap();
    assert_eq!(first.active_runtimes(), 0);
    assert_eq!(first.inner.idle_d1_budget.available_permits(), free);
    assert!(!scratch.join("compute").exists());
    let second = open(&b.0);
    second
        .acquire_owner(id.clone())
        .unwrap()
        .open_database()
        .unwrap()
        .exec("UPDATE t SET v=2")
        .unwrap();
    second.retire_owner(&id).unwrap();
    let reopened = first.acquire_owner(id).unwrap().open_database().unwrap();
    assert_eq!(
        reopened.query_text("SELECT v FROM t").unwrap().as_deref(),
        Some("2")
    );
    reopened.exec("UPDATE t SET v=3").unwrap();
}
