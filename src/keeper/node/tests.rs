use super::*;
use crate::keeper::rpc::ReadPageResult;
mod admission;
mod multi;
use crate::keeper::client::{AppendCommitRequest, CommitStatus, KeeperTransport};
use crate::keeper::rpc::{RpcClient, TcpKeeperTransport};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_PATH: AtomicU64 = AtomicU64::new(1);

#[cfg(feature = "benchmarks")]
#[test]
fn benchmark_diagnostics_roundtrip_json_through_the_binary_transport() {
    let root = test_root();
    let host = KeeperHost::start(
        &root,
        "benchmark-wire".into(),
        identity(),
        KeeperInitialization::New,
    )
    .unwrap();
    for operation in ["stats", "journal"] {
        let response = RpcClient::default()
            .call(
                host.endpoint(),
                RpcRequest::Diagnostic {
                    cluster_id: "benchmark-wire".into(),
                    group: RaftGroup::Region {
                        region_id: 41,
                        incarnation: 1,
                    },
                    operation: operation.into(),
                },
            )
            .unwrap();
        let RpcResponse::Diagnostic(payload) = response else {
            panic!("unexpected response")
        };
        let value: serde_json::Value = serde_json::from_str(&payload).unwrap();
        assert!(value.is_object());
        if operation == "stats" {
            assert_eq!(value["node_id"], 1);
            assert!(value["timing"].is_object());
        }
    }
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

fn test_root() -> std::path::PathBuf {
    let sequence = NEXT_PATH.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "granatum-keeper-node-{}-{sequence}",
        std::process::id()
    ))
}

fn identity() -> WalIdentityV1 {
    WalIdentityV1 {
        tenant_id: "tenant-raft".into(),
        db_id: "db-raft".into(),
        timeline_id: "main".into(),
        storage_shard_id: 41,
        shard_incarnation: 1,
        placement_epoch: 3,
    }
}

fn commit_request(
    identity: &WalIdentityV1,
    previous_lsn: u64,
    generation: u64,
    start_frame: u32,
) -> AppendCommitRequest {
    let mut record = crate::model::protocol::tests::record_with_page_size(
        previous_lsn,
        generation,
        start_frame,
        4096,
    );
    record.identity = identity.clone();
    record.assign_request_identity().unwrap();
    let command = record.clone().encode().unwrap();
    AppendCommitRequest::new(
        identity.storage_shard_id,
        identity.placement_epoch,
        record.writer_epoch,
        record.previous_lsn,
        record.commit_lsn,
        record.request_id,
        record.request_digest,
        command,
    )
    .unwrap()
}

#[cfg(unix)]
#[test]
fn keeper_paths_reject_nested_directory_and_store_symlinks() {
    use std::os::unix::fs::symlink;

    let root = test_root();
    let external = test_root();
    fs::create_dir(&root).unwrap();
    fs::create_dir(&external).unwrap();
    fs::write(external.join("sentinel"), b"keep").unwrap();

    symlink(&external, root.join("keeper")).unwrap();
    assert!(prepare_keeper_paths(&root, 41).is_err());
    assert_eq!(fs::read(external.join("sentinel")).unwrap(), b"keep");
    fs::remove_file(root.join("keeper")).unwrap();

    let (meta_path, region_path) = prepare_keeper_paths(&root, 41).unwrap();
    symlink(external.join("sentinel"), &meta_path).unwrap();
    assert!(inspect_keeper_store_file(&meta_path, "Meta Raft store").is_err());
    assert!(!inspect_keeper_store_file(&region_path, "Region Raft store").unwrap());
    fs::remove_file(meta_path).unwrap();

    fs::remove_dir(root.join("keeper/regions/41")).unwrap();
    symlink(&external, root.join("keeper/regions/41")).unwrap();
    assert!(prepare_keeper_paths(&root, 41).is_err());
    assert_eq!(fs::read(external.join("sentinel")).unwrap(), b"keep");

    let ancestor_link = test_root();
    symlink(&external, &ancestor_link).unwrap();
    assert!(prepare_keeper_paths(&ancestor_link.join("node"), 41).is_err());
    assert!(!external.join("node").exists());
    fs::remove_file(ancestor_link).unwrap();

    fs::remove_dir_all(root).unwrap();
    fs::remove_dir_all(external).unwrap();
}

fn initialize_indexed_stream(host: &KeeperHost, id: &WalIdentityV1) {
    RpcClient::default()
        .initialize_base(host.endpoint(), id)
        .unwrap();
}

// Network tests use the production retention contract. Pin the existing writer's
// history without acquiring/taking over its session, and release only after I/O.
fn read_retained_page(
    client: &RpcClient,
    endpoint: &str,
    identity: &WalIdentityV1,
    page_no: u32,
    base_lsn: u64,
    at_lsn: u64,
) -> Result<ReadPageResult, RpcError> {
    let owner = client.region_view(endpoint, identity)?.writer_owner;
    let mut token = [0; 32];
    token[..8].copy_from_slice(&NEXT_PATH.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    token[8] = 0xa1;
    client.call(
        endpoint,
        RpcRequest::RetainView {
            identity: identity.clone(),
            token,
            owner,
            floor: Some(at_lsn),
        },
    )?;
    let result = client.read_pages(endpoint, identity, vec![page_no], base_lsn, at_lsn, token);
    let released = client.call(
        endpoint,
        RpcRequest::RetainView {
            identity: identity.clone(),
            token,
            owner,
            floor: None,
        },
    );
    let mut pages = result?;
    released?;
    Ok(pages.remove(0).result)
}

#[test]
fn retained_page_reads_reject_foreign_missing_and_future_views_without_writer_takeover() {
    let root = test_root();
    let id = identity();
    let host = KeeperHost::start(
        &root,
        "read-contract".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 1, 1, 7);
    let mut other = id.clone();
    other.db_id = "other".into();
    initialize_indexed_stream(&host, &other);
    append_indexed(&host, &other, 0, 1, 1, 9);
    let rpc = RpcClient::default();
    let before = rpc.region_view(host.endpoint(), &id).unwrap();
    let token = [85; 32];
    rpc.call(
        host.endpoint(),
        RpcRequest::RetainView {
            identity: id.clone(),
            token,
            owner: before.writer_owner,
            floor: Some(1),
        },
    )
    .unwrap();
    for (stream, cut, credential) in [(&id, 1, [0; 32]), (&other, 1, token), (&id, 2, token)] {
        assert!(matches!(
            rpc.read_pages(host.endpoint(), stream, vec![1], 0, cut, credential),
            Err(RpcError::Rejected(_))
        ));
    }
    assert!(
        matches!(read_retained_page(&rpc, host.endpoint(), &id, 1, 0, 1).unwrap(),
        ReadPageResult::Found { page, source_lsn: 1 } if page == vec![7; 4096])
    );
    let after = rpc.region_view(host.endpoint(), &id).unwrap();
    assert_eq!(
        (after.writer_owner, after.writer_epoch),
        (before.writer_owner, before.writer_epoch)
    );
    rpc.call(
        host.endpoint(),
        RpcRequest::RetainView {
            identity: id.clone(),
            token,
            owner: before.writer_owner,
            floor: None,
        },
    )
    .unwrap();
    assert!(matches!(
        rpc.read_pages(host.endpoint(), &id, vec![1], 0, 1, token),
        Err(RpcError::Rejected(_))
    ));
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

fn append_indexed(
    host: &KeeperHost,
    id: &WalIdentityV1,
    previous: u64,
    page: u32,
    size: u32,
    value: u8,
) {
    if previous > 0 {
        let client = RpcClient::default();
        let head = client.region_view(host.endpoint(), id).unwrap();
        client
            .rotate_wal_session(
                host.endpoint(),
                id,
                head.writer_epoch,
                head.commit_lsn,
                head.commit_digest,
            )
            .unwrap();
    }
    let generation = RpcClient::default()
        .region_view(host.endpoint(), id)
        .unwrap()
        .wal_generation;
    let record = crate::model::protocol::tests::page_record(
        id.clone(),
        previous,
        generation,
        page,
        size,
        value,
    );
    let bytes = record.clone().encode().unwrap();
    let request = AppendCommitRequest::new(
        id.storage_shard_id,
        id.placement_epoch,
        record.writer_epoch,
        previous,
        previous + 1,
        record.request_id,
        record.request_digest,
        bytes,
    )
    .unwrap();
    TcpKeeperTransport::default()
        .append_commit(host.endpoint(), &request)
        .unwrap();
}
fn indexed_namespace(id: &WalIdentityV1) -> crate::formats::journal::Namespace {
    crate::formats::journal::Namespace {
        cluster_id: "keeper-node-test".into(),
        region_id: id.storage_shard_id,
        incarnation: id.shard_incarnation,
    }
}
fn wait_archive(host: &KeeperHost, id: u64, revision: u64) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while host.journal_state(id).unwrap().archive_revision < revision {
        assert!(
            Instant::now() < deadline,
            "background archive stalled: {:?}",
            host.archive_status(id)
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}
fn wait_empty_records(host: &KeeperHost, id: &WalIdentityV1) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while RpcClient::default()
        .metrics(host.endpoint(), id)
        .unwrap()
        .retained_records
        != 0
    {
        assert!(
            Instant::now() < deadline,
            "archived records were not pruned"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn three_layer_rpc_reads_survive_local_record_pruning_truncate_and_restart() {
    use openraft::storage::RaftSnapshotBuilder;
    let root = test_root();
    let id = identity();
    let store = Arc::new(crate::storage::objects::TestStore::default());
    {
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::New,
        )
        .unwrap();
        host.bind_archive_store(store.clone()).unwrap();
        initialize_indexed_stream(&host, &id);
        append_indexed(&host, &id, 0, 2, 2, 7);
        host.archive_journal(indexed_namespace(&id), store.as_ref())
            .unwrap();
        append_indexed(&host, &id, 1, 1, 1, 8); // unarchived live tail shrinks the database.
        let client = RpcClient::default();
        assert!(matches!(
            read_retained_page(&client, host.endpoint(), &id, 2, 0, 2).unwrap(),
            ReadPageResult::PageAbsent
        ));
        host.archive_journal(indexed_namespace(&id), store.as_ref())
            .unwrap();
        append_indexed(&host, &id, 2, 1, 2, 9); // re-grow without writing page 2 again.
        assert!(matches!(
            read_retained_page(&client, host.endpoint(), &id, 2, 0, 3).unwrap(),
            ReadPageResult::PageAbsent
        ));
        assert!(
            matches!(read_retained_page(&client, host.endpoint(),&id,2,0,1).unwrap(),ReadPageResult::Found {page,source_lsn:1} if page==vec![7;4096])
        );
        host.archive_journal(indexed_namespace(&id), store.as_ref())
            .unwrap();
        let head = client.region_view(host.endpoint(), &id).unwrap();
        client
            .rotate_wal_session(
                host.endpoint(),
                &id,
                head.writer_epoch,
                head.commit_lsn,
                head.commit_digest,
            )
            .unwrap();
        wait_empty_records(&host, &id);
        assert!(
            matches!(read_retained_page(&client, host.endpoint(),&id,1,0,3).unwrap(),ReadPageResult::Found {page,source_lsn:3} if page==vec![9;4096])
        );
        let mut state = host
            .service
            .region(id.storage_shard_id)
            .unwrap()
            .region_state
            .clone();
        host.runtime
            .as_ref()
            .unwrap()
            .block_on(state.build_snapshot())
            .unwrap();
    }
    fs::remove_dir_all(root.join("journal-cache-v1")).unwrap();
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::Existing,
    )
    .unwrap();
    host.bind_archive_store(store).unwrap();
    wait_empty_records(&host, &id);
    let client = RpcClient::default();
    assert!(
        matches!(read_retained_page(&client, host.endpoint(),&id,2,0,1).unwrap(),ReadPageResult::Found {page,source_lsn:1} if page==vec![7;4096])
    );
    assert!(matches!(
        read_retained_page(&client, host.endpoint(), &id, 2, 0, 3).unwrap(),
        ReadPageResult::PageAbsent
    ));
    assert!(host.archive_read_stats().range_requests > 0);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn slow_s3_read_does_not_hold_the_region_write_lock_or_drift_its_snapshot() {
    use crate::storage::objects::ObjectStore;
    use crate::storage::objects::TestStore;
    use std::sync::mpsc;
    struct BlockRange {
        store: TestStore,
        entered: mpsc::SyncSender<()>,
        release: Arc<(Mutex<bool>, Condvar)>,
        block: AtomicBool,
    }
    impl ObjectStore for BlockRange {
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
        fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
            self.store.put_immutable(key, bytes)
        }
        fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
            self.store.read_optional(key, limit)
        }
        fn read_range(
            &self,
            key: &str,
            size: u64,
            offset: u64,
            len: u64,
        ) -> Result<Vec<u8>, String> {
            if self.block.swap(false, Ordering::SeqCst) {
                self.entered.send(()).unwrap();
                let guard = self.release.0.lock().unwrap();
                let _guard = self.release.1.wait_while(guard, |ready| !*ready).unwrap();
            }
            self.store.read_range(key, size, offset, len)
        }
    }
    let root = test_root();
    let id = identity();
    let (entered, waiting) = mpsc::sync_channel(1);
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let store = Arc::new(BlockRange {
        store: TestStore::default(),
        entered,
        release: release.clone(),
        block: AtomicBool::new(true),
    });
    let host = Arc::new(
        KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::New,
        )
        .unwrap(),
    );
    host.bind_archive_store(store.clone()).unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 1, 1, 7);
    host.archive_journal(indexed_namespace(&id), store.as_ref())
        .unwrap();
    // This test needs the read to reach the deliberately slow object store.
    for entry in fs::read_dir(root.join("journal-cache-v1")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "blob") {
            fs::remove_file(path).unwrap();
        }
    }
    let endpoint = host.endpoint().to_owned();
    let old = id.clone();
    let reader = std::thread::spawn(move || {
        read_retained_page(&RpcClient::default(), &endpoint, &old, 1, 0, 1)
    });
    waiting.recv_timeout(Duration::from_secs(3)).unwrap();
    let writer_host = host.clone();
    let writer_store = store.clone();
    let writer_id = id.clone();
    let (done, completed) = mpsc::sync_channel(1);
    let writer = std::thread::spawn(move || {
        append_indexed(&writer_host, &writer_id, 1, 1, 1, 9);
        writer_host
            .archive_journal(indexed_namespace(&writer_id), writer_store.as_ref())
            .unwrap();
        done.send(()).unwrap();
    });
    let progress = completed.recv_timeout(Duration::from_secs(3));
    *release.0.lock().unwrap() = true;
    release.1.notify_all();
    writer.join().unwrap();
    let result = reader.join().unwrap().unwrap();
    assert!(progress.is_ok(), "S3 I/O blocked Region apply");
    assert!(matches!(result,ReadPageResult::Found {page,source_lsn:1} if page==vec![7;4096]));
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(),&id,1,0,2).unwrap(),ReadPageResult::Found {page,source_lsn:2} if page==vec![9;4096])
    );
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn cold_page_in_300_segments_needs_only_one_index_and_one_page_range() {
    let root = test_root();
    let id = identity();
    let store = Arc::new(crate::storage::objects::TestStore::default());
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    host.bind_archive_store(store.clone()).unwrap();
    initialize_indexed_stream(&host, &id);
    for previous in 0..300 {
        let (page, value) = if previous == 0 { (2, 7) } else { (1, 9) };
        append_indexed(&host, &id, previous, page, 2, value);
        host.archive_journal(indexed_namespace(&id), store.as_ref())
            .unwrap();
    }
    let before = host.archive_read_stats();
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(),&id,2,0,300).unwrap(),
            ReadPageResult::Found {page,source_lsn:1} if page==vec![7;4096])
    );
    let after = host.archive_read_stats();
    assert_eq!(
        after.range_requests - before.range_requests + after.journal_cache_hits
            - before.journal_cache_hits,
        2
    );
    assert_eq!(after.summary_skips - before.summary_skips, 299);
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(),&id,1,0,300).unwrap(),
            ReadPageResult::Found {page,source_lsn:300} if page==vec![9;4096])
    );
    drop(host);
    // Exercise the remote path with an empty cache. The negative filters
    // must survive restart with the authoritative extent directory.
    fs::remove_dir_all(root.join("journal-cache-v1")).unwrap();
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::Existing,
    )
    .unwrap();
    host.bind_archive_store(store).unwrap();
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(),&id,2,0,300).unwrap(),
            ReadPageResult::Found {page,source_lsn:1} if page==vec![7;4096])
    );
    assert_eq!(host.archive_read_stats().range_requests, 2);
    assert_eq!(host.archive_read_stats().summary_skips, 299);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compaction_resumes_persisted_plan_and_snapshot_preserves_new_page_base() {
    resume_compaction_plan_after_restart(false);
}

#[test]
fn writer_takeover_discards_persisted_compaction_plan_and_replans() {
    resume_compaction_plan_after_restart(true);
}

fn resume_compaction_plan_after_restart(takeover: bool) {
    use crate::storage::objects::ObjectStore;
    use crate::storage::objects::TestStore;
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    struct LostResponse {
        store: TestStore,
        fail: AtomicBool,
    }
    impl ObjectStore for LostResponse {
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
        fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
            self.store.put_immutable(key, bytes)?;
            if key.contains("/bundle-") && self.fail.swap(false, Ordering::SeqCst) {
                return Err("uploaded bundle response lost".into());
            }
            Ok(())
        }
        fn read_optional(&self, key: &str, max: usize) -> Result<Option<Vec<u8>>, String> {
            self.store.read_optional(key, max)
        }
        fn read_range(
            &self,
            key: &str,
            size: u64,
            offset: u64,
            len: u64,
        ) -> Result<Vec<u8>, String> {
            self.store.read_range(key, size, offset, len)
        }
    }
    let root = test_root();
    let id = identity();
    let store = Arc::new(LostResponse {
        store: TestStore::default(),
        fail: AtomicBool::new(true),
    });
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    host.bind_archive_store(store.clone()).unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 2, 2, 7);
    host.archive_journal(indexed_namespace(&id), store.as_ref())
        .unwrap();
    assert!(host.compact(&id).unwrap_err().contains("response lost"));
    let plan = {
        let region = host.service.region(id.storage_shard_id).unwrap();
        let context = host
            .runtime
            .as_ref()
            .unwrap()
            .block_on(region.region_state.compaction_context(&id))
            .unwrap();
        assert_eq!(context.expected_base.lsn, 0);
        context.pending.unwrap()
    };
    drop(host);
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::Existing,
    )
    .unwrap();
    host.bind_archive_store(store.clone()).unwrap();
    {
        let region = host.service.region(id.storage_shard_id).unwrap();
        assert_eq!(
            host.runtime
                .as_ref()
                .unwrap()
                .block_on(region.region_state.compaction_context(&id))
                .unwrap()
                .pending
                .unwrap(),
            plan
        );
    }
    if takeover {
        let region = host.service.region(id.storage_shard_id).unwrap();
        let runtime = host.runtime.as_ref().unwrap();
        assert_eq!(
            runtime
                .block_on(region.write_region(RaftAppRequest::ChangeWriter {
                    identity: id.clone(),
                    expected_epoch: plan.timeline_epoch,
                    owner: [42; 32],
                }))
                .unwrap(),
            RaftAppResponse::WriterChanged(Ok(plan.timeline_epoch + 1))
        );
        assert!(runtime
            .block_on(region.region_state.compaction_context(&id))
            .unwrap()
            .pending
            .is_none());
        for reason in ["writer", "base", "cut", "archive"] {
            let mut stale = plan.clone();
            if reason != "writer" {
                stale.timeline_epoch += 1;
            }
            match reason {
                "base" => stale.expected_base.manifest_digest = [88; 32],
                "cut" => stale.target.digest = [88; 32],
                "archive" => stale.archive_revision += 1,
                _ => {}
            }
            let root = stale.input_root().unwrap();
            for task in &mut stale.tasks {
                task.input_root = root;
            }
            stale.validate().unwrap();
            let response = runtime
                .block_on(region.write_region(RaftAppRequest::PlanCompaction { plan: stale }))
                .unwrap();
            let RaftAppResponse::Compaction(Err(error)) = response else {
                panic!("stale {reason} accepted");
            };
            assert!(
                matches!(error, RpcError::StaleCompactionPlan),
                "{reason}: {error:?}"
            );
            assert!(runtime
                .block_on(region.region_state.compaction_context(&id))
                .unwrap()
                .pending
                .is_none());
        }
    }
    assert_eq!(host.compact(&id).unwrap().unwrap().base_lsn, 1);
    let path = root.join("transferred.redb");
    {
        let region = host.service.region(id.storage_shard_id).unwrap();
        let runtime = host.runtime.as_ref().unwrap();
        let mut state = region.region_state.clone();
        let snapshot = runtime.block_on(state.build_snapshot()).unwrap();
        let mut target = PersistentStateMachine::create(
            Arc::new(crate::keeper::files::LocalStore::open(&path).unwrap()),
            NODE_ID,
            GroupState::region(id.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(target.install_snapshot(&snapshot.meta, snapshot.snapshot))
            .unwrap();
        let read = runtime
            .block_on(target.page_read_plan(&id, &[2], 0, 1))
            .unwrap();
        assert!(read.page_base.is_some());
        assert!(read.archive_cursor.is_none());
        let reader = crate::storage::reader::ArchiveReader::new(store.clone());
        assert!(
            matches!(&reader.resolve(read).unwrap()[0],PageLookup::Found{page,source_lsn:1} if page==&vec![7;4096])
        );
        assert_eq!(reader.stats().base_range_requests, 2);
    }
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn recently_archived_pages_are_read_without_fetching_the_journal_from_storage() {
    let root = test_root();
    let id = identity();
    let store = Arc::new(crate::storage::objects::TestStore::default());
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    host.bind_archive_store(store.clone()).unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 2, 2, 7);
    host.archive_journal(indexed_namespace(&id), store.as_ref())
        .unwrap();

    let check_read = |host: &KeeperHost| {
        assert!(matches!(
            read_retained_page(&RpcClient::default(), host.endpoint(), &id, 2, 0, 1).unwrap(),
            ReadPageResult::Found { page, source_lsn: 1 } if page == vec![7; 4096]
        ));
    };
    check_read(&host);
    assert_eq!(host.archive_read_stats().range_requests, 0);
    drop(host);

    let restart = || {
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::Existing,
        )
        .unwrap();
        host.bind_archive_store(store.clone()).unwrap();
        host
    };
    let host = restart();
    check_read(&host);
    assert_eq!(host.archive_read_stats().range_requests, 0);
    drop(host);

    let cached = fs::read_dir(root.join("journal-cache-v1"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "blob"))
        .unwrap();
    let len = fs::metadata(&cached).unwrap().len() as usize;
    fs::write(cached, vec![0; len]).unwrap();
    let host = restart();
    check_read(&host);
    let stats = host.archive_read_stats();
    assert_eq!(stats.journal_cache_corruptions, 1);
    assert_eq!(stats.range_requests, 2);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn default_disk_cache_preserves_snapshot_and_truncate_fence_across_restart() {
    resident_base_preserves_snapshot_and_truncate_fence_across_restart();
}

fn resident_base_preserves_snapshot_and_truncate_fence_across_restart() {
    let root = test_root();
    let id = identity();
    let store = Arc::new(crate::storage::objects::TestStore::default());
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    host.bind_archive_store(store.clone()).unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 2, 2, 7);
    host.archive_journal(indexed_namespace(&id), store.as_ref())
        .unwrap();
    host.compact(&id).unwrap().unwrap();
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(), &id, 2, 0, 1).unwrap(),
        ReadPageResult::Found {page, source_lsn: 1} if page == vec![7; 4096])
    );
    assert_eq!(host.archive_read_stats().object_cache_downloads, 2);
    append_indexed(&host, &id, 1, 1, 1, 8);
    host.archive_journal(indexed_namespace(&id), store.as_ref())
        .unwrap();
    append_indexed(&host, &id, 2, 1, 2, 9);
    host.archive_journal(indexed_namespace(&id), store.as_ref())
        .unwrap();
    assert!(matches!(
        read_retained_page(&RpcClient::default(), host.endpoint(), &id, 2, 0, 3).unwrap(),
        ReadPageResult::PageAbsent
    ));
    drop(host);
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::Existing,
    )
    .unwrap();
    host.bind_archive_store(store.clone()).unwrap();
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(), &id, 2, 0, 1).unwrap(),
        ReadPageResult::Found {page, source_lsn: 1} if page == vec![7; 4096])
    );
    assert!(matches!(
        read_retained_page(&RpcClient::default(), host.endpoint(), &id, 2, 0, 3).unwrap(),
        ReadPageResult::PageAbsent
    ));
    assert_eq!(host.archive_read_stats().object_cache_downloads, 0);
    // Batched chunk reads deduplicate within a plan; two distinct chunks
    // across the restart lookups, all residency hits, no downloads.
    assert_eq!(host.archive_read_stats().object_cache_hits, 2);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn background_compactor_materializes_archived_pages_in_multiple_regions() {
    let root = test_root();
    let id = identity();
    let mut second = id.clone();
    second.storage_shard_id += 1;
    let store = Arc::new(crate::storage::objects::TestStore::default());
    let mut host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    host.register_region(second.clone()).unwrap();
    for stream in [&id, &second] {
        initialize_indexed_stream(&host, stream);
        append_indexed(&host, stream, 0, 2, 2, 7);
    }
    host.enable_archive(
        store,
        ArchiveConfig {
            interval: Duration::from_millis(20),
            compaction_interval: Duration::from_millis(20),
            target_bytes: 1,
        },
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    for stream in [&id, &second] {
        loop {
            let view = RpcClient::default()
                .region_view(host.endpoint(), stream)
                .unwrap();
            if view.base_lsn == 1 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "compaction stalled: {:?}",
                host.compaction_status(stream.storage_shard_id)
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            matches!(read_retained_page(&RpcClient::default(), host.endpoint(),stream,2,0,1).unwrap(),ReadPageResult::Found{page,source_lsn:1} if page==vec![7;4096])
        );
        assert!(
            host.compaction_status(stream.storage_shard_id)
                .unwrap()
                .enabled
        );
    }
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compacted_truncate_and_regrow_never_resurrect_old_page_contents() {
    let root = test_root();
    let id = identity();
    let store = Arc::new(crate::storage::objects::TestStore::default());
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    host.bind_archive_store(store.clone()).unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 2, 2, 7);
    host.archive_journal(indexed_namespace(&id), store.as_ref())
        .unwrap();
    host.compact(&id).unwrap().unwrap();
    append_indexed(&host, &id, 1, 1, 1, 9);
    host.archive_journal(indexed_namespace(&id), store.as_ref())
        .unwrap();
    host.compact(&id).unwrap().unwrap();
    assert_eq!(
        read_retained_page(&RpcClient::default(), host.endpoint(), &id, 2, 0, 2).unwrap(),
        ReadPageResult::PageAbsent
    );
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(),&id,2,0,1).unwrap(),ReadPageResult::Found{page,source_lsn:1} if page==vec![7;4096])
    );
    append_indexed(&host, &id, 2, 1, 2, 10);
    host.archive_journal(indexed_namespace(&id), store.as_ref())
        .unwrap();
    host.compact(&id).unwrap().unwrap();
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(),&id,2,0,3).unwrap(),ReadPageResult::Found{page,source_lsn:3} if page==vec![0;4096])
    );
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn new_tail_waits_a_fresh_interval_after_the_previous_batch_is_published() {
    use crate::storage::objects::ObjectStore;
    use crate::storage::objects::TestStore;
    use std::sync::mpsc;
    struct PauseFirstSegment {
        store: TestStore,
        pause: AtomicBool,
        entered: mpsc::SyncSender<()>,
        release: Arc<(Mutex<bool>, Condvar)>,
    }
    impl ObjectStore for PauseFirstSegment {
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
        fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
            self.store.put_immutable(key, bytes)?;
            if key.contains("/segments/") && self.pause.swap(false, Ordering::SeqCst) {
                self.entered.send(()).unwrap();
                let guard = self.release.0.lock().unwrap();
                let _ = self
                    .release
                    .1
                    .wait_timeout_while(guard, Duration::from_secs(5), |ready| !*ready)
                    .unwrap();
            }
            Ok(())
        }
        fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
            self.store.read_optional(key, limit)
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
    }
    let root = test_root();
    let id = identity();
    let (entered, waiting) = mpsc::sync_channel(1);
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let store = Arc::new(PauseFirstSegment {
        store: TestStore::default(),
        pause: AtomicBool::new(true),
        entered,
        release: release.clone(),
    });
    let mut host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 1, 1, 7);
    host.enable_archive(
        store,
        ArchiveConfig {
            compaction_interval: Duration::ZERO,
            interval: Duration::from_secs(1),
            target_bytes: crate::formats::journal::TARGET_SEGMENT_BYTES as u64,
        },
    )
    .unwrap();
    waiting.recv_timeout(Duration::from_secs(5)).unwrap();
    append_indexed(&host, &id, 1, 1, 1, 9);
    *release.0.lock().unwrap() = true;
    release.1.notify_all();
    wait_archive(&host, 41, 1);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(host.journal_state(41).unwrap().archive_revision, 1);
    wait_archive(&host, 41, 2);
    assert_eq!(
        RpcClient::default()
            .region_view(host.endpoint(), &id)
            .unwrap()
            .archived_lsn,
        2
    );
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn background_archiver_uses_age_retries_pending_and_does_not_block_other_regions() {
    use crate::storage::objects::ObjectStore;
    use crate::storage::objects::TestStore;
    struct LostResponse {
        store: TestStore,
        lose: AtomicBool,
    }
    impl ObjectStore for LostResponse {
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
            len: u64,
        ) -> Result<Vec<u8>, String> {
            self.store.read_range(key, size, offset, len)
        }
        fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
            self.store.read_optional(key, limit)
        }
        fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
            self.store.put_immutable(key, bytes)?;
            if key.contains("/regions/41/")
                && key.contains("archive-commits")
                && self.lose.swap(false, Ordering::SeqCst)
            {
                return Err("injected lost response".into());
            }
            Ok(())
        }
    }
    let root = test_root();
    let first = identity();
    let mut second = first.clone();
    second.storage_shard_id = 42;
    second.db_id = "second-background".into();
    let mut host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        first.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    host.register_region(second.clone()).unwrap();
    let store = Arc::new(LostResponse {
        store: TestStore::default(),
        lose: AtomicBool::new(true),
    });
    // Seed both streams before the age trigger can split setup across two revisions.
    for id in [&first, &second] {
        initialize_indexed_stream(&host, id);
        append_indexed(&host, id, 0, 1, 1, 7);
    }
    host.enable_archive(
        store,
        ArchiveConfig {
            compaction_interval: Duration::ZERO,
            interval: Duration::from_millis(50),
            target_bytes: crate::formats::journal::TARGET_SEGMENT_BYTES as u64,
        },
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while host.archive_status(41).unwrap().failures == 0 {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(host.journal_state(41).unwrap().pending.is_some());
    append_indexed(&host, &first, 1, 1, 1, 9); // SQL durability remains available during a pending archive.
    wait_archive(&host, 42, 1);
    wait_archive(&host, 41, 2);
    assert!(host.archive_status(41).unwrap().failures >= 1);
    assert!(host.archive_status(41).unwrap().last_error.is_none());
    assert_eq!(host.journal_state(42).unwrap().archive_revision, 1);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn background_size_trigger_and_restart_pending_do_not_wait_for_age_limit() {
    use crate::storage::objects::ObjectStore;
    use crate::storage::objects::TestStore;
    struct LostResponse {
        store: TestStore,
        lose: AtomicBool,
    }
    impl ObjectStore for LostResponse {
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
            len: u64,
        ) -> Result<Vec<u8>, String> {
            self.store.read_range(key, size, offset, len)
        }
        fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
            self.store.read_optional(key, limit)
        }
        fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
            self.store.put_immutable(key, bytes)?;
            if key.contains("archive-commits") && self.lose.swap(false, Ordering::SeqCst) {
                return Err("injected lost response".into());
            }
            Ok(())
        }
    }
    let root = test_root();
    let id = identity();
    let store = Arc::new(LostResponse {
        store: TestStore::default(),
        lose: AtomicBool::new(true),
    });
    {
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::New,
        )
        .unwrap();
        initialize_indexed_stream(&host, &id);
        append_indexed(&host, &id, 0, 1, 1, 7);
        assert!(host
            .archive_journal(indexed_namespace(&id), store.as_ref())
            .is_err());
    }
    let mut host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::Existing,
    )
    .unwrap();
    host.enable_archive(
        store.clone(),
        ArchiveConfig {
            compaction_interval: Duration::ZERO,
            interval: Duration::from_secs(60),
            target_bytes: crate::formats::journal::TARGET_SEGMENT_BYTES as u64,
        },
    )
    .unwrap();
    wait_archive(&host, 41, 1); // pending decisions resume even below both thresholds.
    drop(host);
    let mut host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::Existing,
    )
    .unwrap();
    host.enable_archive(
        store,
        ArchiveConfig {
            compaction_interval: Duration::ZERO,
            interval: Duration::from_secs(60),
            target_bytes: 1,
        },
    )
    .unwrap();
    append_indexed(&host, &id, 1, 1, 1, 8);
    wait_archive(&host, 41, 2); // size threshold triggers within five seconds, not sixty.
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn one_regions_write_transaction_does_not_lock_another_regions_store() {
    use std::sync::mpsc;
    let root = test_root();
    let first = identity();
    let mut second = first.clone();
    second.storage_shard_id = 42;
    second.db_id = "independent".into();
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        first.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    host.register_region(second.clone()).unwrap();
    let client = RpcClient::default();
    for id in [&first, &second] {
        client.initialize_base(host.endpoint(), id).unwrap();
    }
    let database = host
        .service
        .region(first.storage_shard_id)
        .unwrap()
        .region_log
        .database();
    let held = database.begin_write().unwrap();
    let (sender, receiver) = mpsc::channel();
    let endpoint = host.endpoint().to_string();
    let request = commit_request(&first, 0, 1, 1);
    let blocked = std::thread::spawn(move || {
        sender
            .send(TcpKeeperTransport::default().append_commit(&endpoint, &request))
            .unwrap();
    });
    let (other_sender, other_receiver) = mpsc::channel();
    let endpoint = host.endpoint().to_string();
    let request = commit_request(&second, 0, 1, 1);
    let independent = std::thread::spawn(move || {
        other_sender
            .send(TcpKeeperTransport::default().append_commit(&endpoint, &request))
            .unwrap();
    });
    assert!(other_receiver
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .is_ok());
    assert!(matches!(
        receiver.recv_timeout(Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    drop(held);
    assert!(receiver
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .is_ok());
    blocked.join().unwrap();
    independent.join().unwrap();
    drop(host);
    drop(database);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn region_archives_and_pending_decisions_are_independent() {
    use crate::formats::journal::{self};
    use crate::storage::objects::ObjectStore;
    struct LostResponse {
        store: crate::storage::objects::TestStore,
        lose: AtomicBool,
    }
    impl ObjectStore for LostResponse {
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
            if key.contains("/regions/41/")
                && key.contains("/archive-commits/")
                && self.lose.swap(false, Ordering::SeqCst)
            {
                return Err("injected lost archive response".into());
            }
            Ok(())
        }
        fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
            self.store.read_optional(key, limit)
        }
    }
    let root = test_root();
    let first = identity();
    let mut second = first.clone();
    second.storage_shard_id = 42;
    second.shard_incarnation = 2;
    second.db_id = "archive-second".into();
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        first.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    host.register_region(second.clone()).unwrap();
    let client = RpcClient::default();
    for id in [&first, &second] {
        client.initialize_base(host.endpoint(), id).unwrap();
        TcpKeeperTransport::default()
            .append_commit(host.endpoint(), &commit_request(id, 0, 1, 1))
            .unwrap();
    }
    let namespace = |id: &WalIdentityV1| journal::Namespace {
        cluster_id: "keeper-node-test".into(),
        region_id: id.storage_shard_id,
        incarnation: id.shard_incarnation,
    };
    let store = LostResponse {
        store: crate::storage::objects::TestStore::default(),
        lose: AtomicBool::new(true),
    };
    assert!(host
        .archive_journal(namespace(&first), &store)
        .unwrap_err()
        .contains("lost archive response"));
    assert!(host.journal_state(41).unwrap().pending.is_some());
    assert_eq!(host.journal_state(42).unwrap().archive_revision, 0);
    assert_eq!(
        host.archive_journal(namespace(&second), &store)
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    assert!(host.journal_state(41).unwrap().pending.is_some());
    assert_eq!(
        host.archive_journal(namespace(&first), &store)
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    for id in [&first, &second] {
        let state = host.journal_state(id.storage_shard_id).unwrap();
        assert_eq!(state.archive_revision, 1);
        assert_eq!(state.archived_seq, state.region_seq);
        assert_eq!(state.unarchived_bytes, 0);
        assert!(state.pending.is_none());
        let mut identities = Vec::new();
        let (revision, seq) =
            crate::storage::replay::replay_archive(&store, &namespace(id), |event| {
                identities.push(event.payload.identity()?);
                Ok(())
            })
            .unwrap();
        assert_eq!((revision, seq), (1, 2));
        assert!(identities.iter().all(|actual| actual == id));
    }
    assert_eq!(
        client
            .region_view(host.endpoint(), &first)
            .unwrap()
            .base_lsn,
        0
    );
    assert_eq!(
        client
            .region_view(host.endpoint(), &second)
            .unwrap()
            .base_lsn,
        0
    );
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn failed_registration_stays_unroutable_and_retries_without_reopening_storage() {
    let root = test_root();
    let first = identity();
    let mut second = first.clone();
    second.storage_shard_id = 42;
    second.db_id = "unpublished".into();
    {
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            first.clone(),
            KeeperInitialization::New,
        )
        .unwrap();
        host.runtime
            .as_ref()
            .unwrap()
            .block_on(host.service.meta_raft.shutdown())
            .unwrap();
        for _ in 0..2 {
            let error = host.register_region(second.clone()).unwrap_err();
            assert!(!error.contains("already open"), "{error}");
            assert_eq!(host.hosted_regions(), vec![41]);
            assert!(host.service.region(42).is_err());
        }
        assert_eq!(host.service.regions.read().unwrap().len(), 2);
    }
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        first,
        KeeperInitialization::Existing,
    )
    .unwrap();
    assert_eq!(host.hosted_regions(), vec![41]);
    host.register_region(second).unwrap();
    assert_eq!(host.hosted_regions(), vec![41, 42]);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn interrupted_region_registration_and_meta_snapshot_recover_all_groups() {
    use openraft::storage::RaftSnapshotBuilder;
    let root = test_root();
    let first = identity();
    let mut second = first.clone();
    second.storage_shard_id = 42;
    second.db_id = "second".into();
    let mut third = first.clone();
    third.storage_shard_id = 43;
    third.db_id = "third".into();
    {
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            first.clone(),
            KeeperInitialization::New,
        )
        .unwrap();
        let runtime = host.runtime.as_ref().unwrap();
        // Crash after local initialization, before publishing Meta registration.
        let (_, path) = prepare_keeper_paths(&root, second.storage_shard_id).unwrap();
        let log = FileLogStore::open(&path).unwrap();
        let state = PersistentStateMachine::create(
            log.database(),
            NODE_ID,
            GroupState::region(second.clone(), &[]).unwrap(),
        )
        .unwrap();
        drop(state);
        drop(log);
        host.register_region(second.clone()).unwrap();
        // Crash after durable Meta publication, before inserting the live service.
        let pending = runtime
            .block_on(open_region(
                EmbeddedNode {
                    root: &root,
                    cluster_id: &host.service.cluster_id,
                    endpoint: host.endpoint(),
                },
                &third,
                false,
                None,
                host.service.meta_state.clone(),
            ))
            .unwrap();
        runtime
            .block_on(install_cluster_map(
                &host.service.meta_raft,
                &host.service.meta_state,
                "keeper-node-test".into(),
                host.endpoint().into(),
                Some(third.clone()),
            ))
            .unwrap();
        runtime.block_on(pending.region_raft.shutdown()).unwrap();
        drop(pending);
        assert_eq!(host.hosted_regions(), vec![41, 42]);
        let mut state = host.service.meta_state.clone();
        runtime.block_on(state.build_snapshot()).unwrap();
    }
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        second,
        KeeperInitialization::Existing,
    )
    .unwrap();
    assert_eq!(host.hosted_regions(), vec![41, 42, 43]);
    let map = TcpKeeperTransport::default()
        .get_cluster_map(host.endpoint(), "keeper-node-test")
        .unwrap();
    assert_eq!(map.keepers.len(), 1);
    assert_eq!(
        map.regions.iter().map(|r| r.region_id).collect::<Vec<_>>(),
        vec![41, 42, 43]
    );
    for id in [&first, &third] {
        host.validate_region(id).unwrap();
        assert_eq!(
            host.journal_state(id.storage_shard_id).unwrap().region_seq,
            0
        );
    }
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn tcp_request_traverses_meta_and_region_raft_and_survives_restart() {
    let root = test_root();
    let identity = identity();
    let request = commit_request(&identity, 0, 1, 1);
    let active_request = commit_request(&identity, 1, 1, 1);
    let third_request = commit_request(&identity, 2, 1, 2);
    let mut second_identity = identity.clone();
    second_identity.db_id = "db-raft-second".into();
    second_identity.timeline_id = "branch-second".into();
    let second_request = commit_request(&second_identity, 0, 1, 1);

    let original;
    {
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            identity.clone(),
            KeeperInitialization::New,
        )
        .unwrap();
        let transport = TcpKeeperTransport::default();
        let map = transport
            .get_cluster_map(host.endpoint(), "keeper-node-test")
            .unwrap();
        assert_eq!(map.regions[0].region_id, identity.storage_shard_id);
        let client = RpcClient::default();
        client.initialize_base(host.endpoint(), &identity).unwrap();
        assert!(matches!(
            client.region_view(host.endpoint(), &second_identity),
            Err(RpcError::StreamNotFound)
        ));
        client
            .initialize_base(host.endpoint(), &second_identity)
            .unwrap();
        // Same Region, different stream. Reject a forged envelope before Raft.
        let region = host.service.region(identity.storage_shard_id).unwrap();
        let writes = region.client_writes.load(Ordering::Relaxed);
        assert!(matches!(
            client.call(
                host.endpoint(),
                RpcRequest::AppendCommit {
                    identity: second_identity.clone(),
                    request: request.clone(),
                }
            ),
            Err(RpcError::Protocol(_))
        ));
        assert_eq!(region.client_writes.load(Ordering::Relaxed), writes);
        let second_receipt = transport
            .append_commit(host.endpoint(), &second_request)
            .unwrap();
        assert_eq!(second_receipt.commit_lsn, 1);
        original = transport.append_commit(host.endpoint(), &request).unwrap();
        assert_eq!(original.commit_lsn, 1);

        let view = client.region_view(host.endpoint(), &identity).unwrap();
        assert_eq!(view.commit_lsn, 1);
        assert_eq!(view.page_size, 4096);
        assert!(matches!(
            read_retained_page(&client, host.endpoint(), &identity, 1, 0, 1).unwrap(),
            ReadPageResult::Found { source_lsn: 1, .. }
        ));
        assert_eq!(
            client
                .rotate_wal_session(
                    host.endpoint(),
                    &identity,
                    view.writer_epoch,
                    view.commit_lsn,
                    view.commit_digest
                )
                .unwrap(),
            1
        );
        assert_eq!(
            transport
                .append_commit(host.endpoint(), &active_request)
                .unwrap()
                .commit_lsn,
            2
        );
        assert_eq!(
            transport
                .append_commit(host.endpoint(), &third_request)
                .unwrap()
                .commit_lsn,
            3
        );

        // Raft publishes applied metrics separately from its commit index.
        let deadline = Instant::now() + Duration::from_secs(2);
        let metrics = loop {
            let metrics = client.metrics(host.endpoint(), &identity).unwrap();
            if metrics.committed_index == metrics.applied_index {
                break metrics;
            }
            assert!(
                Instant::now() < deadline,
                "Raft metrics did not converge: {metrics:?}"
            );
            std::thread::sleep(Duration::from_millis(5));
        };
        assert_eq!(metrics.current_leader, Some(NODE_ID));
        assert!(metrics.meta_applied_index.is_some_and(|index| index > 0));
        assert!(metrics.applied_index.is_some_and(|index| index > 0));
        assert_eq!(metrics.client_writes, 9); // Includes the read fixture pin/release.
        assert_eq!(metrics.page_read_requests, 1);
        assert_eq!(metrics.retained_records, 3);
        assert!(metrics.rpc_requests >= 6);
        let second_metrics = client.metrics(host.endpoint(), &second_identity).unwrap();
        assert_eq!(second_metrics.retained_records, 1);
        assert_eq!(
            client
                .region_view(host.endpoint(), &second_identity)
                .unwrap()
                .commit_lsn,
            1
        );
    }

    {
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            identity.clone(),
            KeeperInitialization::Existing,
        )
        .unwrap();
        let transport = TcpKeeperTransport::default();
        assert!(matches!(
            transport.get_commit_status(host.endpoint(), &request).unwrap(),
            CommitStatus::Committed(receipt) if receipt.request_id == original.request_id && receipt.region_seq == original.region_seq
        ));
        // Replaying the identical transaction after restart returns its original
        // receipt and leaves the advanced stream head and Journal sequence intact.
        let seq = host
            .journal_state(identity.storage_shard_id)
            .unwrap()
            .region_seq;
        assert_eq!(
            transport.append_commit(host.endpoint(), &request).unwrap(),
            original
        );
        assert_eq!(
            host.journal_state(identity.storage_shard_id)
                .unwrap()
                .region_seq,
            seq
        );
        assert!(matches!(
            transport
                .get_commit_status(host.endpoint(), &second_request)
                .unwrap(),
            CommitStatus::Committed(receipt)
                if receipt.request_id == second_request.request_id
        ));
        assert!(matches!(
            transport
                .get_commit_status(host.endpoint(), &third_request)
                .unwrap(),
            CommitStatus::Committed(receipt)
                if receipt.request_id == third_request.request_id
        ));
        assert!(matches!(
            read_retained_page(&RpcClient::default(), host.endpoint(), &identity, 1, 0, 3).unwrap(),
            ReadPageResult::Found { source_lsn: 3, .. }
        ));
        let view = RpcClient::default()
            .region_view(host.endpoint(), &identity)
            .unwrap();
        assert_eq!((view.base_lsn, view.archived_lsn), (0, 0));
        assert_eq!(view.commit_lsn, 3);
        assert_eq!(view.wal_generation, 1);
        assert_eq!(view.generation_start_lsn, 1);
    }

    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn durable_read_view_survives_keeper_restart_and_release_revokes_page_reads() {
    let root = test_root();
    let id = identity();
    let host = KeeperHost::start(
        &root,
        "retained-view".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 1, 1, 7);
    let rpc = RpcClient::default();
    let token = [73; 32];
    let request = RpcRequest::RetainView {
        identity: id.clone(),
        token,
        owner: [0; 32],
        floor: Some(1),
    };
    assert!(
        matches!(rpc.call(host.endpoint(),request.clone()).unwrap(),RpcResponse::ReadViewRetained {token:t} if t==token)
    );
    append_indexed(&host, &id, 1, 1, 1, 9);
    assert!(
        matches!(&rpc.read_pages(host.endpoint(),&id,vec![1],0,1,token).unwrap()[0].result,ReadPageResult::Found {source_lsn:1,page} if page==&vec![7;4096])
    );
    assert!(rpc
        .read_pages(host.endpoint(), &id, vec![1], 0, 1, [74; 32])
        .is_err());
    drop(host);
    let host = KeeperHost::start(
        &root,
        "retained-view".into(),
        id.clone(),
        KeeperInitialization::Existing,
    )
    .unwrap();
    assert!(
        matches!(&rpc.read_pages(host.endpoint(),&id,vec![1],0,1,token).unwrap()[0].result,ReadPageResult::Found {source_lsn:1,page} if page==&vec![7;4096])
    );
    rpc.call(
        host.endpoint(),
        RpcRequest::RetainView {
            identity: id.clone(),
            token,
            owner: [0; 32],
            floor: None,
        },
    )
    .unwrap();
    assert!(rpc
        .read_pages(host.endpoint(), &id, vec![1], 0, 1, token)
        .is_err());
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn physical_history_gc_preserves_pins_and_restore_branches_after_all_local_state_is_lost() {
    exercise_physical_history_gc(Arc::new(crate::storage::objects::TestStore::default()));
}
#[test]
#[ignore = "requires configured S3 endpoint and a fresh isolated S3_ROOT; physically deletes history"]
fn physical_history_gc_s3_roundtrip_after_all_local_state_is_lost() {
    exercise_physical_history_gc(Arc::new(crate::storage::s3::S3Store::from_env().unwrap()));
}
fn exercise_physical_history_gc(objects: Arc<dyn crate::storage::objects::ObjectStore>) {
    use crate::storage::{history_gc as gc, objects::ObjectStore, recovery as remote};
    let path = test_root();
    let id = identity();
    let ns = indexed_namespace(&id);
    struct LostDeleteAck {
        inner: Arc<dyn ObjectStore>,
        armed: AtomicBool,
    }
    impl ObjectStore for LostDeleteAck {
        fn exists(&self, k: &str) -> Result<bool, String> {
            self.inner.exists(k)
        }
        fn delete(&self, k: &str) -> Result<(), String> {
            self.inner.delete(k)?;
            if self.armed.swap(false, Ordering::SeqCst) {
                Err("injected GC delete acknowledgement loss".into())
            } else {
                Ok(())
            }
        }
        fn cache_namespace(&self) -> Option<String> {
            self.inner.cache_namespace()
        }
        fn read_range(&self, k: &str, s: u64, o: u64, n: u64) -> Result<Vec<u8>, String> {
            self.inner.read_range(k, s, o, n)
        }
        fn read_optional(&self, k: &str, n: usize) -> Result<Option<Vec<u8>>, String> {
            self.inner.read_optional(k, n)
        }
        fn put_immutable(&self, k: &str, b: &[u8]) -> Result<(), String> {
            self.inner.put_immutable(k, b)
        }
        fn compare_and_swap(&self, k: &str, e: Option<&[u8]>, b: &[u8]) -> Result<bool, String> {
            self.inner.compare_and_swap(k, e, b)
        }
    }
    let store = Arc::new(LostDeleteAck {
        inner: objects,
        armed: AtomicBool::new(false),
    });
    let host = KeeperHost::start(
        &path,
        ns.cluster_id.clone(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    host.bind_archive_store(store.clone()).unwrap();
    RpcClient::default()
        .initialize_base(host.endpoint(), &id)
        .unwrap();
    let publish = |value, previous| {
        append_indexed(
            &host,
            &id,
            previous,
            if previous == 0 { 17 } else { 1 },
            17,
            value,
        );
        while host
            .archive_journal(ns.clone(), store.as_ref())
            .unwrap()
            .is_some()
        {}
        host.compact(&id).unwrap().unwrap();
        while host
            .archive_journal(ns.clone(), store.as_ref())
            .unwrap()
            .is_some()
        {}
        host.recovery_checkpoint(ns.clone(), store.as_ref())
            .unwrap()
            .unwrap()
    };
    publish(11, 0);
    let client = RpcClient::default();
    client
        .call(
            host.endpoint(),
            RpcRequest::RetainView {
                identity: id.clone(),
                token: [91; 32],
                owner: [0; 32],
                floor: Some(1),
            },
        )
        .unwrap();
    let second = publish(22, 1);
    let now = second.cursor.time + 60_000_001;
    let plan = gc::prepare(store.as_ref(), &ns, now, 60).unwrap().unwrap();
    assert_eq!(plan.floors[0].lsn, 1, "GC crossed a live historical view");
    assert!(
        gc::collect(store.as_ref(), &plan, 1).is_err(),
        "deleted without recoverable Raft floor"
    );
    store.armed.store(true, Ordering::SeqCst);
    assert!(host
        .collect_history(&ns, store.as_ref(), now, 60)
        .unwrap_err()
        .contains("acknowledgement loss"));
    assert!(gc::abort_uncollected(store.as_ref(), &plan).is_err());
    assert!(
        remote::prepare_restore(store.as_ref(), &ns, "gc-racing-restore", None, now, 60).is_err()
    );
    loop {
        if host
            .collect_history(&ns, store.as_ref(), now, 60)
            .unwrap()
            .1
        {
            break;
        }
    }
    let old = client
        .read_pages(host.endpoint(), &id, vec![17], 0, 1, [91; 32])
        .unwrap();
    assert!(
        matches!(&old[0].result,ReadPageResult::Found {page,source_lsn:1} if *page==vec![11;4096])
    );
    client
        .call(
            host.endpoint(),
            RpcRequest::RetainView {
                identity: id.clone(),
                token: [91; 32],
                owner: [0; 32],
                floor: None,
            },
        )
        .unwrap();
    while host
        .archive_journal(ns.clone(), store.as_ref())
        .unwrap()
        .is_some()
    {}
    host.recovery_checkpoint(ns.clone(), store.as_ref())
        .unwrap();
    // A new reader can win Raft ordering after planning but before floor
    // advancement. Cancel the unstarted delete plan, preserve its history,
    // and unblock restoration; merely having a remote plan grants no delete.
    let raced_plan = gc::prepare(store.as_ref(), &ns, now, 60).unwrap().unwrap();
    assert_eq!(raced_plan.floors[0].lsn, 2);
    client
        .call(
            host.endpoint(),
            RpcRequest::RetainView {
                identity: id.clone(),
                token: [92; 32],
                owner: [0; 32],
                floor: Some(1),
            },
        )
        .unwrap();
    assert!(host.collect_history(&ns, store.as_ref(), now, 60).is_err());
    assert!(client
        .read_pages(host.endpoint(), &id, vec![17], 0, 1, [92; 32])
        .is_ok());
    let temporary = crate::formats::journal::Namespace {
        cluster_id: "gc-after-abort".into(),
        ..ns.clone()
    };
    drop(gc::begin_borrow(store.as_ref(), &ns, &temporary, now, 60).unwrap());
    client
        .call(
            host.endpoint(),
            RpcRequest::RetainView {
                identity: id.clone(),
                token: [92; 32],
                owner: [0; 32],
                floor: None,
            },
        )
        .unwrap();
    while host
        .archive_journal(ns.clone(), store.as_ref())
        .unwrap()
        .is_some()
    {}
    // No live historical token remains. Retire the first Base metadata while
    // the second Base continues to reuse its unchanged page-17 bundle.
    loop {
        if host
            .collect_history(&ns, store.as_ref(), now, 60)
            .unwrap()
            .1
        {
            break;
        }
    }
    let (branch_state, branch_root) =
        remote::prepare_restore(store.as_ref(), &ns, "gc-retained-branch", None, now, 60).unwrap();
    let third = publish(33, 2);
    let now = third.cursor.time + 60_000_001;
    let plan = gc::prepare(store.as_ref(), &ns, now, 60).unwrap().unwrap();
    assert_eq!(plan.floors[0].lsn, 3);
    assert!(
        !plan.objects.is_empty(),
        "test failed to select real objects for deletion"
    );
    // Resume bounded physical deletion through the durable plan.
    let mut deleted = 0;
    loop {
        let (n, done) = host.collect_history(&ns, store.as_ref(), now, 60).unwrap();
        deleted += n;
        if done {
            break;
        }
    }
    assert!(deleted > 0);
    for object in &plan.objects {
        assert!(!store.exists(&object.key).unwrap());
    }
    assert!(read_retained_page(&client, host.endpoint(), &id, 1, 0, 1).is_err());
    drop(host);
    fs::remove_dir_all(&path).unwrap();
    // Both Keepers are entirely new: no Compute cache, window cache, WAL,
    // redb state, or local Raft log can hide a missing remote object.
    let (state, root) =
        remote::prepare_restore(store.as_ref(), &ns, "gc-disaster-recovery", None, now, 60)
            .unwrap();
    for (state, root, expected, cut) in [(state, root, 33, 3), (branch_state, branch_root, 22, 2)] {
        let directory = test_root();
        let recovered = KeeperHost::start(
            &directory,
            state.namespace.cluster_id.clone(),
            id.clone(),
            KeeperInitialization::Recovered {
                state: Box::new(state),
                root: Box::new(root),
            },
        )
        .unwrap();
        recovered.bind_archive_store(store.clone()).unwrap();
        assert!(
            matches!(read_retained_page(&client, recovered.endpoint(),&id,1,0,cut).unwrap(),ReadPageResult::Found {page,..} if page==vec![expected;4096])
        );
        assert!(
            matches!(read_retained_page(&client, recovered.endpoint(),&id,17,0,cut).unwrap(),ReadPageResult::Found {page,source_lsn:1} if page==vec![11;4096])
        );
        assert!(read_retained_page(&client, recovered.endpoint(), &id, 1, 0, 1).is_err());
        drop(recovered);
        fs::remove_dir_all(directory).unwrap();
    }
}

#[test]
fn compaction_replans_after_archive_advances_during_anchor_read() {
    use crate::storage::objects::{ObjectStore, TestStore};
    struct AdvancingStore {
        inner: TestStore,
        advance: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }
    impl ObjectStore for AdvancingStore {
        fn cache_namespace(&self) -> Option<String> {
            self.inner.cache_namespace()
        }
        fn compare_and_swap(
            &self,
            key: &str,
            expected: Option<&[u8]>,
            bytes: &[u8],
        ) -> Result<bool, String> {
            self.inner.compare_and_swap(key, expected, bytes)
        }
        fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
            self.inner.put_immutable(key, bytes)
        }
        fn read_optional(&self, key: &str, max: usize) -> Result<Option<Vec<u8>>, String> {
            let advance = self.advance.lock().unwrap().take();
            if let Some(advance) = advance {
                advance();
            }
            self.inner.read_optional(key, max)
        }
        fn read_range(
            &self,
            key: &str,
            size: u64,
            offset: u64,
            len: u64,
        ) -> Result<Vec<u8>, String> {
            self.inner.read_range(key, size, offset, len)
        }
    }
    let root = test_root();
    let id = identity();
    let store = Arc::new(AdvancingStore {
        inner: TestStore::default(),
        advance: std::sync::Mutex::new(None),
    });
    let host = Arc::new(
        KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::New,
        )
        .unwrap(),
    );
    host.bind_archive_store(store.clone()).unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 2, 2, 7);
    host.archive_journal(indexed_namespace(&id), store.as_ref())
        .unwrap();
    let (writer, writer_store, writer_id) = (host.clone(), store.clone(), id.clone());
    *store.advance.lock().unwrap() = Some(Box::new(move || {
        append_indexed(&writer, &writer_id, 1, 2, 2, 9);
        writer
            .archive_journal(indexed_namespace(&writer_id), writer_store.as_ref())
            .unwrap();
    }));
    let result = host.compact(&id).unwrap().unwrap();
    assert_eq!(result.base_lsn, 2);
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(), &id, 2, 0, 2).unwrap(), ReadPageResult::Found { page, source_lsn: 2 } if page == vec![9; 4096])
    );
    drop(host);
    fs::remove_dir_all(root).unwrap();
}
