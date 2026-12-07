use super::*;

#[tokio::test]
async fn region_memory_ceiling_rejects_before_raft_and_recovers_after_gc() {
    let root = test_root();
    let id = identity();
    let (meta_path, _) = prepare_keeper_paths(&root, id.storage_shard_id).unwrap();
    let log = FileLogStore::open(meta_path).unwrap();
    let meta = PersistentStateMachine::create(log.database(), NODE_ID, GroupState::meta()).unwrap();
    let node = EmbeddedNode {
        root: &root,
        cluster_id: "keeper-node-test",
        endpoint: "tcp://127.0.0.1:1",
    };
    let mut region = open_region(node, &id, false, None, meta).await.unwrap();
    region
        .dispatch(RpcRequest::InitializeBase {
            identity: id.clone(),
        })
        .await
        .unwrap();
    for lsn in 0..16 {
        region
            .commit_through_gateway(commit_request(&id, lsn, 1, lsn as u32 + 1))
            .await
            .unwrap();
    }

    let request = commit_request(&id, 16, 1, 17);
    let required = request.command.len() as u64 + 1024;
    let fast = region.region_state.retained_memory_bytes_fast();
    let (metadata, payload, pages) = region.region_state.memory_usage();
    assert_eq!(fast, metadata + payload + pages);
    let limit = fast + required - 1;
    Arc::get_mut(&mut region)
        .unwrap()
        .journal_maintenance
        .max_region_memory_bytes = limit;
    let writes = region.client_writes.load(Ordering::Relaxed);
    assert_eq!(
        region
            .commit_through_gateway(request.clone())
            .await
            .unwrap_err(),
        RpcError::Rejected("region memory limit exceeded".into())
    );
    assert_eq!(region.client_writes.load(Ordering::Relaxed), writes);

    let batch = region.region_state.journal_batch().await.unwrap();
    let (_, prepared) = crate::formats::journal::prepare_archive_with_anchors(
        &indexed_namespace(&id),
        &batch.state,
        &batch.events,
        &batch.anchors,
    )
    .unwrap();
    let commit_bytes = prepared.commit.encode().unwrap();
    let decision_digest = crate::model::objects::digest(&commit_bytes);
    region.region_state.stage_archive(prepared);
    assert!(matches!(
        region
            .write_region(RaftAppRequest::DecideArchive { commit_bytes })
            .await
            .unwrap(),
        RaftAppResponse::ArchiveDecision(Ok(_))
    ));
    assert!(matches!(
        region
            .write_region(RaftAppRequest::ConfirmArchiveCommit { decision_digest })
            .await
            .unwrap(),
        RaftAppResponse::ArchiveConfirmed(Ok(_))
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while region.region_state.journal_local_bytes().unwrap() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(region.region_state.retained_memory_bytes_fast() + required <= limit);
    let RpcResponse::CommitReceipt(receipt) = region
        .commit_through_gateway(request.clone())
        .await
        .unwrap()
    else {
        panic!("expected a committed retry");
    };
    receipt.validate_for(&request).unwrap();
    region.region_raft.shutdown().await.unwrap();
    drop(region);
    drop(log);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn archive_pressure_waits_without_proposing_then_commits_the_original_request() {
    let root = test_root();
    let id = identity();
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    initialize_indexed_stream(&host, &id);
    let first = commit_request(&id, 0, 1, 1);
    let transport = TcpKeeperTransport::default();
    let receipt = transport.append_commit(host.endpoint(), &first).unwrap();
    let region = host.service.region(id.storage_shard_id).unwrap();
    let original = host
        .journal_state(id.storage_shard_id)
        .unwrap()
        .unarchived_bytes;
    host.service.handle.block_on(
        region
            .region_state
            .set_journal_backlog_for_test(crate::formats::journal::MAX_UNARCHIVED_JOURNAL_BYTES),
    );

    // An already committed request must return its receipt even when capacity
    // is exhausted. Waiting or reporting rejection would break retry safety.
    assert_eq!(
        transport.append_commit(host.endpoint(), &first).unwrap(),
        receipt
    );
    let writes = region.client_writes.load(Ordering::Relaxed);
    let second = commit_request(&id, 1, 1, 2);
    let request = second.clone();
    let endpoint = host.endpoint().to_owned();
    let (send, recv) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        send.send(TcpKeeperTransport::default().append_commit(&endpoint, &request))
            .unwrap()
    });
    assert!(matches!(
        recv.recv_timeout(Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    assert_eq!(region.client_writes.load(Ordering::Relaxed), writes);
    assert_eq!(
        RpcClient::default()
            .region_view(host.endpoint(), &id)
            .unwrap()
            .commit_lsn,
        1
    );

    // Release the simulated pressure without touching the pending request.
    host.service
        .handle
        .block_on(region.region_state.set_journal_backlog_for_test(original));
    let committed = recv.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
    writer.join().unwrap();
    committed.validate_for(&second).unwrap();
    assert_eq!(committed.commit_lsn, 2);
    assert_eq!(region.client_writes.load(Ordering::Relaxed), writes + 1);
    assert_eq!(
        transport.append_commit(host.endpoint(), &second).unwrap(),
        committed
    );
    drop(region);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn full_journal_returns_original_receipts_inside_a_mixed_batch() {
    let root = test_root();
    let id = identity();
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    initialize_indexed_stream(&host, &id);
    let committed = commit_request(&id, 0, 1, 1);
    let receipt = TcpKeeperTransport::default()
        .append_commit(host.endpoint(), &committed)
        .unwrap();
    let absent = commit_request(&id, 1, 1, 2);
    let region = host.service.region(id.storage_shard_id).unwrap();
    let writes = region.client_writes.load(Ordering::Relaxed);
    host.service.handle.block_on(async {
        region
            .region_state
            .set_journal_backlog_for_test(region.journal_maintenance.backlog_bytes)
            .await;
        let response = region
            .write_region_until(
                RaftAppRequest::CommitBatch {
                    requests: vec![absent.clone(), committed],
                },
                tokio::time::Instant::now() + Duration::from_millis(80),
            )
            .await
            .unwrap();
        let RaftAppResponse::CommitBatch(results) = response else {
            panic!("expected individual results")
        };
        assert_eq!(results.len(), 2);
        assert!(matches!(
            results[0],
            Err(RpcError::ArchiveBackpressure { .. })
        ));
        assert_eq!(results[1].as_ref().unwrap(), &receipt);
        assert!(matches!(
            region
                .region_state
                .commit_status(&absent, &id, 1)
                .await
                .unwrap(),
            CommitStatus::Absent { .. }
        ));
    });
    assert_eq!(region.client_writes.load(Ordering::Relaxed), writes);
    drop(region);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn archive_admission_timeout_and_cancellation_do_not_submit_a_commit() {
    let root = test_root();
    let id = identity();
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    initialize_indexed_stream(&host, &id);
    let request = commit_request(&id, 0, 1, 1);
    let region = host.service.region(id.storage_shard_id).unwrap();
    let original = host
        .journal_state(id.storage_shard_id)
        .unwrap()
        .unarchived_bytes;
    let writes = region.client_writes.load(Ordering::Relaxed);
    host.service.handle.block_on(async {
        region
            .region_state
            .set_journal_backlog_for_test(crate::formats::journal::MAX_UNARCHIVED_JOURNAL_BYTES)
            .await;
        let error = region
            .write_region_until(
                RaftAppRequest::Commit {
                    request: request.clone(),
                },
                tokio::time::Instant::now() + Duration::from_millis(60),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, RpcError::ArchiveBackpressure { .. }));
        assert!(tokio::time::timeout(
            Duration::from_millis(40),
            region.write_region(RaftAppRequest::Commit {
                request: request.clone()
            },)
        )
        .await
        .is_err());
        assert_eq!(region.client_writes.load(Ordering::Relaxed), writes);
        assert!(matches!(
            region
                .region_state
                .commit_status(&request, &id, 1)
                .await
                .unwrap(),
            CommitStatus::Absent { .. }
        ));
        region
            .region_state
            .set_journal_backlog_for_test(original)
            .await;
    });
    assert_eq!(
        TcpKeeperTransport::default()
            .append_commit(host.endpoint(), &request)
            .unwrap()
            .commit_lsn,
        1
    );
    drop(region);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn cold_recovery_projection_yields_between_archives_and_force_publishes_full_cut() {
    let root = test_root();
    let id = identity();
    let store = crate::storage::objects::TestStore::default();
    let mut host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    initialize_indexed_stream(&host, &id);
    for previous in 0..5 {
        append_indexed(&host, &id, previous, 1, 1, previous as u8);
        host.archive_journal(indexed_namespace(&id), &store)
            .unwrap();
        if previous == 0 {
            host.recovery_checkpoint(indexed_namespace(&id), &store)
                .unwrap();
        }
    }
    let region = host.service.region(id.storage_shard_id).unwrap();
    let publication = host
        .service
        .handle
        .block_on(region.region_state.recovery_publication())
        .unwrap();
    let root_before =
        crate::formats::recovery::RecoveryRoot::decode(&publication.current.unwrap()).unwrap();
    assert!(root_before.cursor.revision < 5);
    *region.recovery_cache.lock().unwrap() = None;
    *region.recovery_queue.lock().unwrap() = recovery::RecoveryQueue::default();
    append_indexed(&host, &id, 5, 1, 1, 5);
    host.archive_journal(indexed_namespace(&id), &store)
        .unwrap();
    recovery::update_recovery_root(
        &region,
        &host.service.handle,
        &store,
        &indexed_namespace(&id),
        false,
    )
    .unwrap();
    let cursor = region
        .recovery_cache
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .cursor
        .clone();
    assert_eq!(cursor.revision, root_before.cursor.revision + 2);
    assert!(cursor.revision < 6);
    assert_eq!(
        host.journal_state(id.storage_shard_id)
            .unwrap()
            .archive_revision,
        6
    );
    // No incomplete projection may replace the current RecoveryRoot.
    let publication = host
        .service
        .handle
        .block_on(region.region_state.recovery_publication())
        .unwrap();
    assert_eq!(
        crate::formats::recovery::RecoveryRoot::decode(&publication.current.unwrap()).unwrap(),
        root_before
    );
    // An idle Region must continue bounded catchup without waiting for new
    // transactions or for the ordinary archive interval to elapse.
    host.enable_archive(
        Arc::new(store.clone()),
        ArchiveConfig {
            interval: Duration::from_secs(3600),
            compaction_interval: Duration::ZERO,
            ..ArchiveConfig::default()
        },
    )
    .unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        if region
            .recovery_cache
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|state| state.cursor.revision == 6)
        {
            break;
        }
        assert!(
            Instant::now() < until,
            "idle recovery projection did not catch up"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let complete = host
        .recovery_checkpoint(indexed_namespace(&id), &store)
        .unwrap()
        .unwrap();
    assert_eq!(complete.cursor.revision, 6);
    let recovered = crate::storage::recovery::checkpoint(&store, &complete).unwrap();
    assert_eq!(recovered.cursor, complete.cursor);
    drop(region);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

struct BlockRecovery {
    store: crate::storage::objects::TestStore,
    entered: std::sync::mpsc::SyncSender<()>,
    release: Arc<(Mutex<bool>, Condvar)>,
    block: AtomicBool,
    upload: bool,
}
impl BlockRecovery {
    fn gate(&self, key: &str, upload: bool) {
        if self.upload == upload
            && key.contains("/recovery/checkpoints/")
            && self.block.swap(false, Ordering::SeqCst)
        {
            self.entered.send(()).unwrap();
            let guard = self.release.0.lock().unwrap();
            let _guard = self.release.1.wait_while(guard, |ready| !*ready).unwrap();
        }
    }
}
impl crate::storage::objects::ObjectStore for BlockRecovery {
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
        self.gate(key, true);
        self.store.put_immutable(key, bytes)
    }
    fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        self.gate(key, false);
        self.store.read_optional(key, limit)
    }
}

#[test]
fn blocked_recovery_download_does_not_block_writes_or_next_archive() {
    let root = test_root();
    let id = identity();
    let plain = crate::storage::objects::TestStore::default();
    let (entered, waiting) = std::sync::mpsc::sync_channel(1);
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let store = Arc::new(BlockRecovery {
        store: plain.clone(),
        entered,
        release: release.clone(),
        block: AtomicBool::new(true),
        upload: false,
    });
    let mut host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 1, 1, 1);
    host.archive_journal(indexed_namespace(&id), &plain)
        .unwrap();
    host.recovery_checkpoint(indexed_namespace(&id), &plain)
        .unwrap();
    let region = host.service.region(id.storage_shard_id).unwrap();
    *region.recovery_cache.lock().unwrap() = None;
    host.enable_archive(
        store.clone(),
        ArchiveConfig {
            interval: Duration::from_millis(10),
            target_bytes: 1,
            compaction_interval: Duration::ZERO,
        },
    )
    .unwrap();
    waiting.recv_timeout(Duration::from_secs(5)).unwrap();
    let host = Arc::new(host);
    let writer_host = host.clone();
    let writer_id = id.clone();
    let (done, completed) = std::sync::mpsc::sync_channel(1);
    let writer = std::thread::spawn(move || {
        append_indexed(&writer_host, &writer_id, 1, 1, 1, 2);
        append_indexed(&writer_host, &writer_id, 2, 1, 1, 3);
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let j = writer_host
                .journal_state(writer_id.storage_shard_id)
                .unwrap();
            if j.archive_revision >= 2 && j.unarchived_bytes == 0 {
                break;
            }
            assert!(
                Instant::now() < until,
                "archive waited for recovery download"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let page = read_retained_page(
            &RpcClient::default(),
            writer_host.endpoint(),
            &writer_id,
            1,
            0,
            3,
        )
        .unwrap();
        assert!(matches!(page, ReadPageResult::Found {page, ..} if page == vec![3;4096]));
        done.send(()).unwrap();
    });
    let progress = completed.recv_timeout(Duration::from_secs(6));
    *release.0.lock().unwrap() = true;
    release.1.notify_all();
    writer.join().unwrap();
    assert!(
        progress.is_ok(),
        "recovery blocked the foreground/archive pipeline"
    );
    drop(region);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn checkpoint_upload_does_not_lock_archive_or_publish_a_stale_cut() {
    let root = test_root();
    let id = identity();
    let plain = crate::storage::objects::TestStore::default();
    let (entered, waiting) = std::sync::mpsc::sync_channel(1);
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let store = Arc::new(BlockRecovery {
        store: plain.clone(),
        entered,
        release: release.clone(),
        block: AtomicBool::new(true),
        upload: true,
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
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 1, 1, 1);
    host.archive_journal(indexed_namespace(&id), &plain)
        .unwrap();
    let recovery_host = host.clone();
    let recovery_id = id.clone();
    let worker = std::thread::spawn(move || {
        recovery_host.recovery_checkpoint(indexed_namespace(&recovery_id), store.as_ref())
    });
    waiting.recv_timeout(Duration::from_secs(5)).unwrap();
    let writer_host = host.clone();
    let writer_id = id.clone();
    let writer_store = plain.clone();
    let (done, completed) = std::sync::mpsc::sync_channel(1);
    let writer = std::thread::spawn(move || {
        append_indexed(&writer_host, &writer_id, 1, 1, 1, 2);
        writer_host
            .archive_journal(indexed_namespace(&writer_id), &writer_store)
            .unwrap();
        done.send(()).unwrap();
    });
    let progress = completed.recv_timeout(Duration::from_secs(5));
    *release.0.lock().unwrap() = true;
    release.1.notify_all();
    writer.join().unwrap();
    let result = worker.join().unwrap();
    assert!(progress.is_ok(), "checkpoint upload held archive lock");
    assert!(result.unwrap_err().contains("archive advanced"));
    assert!(
        crate::storage::recovery::current_root(&plain, &indexed_namespace(&id))
            .unwrap()
            .is_none()
    );
    let checkpoint = host
        .recovery_checkpoint(indexed_namespace(&id), &plain)
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.cursor.revision, 2);
    assert_eq!(
        crate::storage::recovery::checkpoint(&plain, &checkpoint)
            .unwrap()
            .cursor,
        checkpoint.cursor
    );
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn missing_handoff_batches_replay_from_s3_and_small_batches_keep_whole_events() {
    let root = test_root();
    let id = identity();
    let store = crate::storage::objects::TestStore::default();
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    initialize_indexed_stream(&host, &id);
    append_indexed(&host, &id, 0, 1, 1, 7);
    let region = host.service.region(id.storage_shard_id).unwrap();
    let small = host
        .service
        .handle
        .block_on(region.region_state.journal_batch_with_target(1))
        .unwrap();
    assert_eq!(
        small.events.len(),
        1,
        "a large event is not split or dropped by a small target"
    );
    host.archive_journal(indexed_namespace(&id), &store)
        .unwrap();
    *region.recovery_queue.lock().unwrap() = recovery::RecoveryQueue::default();
    // Simulate a disabled/full handoff cache; all source bytes are already durable in S3.
    let completed = host
        .recovery_checkpoint(indexed_namespace(&id), &store)
        .unwrap()
        .unwrap();
    assert_eq!(completed.cursor.revision, 1);
    let projection = crate::storage::recovery::checkpoint(&store, &completed).unwrap();
    assert_eq!(projection.cursor, completed.cursor);
    drop(region);
    drop(host);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn successor_upload_survives_predecessor_publication_retry() {
    use crate::storage::objects::{ObjectStore, TestStore};
    use std::sync::mpsc::{channel, Sender};

    struct GateStore {
        store: TestStore,
        uploads: Sender<String>,
        gate: (Mutex<bool>, Condvar),
        fail_publication: AtomicBool,
    }

    impl ObjectStore for GateStore {
        fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
            if key.ends_with(".segment") {
                let first = key
                    .rsplit('/')
                    .next()
                    .unwrap()
                    .starts_with("00000000000000000001-");
                if first {
                    let (lock, changed) = &self.gate;
                    drop(
                        changed
                            .wait_while(lock.lock().unwrap(), |open| !*open)
                            .unwrap(),
                    );
                }
                self.store.put_immutable(key, bytes)?;
                if !first {
                    self.uploads.send(key.into()).unwrap();
                }
                return Ok(());
            }
            if key.ends_with(".commit") && self.fail_publication.swap(false, Ordering::Relaxed) {
                return Err("test archive publication unavailable".into());
            }
            self.store.put_immutable(key, bytes)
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
    let second = WalIdentityV1 {
        db_id: "second".into(),
        ..id.clone()
    };
    let host = KeeperHost::start(
        &root,
        "keeper-node-test".into(),
        id.clone(),
        KeeperInitialization::New,
    )
    .unwrap();
    for id in [&id, &second] {
        initialize_indexed_stream(&host, id);
        let record = crate::model::protocol::tests::randomize_record(
            crate::model::protocol::tests::page_batch_record(id.clone(), 8704),
        );
        let request = AppendCommitRequest::new(
            id.storage_shard_id,
            id.placement_epoch,
            1,
            0,
            1,
            record.request_id,
            record.request_digest,
            record.encode().unwrap(),
        )
        .unwrap();
        TcpKeeperTransport::default()
            .append_commit(host.endpoint(), &request)
            .unwrap();
    }
    let namespace = indexed_namespace(&id);
    let (uploads, started) = channel();
    let store = GateStore {
        store: TestStore::default(),
        uploads,
        gate: (Mutex::new(false), Condvar::new()),
        fail_publication: AtomicBool::new(true),
    };
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            archive::archive_region(
                &host.service,
                &host.service.handle,
                namespace.clone(),
                &store,
                archive::ArchiveMode::Pipeline,
            )
        });
        // Debug CI builds and hashes two large Segments before reporting the
        // successor. Keep the predecessor gated until the observer releases it.
        let successor = started.recv_timeout(Duration::from_secs(60));
        let during = host.journal_state(id.storage_shard_id);
        let unpublished = store.store.read_optional(
            &namespace.commit_key(1).unwrap(),
            crate::formats::journal::MAX_COMMIT_BYTES,
        );
        *store.gate.0.lock().unwrap() = true;
        store.gate.1.notify_all();
        let error = worker.join().unwrap().unwrap_err();
        let successor = successor.expect("the next upload must finish while the first is blocked");
        let during = during.unwrap();
        assert_eq!(during.archived_seq, 0);
        assert!(unpublished.unwrap().is_none());
        assert_eq!(error, "test archive publication unavailable");
        let pending = host.journal_state(id.storage_shard_id).unwrap();
        assert!(pending.pending.is_some());
        assert_eq!(pending.archived_seq, 0);
        assert_eq!(pending.unarchived_bytes, during.unarchived_bytes);
        assert!(store
            .store
            .read_optional(
                &namespace.commit_key(2).unwrap(),
                crate::formats::journal::MAX_COMMIT_BYTES
            )
            .unwrap()
            .is_none());

        let first = host
            .archive_journal(namespace.clone(), &store)
            .unwrap()
            .unwrap();
        assert_eq!(first.revision, 1);
        let final_result = host
            .archive_journal(namespace.clone(), &store)
            .unwrap()
            .unwrap();
        assert_eq!(final_result.revision, 2);
        assert_eq!(final_result.segment.key, successor);
        let mut previous = [0; 32];
        let mut sequence = 0;
        for revision in 1..=final_result.revision {
            let key = namespace.commit_key(revision).unwrap();
            let bytes = store
                .read_optional(&key, crate::formats::journal::MAX_COMMIT_BYTES)
                .unwrap()
                .unwrap();
            let commit = crate::formats::journal::ArchiveCommit::decode(&bytes).unwrap();
            assert_eq!(commit.previous_segment_digest, previous);
            assert_eq!(commit.first_seq, sequence + 1);
            previous = commit.segment.digest;
            sequence = commit.last_seq;
        }
        let finished = host.journal_state(id.storage_shard_id).unwrap();
        assert_eq!(sequence, finished.region_seq);
        assert_eq!(finished.unarchived_bytes, 0);
    });
    drop(host);
    fs::remove_dir_all(root).unwrap();
}
