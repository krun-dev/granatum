use super::*;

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
    append_indexed(&host, &id, 5, 1, 1, 5);
    host.archive_journal(indexed_namespace(&id), &store)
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
    );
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
