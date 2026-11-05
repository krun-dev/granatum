use super::*;
use crate::keeper::client::AppendCommitRequest;
use crate::model::protocol::tests::record;
use openraft::{CommittedLeaderId, EntryPayload};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_TEST_DB: AtomicU64 = AtomicU64::new(1);

fn test_path(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "granatum-region-state-{label}-{}-{}.redb",
        std::process::id(),
        NEXT_TEST_DB.fetch_add(1, Ordering::Relaxed)
    ))
}

async fn wait_for_gc(machine: &PersistentStateMachine) {
    let until = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        assert!(
            std::time::Instant::now() < until,
            "local GC did not drain its durable markers"
        );
        let markers_remain = PersistentStateMachine::journal_gc_pending_on(&machine.database)
            .unwrap()
            || machine
                .next_gc_marker(DB_RECORD_GC_TABLE)
                .unwrap()
                .is_some()
            || machine
                .next_gc_marker(DB_RECEIPT_GC_TABLE)
                .unwrap()
                .is_some();
        if !machine.gc.signals.running.load(Ordering::Acquire) && !markers_remain {
            return;
        }
        tokio::task::yield_now().await;
    }
}

fn request(mut record: crate::model::protocol::WalTxnRecordV1) -> AppendCommitRequest {
    record.assign_request_identity().unwrap();
    let command = RaftCommandV1::CommitWal(Box::new(record.clone()))
        .encode()
        .unwrap();
    AppendCommitRequest::new(
        record.identity.storage_shard_id,
        record.identity.placement_epoch,
        record.writer_epoch,
        record.previous_lsn,
        record.commit_lsn,
        record.request_id,
        record.request_digest,
        command,
    )
    .unwrap()
}

fn entry(index: u64, request: RaftAppRequest) -> Entry<RaftTypeConfig> {
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(encode_request(&request).unwrap()),
    }
}

fn catalog_commit_bytes(
    identity: &WalIdentityV1,
    revision: u64,
    previous_decision_id: Option<[u8; 32]>,
    head_lsn: u64,
    head_commit_digest: [u8; 32],
    manifest_digest: [u8; 32],
) -> ([u8; 32], Vec<u8>) {
    let commit = CatalogCommitV1 {
        format_version: CATALOG_FORMAT_VERSION,
        revision,
        previous_revision: previous_decision_id.map(|_| revision - 1),
        previous_commit_key: previous_decision_id
            .map(|_| catalog_commit_object_key(identity, revision - 1)),
        previous_commit_digest: previous_decision_id.map(hex::encode),
        manifest_key: manifest_object_key(identity, manifest_digest),
        manifest_digest: hex::encode(manifest_digest),
        archived_lsn: head_lsn,
        archived_commit_digest: hex::encode(head_commit_digest),
    };
    let bytes = serde_json::to_vec(&commit).unwrap();
    (Fingerprint::digest(&bytes), bytes)
}

fn initialize_base_request(
    identity: WalIdentityV1,
    manifest_digest: [u8; 32],
    page_size: u32,
    logical_page_count: u32,
) -> RaftAppRequest {
    let (decision_id, catalog_commit_bytes) =
        catalog_commit_bytes(&identity, 1, None, 0, [0; 32], manifest_digest);
    RaftAppRequest::InitializeBase {
        created_at_micros: 0,
        identity,
        decision_id,
        catalog_commit_bytes,
        manifest_digest,
        page_size,
        logical_page_count,
    }
}

fn decide_checkpoint_request(
    identity: WalIdentityV1,
    previous_decision_id: [u8; 32],
    revision: u64,
    head_lsn: u64,
    head_commit_digest: [u8; 32],
    manifest_digest: [u8; 32],
) -> ([u8; 32], RaftAppRequest) {
    let (decision_id, catalog_commit_bytes) = catalog_commit_bytes(
        &identity,
        revision,
        Some(previous_decision_id),
        head_lsn,
        head_commit_digest,
        manifest_digest,
    );
    (
        decision_id,
        RaftAppRequest::DecideCheckpoint {
            identity,
            decision_id,
            catalog_commit_bytes,
            revision,
            head_lsn,
            head_commit_digest,
            manifest_digest,
        },
    )
}

fn apply_response(
    runtime: &tokio::runtime::Runtime,
    state: &mut PersistentStateMachine,
    index: u64,
    request: RaftAppRequest,
) -> RaftAppResponse {
    let encoded = runtime
        .block_on(state.apply(vec![entry(index, request)]))
        .unwrap();
    decode_response(&encoded[0]).unwrap()
}

fn corrupt_table_value(
    machine: &PersistentStateMachine,
    definition: TableDefinition<&[u8], &[u8]>,
    key: &[u8],
) {
    let transaction = machine.database.begin_write().unwrap();
    {
        let mut table = transaction.open_table(definition).unwrap();
        table.insert(key, b"corrupt".as_slice()).unwrap();
    }
    transaction.commit().unwrap();
}

fn checksum_update(bytes: &[u8], state: &mut [u32; 2]) {
    for chunk in bytes.as_chunks::<8>().0 {
        let first = u32::from_le_bytes(chunk[0..4].try_into().unwrap());
        let second = u32::from_le_bytes(chunk[4..8].try_into().unwrap());
        state[0] = state[0].wrapping_add(first).wrapping_add(state[1]);
        state[1] = state[1].wrapping_add(second).wrapping_add(state[0]);
    }
}

fn rewrite_record(
    mut record: crate::model::protocol::WalTxnRecordV1,
    checksum_start: [u32; 2],
    page_no: u32,
    db_pages: u32,
    fill: u8,
) -> crate::model::protocol::WalTxnRecordV1 {
    record.checksum_start = checksum_start;
    record.db_size_after_commit = db_pages;
    let frame = &mut record.frames[0];
    frame.page_no = page_no;
    frame.frame_header[0..4].copy_from_slice(&page_no.to_be_bytes());
    frame.frame_header[4..8].copy_from_slice(&db_pages.to_be_bytes());
    frame.page_bytes.fill(fill);
    let mut checksum = checksum_start;
    checksum_update(&frame.frame_header[..8], &mut checksum);
    checksum_update(&frame.page_bytes, &mut checksum);
    frame.frame_header[16..20].copy_from_slice(&checksum[0].to_be_bytes());
    frame.frame_header[20..24].copy_from_slice(&checksum[1].to_be_bytes());
    record.checksum_end = checksum;
    record.request_id = [0; 16];
    record.request_digest = [0; 32];
    record.validate().unwrap();
    record
}

#[test]
fn meta_registration_is_atomic_additive_idempotent_and_preserved_in_snapshots() {
    let path = test_path("region-registry");
    let target_path = test_path("region-registry-snapshot");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::meta(),
    )
    .unwrap();
    let mut first = record(0, 1, 1).identity;
    first.storage_shard_id = 41;
    let mut second = first.clone();
    second.storage_shard_id = 42;
    second.db_id = "second".into();
    let map =
        ClusterMap::single_node("registry-test".into(), 1, "127.0.0.1:1".into(), 41, 1).unwrap();
    let command = RaftAppRequest::RegisterRegion {
        identity: first.clone(),
        map: map.clone(),
    };
    for index in [1, 2] {
        let responses = runtime
            .block_on(state.apply(vec![entry(index, command.clone())]))
            .unwrap();
        assert!(matches!(
            decode_response(&responses[0]).unwrap(),
            RaftAppResponse::MetaRevision(Ok(1))
        ));
    }
    let mut both = map.clone();
    both.meta_revision = 2;
    let mut route = both.regions[0].clone();
    route.region_id = 42;
    both.regions.push(route);
    let responses = runtime
        .block_on(state.apply(vec![entry(
            3,
            RaftAppRequest::RegisterRegion {
                identity: second.clone(),
                map: both.clone(),
            },
        )]))
        .unwrap();
    assert!(matches!(
        decode_response(&responses[0]).unwrap(),
        RaftAppResponse::MetaRevision(Ok(2))
    ));
    let mut invalid = both.clone();
    invalid.meta_revision = 3;
    invalid.regions.remove(0);
    let responses = runtime
        .block_on(state.apply(vec![
            entry(
                4,
                RaftAppRequest::RegisterRegion {
                    identity: second.clone(),
                    map: invalid.clone(),
                },
            ),
            entry(5, RaftAppRequest::SetClusterMap { map: invalid }),
        ]))
        .unwrap();
    for response in responses {
        assert!(matches!(
            decode_response(&response).unwrap(),
            RaftAppResponse::MetaRevision(Err(_))
        ));
    }
    assert_eq!(runtime.block_on(state.cluster_map()).unwrap(), Some(both));
    let expected = BTreeMap::from([(41, first), (42, second)]);
    assert_eq!(
        runtime.block_on(state.registered_regions()).unwrap(),
        expected
    );
    let snapshot = runtime.block_on(state.build_snapshot()).unwrap();
    let mut target = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&target_path).unwrap()),
        1,
        GroupState::meta(),
    )
    .unwrap();
    runtime
        .block_on(target.install_snapshot(&snapshot.meta, snapshot.snapshot))
        .unwrap();
    assert_eq!(
        runtime.block_on(target.registered_regions()).unwrap(),
        expected
    );
    drop(target);
    drop(state);
    let state =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap();
    assert_eq!(
        runtime.block_on(state.registered_regions()).unwrap(),
        expected
    );
    drop(state);
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(target_path);
}

#[test]
fn region_bootstrap_rejects_inline_commands() {
    let mut first = record(0, 1, 1);
    first.assign_request_identity().unwrap();
    let identity = first.identity.clone();
    let bytes = RaftCommandV1::CommitWal(Box::new(first.clone()))
        .encode()
        .unwrap();
    assert!(RegionState::bootstrap(identity, std::slice::from_ref(&bytes)).is_err());
}

#[test]
fn records_are_paged_persisted_and_compacted_after_frozen_checkpoint() {
    let path = test_path("paging-gc");
    let first = request(record(0, 1, 1));
    let second = request(record(1, 1, 2));
    let RaftCommandV1::CommitWal(first_record) = RaftCommandV1::decode(&first.command).unwrap();
    let identity = first_record.identity;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    {
        let database = Arc::new(LocalStore::open(&path).unwrap());
        let mut state = PersistentStateMachine::create(
            database,
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(state.apply(vec![
                entry(
                    1,
                    initialize_base_request(identity.clone(), [8; 32], 512, 1),
                ),
                entry(
                    2,
                    RaftAppRequest::Commit {
                        request: first.clone(),
                    },
                ),
                entry(
                    3,
                    RaftAppRequest::Commit {
                        request: second.clone(),
                    },
                ),
            ]))
            .unwrap();

        let page = runtime
            .block_on(state.records_page(&identity, 0, 1, 1024 * 1024))
            .unwrap();
        assert_eq!(page.commands, vec![first.command.clone()]);
        assert_eq!(page.next_lsn, 1);
        assert!(page.has_more);
        let soft_byte_target = runtime
            .block_on(state.records_page(&identity, 0, 1, 1))
            .unwrap();
        assert_eq!(soft_byte_target.commands, vec![first.command.clone()]);
        assert!(soft_byte_target.has_more);
        let page = runtime
            .block_on(state.records_page(&identity, page.next_lsn, 1, 1024 * 1024))
            .unwrap();
        assert_eq!(page.commands, vec![second.command.clone()]);
        assert!(!page.has_more);
        assert_eq!(
            runtime
                .block_on(state.storage_stats(&identity))
                .unwrap()
                .retained_records,
            2
        );
        assert!(matches!(
            runtime.block_on(state.read_page(&identity, 1, 0, 2)).unwrap(),
            PageLookup::Found { ref page, source_lsn: 2 }
                if page == &vec![2; 512]
        ));
        runtime.block_on(state.build_snapshot()).unwrap();
    }

    {
        let database = Arc::new(LocalStore::open(&path).unwrap());
        let mut state = PersistentStateMachine::open_existing(database, 1).unwrap();
        assert!(matches!(
            runtime.block_on(state.commit_status(&first, &request_identity_for_test(&first), 1)).unwrap(),
            CommitStatus::Committed(receipt) if receipt.request_id == first.request_id
        ));
        let mut wrong_stream = request_identity_for_test(&first);
        wrong_stream.db_id = "another-database".into();
        assert!(matches!(
            runtime.block_on(state.commit_status(&first, &wrong_stream, 1)),
            Err(RpcError::Protocol(message)) if message.contains("stream identity")
        ));
        assert_eq!(
            runtime
                .block_on(state.storage_stats(&identity))
                .unwrap()
                .retained_records,
            2
        );
        let view = runtime.block_on(state.region_view(&identity)).unwrap();
        let commit_digest = view.commit_digest;
        runtime
            .block_on(state.apply(vec![entry(
                4,
                RaftAppRequest::FreezeGeneration {
                    expected_writer_epoch: 1,
                    identity: identity.clone(),
                    expected_head_lsn: 2,
                    expected_head_commit_digest: commit_digest,
                    new_generation: 2,
                },
            )]))
            .unwrap();
        let (decision_id, decide) = decide_checkpoint_request(
            identity.clone(),
            view.catalog.sealed.decision_id,
            2,
            2,
            commit_digest,
            [9; 32],
        );

        runtime
            .block_on(state.apply(vec![
                entry(5, decide),
                entry(
                    6,
                    RaftAppRequest::ConfirmPublished {
                        identity: identity.clone(),
                        decision_id,
                    },
                ),
            ]))
            .unwrap();
        runtime.block_on(wait_for_gc(&state));
        let stats = runtime.block_on(state.storage_stats(&identity)).unwrap();
        assert_eq!(stats.retained_records, 0);
        assert_eq!(stats.compacted_lsn, 2);
        assert!(matches!(
            runtime.block_on(state.records_page(&identity, 0, 1, 1024)),
            Err(RpcError::HistoryCompacted { compacted_lsn: 2 })
        ));
        assert!(matches!(
            runtime
                .block_on(state.commit_status(&first, &request_identity_for_test(&first), 1))
                .unwrap(),
            CommitStatus::Committed(_)
        ));
        runtime.block_on(state.build_snapshot()).unwrap();
    }

    {
        let database = Arc::new(LocalStore::open(&path).unwrap());
        let state = PersistentStateMachine::open_existing(database, 1).unwrap();
        let view = runtime.block_on(state.region_view(&identity)).unwrap();
        assert_eq!(view.base_lsn, 2);
        assert_eq!(view.page_size, 512);
        assert_eq!(
            runtime
                .block_on(state.storage_stats(&identity))
                .unwrap()
                .retained_records,
            0
        );
    }
    let _ = std::fs::remove_file(path);
}

#[test]
fn page_lookup_does_not_resurrect_a_page_after_shrink_and_grow() {
    let path = test_path("page-tombstone");
    let first_template = record(0, 1, 1);
    let first = rewrite_record(
        first_template.clone(),
        first_template.checksum_start,
        2,
        2,
        11,
    );
    let second = rewrite_record(record(1, 1, 2), first.checksum_end, 1, 1, 22);
    // This deliberately grows the logical file without a frame for page 2.
    // The shrink at LSN 2 is a tombstone; reading older page-2 bytes would
    // silently resurrect deleted SQLite content.
    let third = rewrite_record(record(2, 1, 3), second.checksum_end, 1, 2, 33);
    let identity = first.identity.clone();
    let first = request(first);
    let second = request(second);
    let third = request(third);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let database = Arc::new(LocalStore::open(&path).unwrap());
    let mut state = PersistentStateMachine::create(
        database,
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(state.apply(vec![
            entry(
                1,
                initialize_base_request(identity.clone(), [8; 32], 512, 1),
            ),
            entry(2, RaftAppRequest::Commit { request: first }),
            entry(3, RaftAppRequest::Commit { request: second }),
            entry(4, RaftAppRequest::Commit { request: third }),
        ]))
        .unwrap();
    assert!(matches!(
        runtime
            .block_on(state.read_page(&identity, 2, 0, 1))
            .unwrap(),
        PageLookup::Found { ref page, source_lsn: 1 } if page == &vec![11; 512]
    ));
    assert_eq!(
        runtime
            .block_on(state.read_page(&identity, 2, 0, 2))
            .unwrap(),
        PageLookup::PageAbsent
    );
    assert_eq!(
        runtime
            .block_on(state.read_page(&identity, 2, 0, 3))
            .unwrap(),
        PageLookup::PageAbsent
    );
    assert!(matches!(
        runtime
            .block_on(state.read_page(&identity, 1, 0, 3))
            .unwrap(),
        PageLookup::Found { ref page, source_lsn: 3 } if page == &vec![33; 512]
    ));
    let pages = runtime
        .block_on(state.read_pages(&identity, &[1, 2], 0, 3))
        .unwrap();
    assert!(matches!(
        &pages[0],
        PageLookup::Found { page, source_lsn: 3 } if page == &vec![33; 512]
    ));
    assert_eq!(pages[1], PageLookup::PageAbsent);
    let pages = runtime
        .block_on(state.read_pages(&identity, &[1, 2], 0, 1))
        .unwrap();
    assert_eq!(pages[0], PageLookup::NotInTail);
    assert!(matches!(
        &pages[1],
        PageLookup::Found { page, source_lsn: 1 } if page == &vec![11; 512]
    ));
    assert!(matches!(
        runtime.block_on(state.read_pages(&identity, &[1, 1], 0, 3)),
        Err(RpcError::Protocol(_))
    ));
    drop(state);
    let _ = std::fs::remove_file(path);
}

#[test]
fn snapshot_round_trip_preserves_retained_tail_and_idempotency() {
    let source_path = test_path("snapshot-source");
    let destination_path = test_path("snapshot-destination");
    let first = request(record(0, 1, 1));
    let RaftCommandV1::CommitWal(first_record) = RaftCommandV1::decode(&first.command).unwrap();
    let identity = first_record.identity;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut source = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&source_path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(source.apply(vec![
            entry(
                1,
                initialize_base_request(identity.clone(), [8; 32], 512, 1),
            ),
            entry(
                2,
                RaftAppRequest::Commit {
                    request: first.clone(),
                },
            ),
        ]))
        .unwrap();
    let snapshot = runtime.block_on(source.build_snapshot()).unwrap();
    validate_snapshot_data_for_meta(snapshot.snapshot.get_ref(), &snapshot.meta).unwrap();
    let mut corrupted_data = snapshot.snapshot.get_ref().clone();
    *corrupted_data.last_mut().unwrap() ^= 1;
    assert!(
        validate_snapshot_data_for_meta(&corrupted_data, &snapshot.meta)
            .unwrap_err()
            .contains("payload digest")
    );
    let mut wrong_meta = snapshot.meta.clone();
    wrong_meta.snapshot_id.push_str("-wrong");
    assert!(
        validate_snapshot_data_for_meta(snapshot.snapshot.get_ref(), &wrong_meta)
            .unwrap_err()
            .contains("meta digest")
    );
    let stored_size = bincode::serialized_size(&StoredSnapshot {
        meta: snapshot.meta.clone(),
        data: snapshot.snapshot.get_ref().clone(),
    })
    .unwrap() as usize;
    ensure_snapshot_budget_with_limit(stored_size, stored_size).unwrap();
    assert!(ensure_snapshot_budget_with_limit(stored_size, stored_size - 1).is_err());
    let mut malformed = decode_snapshot_payload(snapshot.snapshot.get_ref()).unwrap();
    malformed.receipts[0].0 = vec![0; 7];
    assert!(validate_snapshot_payload(&malformed)
        .unwrap_err()
        .contains("shorter than its LSN suffix"));

    let second = request(record(1, 1, 2));
    runtime
        .block_on(source.apply(vec![entry(
            3,
            RaftAppRequest::Commit {
                request: second.clone(),
            },
        )]))
        .unwrap();
    let current_state = runtime.block_on(source.state.read()).clone();
    let valid_payload = decode_snapshot_payload(snapshot.snapshot.get_ref()).unwrap();
    let mut ahead_meta = snapshot.meta.clone();
    ahead_meta.last_log_id = Some(LogId::new(CommittedLeaderId::new(1, 1), 4));
    let ahead = StoredSnapshot {
        data: encode_snapshot_data(&ahead_meta, &valid_payload).unwrap(),
        meta: ahead_meta,
    };
    assert!(
        validate_stored_snapshot_against_state(&ahead, &current_state)
            .unwrap_err()
            .contains("ahead")
    );
    drop(source);
    let mut reopened =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&source_path).unwrap()), 1)
            .unwrap();
    assert_eq!(
        runtime
            .block_on(reopened.region_view(&identity))
            .unwrap()
            .commit_lsn,
        1 // only the checkpoint is recovered without a Raft quorum/replay
    );
    assert_eq!(
        runtime
            .block_on(reopened.get_current_snapshot())
            .unwrap()
            .unwrap()
            .meta
            .last_log_id
            .unwrap()
            .index,
        2
    );
    drop(reopened);

    let mut destination = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&destination_path).unwrap()),
        2,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    let meta = snapshot.meta.clone();
    runtime
        .block_on(destination.install_snapshot(&meta, snapshot.snapshot))
        .unwrap();
    assert_eq!(
        runtime
            .block_on(destination.records_page(&identity, 0, 10, 1024 * 1024))
            .unwrap()
            .commands,
        vec![first.command.clone()]
    );
    assert!(matches!(
        runtime
            .block_on(destination.commit_status(&first, &request_identity_for_test(&first), 1))
            .unwrap(),
        CommitStatus::Committed(receipt) if receipt.request_id == first.request_id
    ));
    drop(destination);
    let _ = std::fs::remove_file(source_path);
    let _ = std::fs::remove_file(destination_path);
}

#[test]
fn restart_and_raft_snapshot_preserve_frozen_and_active_generations() {
    let source_path = test_path("frozen-snapshot-source");
    let destination_path = test_path("frozen-snapshot-destination");
    let first = request(record(0, 1, 1));
    let second = request(record(1, 2, 1));
    let RaftCommandV1::CommitWal(first_record) = RaftCommandV1::decode(&first.command).unwrap();
    let first_record = *first_record;
    let identity = first_record.identity.clone();
    let first_digest = first_record.digest().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut source = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&source_path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(source.apply(vec![
            entry(
                1,
                initialize_base_request(identity.clone(), [8; 32], 512, 1),
            ),
            entry(
                2,
                RaftAppRequest::Commit {
                    request: first.clone(),
                },
            ),
            entry(
                3,
                RaftAppRequest::FreezeGeneration {
                    expected_writer_epoch: 1,
                    identity: identity.clone(),
                    expected_head_lsn: 1,
                    expected_head_commit_digest: first_digest,
                    new_generation: 2,
                },
            ),
            entry(
                4,
                RaftAppRequest::Commit {
                    request: second.clone(),
                },
            ),
        ]))
        .unwrap();
    let expected = runtime.block_on(source.region_view(&identity)).unwrap();
    assert!(expected.frozen_generation.is_some());
    let snapshot = runtime.block_on(source.build_snapshot()).unwrap();
    drop(source);

    let reopened =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&source_path).unwrap()), 1)
            .unwrap();
    assert_eq!(
        runtime.block_on(reopened.region_view(&identity)).unwrap(),
        expected
    );
    drop(reopened);

    let mut destination = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&destination_path).unwrap()),
        2,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    let meta = snapshot.meta.clone();
    runtime
        .block_on(destination.install_snapshot(&meta, snapshot.snapshot))
        .unwrap();
    assert_eq!(
        runtime
            .block_on(destination.region_view(&identity))
            .unwrap(),
        expected
    );
    assert_eq!(
        runtime
            .block_on(destination.records_page(&identity, 0, 10, 1024 * 1024))
            .unwrap()
            .commands,
        vec![first.command, second.command]
    );
    drop(destination);
    let _ = std::fs::remove_file(source_path);
    let _ = std::fs::remove_file(destination_path);
}

#[test]
fn receipt_window_expires_independently_from_wal_payload() {
    let path = test_path("receipt-window");
    let requests = (0_u64..5)
        .map(|previous_lsn| {
            request(record(
                previous_lsn,
                1,
                u32::try_from(previous_lsn + 1).unwrap(),
            ))
        })
        .collect::<Vec<_>>();
    let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&requests[0].command).unwrap();
    let identity = record.identity;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    {
        let mut state = PersistentStateMachine::create(
            Arc::new(LocalStore::open(&path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        let mut entries = vec![entry(
            1,
            initialize_base_request(identity.clone(), [8; 32], 512, 1),
        )];
        entries.extend(requests.iter().enumerate().map(|(index, request)| {
            entry(
                index as u64 + 2,
                RaftAppRequest::Commit {
                    request: request.clone(),
                },
            )
        }));
        runtime.block_on(state.apply(entries)).unwrap();
        assert!(matches!(
            runtime
                .block_on(state.commit_status(
                    &requests[0],
                    &request_identity_for_test(&requests[0]),
                    1
                ))
                .unwrap(),
            CommitStatus::Expired {
                receipt_floor_lsn: 2
            }
        ));
        assert!(matches!(
            runtime
                .block_on(state.commit_status(
                    &requests[2],
                    &request_identity_for_test(&requests[2]),
                    1
                ))
                .unwrap(),
            CommitStatus::Committed(_)
        ));
        assert_eq!(
            runtime
                .block_on(state.storage_stats(&identity))
                .unwrap()
                .retained_records,
            5
        );
        runtime.block_on(wait_for_gc(&state));
        runtime.block_on(state.build_snapshot()).unwrap();
    }
    {
        let state =
            PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
                .unwrap();
        assert!(matches!(
            runtime
                .block_on(state.commit_status(
                    &requests[1],
                    &request_identity_for_test(&requests[1]),
                    1
                ))
                .unwrap(),
            CommitStatus::Expired {
                receipt_floor_lsn: 2
            }
        ));
        assert!(matches!(
            runtime
                .block_on(state.commit_status(
                    &requests[4],
                    &request_identity_for_test(&requests[4]),
                    1
                ))
                .unwrap(),
            CommitStatus::Committed(_)
        ));
    }
    let _ = std::fs::remove_file(path);
}

#[test]
fn one_region_isolates_two_streams_across_restart_and_gc() {
    let path = test_path("two-stream-isolation");
    let mut record_a = record(0, 1, 1);
    record_a.identity.db_id = "database-a".to_string();
    record_a.identity.timeline_id = "main-a".to_string();
    let identity_a = record_a.identity.clone();
    let request_a = request(record_a);

    let mut record_b = record(0, 1, 1);
    record_b.identity.db_id = "database-b".to_string();
    record_b.identity.timeline_id = "main-b".to_string();
    let identity_b = record_b.identity.clone();
    let request_b = request(record_b);
    assert_eq!(identity_a.storage_shard_id, identity_b.storage_shard_id);
    assert_ne!(
        StreamKeyV1::from(&identity_a),
        StreamKeyV1::from(&identity_b)
    );

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    {
        let mut state = PersistentStateMachine::create(
            Arc::new(LocalStore::open(&path).unwrap()),
            1,
            GroupState::region(identity_a.clone(), &[]).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            runtime.block_on(state.region_view(&identity_b)),
            Err(RpcError::StreamNotFound)
        ));
        runtime
            .block_on(state.apply(vec![
                entry(
                    1,
                    initialize_base_request(identity_a.clone(), [0xa1; 32], 512, 1),
                ),
                entry(
                    2,
                    initialize_base_request(identity_b.clone(), [0xb1; 32], 512, 1),
                ),
                entry(
                    3,
                    RaftAppRequest::Commit {
                        request: request_a.clone(),
                    },
                ),
                entry(
                    4,
                    RaftAppRequest::Commit {
                        request: request_b.clone(),
                    },
                ),
            ]))
            .unwrap();
        assert_eq!(
            runtime
                .block_on(state.region_view(&identity_a))
                .unwrap()
                .commit_lsn,
            1
        );
        assert_eq!(
            runtime
                .block_on(state.region_view(&identity_b))
                .unwrap()
                .commit_lsn,
            1
        );
        runtime.block_on(state.build_snapshot()).unwrap();
    }

    {
        let mut state =
            PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
                .unwrap();
        assert_eq!(
            runtime
                .block_on(state.records_page(&identity_a, 0, 10, 1024 * 1024))
                .unwrap()
                .commands,
            vec![request_a.command.clone()]
        );
        assert_eq!(
            runtime
                .block_on(state.records_page(&identity_b, 0, 10, 1024 * 1024))
                .unwrap()
                .commands,
            vec![request_b.command.clone()]
        );
        let view_a = runtime.block_on(state.region_view(&identity_a)).unwrap();
        let digest_a = view_a.commit_digest;
        runtime
            .block_on(state.apply(vec![entry(
                5,
                RaftAppRequest::FreezeGeneration {
                    expected_writer_epoch: 1,
                    identity: identity_a.clone(),
                    expected_head_lsn: 1,
                    expected_head_commit_digest: digest_a,
                    new_generation: 2,
                },
            )]))
            .unwrap();
        let (decision_a, decide_a) = decide_checkpoint_request(
            identity_a.clone(),
            view_a.catalog.sealed.decision_id,
            2,
            1,
            digest_a,
            [0xa2; 32],
        );
        runtime
            .block_on(state.apply(vec![
                entry(6, decide_a),
                entry(
                    7,
                    RaftAppRequest::ConfirmPublished {
                        identity: identity_a.clone(),
                        decision_id: decision_a,
                    },
                ),
            ]))
            .unwrap();
        runtime.block_on(wait_for_gc(&state));
        assert_eq!(
            runtime
                .block_on(state.storage_stats(&identity_a))
                .unwrap()
                .retained_records,
            0
        );
        assert_eq!(
            runtime
                .block_on(state.storage_stats(&identity_b))
                .unwrap()
                .retained_records,
            1
        );
        assert!(matches!(
            runtime
                .block_on(state.commit_status(
                    &request_a,
                    &request_identity_for_test(&request_a),
                    1
                ))
                .unwrap(),
            CommitStatus::Committed(_)
        ));
        assert!(matches!(
            runtime
                .block_on(state.commit_status(
                    &request_b,
                    &request_identity_for_test(&request_b),
                    1
                ))
                .unwrap(),
            CommitStatus::Committed(_)
        ));
        runtime.block_on(state.build_snapshot()).unwrap();
    }

    {
        let state =
            PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
                .unwrap();
        assert_eq!(
            runtime
                .block_on(state.region_view(&identity_a))
                .unwrap()
                .base_lsn,
            1
        );
        assert_eq!(
            runtime
                .block_on(state.region_view(&identity_b))
                .unwrap()
                .base_lsn,
            0
        );
        assert_eq!(
            runtime
                .block_on(state.storage_stats(&identity_b))
                .unwrap()
                .retained_records,
            1
        );
    }
    let _ = std::fs::remove_file(path);
}

#[test]
fn checkpoint_three_stage_protocol_is_exactly_idempotent_and_rejects_conflicts() {
    let path = test_path("checkpoint-state-machine");
    let request = request(record(0, 1, 1));
    let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&request.command).unwrap();
    let identity = record.identity;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    assert_eq!(
        apply_response(
            &runtime,
            &mut state,
            1,
            initialize_base_request(identity.clone(), [2; 32], 512, 1),
        ),
        RaftAppResponse::Base(Ok([2; 32]))
    );
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            2,
            RaftAppRequest::Commit {
                request: request.clone(),
            },
        ),
        RaftAppResponse::Commit(Ok(_))
    ));
    let head = runtime.block_on(state.region_view(&identity)).unwrap();
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            3,
            RaftAppRequest::FreezeGeneration {
                expected_writer_epoch: 1,
                identity: identity.clone(),
                expected_head_lsn: 1,
                expected_head_commit_digest: head.commit_digest,
                new_generation: 2,
            },
        ),
        RaftAppResponse::GenerationFrozen(Ok(_))
    ));
    let (decision_id, decide) = decide_checkpoint_request(
        identity.clone(),
        head.catalog.sealed.decision_id,
        2,
        1,
        head.commit_digest,
        [4; 32],
    );
    let (_conflicting_id, conflicting_decide) = decide_checkpoint_request(
        identity.clone(),
        head.catalog.sealed.decision_id,
        2,
        1,
        head.commit_digest,
        [5; 32],
    );
    let mut same_id_different_bytes = conflicting_decide.clone();
    let RaftAppRequest::DecideCheckpoint {
        decision_id: conflicting_request_id,
        ..
    } = &mut same_id_different_bytes
    else {
        unreachable!()
    };
    *conflicting_request_id = decision_id;

    assert_eq!(
        apply_response(&runtime, &mut state, 4, decide.clone()),
        RaftAppResponse::Decision(Ok(decision_id))
    );
    assert_eq!(
        apply_response(&runtime, &mut state, 5, decide),
        RaftAppResponse::Decision(Ok(decision_id))
    );
    assert!(matches!(
        apply_response(&runtime, &mut state, 6, same_id_different_bytes),
        RaftAppResponse::Decision(Err(RpcError::Rejected(_)))
    ));
    assert!(matches!(
        apply_response(&runtime, &mut state, 7, conflicting_decide),
        RaftAppResponse::Decision(Err(RpcError::Rejected(_)))
    ));
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            8,
            RaftAppRequest::ConfirmPublished {
                identity: identity.clone(),
                decision_id: [7; 32],
            },
        ),
        RaftAppResponse::Published(Err(RpcError::Rejected(_)))
    ));
    for index in [9, 10] {
        assert_eq!(
            apply_response(
                &runtime,
                &mut state,
                index,
                RaftAppRequest::ConfirmPublished {
                    identity: identity.clone(),
                    decision_id,
                },
            ),
            RaftAppResponse::Published(Ok(decision_id))
        );
    }
    assert_eq!(
        apply_response(
            &runtime,
            &mut state,
            11,
            RaftAppRequest::ConfirmPublished {
                identity: identity.clone(),
                decision_id,
            },
        ),
        RaftAppResponse::Published(Ok(decision_id))
    );
    runtime.block_on(wait_for_gc(&state));
    drop(state);
    let _ = std::fs::remove_file(path);
}

#[test]
fn frozen_checkpoint_allows_active_commits_and_confirms_without_moving_head() {
    let path = test_path("frozen-checkpoint-pipeline");
    let first = request(record(0, 1, 1));
    let second = request(record(1, 2, 1));
    let third = request(record(2, 2, 2));
    let RaftCommandV1::CommitWal(first_record) = RaftCommandV1::decode(&first.command).unwrap();
    let first_record = *first_record;
    let identity = first_record.identity.clone();
    let first_digest = first_record.digest().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            1,
            initialize_base_request(identity.clone(), [8; 32], 512, 1),
        ),
        RaftAppResponse::Base(Ok(_))
    ));
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            2,
            RaftAppRequest::Commit {
                request: first.clone(),
            },
        ),
        RaftAppResponse::Commit(Ok(_))
    ));
    let frozen = match apply_response(
        &runtime,
        &mut state,
        3,
        RaftAppRequest::FreezeGeneration {
            expected_writer_epoch: 1,
            identity: identity.clone(),
            expected_head_lsn: 1,
            expected_head_commit_digest: first_digest,
            new_generation: 2,
        },
    ) {
        RaftAppResponse::GenerationFrozen(Ok(frozen)) => frozen,
        response => panic!("unexpected freeze response: {response:?}"),
    };
    assert_eq!((frozen.start_lsn, frozen.end_lsn), (0, 1));
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            4,
            RaftAppRequest::Commit {
                request: second.clone(),
            },
        ),
        RaftAppResponse::Commit(Ok(_))
    ));

    let view = runtime.block_on(state.region_view(&identity)).unwrap();
    let (decision_id, decide) = decide_checkpoint_request(
        identity.clone(),
        view.catalog.sealed.decision_id,
        2,
        frozen.end_lsn,
        frozen.end_commit_digest,
        [9; 32],
    );
    assert!(matches!(
        apply_response(&runtime, &mut state, 5, decide),
        RaftAppResponse::Decision(Ok(id)) if id == decision_id
    ));
    // A pending decision binds the immutable frozen generation, not the
    // active writer head, so new commits must remain available.
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            6,
            RaftAppRequest::Commit {
                request: third.clone(),
            },
        ),
        RaftAppResponse::Commit(Ok(_))
    ));
    let before_confirm = runtime.block_on(state.region_view(&identity)).unwrap();
    assert_eq!(before_confirm.commit_lsn, 3);
    assert_eq!(before_confirm.generation_start_lsn, 1);
    assert_eq!(before_confirm.frozen_generation, Some(frozen.clone()));

    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            7,
            RaftAppRequest::ConfirmPublished {
                identity: identity.clone(),
                decision_id,
            },
        ),
        RaftAppResponse::Published(Ok(id)) if id == decision_id
    ));
    let after_confirm = runtime.block_on(state.region_view(&identity)).unwrap();
    assert_eq!((after_confirm.base_lsn, after_confirm.archived_lsn), (1, 1));
    assert_eq!(after_confirm.commit_lsn, 3);
    assert_eq!(after_confirm.wal_generation, 2);
    assert_eq!(after_confirm.generation_start_lsn, 1);
    assert!(after_confirm.frozen_generation.is_none());
    assert_eq!(after_confirm.catalog.sealed.decision_id, decision_id);
    assert!(after_confirm.catalog.pending_decision.is_none());
    runtime.block_on(wait_for_gc(&state));
    let tail = runtime
        .block_on(state.records_page(&identity, 1, 10, 1024 * 1024))
        .unwrap();
    assert_eq!(tail.commands, vec![second.command, third.command]);
    runtime.block_on(state.build_snapshot()).unwrap();
    drop(state);
    let reopened =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap();
    let reopened_view = runtime.block_on(reopened.region_view(&identity)).unwrap();
    assert_eq!(reopened_view, after_confirm);
    drop(reopened);
    let _ = std::fs::remove_file(path);
}

#[test]
fn active_commit_continues_while_frozen_checkpoint_is_pending() {
    let path = test_path("checkpoint-pending-allows-active-commit");
    let first = request(record(0, 1, 1));
    let second = request(record(1, 2, 1));
    let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&first.command).unwrap();
    let identity = record.identity;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            1,
            initialize_base_request(identity.clone(), [2; 32], 512, 1),
        ),
        RaftAppResponse::Base(Ok(_))
    ));
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            2,
            RaftAppRequest::Commit {
                request: first.clone(),
            },
        ),
        RaftAppResponse::Commit(Ok(_))
    ));
    let view = runtime.block_on(state.region_view(&identity)).unwrap();
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            3,
            RaftAppRequest::FreezeGeneration {
                expected_writer_epoch: 1,
                identity: identity.clone(),
                expected_head_lsn: view.commit_lsn,
                expected_head_commit_digest: view.commit_digest,
                new_generation: 2,
            },
        ),
        RaftAppResponse::GenerationFrozen(Ok(_))
    ));
    let (decision_id, decide) = decide_checkpoint_request(
        identity.clone(),
        view.catalog.sealed.decision_id,
        2,
        view.commit_lsn,
        view.commit_digest,
        [4; 32],
    );
    assert_eq!(
        apply_response(&runtime, &mut state, 4, decide),
        RaftAppResponse::Decision(Ok(decision_id))
    );
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            5,
            RaftAppRequest::Commit {
                request: second.clone(),
            },
        ),
        RaftAppResponse::Commit(Ok(_))
    ));
    assert_eq!(
        runtime
            .block_on(state.region_view(&identity))
            .unwrap()
            .commit_lsn,
        2
    );
    assert_eq!(
        apply_response(
            &runtime,
            &mut state,
            6,
            RaftAppRequest::ConfirmPublished {
                identity: identity.clone(),
                decision_id,
            },
        ),
        RaftAppResponse::Published(Ok(decision_id))
    );
    assert_eq!(
        runtime
            .block_on(state.region_view(&identity))
            .unwrap()
            .commit_lsn,
        2
    );
    drop(state);
    let _ = std::fs::remove_file(path);
}

#[test]
fn snapshot_and_restart_preserve_independent_pending_and_sealed_catalogs() {
    let source_path = test_path("catalog-transitions-source");
    let destination_path = test_path("catalog-transitions-destination");
    let mut record_a = record(0, 1, 1);
    record_a.identity.db_id = "pending-db".to_string();
    let identity_a = record_a.identity.clone();
    let request_a = request(record_a);
    let mut record_b = record(0, 1, 1);
    record_b.identity.db_id = "published-db".to_string();
    record_b.identity.timeline_id = "published".to_string();
    record_b.identity.placement_epoch = identity_a.placement_epoch.saturating_add(5);
    let identity_b = record_b.identity.clone();
    let request_b = request(record_b);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut source = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&source_path).unwrap()),
        1,
        GroupState::region(identity_a.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(source.apply(vec![
            entry(
                1,
                initialize_base_request(identity_a.clone(), [0xa1; 32], 512, 1),
            ),
            entry(
                2,
                initialize_base_request(identity_b.clone(), [0xb1; 32], 512, 1),
            ),
            entry(3, RaftAppRequest::Commit { request: request_a }),
            entry(4, RaftAppRequest::Commit { request: request_b }),
        ]))
        .unwrap();
    let mut stale_identity_a = identity_a.clone();
    stale_identity_a.placement_epoch = identity_a.placement_epoch.saturating_add(1);
    assert_eq!(
        runtime.block_on(source.region_view(&stale_identity_a)),
        Err(RpcError::StalePlacement {
            current_epoch: identity_a.placement_epoch,
        })
    );
    let mut stale_record_a = record(1, 2, 2);
    stale_record_a.identity = stale_identity_a;
    assert_eq!(
        apply_response(
            &runtime,
            &mut source,
            5,
            RaftAppRequest::Commit {
                request: request(stale_record_a),
            },
        ),
        RaftAppResponse::Commit(Err(RpcError::StalePlacement {
            current_epoch: identity_a.placement_epoch,
        }))
    );
    assert_eq!(
        runtime
            .block_on(source.region_view(&identity_b))
            .unwrap()
            .commit_lsn,
        1
    );
    let view_a = runtime.block_on(source.region_view(&identity_a)).unwrap();
    let view_b = runtime.block_on(source.region_view(&identity_b)).unwrap();
    let digest_a = view_a.commit_digest;
    let digest_b = view_b.commit_digest;
    let (decision_a, decide_a) = decide_checkpoint_request(
        identity_a.clone(),
        view_a.catalog.sealed.decision_id,
        2,
        1,
        digest_a,
        [0xa3; 32],
    );
    let (decision_b, decide_b) = decide_checkpoint_request(
        identity_b.clone(),
        view_b.catalog.sealed.decision_id,
        2,
        1,
        digest_b,
        [0xb3; 32],
    );
    runtime
        .block_on(source.apply(vec![
            entry(
                6,
                RaftAppRequest::FreezeGeneration {
                    expected_writer_epoch: 1,
                    identity: identity_a.clone(),
                    expected_head_lsn: 1,
                    expected_head_commit_digest: digest_a,
                    new_generation: 2,
                },
            ),
            entry(
                7,
                RaftAppRequest::FreezeGeneration {
                    expected_writer_epoch: 1,
                    identity: identity_b.clone(),
                    expected_head_lsn: 1,
                    expected_head_commit_digest: digest_b,
                    new_generation: 2,
                },
            ),
            entry(8, decide_a),
            entry(9, decide_b),
            entry(
                10,
                RaftAppRequest::ConfirmPublished {
                    identity: identity_b.clone(),
                    decision_id: decision_b,
                },
            ),
        ]))
        .unwrap();

    let assert_transitions = |state: &PersistentStateMachine| {
        let view_a = runtime.block_on(state.region_view(&identity_a)).unwrap();
        let view_b = runtime.block_on(state.region_view(&identity_b)).unwrap();
        assert_eq!(
            view_a
                .catalog
                .pending_decision
                .as_ref()
                .map(|decision| decision.decision_id),
            Some(decision_a)
        );
        assert!(view_b.catalog.pending_decision.is_none());
        assert_eq!(view_b.catalog.sealed.decision_id, decision_b);
    };
    assert_transitions(&source);
    let snapshot = runtime.block_on(source.build_snapshot()).unwrap();
    drop(source);

    let reopened =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&source_path).unwrap()), 1)
            .unwrap();
    assert_transitions(&reopened);
    drop(reopened);

    let mut destination = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&destination_path).unwrap()),
        2,
        GroupState::region(identity_a.clone(), &[]).unwrap(),
    )
    .unwrap();
    let meta = snapshot.meta.clone();
    runtime
        .block_on(destination.install_snapshot(&meta, snapshot.snapshot))
        .unwrap();
    assert_transitions(&destination);
    drop(destination);
    let _ = std::fs::remove_file(source_path);
    let _ = std::fs::remove_file(destination_path);
}

#[test]
fn corrupt_state_stops_the_failing_entry_without_undoing_prior_entries() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    for corruption in ["head", "receipt", "catalog"] {
        let path = test_path(corruption);
        let request_a = request(record(0, 1, 1));
        let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&request_a.command).unwrap();
        let identity_a = record.identity;
        let mut identity_b = identity_a.clone();
        identity_b.db_id = format!("uncommitted-{corruption}");
        identity_b.timeline_id = "other".to_string();
        let mut state = PersistentStateMachine::create(
            Arc::new(LocalStore::open(&path).unwrap()),
            1,
            GroupState::region(identity_a.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(state.apply(vec![entry(
                1,
                initialize_base_request(identity_a.clone(), [2; 32], 512, 1),
            )]))
            .unwrap();
        if corruption != "head" {
            runtime
                .block_on(state.apply(vec![entry(
                    2,
                    RaftAppRequest::Commit {
                        request: request_a.clone(),
                    },
                )]))
                .unwrap();
        }
        let before = runtime.block_on(state.last_applied_index());
        let catalog_decide = if corruption == "catalog" {
            let view = runtime.block_on(state.region_view(&identity_a)).unwrap();
            Some(
                decide_checkpoint_request(
                    identity_a.clone(),
                    view.catalog.sealed.decision_id,
                    2,
                    1,
                    view.commit_digest,
                    [4; 32],
                )
                .1,
            )
        } else {
            None
        };
        let stream = StreamKeyV1::from(&identity_a);
        match corruption {
            "head" => {
                corrupt_table_value(&state, DB_HEAD_TABLE, &encode_stream_key(&stream).unwrap())
            }
            "receipt" => corrupt_table_value(
                &state,
                REGION_RECEIPT_TABLE,
                &stream_record_key(&stream, 1).unwrap(),
            ),
            "catalog" => corrupt_table_value(
                &state,
                DB_CATALOG_TABLE,
                &encode_stream_key(&stream).unwrap(),
            ),
            _ => unreachable!(),
        }
        let failing_request = match corruption {
            "head" => RaftAppRequest::Commit {
                request: request_a.clone(),
            },
            "receipt" => RaftAppRequest::Commit {
                request: request_a.clone(),
            },
            "catalog" => catalog_decide.unwrap(),
            _ => unreachable!(),
        };
        let result = runtime.block_on(state.apply(vec![
            entry(
                before + 1,
                initialize_base_request(identity_b.clone(), [6; 32], 512, 1),
            ),
            entry(before + 2, failing_request),
        ]));
        assert!(result.is_err(), "{corruption} corruption must stop apply");
        assert_eq!(runtime.block_on(state.last_applied_index()), before + 1);
        assert_eq!(
            runtime
                .block_on(state.region_view(&identity_b))
                .unwrap()
                .commit_lsn,
            0
        );
        drop(state);
        let _ = std::fs::remove_file(path);
    }
}

#[test]
fn reopen_discards_uncheckpointed_gc_edits() {
    let path = test_path("gc-restart-resume");
    let identity = record(0, 1, 1).identity;
    let stream_key = encode_stream_key(&StreamKeyV1::from(&identity)).unwrap();
    {
        let database = Arc::new(LocalStore::open(&path).unwrap());
        let state = PersistentStateMachine::create(
            database,
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        drop(state);
    }
    {
        let database = LocalStore::open(&path).unwrap();
        let mut transaction = database.begin_write().unwrap();
        transaction.set_durability(Durability::Immediate).unwrap();
        transaction
            .open_table(DB_RECORD_GC_TABLE)
            .unwrap()
            .insert(stream_key.as_slice(), 1)
            .unwrap();
        // Startup validation must not scan retained WAL. Snapshot build or
        // install will still reject this deliberately malformed row.
        transaction
            .open_table(REGION_RECORD_TABLE)
            .unwrap()
            .insert([0xff].as_slice(), [0xee].as_slice())
            .unwrap();
        transaction.commit().unwrap();
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let state =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap();
    assert_eq!(state.snapshot_index.load(Ordering::Relaxed), 0);
    assert!(runtime.block_on(state.current_snapshot.read()).is_some());
    runtime.block_on(wait_for_gc(&state));
    assert!(state.next_gc_marker(DB_RECORD_GC_TABLE).unwrap().is_none());
    drop(state);
    let _ = std::fs::remove_file(path);
}

#[test]
fn dropping_last_state_machine_joins_gc_before_immediate_reopen() {
    let path = test_path("gc-lifecycle");
    let identity = record(0, 1, 1).identity;
    let stream = StreamKeyV1::from(&identity);
    let stream_key = encode_stream_key(&stream).unwrap();
    let state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity, &[]).unwrap(),
    )
    .unwrap();
    {
        let mut transaction = state.database.begin_write().unwrap();
        transaction.set_durability(Durability::None).unwrap();
        {
            let _pin = state.database.files.pin();
            let mut files = state.database.files.batch();
            let reference = files.append(&[0x5a; 64]).unwrap();
            let mut records = transaction.open_table(REGION_RECORD_TABLE).unwrap();
            for lsn in 1..=4096_u64 {
                let key = stream_record_key(&stream, lsn).unwrap();
                records
                    .insert(key.as_slice(), reference.as_slice())
                    .unwrap();
            }
        }
        transaction
            .open_table(DB_RECORD_GC_TABLE)
            .unwrap()
            .insert(stream_key.as_slice(), 4096)
            .unwrap();
        transaction.commit().unwrap();
    }
    state.schedule_gc();
    drop(state);

    // Drop must synchronously cancel/join the worker and release its Arc
    // to redb. Reopen is immediate: no sleeps or retry loop are allowed.
    let state =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(wait_for_gc(&state));
    drop(state);
    let reopened =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap();
    drop(reopened);
    let _ = std::fs::remove_file(path);
}

#[test]
fn checkpoint_metadata_mismatch_is_rejected_on_restart() {
    let path = test_path("checkpoint-mismatch");
    let identity = record(0, 1, 1).identity;
    let database = Arc::new(LocalStore::open(&path).unwrap());
    let state = PersistentStateMachine::create(
        database.clone(),
        1,
        GroupState::region(identity, &[]).unwrap(),
    )
    .unwrap();
    let bytes = database.read_checkpoint().unwrap().unwrap();
    let mut stored: StoredSnapshot = bincode::deserialize(&bytes).unwrap();
    stored.meta.snapshot_id = "incorrect metadata".into();
    database
        .publish_checkpoint(None, &bincode::serialize(&stored).unwrap())
        .unwrap();
    drop(state);
    drop(database);
    let error =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap_err();
    assert!(error.contains("meta digest mismatch"), "{error}");
    std::fs::remove_file(path).unwrap();
}

#[test]
fn maximum_stream_keys_round_trip_and_keep_record_ranges_isolated() {
    let stream = StreamKeyV1 {
        tenant_id: "t".repeat(255),
        db_id: "d".repeat(255),
        timeline_id: "l".repeat(255),
    };
    let encoded = encode_stream_key(&stream).unwrap();
    assert!(encoded.len() <= 1024);
    assert_eq!(decode_stream_key(&encoded).unwrap(), stream);
    let (first, last) = stream_key_range(&stream, 1, u64::MAX).unwrap();
    assert_eq!(record_key_lsn(&stream, &first).unwrap(), 1);
    assert_eq!(record_key_lsn(&stream, &last).unwrap(), u64::MAX);

    let mut other = stream.clone();
    other.timeline_id.replace_range(..1, "x");
    let other_key = stream_record_key(&other, 1).unwrap();
    assert!(other_key < first || other_key > last);
    assert!(decode_stream_key(&encoded[..encoded.len() - 1]).is_err());
}
#[test]
fn archive_pending_survives_raft_snapshot_and_confirm_keeps_base_behind_head() {
    use crate::formats::journal;
    let path = test_path("journal-snapshot");
    let target_path = test_path("journal-snapshot-target");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let first = request(record(0, 1, 1));
    let identity = request_identity_for_test(&first);
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(state.apply(vec![
            entry(
                1,
                initialize_base_request(identity.clone(), [1; 32], 512, 1),
            ),
            entry(
                2,
                RaftAppRequest::Commit {
                    request: first.clone(),
                },
            ),
            entry(3, RaftAppRequest::Commit { request: first }),
        ]))
        .unwrap();
    let batch = runtime.block_on(state.journal_batch()).unwrap();
    assert_eq!(batch.events.len(), 2); // Duplicate Raft application does not duplicate the logical event.
    let namespace = journal::Namespace {
        cluster_id: "test".into(),
        region_id: identity.storage_shard_id,
        incarnation: identity.shard_incarnation,
    };
    let segment = journal::build_segment(&namespace, [0; 32], &batch.events).unwrap();
    let (range, last, watermarks) = journal::summarize(&batch.events, 1, [0; 32]).unwrap();
    let hash = crate::model::objects::digest(&segment);
    let commit = journal::ArchiveCommit {
        namespace: namespace.clone(),
        revision: 1,
        previous_commit_digest: [0; 32],
        previous_segment_digest: [0; 32],
        first_seq: 1,
        last_seq: 2,
        first_previous_event_digest: [0; 32],
        last_event_digest: last,
        event_range_digest: range,
        stream_summary_digest: journal::summary_digest(&watermarks),
        segment: crate::model::objects::ObjectRef {
            key: namespace.segment_key(1, 2, hash).unwrap(),
            size: segment.len() as u64,
            digest: hash,
        },
    };
    let bytes = commit.encode().unwrap();
    let response = runtime
        .block_on(state.apply(vec![entry(
            4,
            RaftAppRequest::DecideArchive {
                commit_bytes: bytes.clone(),
            },
        )]))
        .unwrap();
    assert!(matches!(
        decode_response(&response[0]).unwrap(),
        RaftAppResponse::ArchiveDecision(Ok(_))
    ));
    let mut competing = commit.clone();
    competing.stream_summary_digest = [9; 32];
    let response = runtime
        .block_on(state.apply(vec![entry(
            5,
            RaftAppRequest::DecideArchive {
                commit_bytes: competing.encode().unwrap(),
            },
        )]))
        .unwrap();
    assert!(matches!(
        decode_response(&response[0]).unwrap(),
        RaftAppResponse::ArchiveDecision(Err(_))
    ));
    let second = request(record(1, 1, 1));
    runtime
        .block_on(state.apply(vec![
                entry(
                    6,
                    RaftAppRequest::RotateWalSession {
                    expected_writer_epoch: 1,
                        identity: identity.clone(),
                        expected_head_lsn: 1,
                        expected_head_commit_digest: journal::RegionEvent::decode(
                            &batch.events[1],
                        )
                        .unwrap()
                        .payload
                        .position()
                        .unwrap()
                        .1,
                    },
                ),
                entry(7, RaftAppRequest::Commit { request: second }),
            ]))
        .unwrap();
    let snapshot = runtime.block_on(state.build_snapshot()).unwrap();
    let meta = snapshot.meta.clone();
    let mut target = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&target_path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(target.install_snapshot(&meta, snapshot.snapshot))
        .unwrap();
    assert_eq!(
        runtime
            .block_on(target.journal_batch())
            .unwrap()
            .state
            .pending
            .unwrap()
            .bytes,
        bytes
    );
    let decision = crate::model::objects::digest(&bytes);
    let response = runtime
        .block_on(target.apply(vec![entry(
            8,
            RaftAppRequest::ConfirmArchiveCommit {
                decision_digest: [9; 32],
            },
        )]))
        .unwrap();
    assert!(matches!(
        decode_response(&response[0]).unwrap(),
        RaftAppResponse::ArchiveConfirmed(Err(_))
    ));
    runtime
        .block_on(target.apply(vec![
            entry(
                9,
                RaftAppRequest::ConfirmArchiveCommit {
                    decision_digest: decision,
                },
            ),
            entry(
                10,
                RaftAppRequest::ConfirmArchiveCommit {
                    decision_digest: decision,
                },
            ),
        ]))
        .unwrap();
    let view = runtime.block_on(target.region_view(&identity)).unwrap();
    assert_eq!(
        (view.base_lsn, view.archived_lsn, view.commit_lsn),
        (0, 1, 2)
    );
    assert_eq!(
        runtime
            .block_on(target.journal_batch())
            .unwrap()
            .events
            .len(),
        2
    );
    let response = runtime
        .block_on(target.apply(vec![entry(
            11,
            RaftAppRequest::FreezeGeneration {
                expected_writer_epoch: 1,
                identity: identity.clone(),
                expected_head_lsn: view.commit_lsn,
                expected_head_commit_digest: view.commit_digest,
                new_generation: 2,
            },
        )]))
        .unwrap();
    assert!(matches!(
        decode_response(&response[0]).unwrap(),
        RaftAppResponse::GenerationFrozen(Err(_))
    ));
    runtime.block_on(target.build_snapshot()).unwrap();
    drop(target);
    drop(state);
    let target =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&target_path).unwrap()), 1)
            .unwrap();
    let batch = runtime.block_on(target.journal_batch()).unwrap();
    assert_eq!(batch.state.archive_revision, 1);
    assert!(batch.state.pending.is_none());
    let mut target = target;
    let snapshot = runtime.block_on(target.build_snapshot()).unwrap();
    let restored_path = test_path("archive-summary-snapshot-restored");
    let mut restored = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&restored_path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(restored.install_snapshot(&snapshot.meta, snapshot.snapshot))
        .unwrap();
    let plan = runtime
        .block_on(restored.page_read_plan(&identity, &[1], 0, 1))
        .unwrap();
    let mut cursor = plan.archive_cursor.unwrap();
    let expected = journal::segment_extents(
        &commit,
        &journal::decode_segment(&segment, &commit).unwrap(),
    );
    assert_eq!(
        cursor.next_batch().unwrap(),
        expected.unwrap().into_values().collect::<Vec<_>>()
    );
    drop(cursor);
    drop(restored);
    drop(target);
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(target_path);
    let _ = std::fs::remove_file(restored_path);
}

fn request_identity_for_test(request: &AppendCommitRequest) -> WalIdentityV1 {
    let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&request.command).unwrap();
    record.identity.clone()
}
fn journal_archive_command(batch: &JournalBatch) -> Vec<u8> {
    let event = RegionEvent::decode(&batch.events[0]).unwrap();
    let id = event.payload.identity().unwrap();
    let ns = journal::Namespace {
        cluster_id: "prune-tests".into(),
        region_id: id.storage_shard_id,
        incarnation: id.shard_incarnation,
    };
    let segment = journal::build_segment(&ns, batch.state.segment_digest, &batch.events).unwrap();
    let hash = crate::model::objects::digest(&segment);
    let first = batch.state.archived_seq + 1;
    let last = first + batch.events.len() as u64 - 1;
    let (range, last_event, watermarks) =
        journal::summarize(&batch.events, first, batch.state.archived_event_digest).unwrap();
    ArchiveCommit {
        namespace: ns.clone(),
        revision: batch.state.archive_revision + 1,
        previous_commit_digest: batch.state.archive_commit_digest,
        previous_segment_digest: batch.state.segment_digest,
        first_seq: first,
        last_seq: last,
        first_previous_event_digest: batch.state.archived_event_digest,
        last_event_digest: last_event,
        event_range_digest: range,
        stream_summary_digest: journal::summary_digest(&watermarks),
        segment: crate::model::objects::ObjectRef {
            key: ns.segment_key(first, last, hash).unwrap(),
            size: segment.len() as u64,
            digest: hash,
        },
    }
    .encode()
    .unwrap()
}

#[test]
fn confirmed_journal_pruning_preserves_live_tail_and_replays_an_older_snapshot() {
    let path = test_path("journal-prune-source");
    let target_path = test_path("journal-prune-old-snapshot");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let first = request(record(0, 1, 1));
    let identity = request_identity_for_test(&first);
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    state.gc.signals.cancelled.store(true, Ordering::Release);
    runtime
        .block_on(state.apply(vec![
            entry(
                1,
                initialize_base_request(identity.clone(), [1; 32], 512, 1),
            ),
            entry(
                2,
                RaftAppRequest::Commit {
                    request: first.clone(),
                },
            ),
        ]))
        .unwrap();
    let old_snapshot = runtime.block_on(state.build_snapshot()).unwrap();
    let old_meta = old_snapshot.meta.clone();
    let batch = runtime.block_on(state.journal_batch()).unwrap();
    let bytes = journal_archive_command(&batch);
    let decision = crate::model::objects::digest(&bytes);
    let second = request(record(1, 1, 2));
    let replay = vec![
        entry(
            3,
            RaftAppRequest::DecideArchive {
                commit_bytes: bytes.clone(),
            },
        ),
        entry(
            4,
            RaftAppRequest::Commit {
                request: second.clone(),
            },
        ),
        entry(
            5,
            RaftAppRequest::ConfirmArchiveCommit {
                decision_digest: decision,
            },
        ),
    ];
    let responses = runtime.block_on(state.apply(replay.clone())).unwrap();
    assert!(matches!(
        decode_response(&responses[2]).unwrap(),
        RaftAppResponse::ArchiveConfirmed(Ok(_))
    ));
    let pending = runtime.block_on(state.journal_batch()).unwrap();
    assert_eq!(pending.events.len(), 1);
    assert_eq!(pending.state.archived_seq, 2);
    assert_eq!(
        pending.state.unarchived_bytes,
        pending.events[0].len() as u64
    );
    let before = state.journal_local_bytes().unwrap();
    assert!(before > pending.state.unarchived_bytes);
    assert!(PersistentStateMachine::prune_journal_batch_on(&state.database, 1, 1).unwrap());
    let partial = state.journal_local_bytes().unwrap();
    assert!(partial < before && partial > pending.state.unarchived_bytes);
    // Snapshot omits the adopted prefix even while its physical deletion is incomplete.
    let compact = runtime.block_on(state.build_snapshot()).unwrap();
    let payload = decode_snapshot_payload(compact.snapshot.get_ref()).unwrap();
    assert_eq!(payload.journal.len(), 1);
    assert_eq!(
        RegionEvent::decode(&payload.journal[0].1)
            .unwrap()
            .region_seq,
        3
    );
    drop(state);
    let state =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap();
    runtime.block_on(wait_for_gc(&state));
    assert_eq!(
        state.journal_local_bytes().unwrap(),
        pending.state.unarchived_bytes
    );
    assert_eq!(
        runtime.block_on(state.journal_batch()).unwrap().events,
        pending.events
    );
    assert!(
        matches!(runtime.block_on(state.read_page(&identity,1,0,2)).unwrap(),PageLookup::Found { page,source_lsn:2 } if page==vec![2;512])
    );
    assert!(matches!(
        runtime
            .block_on(state.commit_status(&first, &request_identity_for_test(&first), 1))
            .unwrap(),
        CommitStatus::Committed(_)
    ));
    // Ordinary Raft recovery may start from an older snapshot and replay Decide/Confirm.
    let mut target = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&target_path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(target.install_snapshot(&old_meta, old_snapshot.snapshot))
        .unwrap();
    runtime.block_on(target.apply(replay)).unwrap();
    runtime.block_on(wait_for_gc(&target));
    assert_eq!(
        runtime.block_on(target.journal_batch()).unwrap().events,
        pending.events
    );
    assert_eq!(
        target.journal_local_bytes().unwrap(),
        pending.state.unarchived_bytes
    );
    let next = journal_archive_command(&pending);
    let hash = crate::model::objects::digest(&next);
    runtime
        .block_on(target.apply(vec![
            entry(6, RaftAppRequest::DecideArchive { commit_bytes: next }),
            entry(
                7,
                RaftAppRequest::ConfirmArchiveCommit {
                    decision_digest: hash,
                },
            ),
        ]))
        .unwrap();
    runtime.block_on(wait_for_gc(&target));
    assert_eq!(target.journal_local_bytes().unwrap(), 0);
    let status = runtime.block_on(target.journal_state()).unwrap();
    assert_eq!(status.unarchived_bytes, 0);
    assert_eq!(status.archive_revision, 2);
    let snapshot = runtime.block_on(target.build_snapshot()).unwrap();
    let meta = snapshot.meta.clone();
    // Installing an empty suffix must reset node-local byte accounting as well.
    runtime
        .block_on(target.install_snapshot(&meta, snapshot.snapshot))
        .unwrap();
    assert_eq!(target.journal_local_bytes().unwrap(), 0);
    assert!(runtime
        .block_on(target.journal_batch())
        .unwrap()
        .events
        .is_empty());
    drop(target);
    drop(state);
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(target_path);
}

#[test]
fn record_gc_does_not_apply_a_marker_captured_before_snapshot_installation() {
    let path = test_path("stale-record-gc");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let first = request(record(0, 1, 1));
    let identity = request_identity_for_test(&first);
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    state.gc.signals.cancelled.store(true, Ordering::Release);
    runtime
        .block_on(state.apply(vec![
            entry(
                1,
                initialize_base_request(identity.clone(), [1; 32], 512, 1),
            ),
            entry(
                2,
                RaftAppRequest::Commit {
                    request: first.clone(),
                },
            ),
        ]))
        .unwrap();
    let old = runtime.block_on(state.build_snapshot()).unwrap();
    let second = request(record(1, 1, 2));
    let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&second.command).unwrap();
    runtime
        .block_on(state.apply(vec![
            entry(3, RaftAppRequest::Commit { request: second }),
            entry(
                4,
                RaftAppRequest::RotateWalSession {
                    expected_writer_epoch: 1,
                    identity: identity.clone(),
                    expected_head_lsn: 2,
                    expected_head_commit_digest: record.digest().unwrap(),
                },
            ),
        ]))
        .unwrap();
    let batch = runtime.block_on(state.journal_batch()).unwrap();
    let bytes = journal_archive_command(&batch);
    let hash = crate::model::objects::digest(&bytes);
    runtime
        .block_on(state.apply(vec![
            entry(
                5,
                RaftAppRequest::DecideArchive {
                    commit_bytes: bytes,
                },
            ),
            entry(
                6,
                RaftAppRequest::ConfirmArchiveCommit {
                    decision_digest: hash,
                },
            ),
        ]))
        .unwrap();
    let stale = PersistentStateMachine::next_gc_marker_on(&state.database, DB_RECORD_GC_TABLE)
        .unwrap()
        .unwrap();
    assert_eq!(stale.2, 2);
    runtime
        .block_on(state.install_snapshot(&old.meta, old.snapshot))
        .unwrap();
    assert!(PersistentStateMachine::gc_record_batch_on(
        &state.database,
        stale,
        256,
        4 * 1024 * 1024
    )
    .unwrap());
    assert_eq!(
        runtime
            .block_on(state.storage_stats(&identity))
            .unwrap()
            .retained_records,
        1
    );
    assert!(matches!(
        runtime
            .block_on(state.read_page(&identity, 1, 0, 1))
            .unwrap(),
        PageLookup::Found { source_lsn: 1, .. }
    ));
    assert!(matches!(
        runtime
            .block_on(state.commit_status(&first, &request_identity_for_test(&first), 1))
            .unwrap(),
        CommitStatus::Committed(_)
    ));
    drop(state);
    let _ = std::fs::remove_file(path);
}

#[test]
fn journal_backlog_rejection_does_not_publish_any_part_of_a_commit() {
    let path = test_path("journal-backlog-admission");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let first = request(record(0, 1, 1));
    let identity = request_identity_for_test(&first);
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(state.apply(vec![
            entry(
                1,
                initialize_base_request(identity.clone(), [1; 32], 512, 1),
            ),
            entry(2, RaftAppRequest::Commit { request: first }),
        ]))
        .unwrap();
    let before = runtime.block_on(state.region_view(&identity)).unwrap();
    let journal_before = runtime.block_on(state.journal_state()).unwrap();
    // Inject admission pressure without allocating 128 MiB of irrelevant test payload.
    runtime.block_on(async {
        let mut guard = state.state.write().await;
        let GroupState::Region(region) = &mut guard.group else {
            unreachable!()
        };
        region.journal.unarchived_bytes = journal::MAX_UNARCHIVED_JOURNAL_BYTES;
    });
    let rejected = request(record(1, 1, 2));
    let response = runtime
        .block_on(state.apply(vec![entry(
            3,
            RaftAppRequest::Commit {
                request: rejected.clone(),
            },
        )]))
        .unwrap();
    assert!(matches!(
        decode_response(&response[0]).unwrap(),
        RaftAppResponse::Commit(Err(RpcError::ArchiveBackpressure { .. }))
    ));
    let after = runtime.block_on(state.region_view(&identity)).unwrap();
    assert_eq!(after.commit_lsn, before.commit_lsn);
    assert_eq!(after.commit_digest, before.commit_digest);
    let journal_after = runtime.block_on(state.journal_state()).unwrap();
    assert_eq!(journal_after.region_seq, journal_before.region_seq);
    assert_eq!(journal_after.event_digest, journal_before.event_digest);
    assert!(matches!(
        runtime
            .block_on(state.commit_status(&rejected, &request_identity_for_test(&rejected), 1))
            .unwrap(),
        CommitStatus::Absent { .. }
    ));
    drop(state);
    let _ = std::fs::remove_file(path);
}

#[test]
#[ignore = "cumulative WAL workload over 128 MiB; run explicitly"]
fn journal_cumulative_archived_bytes_can_exceed_backlog_budget() {
    let path = test_path("journal-cumulative-bytes");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let template = crate::model::protocol::tests::record_with_page_size(0, 1, 1, 65536);
    let identity = template.identity.clone();
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(state.apply(vec![entry(
            1,
            initialize_base_request(identity.clone(), [1; 32], 65536, 1),
        )]))
        .unwrap();
    let mut index = 2u64;
    let mut lsn = 0;
    let mut head = [0; 32];
    let mut total = 0u64;
    for round in 0..33 {
        let mut entries = Vec::new();
        for _ in 0..64 {
            if lsn > 0 {
                entries.push(entry(
                    index,
                    RaftAppRequest::RotateWalSession {
                        expected_writer_epoch: 1,
                        identity: identity.clone(),
                        expected_head_lsn: lsn,
                        expected_head_commit_digest: head,
                    },
                ));
                index += 1;
            }
            let mut record = template.clone();
            record.previous_lsn = lsn;
            record.commit_lsn = lsn + 1;
            record.assign_request_identity().unwrap();
            head = record.digest().unwrap();
            let commit = request(record);
            total += commit.command.len() as u64;
            entries.push(entry(index, RaftAppRequest::Commit { request: commit }));
            index += 1;
            lsn += 1;
        }
        let responses = runtime.block_on(state.apply(entries)).unwrap();
        for response in responses {
            let response = decode_response(&response).unwrap();
            assert!(
                matches!(
                    response,
                    RaftAppResponse::Commit(Ok(_)) | RaftAppResponse::WalSessionRotated(Ok(_))
                ),
                "unexpected commit/rotation response: {response:?}"
            );
        }
        let batch = runtime.block_on(state.journal_batch()).unwrap();
        let bytes = journal_archive_command(&batch);
        let decision = crate::model::objects::digest(&bytes);
        runtime
            .block_on(state.apply(vec![
                entry(
                    index,
                    RaftAppRequest::DecideArchive {
                        commit_bytes: bytes,
                    },
                ),
                entry(
                    index + 1,
                    RaftAppRequest::ConfirmArchiveCommit {
                        decision_digest: decision,
                    },
                ),
            ]))
            .unwrap();
        index += 2;
        runtime.block_on(wait_for_gc(&state));
        assert_eq!(
            runtime
                .block_on(state.journal_state())
                .unwrap()
                .unarchived_bytes,
            0
        );
        assert_eq!(state.journal_local_bytes().unwrap(), 0);
        eprintln!(
            "journal round {}: cumulative WAL {} bytes, local Journal 0",
            round + 1,
            total
        );
    }
    assert!(total > journal::MAX_UNARCHIVED_JOURNAL_BYTES);
    let snapshot = runtime.block_on(state.build_snapshot()).unwrap();
    assert!(decode_snapshot_payload(snapshot.snapshot.get_ref())
        .unwrap()
        .journal
        .is_empty());
    drop(state);
    let state =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap();
    assert_eq!(
        runtime
            .block_on(state.journal_state())
            .unwrap()
            .unarchived_bytes,
        0
    );
    assert_eq!(state.journal_local_bytes().unwrap(), 0);
    assert_eq!(
        runtime
            .block_on(state.region_view(&identity))
            .unwrap()
            .commit_lsn,
        lsn
    );
    drop(state);
    let _ = std::fs::remove_file(path);
}

#[test]
fn client_receipt_snapshot_expiry_and_wal_atomicity() {
    use crate::model::request::*;
    let path = test_path("client-receipts");
    let target_path = test_path("client-receipts-snapshot");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut record = record(0, 1, 1);
    let identity = record.identity.clone();
    let now = now_micros().unwrap();
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    apply_response(
        &runtime,
        &mut state,
        1,
        initialize_base_request(identity.clone(), [1; 32], record.page_size, 1),
    );
    let token = RequestToken {
        id: new_key(now).unwrap(),
        digest: request_digest(b"write"),
    };
    record.client_request = Some(token.clone());
    record.commit_timestamp_micros = now;
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            2,
            RaftAppRequest::Commit {
                request: request(record)
            }
        ),
        RaftAppResponse::Commit(Ok(_))
    ));
    let receipt = runtime
        .block_on(state.check_request(&identity, &token, now))
        .unwrap()
        .unwrap();
    assert!(receipt.had_wal);
    assert_eq!(receipt.commit_lsn, 1);
    let zero = RequestToken {
        id: new_key(now).unwrap(),
        digest: request_digest(b"no WAL"),
    };
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            3,
            RaftAppRequest::CompleteRequest {
                identity: identity.clone(),
                token: zero.clone(),
                now,
                error: None
            }
        ),
        RaftAppResponse::ClientRequest(Ok(Some(_)))
    ));
    let snapshot = runtime.block_on(state.build_snapshot()).unwrap();
    let meta = snapshot.meta.clone();
    let mut target = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&target_path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(target.install_snapshot(&meta, snapshot.snapshot))
        .unwrap();
    assert_eq!(
        runtime
            .block_on(target.check_request(&identity, &token, now))
            .unwrap()
            .unwrap(),
        receipt
    );
    assert!(
        !runtime
            .block_on(target.check_request(&identity, &zero, now))
            .unwrap()
            .unwrap()
            .had_wal
    );
    let future = now + RETRY_WINDOW_MICROS + 1;
    assert!(matches!(
        apply_response(
            &runtime,
            &mut target,
            4,
            RaftAppRequest::ExpireRequests {
                identity: identity.clone(),
                cutoff: future
            }
        ),
        RaftAppResponse::ClientRequest(Ok(None))
    ));
    assert!(runtime
        .block_on(target.check_request(&identity, &token, future))
        .unwrap_err()
        .to_string()
        .contains("IdempotencyExpired"));
    let state_guard = runtime.block_on(target.state.read());
    let GroupState::Region(region) = &state_guard.group else {
        panic!()
    };
    assert_eq!(region.requests.count, 0);
    assert_eq!(region.requests.bytes, 0);
    drop(state_guard);
    runtime.block_on(target.build_snapshot()).unwrap();
    drop(target);
    drop(state);
    fs_remove_test(&path);
    fs_remove_test(&target_path);
}
fn fs_remove_test(path: &std::path::Path) {
    std::fs::remove_file(path).unwrap();
}

#[test]
fn snapshot_mvcc_view_stays_consistent_while_new_commits_are_applied() {
    let path = test_path("snapshot-mvcc");
    let first = request(record(0, 1, 1));
    let second = request(record(1, 1, 2));
    let RaftCommandV1::CommitWal(first_record) = RaftCommandV1::decode(&first.command).unwrap();
    let identity = first_record.identity;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let database = Arc::new(LocalStore::open(&path).unwrap());
    let mut machine = PersistentStateMachine::create(
        database,
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(machine.apply(vec![
            entry(
                1,
                initialize_base_request(identity.clone(), [8; 32], 512, 1),
            ),
            entry(
                2,
                RaftAppRequest::Commit {
                    request: first.clone(),
                },
            ),
        ]))
        .unwrap();
    let guard = runtime.block_on(machine.state.read());
    let state = guard.clone();
    let transaction = machine.database.begin_read().unwrap();
    drop(guard);
    runtime
        .block_on(machine.apply(vec![entry(3, RaftAppRequest::Commit { request: second })]))
        .unwrap();
    let old = machine.snapshot_payload(&state, &transaction).unwrap();
    validate_snapshot_payload(&old).unwrap();
    assert_eq!(old.state.last_applied_log.unwrap().index, 2);
    assert_eq!(old.records.len(), 1);
    assert_eq!(old.journal.len(), 2);
    drop(transaction);
    let current = runtime.block_on(machine.build_snapshot()).unwrap();
    let current = decode_snapshot_payload(current.snapshot.get_ref()).unwrap();
    assert_eq!(current.state.last_applied_log.unwrap().index, 3);
    assert_eq!(current.records.len(), 2);
    assert_eq!(current.journal.len(), 3);
    // The journal and live record point into the same framed immutable payload.
    let tx = machine.database.begin_read().unwrap();
    let records = tx.open_table(REGION_RECORD_TABLE).unwrap();
    let key = stream_record_key(&StreamKeyV1::from(&identity), 1).unwrap();
    let record_bytes = records
        .get(key.as_slice())
        .unwrap()
        .unwrap()
        .value()
        .to_vec();
    let record = FileRef::decode(&record_bytes).unwrap();
    let journals = tx.open_table(JOURNAL_TABLE).unwrap();
    let event = FileRef::decode(
        journals
            .get(2u64.to_be_bytes().as_slice())
            .unwrap()
            .unwrap()
            .value(),
    )
    .unwrap();
    assert_eq!(record.id, event.id);
    let event_bytes = journals
        .get(2u64.to_be_bytes().as_slice())
        .unwrap()
        .unwrap()
        .value()
        .to_vec();
    let encoded_event = machine.database.files.read(&event_bytes).unwrap();
    let range = RegionEvent::encoded_wal_range(&encoded_event)
        .unwrap()
        .unwrap();
    assert_eq!(
        record_bytes,
        event.slice(range.start as u64, range.len() as u64).unwrap()
    );
    assert_eq!(
        machine.database.files.read(&record_bytes).unwrap(),
        first.command
    );
}

mod memory;
