mod checkpoint;
mod commits;
mod deltas;
use super::*;
use crate::keeper::client::AppendCommitRequest;
use crate::keeper::log::CommittedLeaderId;
use crate::model::protocol::tests::record;
use openraft::vote::RaftLeaderId;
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
    let command = record.clone().encode().unwrap();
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

fn entry(index: u64, request: RaftAppRequest) -> Entry {
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(encode_request(&request).unwrap().into()),
    }
}

fn initialize_base_request(identity: WalIdentityV1, page_size: u32) -> RaftAppRequest {
    RaftAppRequest::InitializeBase {
        created_at_micros: 0,
        identity,
        page_size,
    }
}

fn apply_response(
    runtime: &tokio::runtime::Runtime,
    state: &mut PersistentStateMachine,
    index: u64,
    request: RaftAppRequest,
) -> RaftAppResponse {
    let encoded = runtime
        .block_on(state.apply_for_test(vec![entry(index, request)]))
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
            .block_on(state.apply_for_test(vec![entry(index, command.clone())]))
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
        .block_on(state.apply_for_test(vec![entry(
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
        .block_on(state.apply_for_test(vec![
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
    let bytes = first.clone().encode().unwrap();
    assert!(RegionState::bootstrap(identity, std::slice::from_ref(&bytes)).is_err());
}

#[test]
fn records_and_receipts_survive_snapshot_and_restart() {
    let path = test_path("paging-gc");
    let first = request(record(0, 1, 1));
    let second = request(record(1, 1, 2));
    let first_record = WalTxnRecordV1::decode(&first.command).unwrap();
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
            .block_on(state.apply_for_test(vec![
                entry(1, initialize_base_request(identity.clone(), 512)),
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

        assert!(
            matches!(runtime.block_on(state.read_page(&identity, 1, 0, 1)).unwrap(),
            PageLookup::Found { page, source_lsn: 1 } if page == vec![1; 512])
        );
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
        let mut alternate = record(0, 1, 1);
        alternate.writer_epoch += 1;
        let alternate = request(alternate);
        assert_eq!(alternate.commit_lsn, first.commit_lsn);
        assert_ne!(alternate.request_id, first.request_id);
        assert!(matches!(
            runtime
                .block_on(state.commit_status(&alternate, &identity, 1))
                .unwrap(),
            CommitStatus::Absent { .. }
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
        assert!(matches!(
            runtime
                .block_on(state.commit_status(&first, &request_identity_for_test(&first), 1))
                .unwrap(),
            CommitStatus::Committed(_)
        ));
        runtime.block_on(state.build_snapshot()).unwrap();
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
    let state = PersistentStateMachine::create(
        database,
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(state.apply_for_test(vec![
            entry(1, initialize_base_request(identity.clone(), 512)),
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
    let first_record = WalTxnRecordV1::decode(&first.command).unwrap();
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
        .block_on(source.apply_for_test(vec![
            entry(1, initialize_base_request(identity.clone(), 512)),
            entry(
                2,
                RaftAppRequest::Commit {
                    request: first.clone(),
                },
            ),
        ]))
        .unwrap();
    let snapshot = runtime.block_on(source.build_snapshot()).unwrap();
    let stored_meta = snapshot.meta.clone();
    validate_snapshot_data_for_meta(snapshot.snapshot.get_ref(), &stored_meta).unwrap();
    let mut corrupted_data = snapshot.snapshot.get_ref().clone();
    *corrupted_data.last_mut().unwrap() ^= 1;
    assert!(
        validate_snapshot_data_for_meta(&corrupted_data, &stored_meta)
            .unwrap_err()
            .contains("payload digest")
    );
    let mut wrong_meta = stored_meta.clone();
    wrong_meta.last_log_id = None;
    assert!(
        validate_snapshot_data_for_meta(snapshot.snapshot.get_ref(), &wrong_meta)
            .unwrap_err()
            .contains("meta digest")
    );
    let stored_size = bincode::serialized_size(&StoredSnapshot {
        meta: stored_meta.clone(),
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
        .block_on(source.apply_for_test(vec![entry(
            3,
            RaftAppRequest::Commit {
                request: second.clone(),
            },
        )]))
        .unwrap();
    let current_state = runtime.block_on(source.state.read()).clone();
    let valid_payload = decode_snapshot_payload(snapshot.snapshot.get_ref()).unwrap();
    let mut ahead_meta = stored_meta;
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
    assert!(
        matches!(runtime.block_on(destination.read_page(&identity, 1, 0, 1)).unwrap(),
        PageLookup::Found { page, source_lsn: 1 } if page == vec![1; 512])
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
    let record = WalTxnRecordV1::decode(&requests[0].command).unwrap();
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
        let mut entries = vec![entry(1, initialize_base_request(identity.clone(), 512))];
        entries.extend(requests.iter().enumerate().map(|(index, request)| {
            entry(
                index as u64 + 2,
                RaftAppRequest::Commit {
                    request: request.clone(),
                },
            )
        }));
        runtime.block_on(state.apply_for_test(entries)).unwrap();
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
fn one_region_isolates_two_streams_across_restart() {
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
            .block_on(state.apply_for_test(vec![
                entry(1, initialize_base_request(identity_a.clone(), 512)),
                entry(2, initialize_base_request(identity_b.clone(), 512)),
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
        assert!(
            matches!(runtime.block_on(state.read_page(&identity_a, 1, 0, 1)).unwrap(),
            PageLookup::Found { page, source_lsn: 1 } if page == vec![1; 512])
        );
        assert!(
            matches!(runtime.block_on(state.read_page(&identity_b, 1, 0, 1)).unwrap(),
            PageLookup::Found { page, source_lsn: 1 } if page == vec![1; 512])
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
fn corrupt_state_stops_the_failing_entry_without_undoing_prior_entries() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    for corruption in ["head", "receipt"] {
        let path = test_path(corruption);
        let request_a = request(record(0, 1, 1));
        let record = WalTxnRecordV1::decode(&request_a.command).unwrap();
        let identity_a = record.identity;
        let mut identity_b = identity_a.clone();
        identity_b.db_id = format!("uncommitted-{corruption}");
        identity_b.timeline_id = "other".to_string();
        let state = PersistentStateMachine::create(
            Arc::new(LocalStore::open(&path).unwrap()),
            1,
            GroupState::region(identity_a.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(state.apply_for_test(vec![entry(
                1,
                initialize_base_request(identity_a.clone(), 512),
            )]))
            .unwrap();
        if corruption != "head" {
            runtime
                .block_on(state.apply_for_test(vec![entry(
                    2,
                    RaftAppRequest::Commit {
                        request: request_a.clone(),
                    },
                )]))
                .unwrap();
        }
        let before = runtime.block_on(state.last_applied_index());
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
            _ => unreachable!(),
        }
        let result = runtime.block_on(state.apply_for_test(vec![
            entry(before + 1, initialize_base_request(identity_b.clone(), 512)),
            entry(
                before + 2,
                RaftAppRequest::Commit {
                    request: request_a.clone(),
                },
            ),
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
            .open_table(DB_RECEIPT_GC_TABLE)
            .unwrap()
            .insert(stream_key.as_slice(), 1)
            .unwrap();
        // Uncheckpointed, disposable index corruption must not survive reopen.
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
    assert!(state.next_gc_marker(DB_RECEIPT_GC_TABLE).unwrap().is_none());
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
            let mut receipts = transaction.open_table(REGION_RECEIPT_TABLE).unwrap();
            for lsn in 1..=4096_u64 {
                let key = stream_record_key(&stream, lsn).unwrap();
                let receipt = CommitReceipt {
                    region_seq: 1,
                    region_id: 7,
                    term: 1,
                    leader_id: 1,
                    commit_lsn: lsn,
                    request_id: [1; 16],
                    request_digest: [2; 32],
                };
                let value = bincode::serialize(&receipt).unwrap();
                receipts.insert(key.as_slice(), value.as_slice()).unwrap();
            }
        }
        transaction
            .open_table(DB_RECEIPT_GC_TABLE)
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
    let (mut meta, payload): (SnapshotMeta, StateMachineSnapshot) =
        bincode::deserialize(&bytes).unwrap();
    meta.last_log_id = Some(LogId::new(CommittedLeaderId::new(1, 1), 1));
    database
        .publish_checkpoint(None, &bincode::serialize(&(meta, payload)).unwrap())
        .unwrap();
    drop(state);
    drop(database);
    let error =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap_err();
    assert!(error.contains("checkpoint metadata differs"), "{error}");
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
        .block_on(state.apply_for_test(vec![
            entry(1, initialize_base_request(identity.clone(), 512)),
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
        .block_on(state.apply_for_test(vec![entry(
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
        .block_on(state.apply_for_test(vec![entry(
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
        .block_on(state.apply_for_test(vec![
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
        .block_on(target.apply_for_test(vec![entry(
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
        .block_on(target.apply_for_test(vec![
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
    let record = WalTxnRecordV1::decode(&request.command).unwrap();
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
    let segment = journal::build_segment_with_anchors(
        &ns,
        batch.state.segment_digest,
        &batch.events,
        &batch.anchors,
    )
    .unwrap();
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
        .block_on(state.apply_for_test(vec![
            entry(1, initialize_base_request(identity.clone(), 512)),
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
    let responses = runtime
        .block_on(state.apply_for_test(replay.clone()))
        .unwrap();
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
    assert!(before > pending.events[0].len() as u64);
    assert!(PersistentStateMachine::prune_journal_batch_on(&state.database, 1, 1).unwrap());
    let partial = state.journal_local_bytes().unwrap();
    assert!(partial < before && partial > pending.events[0].len() as u64);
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
        pending.events[0].len() as u64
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
    runtime.block_on(target.apply_for_test(replay)).unwrap();
    runtime.block_on(wait_for_gc(&target));
    assert_eq!(
        runtime.block_on(target.journal_batch()).unwrap().events,
        pending.events
    );
    assert_eq!(
        target.journal_local_bytes().unwrap(),
        pending.events[0].len() as u64
    );
    let next = journal_archive_command(&pending);
    let hash = crate::model::objects::digest(&next);
    runtime
        .block_on(target.apply_for_test(vec![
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
fn journal_gc_rechecks_its_cut_after_snapshot_installation() {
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
        .block_on(state.apply_for_test(vec![
            entry(1, initialize_base_request(identity.clone(), 512)),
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
    let record = WalTxnRecordV1::decode(&second.command).unwrap();
    runtime
        .block_on(state.apply_for_test(vec![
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
        .block_on(state.apply_for_test(vec![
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
    assert!(PersistentStateMachine::journal_gc_pending_on(&state.database).unwrap());
    runtime
        .block_on(state.install_snapshot(&old.meta, old.snapshot))
        .unwrap();
    assert!(
        PersistentStateMachine::prune_journal_batch_on(&state.database, 256, 4 * 1024 * 1024)
            .unwrap()
    );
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
    let state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(state.apply_for_test(vec![
            entry(1, initialize_base_request(identity.clone(), 512)),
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
        .block_on(state.apply_for_test(vec![entry(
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
    use crate::model::protocol::tests::{randomize_record, record_with_page_size};
    let template = randomize_record(record_with_page_size(0, 1, 1, 65536));
    let identity = template.identity.clone();
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(state.apply_for_test(vec![entry(
            1,
            initialize_base_request(identity.clone(), 65536),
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
            entries.push(entry(index, RaftAppRequest::Commit { request: commit }));
            index += 1;
            lsn += 1;
        }
        let responses = runtime.block_on(state.apply_for_test(entries)).unwrap();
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
        assert!(batch.exhausted);
        total += batch
            .events
            .iter()
            .map(|event| event.len() as u64)
            .sum::<u64>();
        let bytes = journal_archive_command(&batch);
        let decision = crate::model::objects::digest(&bytes);
        runtime
            .block_on(state.apply_for_test(vec![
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
            "journal round {}: cumulative archived Journal {} bytes, local Journal 0",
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
        initialize_base_request(identity.clone(), record.page_size),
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
    let first_record = WalTxnRecordV1::decode(&first.command).unwrap();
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
        .block_on(machine.apply_for_test(vec![
            entry(1, initialize_base_request(identity.clone(), 512)),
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
        .block_on(
            machine.apply_for_test(vec![entry(3, RaftAppRequest::Commit { request: second })]),
        )
        .unwrap();
    let old = machine.snapshot_payload(&state, &transaction).unwrap();
    validate_snapshot_payload(&old).unwrap();
    assert_eq!(old.state.last_applied_log.unwrap().index, 2);
    assert_eq!(old.journal.len(), 2);
    assert_eq!(old.journal.len(), 2);
    drop(transaction);
    let current = runtime.block_on(machine.build_snapshot()).unwrap();
    let current = decode_snapshot_payload(current.snapshot.get_ref()).unwrap();
    assert_eq!(current.state.last_applied_log.unwrap().index, 3);
    assert_eq!(current.journal.len(), 3);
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

#[test]
fn live_and_recovery_agree_at_each_archived_cut_without_unarchived_tail() {
    use crate::formats::recovery::RecoveryState;
    use crate::model::protocol::tests::{page_batch_record, page_record};
    use crate::model::request::{new_key, request_digest};
    use crate::storage::objects::{ObjectStore, TestStore};
    use crate::storage::reader::{ArchiveReader, PageReadPlan};
    let path = test_path("live-recovery-transitions");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let identity = record(0, 1, 1).identity;
    let stream = StreamKeyV1::from(&identity);
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    let store = Arc::new(TestStore::default());
    let reader = ArchiveReader::new(store.clone());
    let namespace = journal::Namespace {
        cluster_id: "prune-tests".into(),
        region_id: identity.storage_shard_id,
        incarnation: identity.shard_incarnation,
    };
    let mut recovered = RecoveryState::empty(namespace);
    let mut index = 0;
    macro_rules! apply {
        ($command:expr) => {{
            index += 1;
            let response = apply_response(&runtime, &mut state, index, $command);
            assert!(
                matches!(
                    response,
                    RaftAppResponse::Base(Ok(_))
                        | RaftAppResponse::Commit(Ok(_))
                        | RaftAppResponse::ReadView(Ok(_))
                        | RaftAppResponse::WriterChanged(Ok(_))
                        | RaftAppResponse::WalSessionRotated(Ok(_))
                        | RaftAppResponse::ClientRequest(Ok(_))
                        | RaftAppResponse::ArchiveDecision(Ok(_))
                        | RaftAppResponse::ArchiveConfirmed(Ok(_))
                ),
                "{response:?}"
            );
        }};
    }
    apply!(initialize_base_request(identity.clone(), 4096));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
    let mut tokens = Vec::new();
    for phase in 0..3 {
        if phase > 0 {
            let head = state.load_head(&stream).unwrap().unwrap();
            apply!(RaftAppRequest::RotateWalSession {
                identity: identity.clone(),
                expected_writer_epoch: head.writer_epoch,
                expected_head_lsn: head.commit_lsn,
                expected_head_commit_digest: head.commit_digest
            });
        }
        let mut wal = match phase {
            0 => page_batch_record(identity.clone(), 4),
            1 => page_record(identity.clone(), 1, 1, 1, 1, 7),
            _ => page_record(identity.clone(), 2, 1, 4, 4, 9),
        };
        wal.writer_epoch = state.load_head(&stream).unwrap().unwrap().writer_epoch;
        let token = RequestToken {
            id: new_key(now).unwrap(),
            digest: request_digest(&[phase]),
        };
        wal.client_request = Some(token.clone());
        wal.commit_timestamp_micros = now;
        tokens.push(token);
        apply!(RaftAppRequest::Commit {
            request: request(wal)
        });
        if phase > 0 {
            assert_eq!(
                recovered.streams[&stream].head.commit_lsn,
                u64::from(phase),
                "recovery acquired an unarchived ACK"
            );
        }
        apply!(RaftAppRequest::RetainView {
            identity: identity.clone(),
            token: [6; 32],
            owner: [0; 32],
            floor: Some(0)
        });
        apply!(RaftAppRequest::RetainView {
            identity: identity.clone(),
            token: [6; 32],
            owner: [0; 32],
            floor: None
        });
        if phase == 1 {
            apply!(RaftAppRequest::ChangeWriter {
                identity: identity.clone(),
                expected_epoch: 1,
                owner: [8; 32]
            });
        }
        let token = RequestToken {
            id: new_key(now).unwrap(),
            digest: request_digest(&[phase, 1]),
        };
        apply!(RaftAppRequest::CompleteRequest {
            identity: identity.clone(),
            token: token.clone(),
            now,
            error: None
        });
        tokens.push(token);
        apply!(RaftAppRequest::ExpireRequests {
            identity: identity.clone(),
            cutoff: now + i64::from(phase)
        });
        let batch = runtime.block_on(state.journal_batch()).unwrap();
        let bytes = journal_archive_command(&batch);
        let commit = ArchiveCommit::decode(&bytes).unwrap();
        let segment =
            journal::build_segment(&commit.namespace, batch.state.segment_digest, &batch.events)
                .unwrap();
        store.put_immutable(&commit.segment.key, &segment).unwrap();
        apply!(RaftAppRequest::DecideArchive {
            commit_bytes: bytes.clone()
        });
        apply!(RaftAppRequest::ConfirmArchiveCommit {
            decision_digest: crate::model::objects::digest(&bytes)
        });
        recovered.apply_archive(&commit, &batch.events).unwrap();
        let projected = &recovered.streams[&stream];
        assert_eq!(state.load_head(&stream).unwrap().unwrap(), projected.head);
        for token in &tokens {
            assert_eq!(
                runtime
                    .block_on(state.check_request(&identity, token, now))
                    .unwrap()
                    .as_ref(),
                recovered.receipts.get(&(stream.clone(), token.id))
            );
        }
        let cut = projected.head.commit_lsn;
        let live_pages = reader
            .resolve(
                runtime
                    .block_on(state.page_read_plan(&identity, &[1, 2, 3, 4], 0, cut))
                    .unwrap(),
            )
            .unwrap();
        let recovery_pages = reader
            .resolve(PageReadPlan {
                identity: identity.clone(),
                base_lsn: 0,
                at_lsn: cut,
                page_nos: vec![1, 2, 3, 4],
                local: vec![None; 4],
                // Recovery persists chronological extents; read plans traverse newest first.
                extents: projected.extents.iter().rev().cloned().collect(),
                archive_cursor: None,
                page_base: None,
            })
            .unwrap();
        assert_eq!(
            live_pages, recovery_pages,
            "page versions/truncation differ at cut {cut}"
        );
    }
    drop(state);
    std::fs::remove_file(path).unwrap();
}
