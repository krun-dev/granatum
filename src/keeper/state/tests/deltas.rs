use super::*;
use crate::model::page_codec::{PageBlock, ANCHOR_SPAN, BASE_EXPIRED};

fn page_record(previous: Option<&WalTxnRecordV1>, page: Vec<u8>) -> WalTxnRecordV1 {
    let mut record = crate::model::protocol::tests::record_with_page_size(
        previous.map_or(0, |r| r.commit_lsn),
        1,
        previous.map_or(1, |r| r.end_frame + 1),
        page.len() as u32,
    );
    record.checksum_start = previous.map_or(record.checksum_start, |r| r.checksum_end);
    record.frames[0].page_bytes = page;
    let mut sum = record.checksum_start;
    checksum_update(&record.frames[0].frame_header[..8], &mut sum);
    checksum_update(&record.frames[0].page_bytes, &mut sum);
    record.frames[0].frame_header[16..20].copy_from_slice(&sum[0].to_be_bytes());
    record.frames[0].frame_header[20..24].copy_from_slice(&sum[1].to_be_bytes());
    record.checksum_end = sum;
    record.assign_request_identity().unwrap();
    record
}

fn delta(record: &WalTxnRecordV1, base_seq: u64, base: &[u8]) -> AppendCommitRequest {
    let mut request = request(record.clone());
    request.command = record
        .encode_with_bases(&BTreeMap::from([(1, (base_seq, base.to_vec()))]))
        .unwrap();
    let view = WalTxnRecordV1::inspect(&request.command).unwrap();
    assert_eq!(
        PageBlock::parse(view.frames[0].page_bytes)
            .unwrap()
            .base_seq,
        base_seq
    );
    request.validate().unwrap();
    request
}

fn noise() -> Vec<u8> {
    let mut seed = 77_u64;
    (0..4096)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect()
}

fn commit(
    runtime: &tokio::runtime::Runtime,
    state: &mut PersistentStateMachine,
    index: u64,
    request: AppendCommitRequest,
) -> CommitReceipt {
    match apply_response(runtime, state, index, RaftAppRequest::Commit { request }) {
        RaftAppResponse::Commit(Ok(receipt)) => receipt,
        response => panic!("commit failed: {response:?}"),
    }
}

#[test]
fn delta_survives_base_archive_snapshot_suffix_replay_and_self_contained_cold_read() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let first = page_record(None, noise());
    let identity = first.identity.clone();
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(test_path("delta")).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    apply_response(
        &runtime,
        &mut state,
        1,
        initialize_base_request(identity.clone(), 4096),
    );
    let receipt = commit(&runtime, &mut state, 2, request(first.clone()));
    assert_eq!(receipt.region_seq, 2);
    let batch = runtime.block_on(state.journal_batch()).unwrap();
    let bytes = journal_archive_command(&batch);
    let decision = crate::model::objects::digest(&bytes);
    apply_response(
        &runtime,
        &mut state,
        3,
        RaftAppRequest::DecideArchive {
            commit_bytes: bytes,
        },
    );
    apply_response(
        &runtime,
        &mut state,
        4,
        RaftAppRequest::ConfirmArchiveCommit {
            decision_digest: decision,
        },
    );
    runtime.block_on(wait_for_gc(&state));
    assert_eq!(state.journal_local_bytes().unwrap(), 0);
    // Its source Journal record is gone, but the bounded dictionary still owns
    // the full image. A subsequent delta must not perform an object-store read.
    let mut changed = first.frames[0].page_bytes.clone();
    changed[100] ^= 1;
    let second = page_record(Some(&first), changed.clone());
    let request = delta(&second, receipt.region_seq, &first.frames[0].page_bytes);
    commit(&runtime, &mut state, 5, request.clone());
    let snapshot = runtime.block_on(state.build_snapshot()).unwrap();
    let mut target = PersistentStateMachine::create(
        Arc::new(LocalStore::open(test_path("delta-restore")).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(target.install_snapshot(&snapshot.meta, snapshot.snapshot))
        .unwrap();
    for machine in [&state, &target] {
        assert!(
            matches!(runtime.block_on(machine.read_page(&identity, 1, 0, 2)).unwrap(), PageLookup::Found {page, source_lsn: 2} if page == changed)
        );
    }
    // Idempotent full-image retry has the same identity as its delta.
    assert_eq!(
        commit(&runtime, &mut target, 6, super::request(second.clone())).region_seq,
        3
    );
    let mut third_page = changed;
    third_page[200] ^= 2;
    let third = page_record(Some(&second), third_page.clone());
    commit(
        &runtime,
        &mut target,
        7,
        delta(&third, 2, &first.frames[0].page_bytes),
    );
    let batch = runtime.block_on(target.journal_batch()).unwrap();
    assert_eq!(batch.anchors.len(), 1);
    let bytes = journal_archive_command(&batch);
    let commit = ArchiveCommit::decode(&bytes).unwrap();
    let segment = journal::build_segment_with_anchors(
        &commit.namespace,
        batch.state.segment_digest,
        &batch.events,
        &batch.anchors,
    )
    .unwrap();
    assert_eq!(
        journal::decode_segment(&segment, &commit).unwrap(),
        batch.events
    );
    let (extents, _) =
        journal::analyze_segment_with_anchors(&commit, &batch.events, &batch.anchors).unwrap();
    let store = Arc::new(crate::storage::objects::TestStore::default());
    use crate::storage::objects::ObjectStore;
    store.put_immutable(&commit.segment.key, &segment).unwrap();
    // The old segment is deliberately absent; this segment's index contains
    // the only base needed to reconstruct both historical page versions.
    let reader = crate::storage::reader::ArchiveReader::new(store);
    let result = reader
        .resolve(crate::storage::reader::PageReadPlan {
            identity: identity.clone(),
            base_lsn: 1,
            at_lsn: 3,
            page_nos: vec![1],
            local: vec![None],
            extents: vec![extents[&StreamKeyV1::from(&identity)].clone()],
            archive_cursor: None,
            page_base: None,
        })
        .unwrap();
    assert_eq!(
        result,
        vec![PageLookup::Found {
            page: third_page,
            source_lsn: 3
        }]
    );
    assert_eq!(reader.stats().range_requests, 2);
    let snapshot = runtime.block_on(target.build_snapshot()).unwrap();
    let mut payload = decode_snapshot_payload(snapshot.snapshot.get_ref()).unwrap();
    let original = payload.anchors.clone();
    payload.anchors[0].stream[0] ^= 1;
    assert!(validate_snapshot_payload(&payload).is_err());
    payload.anchors = original.clone();
    payload.anchors[0].key[..8].copy_from_slice(&u64::MAX.to_be_bytes());
    assert!(validate_snapshot_payload(&payload).is_err());
    payload.anchors = original;
    *payload.anchors[0].block.last_mut().unwrap() ^= 1;
    assert!(validate_snapshot_payload(&payload).is_err());
    payload.anchors.clear();
    assert!(validate_snapshot_payload(&payload).is_err());
}

#[test]
fn raft_batch_bases_are_visible_and_expired_base_retries_preserve_identity() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let first = page_record(None, noise());
    let mut bytes = first.frames[0].page_bytes.clone();
    bytes[8] ^= 1;
    let second = page_record(Some(&first), bytes.clone());
    let identity = first.identity.clone();
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(test_path("delta-batch")).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    let responses = runtime
        .block_on(state.apply_for_test(vec![
            entry(1, initialize_base_request(identity.clone(), 4096)),
            entry(
                2,
                RaftAppRequest::Commit {
                    request: request(first.clone()),
                },
            ),
            entry(
                3,
                RaftAppRequest::Commit {
                    request: delta(&second, 2, &first.frames[0].page_bytes),
                },
            ),
        ]))
        .unwrap();
    assert!(matches!(
        decode_response(&responses[2]).unwrap(),
        RaftAppResponse::Commit(Ok(_))
    ));
    let mut previous = second;
    for index in 4..=ANCHOR_SPAN + 3 {
        let next = page_record(Some(&previous), bytes.clone());
        commit(&runtime, &mut state, index, request(next.clone()));
        previous = next;
    }
    bytes[12] ^= 2;
    let next = page_record(Some(&previous), bytes);
    let proposed = delta(&next, 2, &first.frames[0].page_bytes);
    assert!(
        matches!(apply_response(&runtime, &mut state, ANCHOR_SPAN + 4, RaftAppRequest::Commit { request: proposed.clone() }), RaftAppResponse::Commit(Err(RpcError::Rejected(message))) if message == BASE_EXPIRED)
    );
    let full = request(next);
    assert_eq!(full.request_digest, proposed.request_digest);
    assert_eq!(full.command_digest, proposed.command_digest);
    commit(&runtime, &mut state, ANCHOR_SPAN + 5, full);
    // Current Region progress alone cannot reclaim a base still used by an
    // unarchived delta. Once its whole reference window is archived and local
    // Journal pruning completes, prefix GC can reclaim it without last-use rows.
    runtime.block_on(wait_for_gc(&state));
    assert!(state
        .anchor_on(
            &state.database.begin_read().unwrap(),
            2,
            1,
            StreamKeyV1::from(&identity).digest()
        )
        .is_ok());
    let batch = runtime.block_on(state.journal_batch()).unwrap();
    let command = journal_archive_command(&batch);
    let decision = crate::model::objects::digest(&command);
    apply_response(
        &runtime,
        &mut state,
        ANCHOR_SPAN + 6,
        RaftAppRequest::DecideArchive {
            commit_bytes: command,
        },
    );
    apply_response(
        &runtime,
        &mut state,
        ANCHOR_SPAN + 7,
        RaftAppRequest::ConfirmArchiveCommit {
            decision_digest: decision,
        },
    );
    runtime.block_on(wait_for_gc(&state));
    assert_eq!(state.journal_local_bytes().unwrap(), 0);
    assert!(state
        .anchor_on(
            &state.database.begin_read().unwrap(),
            2,
            1,
            StreamKeyV1::from(&identity).digest()
        )
        .is_err());
}

#[test]
fn partial_batch_backpressure_retries_without_reapplying_its_committed_prefix() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let first = request(record(0, 1, 1));
    let second = request(record(1, 1, 2));
    let identity = request_identity_for_test(&first);
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(test_path("partial-batch")).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    apply_response(
        &runtime,
        &mut state,
        1,
        initialize_base_request(identity.clone(), 512),
    );
    let original = runtime
        .block_on(state.journal_state())
        .unwrap()
        .unarchived_bytes;
    let wal = crate::model::protocol::ValidatedWalTxn::from_bytes(&first.command).unwrap();
    let event = RegionEvent::encode_validated_wal(2, [0; 32], 1, &wal).unwrap();
    let first_charge = journal::memory_charge(&event).unwrap();
    runtime
        .block_on(state.set_journal_backlog_for_test(
            journal::MAX_UNARCHIVED_JOURNAL_BYTES - first_charge - 1,
        ));
    let batch = RaftAppRequest::CommitBatch {
        requests: vec![first, second],
    };
    let response = apply_response(&runtime, &mut state, 2, batch.clone());
    assert!(response.archive_backpressure().is_some());
    let RaftAppResponse::CommitBatch(results) = response else {
        panic!("wrong response");
    };
    let receipt = results[0].clone().unwrap();
    assert!(matches!(
        results[1],
        Err(RpcError::ArchiveBackpressure { .. })
    ));
    runtime.block_on(state.set_journal_backlog_for_test(original + first_charge));
    let RaftAppResponse::CommitBatch(retried) = apply_response(&runtime, &mut state, 3, batch)
    else {
        panic!("wrong retry response");
    };
    assert_eq!(retried[0].as_ref().unwrap(), &receipt);
    assert_eq!(
        retried[1].as_ref().unwrap().region_seq,
        receipt.region_seq + 1
    );
    assert_eq!(
        runtime
            .block_on(state.region_view(&identity))
            .unwrap()
            .commit_lsn,
        2
    );
}
