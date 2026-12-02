use super::*;

#[test]
fn volatile_apply_restores_only_the_checkpoint_and_preserves_shared_payloads() {
    let path = test_path("volatile-restore");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let first = request(record(0, 1, 1));
    let second = request(record(1, 1, 2));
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
        ]))
        .unwrap();
    runtime.block_on(state.build_snapshot()).unwrap();
    let payload_before = state.memory_usage().1;
    let checkpoint = std::fs::read(&path).unwrap();
    runtime
        .block_on(state.apply_for_test(vec![entry(
            3,
            RaftAppRequest::Commit {
                request: second.clone(),
            },
        )]))
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), checkpoint);
    drop(state);
    let restored =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap();
    assert_eq!(
        runtime
            .block_on(restored.region_view(&identity))
            .unwrap()
            .commit_lsn,
        1
    );
    // Live shared encodings can retain spare Vec capacity; restored blobs are
    // allocated to their serialized length. Compare the actual references too,
    // so this checks sharing rather than assuming identical allocator capacity.
    assert!(restored.memory_usage().1 <= payload_before);
    {
        let tx = restored.database.begin_read().unwrap();
        let records = tx.open_table(REGION_RECORD_TABLE).unwrap();
        let key = stream_record_key(&StreamKeyV1::from(&identity), 1).unwrap();
        let reference =
            FileRef::decode(records.get(key.as_slice()).unwrap().unwrap().value()).unwrap();
        let journal = tx.open_table(JOURNAL_TABLE).unwrap();
        let matches = journal
            .iter()
            .unwrap()
            .filter_map(|row| {
                let (_, value) = row.unwrap();
                let event = restored.database.files.read(value.value()).unwrap();
                let range = RegionEvent::encoded_wal_range(&event).unwrap()?;
                if event[range] == first.command {
                    Some(FileRef::decode(value.value()).unwrap().id)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(
            matches,
            vec![reference.id],
            "restored WAL must share its Journal blob"
        );
    }
    // A real Raft node must establish a quorum-confirmed commit boundary first.
    runtime
        .block_on(
            restored.apply_for_test(vec![entry(3, RaftAppRequest::Commit { request: second })]),
        )
        .unwrap();
    assert_eq!(
        runtime
            .block_on(restored.region_view(&identity))
            .unwrap()
            .commit_lsn,
        2
    );
    drop(restored);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn archive_confirmation_releases_active_session_payloads_and_preserves_old_views() {
    use crate::model::protocol::tests::record_with_page_size;
    use crate::storage::objects::{ObjectStore, TestStore};
    use crate::storage::reader::ArchiveReader;
    let path = test_path("active-session-archive");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let first = request(record_with_page_size(0, 1, 1, 65536));
    let identity = request_identity_for_test(&first);
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(state.apply_for_test(vec![
            entry(1, initialize_base_request(identity.clone(), 65536)),
            entry(
                2,
                RaftAppRequest::Commit {
                    request: first.clone(),
                },
            ),
            entry(
                3,
                RaftAppRequest::RetainView {
                    identity: identity.clone(),
                    token: [7; 32],
                    owner: [0; 32],
                    floor: Some(1),
                },
            ),
        ]))
        .unwrap();
    let unarchived = runtime.block_on(state.build_snapshot()).unwrap();
    let batch = runtime.block_on(state.journal_batch()).unwrap();
    let bytes = journal_archive_command(&batch);
    let commit = ArchiveCommit::decode(&bytes).unwrap();
    let store = Arc::new(TestStore::default());
    let segment =
        journal::build_segment(&commit.namespace, batch.state.segment_digest, &batch.events)
            .unwrap();
    store.put_immutable(&commit.segment.key, &segment).unwrap();
    let reader = ArchiveReader::new(store);
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            4,
            RaftAppRequest::DecideArchive {
                commit_bytes: bytes.clone()
            }
        ),
        RaftAppResponse::ArchiveDecision(Ok(_))
    ));
    // Upload/prepare alone must never authorize local payload reclamation.
    let pending = runtime.block_on(state.build_snapshot()).unwrap();
    assert_eq!(
        decode_snapshot_payload(pending.snapshot.get_ref())
            .unwrap()
            .journal
            .len(),
        3
    );
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            5,
            RaftAppRequest::ConfirmArchiveCommit {
                decision_digest: crate::model::objects::digest(&bytes)
            }
        ),
        RaftAppResponse::ArchiveConfirmed(Ok(_))
    ));
    runtime.block_on(wait_for_gc(&state));
    let compact = runtime.block_on(state.build_snapshot()).unwrap();
    let compact_payload = decode_snapshot_payload(compact.snapshot.get_ref()).unwrap();
    assert!(compact_payload.journal.is_empty());
    assert_eq!(compact_payload.anchors.len(), 1);
    assert!(
        compact_payload.anchors[0].block.len() <= 65536 + crate::model::page_codec::HEADER_BYTES
    );
    assert!(!decode_snapshot_payload(unarchived.snapshot.get_ref())
        .unwrap()
        .journal
        .is_empty());
    assert_eq!(
        runtime
            .block_on(state.storage_stats(&identity))
            .unwrap()
            .retained_records,
        0
    );
    let head = runtime.block_on(state.region_view(&identity)).unwrap();
    assert_eq!(
        head.generation_start_lsn, 0,
        "no SQLite WAL rotation was required"
    );
    assert_eq!(
        head.wal_session_command_bytes,
        WalTxnRecordV1::inspect(&first.command)
            .unwrap()
            .logical_bytes()
            .unwrap() as u64
    );
    drop(state);
    let mut state =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap();
    runtime
        .block_on(state.validate_read_view(&identity, &[7; 32], 1))
        .unwrap();
    let pages = reader
        .resolve(
            runtime
                .block_on(state.page_read_plan(&identity, &[1], 0, 1))
                .unwrap(),
        )
        .unwrap();
    assert_eq!(
        pages,
        vec![PageLookup::Found {
            page: vec![1; 65536],
            source_lsn: 1
        }]
    );
    // Continue the same checksum chain, archive boundary in its middle. Neither
    // the session counter nor the first retained record starts from zero.
    let second = request(record_with_page_size(1, 1, 2, 65536));
    assert!(matches!(
        apply_response(
            &runtime,
            &mut state,
            6,
            RaftAppRequest::Commit { request: second }
        ),
        RaftAppResponse::Commit(Ok(_))
    ));
    runtime.block_on(state.build_snapshot()).unwrap();
    let latest = reader
        .resolve(
            runtime
                .block_on(state.page_read_plan(&identity, &[1], 0, 2))
                .unwrap(),
        )
        .unwrap();
    assert_eq!(
        latest,
        vec![PageLookup::Found {
            page: vec![2; 65536],
            source_lsn: 2
        }]
    );
    let old = reader
        .resolve(
            runtime
                .block_on(state.page_read_plan(&identity, &[1], 0, 1))
                .unwrap(),
        )
        .unwrap();
    assert_eq!(old, pages);
    assert!(matches!(
        runtime
            .block_on(state.commit_status(&first, &identity, 1))
            .unwrap(),
        CommitStatus::Committed(_)
    ));
    drop(state);
    std::fs::remove_file(path).unwrap();
}
