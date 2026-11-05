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
        ]))
        .unwrap();
    runtime.block_on(state.build_snapshot()).unwrap();
    let payload_before = state.memory_usage().1;
    let checkpoint = std::fs::read(&path).unwrap();
    runtime
        .block_on(state.apply(vec![entry(
            3,
            RaftAppRequest::Commit {
                request: second.clone(),
            },
        )]))
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), checkpoint);
    drop(state);
    let mut restored =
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
        .block_on(restored.apply(vec![entry(3, RaftAppRequest::Commit { request: second })]))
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
