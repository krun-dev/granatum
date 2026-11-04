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
    assert_eq!(
        restored.memory_usage().1,
        payload_before,
        "snapshot restore must not duplicate journal payloads"
    );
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
