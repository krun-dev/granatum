use super::*;

#[test]
fn fast_journal_backlog_tracks_apply_and_can_be_read_with_state_locked() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let commit = request(record(0, 1, 1));
    let identity = request_identity_for_test(&commit);
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(test_path("fast-backlog")).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    apply_response(
        &runtime,
        &mut state,
        1,
        initialize_base_request(identity, 512),
    );
    apply_response(
        &runtime,
        &mut state,
        2,
        RaftAppRequest::Commit { request: commit },
    );
    let expected = runtime
        .block_on(state.journal_state())
        .unwrap()
        .unarchived_bytes;
    assert!(expected > 0);
    let clone = state.clone();
    runtime.block_on(async {
        let _guard = state.state.write().await;
        assert_eq!(clone.unarchived_bytes_fast(), expected);
    });
    runtime.block_on(state.set_journal_backlog_for_test(123));
    assert_eq!(clone.unarchived_bytes_fast(), 123);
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
    let first_charge = event.len() as u64;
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
    assert!(retried[1].is_ok());
    assert_eq!(
        runtime
            .block_on(state.region_view(&identity))
            .unwrap()
            .commit_lsn,
        2
    );
}
