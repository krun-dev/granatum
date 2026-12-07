use super::*;

#[test]
fn payload_reclamation_progresses_while_journal_pruning_remains_pending() {
    let path = test_path("gc-fair-pass");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let identity = record(0, 1, 1).identity;
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    state.gc.signals.cancelled.store(true, Ordering::Release);
    apply_response(
        &runtime,
        &mut state,
        1,
        initialize_base_request(identity.clone(), 512),
    );
    for i in 1..=100 {
        apply_response(
            &runtime,
            &mut state,
            i + 1,
            RaftAppRequest::Commit {
                request: request(record(i - 1, 1, i as u32)),
            },
        );
    }
    let batch = runtime.block_on(state.journal_batch()).unwrap();
    let command = journal_archive_command(&batch);
    let decision = crate::model::objects::digest(&command);
    apply_response(
        &runtime,
        &mut state,
        102,
        RaftAppRequest::DecideArchive {
            commit_bytes: command,
        },
    );
    apply_response(
        &runtime,
        &mut state,
        103,
        RaftAppRequest::ConfirmArchiveCommit {
            decision_digest: decision,
        },
    );
    // Retain an old cloned snapshot: it keeps its Arc payloads alive while
    // incremental passes prune live journal entries from MemStore.
    let old = state.database.read().clone();
    let before = state.database.memory_bytes().1;
    let first_event = Arc::clone(&old.journal.values().next().unwrap().bytes);
    assert!(Arc::strong_count(&first_event) >= 2);
    for _ in 0..3 {
        assert!(PersistentStateMachine::gc_pass_on(
            &state.database,
            &state.retained_memory_bytes,
            1,
            1
        )
        .unwrap());
        assert!(PersistentStateMachine::journal_gc_pending_on(&state.database).unwrap());
    }
    let estimate = state.retained_memory_bytes_fast();
    let (metadata, payload, index) = state.memory_usage();
    assert!(estimate > metadata + payload + index);
    assert_eq!(
        state.retained_memory_bytes_fast(),
        metadata + payload + index
    );
    assert!(state.database.memory_bytes().1 < before);
    // Old snapshot still retains the pruned event payload via Arc.
    assert_eq!(Arc::strong_count(&first_event), 2);
    drop(old);
    assert_eq!(Arc::strong_count(&first_event), 1);
    drop(first_event);
    while PersistentStateMachine::gc_pass_on(&state.database, &state.retained_memory_bytes, 1, 1)
        .unwrap()
    {}
    assert!(!PersistentStateMachine::journal_gc_pending_on(&state.database).unwrap());
    assert_eq!(
        runtime
            .block_on(state.region_view(&identity))
            .unwrap()
            .commit_lsn,
        100
    );
    drop(state);
    let _ = std::fs::remove_file(path);
}

#[test]
fn checkpoint_parts_cross_cuts_restart_and_install_without_changing_page_versions() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let source_path = test_path("checkpoint-parts-source");
    let target_path = test_path("checkpoint-parts-target");
    let identity = record(0, 1, 1).identity;
    let mut source = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&source_path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    apply_response(
        &runtime,
        &mut source,
        1,
        initialize_base_request(identity.clone(), 512),
    );
    let mut before = std::collections::BTreeMap::new();
    for i in 1..=600 {
        let response = apply_response(
            &runtime,
            &mut source,
            i + 1,
            RaftAppRequest::Commit {
                request: request(record(i - 1, 1, i as u32)),
            },
        );
        assert!(matches!(response, RaftAppResponse::Commit(Ok(_))));
        if i == 300 {
            runtime.block_on(wait_for_gc(&source));
            runtime.block_on(source.build_snapshot()).unwrap();
            for entry in std::fs::read_dir(source_path.with_extension("checkpoint.d")).unwrap() {
                let p = entry.unwrap().path();
                before.insert(p.clone(), std::fs::metadata(p).unwrap().modified().unwrap());
            }
        }
    }
    runtime.block_on(wait_for_gc(&source));
    let snapshot = runtime.block_on(source.build_snapshot()).unwrap();
    let reused = before
        .iter()
        .filter(|(p, _)| p.exists())
        .collect::<Vec<_>>();
    assert!(
        !reused.is_empty(),
        "an unchanged complete Journal part should be shared across cuts"
    );
    for (p, time) in reused {
        assert_eq!(std::fs::metadata(p).unwrap().modified().unwrap(), *time);
    }
    let wire = decode_snapshot_payload(snapshot.snapshot.get_ref()).unwrap();
    assert!(wire.journal.len() > 512);
    drop(source);
    let source =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&source_path).unwrap()), 1)
            .unwrap();
    let mut target = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&target_path).unwrap()),
        2,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    runtime
        .block_on(target.install_snapshot(&snapshot.meta, snapshot.snapshot))
        .unwrap();
    let estimate = target.retained_memory_bytes_fast();
    let (metadata, payload, index) = target.memory_usage();
    assert_eq!(estimate, metadata + payload + index);
    drop(target);
    let target =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&target_path).unwrap()), 2)
            .unwrap();
    for machine in [&source, &target] {
        assert_eq!(
            runtime
                .block_on(machine.region_view(&identity))
                .unwrap()
                .commit_lsn,
            600
        );
        for lsn in [1, 255, 256, 300, 511, 512, 600] {
            assert!(
                matches!(runtime.block_on(machine.read_page(&identity,1,0,lsn)).unwrap(),PageLookup::Found {page,source_lsn} if source_lsn==lsn && page==vec![lsn as u8;512])
            );
        }
        let estimate = machine.retained_memory_bytes_fast();
        let (metadata, payload, index) = machine.memory_usage();
        assert!(index > 0);
        assert_eq!(estimate, metadata + payload + index);
    }
}
