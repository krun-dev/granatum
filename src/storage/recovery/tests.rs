use super::*;
use crate::formats::journal::EventPayload;
use crate::model::protocol::{StreamKeyV1, WalIdentityV1};
use crate::model::request::{new_key, request_digest, RequestToken};
use crate::storage::objects::TestStore;

fn append_event(
    state: &RecoveryState,
    events: &mut Vec<Vec<u8>>,
    time: i64,
    payload: EventPayload,
) {
    events.push(
        RegionEvent {
            region_seq: state.cursor.seq + events.len() as u64 + 1,
            committed_at_micros: time,
            previous_digest: events
                .last()
                .map_or(state.cursor.event_digest, |e| digest(e)),
            payload,
        }
        .encode()
        .unwrap(),
    );
}
fn archive(store: &TestStore, state: &mut RecoveryState, events: &[Vec<u8>]) {
    let segment =
        journal::build_segment(&state.namespace, state.cursor.segment_digest, events).unwrap();
    let (event_range_digest, last_event_digest, watermarks) =
        journal::summarize(events, state.cursor.seq + 1, state.cursor.event_digest).unwrap();
    let commit = ArchiveCommit {
        namespace: state.namespace.clone(),
        revision: state.cursor.revision + 1,
        previous_commit_digest: state.cursor.commit_digest,
        previous_segment_digest: state.cursor.segment_digest,
        first_seq: state.cursor.seq + 1,
        last_seq: state.cursor.seq + events.len() as u64,
        first_previous_event_digest: state.cursor.event_digest,
        last_event_digest,
        event_range_digest,
        stream_summary_digest: journal::summary_digest(&watermarks),
        segment: ObjectRef {
            key: state
                .namespace
                .segment_key(
                    state.cursor.seq + 1,
                    state.cursor.seq + events.len() as u64,
                    digest(&segment),
                )
                .unwrap(),
            size: segment.len() as u64,
            digest: digest(&segment),
        },
    };
    store.put_immutable(&commit.segment.key, &segment).unwrap();
    store
        .put_immutable(
            &state.namespace.commit_key(commit.revision).unwrap(),
            &commit.encode().unwrap(),
        )
        .unwrap();
    state.apply_archive(&commit, events).unwrap();
}
#[test]
fn minute_pitr_inside_a_segment_restores_pages_and_receipts_at_one_cut() {
    let store = TestStore::default();
    let now = 2_000_000_000_000_000i64;
    let identity = WalIdentityV1 {
        tenant_id: "pitr".into(),
        db_id: "db".into(),
        timeline_id: "main".into(),
        storage_shard_id: 1,
        shard_incarnation: 1,
        placement_epoch: 1,
    };
    let namespace = Namespace {
        cluster_id: "source".into(),
        region_id: 1,
        incarnation: 1,
    };
    let mut state = RecoveryState::empty(namespace.clone());
    let mut events = Vec::new();
    let empty = crate::model::sqlite_image::empty_base_digest(&identity);
    append_event(
        &state,
        &mut events,
        now - 55_000_000,
        EventPayload::StreamCreated {
            identity: identity.clone(),
            manifest_digest: empty,
            created_at_micros: now - 55_000_000,
        },
    );
    let mut first = crate::model::protocol::tests::page_record(identity.clone(), 0, 1, 2, 2, 7);
    first.commit_timestamp_micros = now - 50_000_000;
    first.client_request = Some(RequestToken {
        id: new_key(now - 50_000_000).unwrap(),
        digest: request_digest(b"first"),
    });
    first.assign_request_identity().unwrap();
    append_event(
        &state,
        &mut events,
        now - 50_000_000,
        EventPayload::CommitWal {
            command: first.encode().unwrap(),
        },
    );
    append_event(
        &state,
        &mut events,
        now - 49_000_000,
        EventPayload::WalSessionRotated {
            identity: identity.clone(),
            head_lsn: 1,
            head_digest: first.digest().unwrap(),
        },
    );
    let mut second = crate::model::protocol::tests::page_record(identity.clone(), 1, 1, 2, 2, 9);
    second.commit_timestamp_micros = now - 20_000_000;
    second.client_request = Some(RequestToken {
        id: new_key(now - 20_000_000).unwrap(),
        digest: request_digest(b"second"),
    });
    second.assign_request_identity().unwrap();
    append_event(
        &state,
        &mut events,
        now - 20_000_000,
        EventPayload::CommitWal {
            command: second.encode().unwrap(),
        },
    );
    archive(&store, &mut state, &events);
    let root = RecoveryRoot {
        namespace: namespace.clone(),
        generation: 1,
        checkpoint: write_checkpoint(&store, &state).unwrap(),
        cursor: state.cursor.clone(),
        previous: None,
    };
    publish_root(&store, &root, None).unwrap();
    let roundtrip = checkpoint(&store, &root).unwrap();
    assert_eq!(
        roundtrip.streams.values().next().unwrap().head,
        state.streams.values().next().unwrap().head
    );
    let (historical, root) = prepare_restore(
        &store,
        &namespace,
        "pitr-target",
        Some(now - 30_000_000),
        now,
        60,
    )
    .unwrap();
    let stream = &historical.streams[&StreamKeyV1::from(&identity)];
    assert_eq!(stream.head.commit_lsn, 1);
    assert_eq!(stream.head.generation_start_lsn, 1);
    assert_eq!(historical.receipts.len(), 1);
    assert_eq!(
        historical.receipts.values().next().unwrap().token,
        first.client_request.unwrap()
    );
    assert_eq!(root.cursor.seq, 3);
    assert_eq!(stream.extents.len(), 1);
    let reader = crate::storage::reader::ArchiveReader::new(std::sync::Arc::new(store.clone()));
    let pages = reader
        .resolve(crate::storage::reader::PageReadPlan {
            identity: identity.clone(),
            base_lsn: 0,
            at_lsn: 1,
            page_nos: vec![2],
            local: vec![None],
            extents: stream.extents.clone(),
            archive_cursor: None,
            page_base: None,
        })
        .unwrap();
    assert!(
        matches!(&pages[0],crate::storage::reader::PageLookup::Found{page,..} if page==&vec![7;4096])
    );
    assert!(prepare_restore(
        &store,
        &namespace,
        "expired-target",
        Some(now - 61_000_000),
        now,
        60
    )
    .unwrap_err()
    .contains("PitrOutsideRetentionWindow"));
    assert!(prepare_restore(&store, &namespace, "future-target", Some(now + 1), now, 60).is_err());
    let (latest, _) = prepare_restore(&store, &namespace, "latest-target", None, now, 60).unwrap();
    assert_eq!(
        latest.streams[&StreamKeyV1::from(&identity)]
            .head
            .commit_lsn,
        2
    );
    assert_eq!(latest.receipts.len(), 2);
    let days = 24 * 60 * 60 * 1_000_000i64;
    assert!(prepare_restore(
        &store,
        &namespace,
        "day-29",
        Some(now - 30_000_000),
        now + 29 * days,
        DEFAULT_RETENTION_SECS
    )
    .is_ok());
    assert!(prepare_restore(
        &store,
        &namespace,
        "day-31",
        Some(now - 30_000_000),
        now + 31 * days,
        DEFAULT_RETENTION_SECS
    )
    .unwrap_err()
    .contains("PitrOutsideRetentionWindow"));
    // A cold database still has a valid latest restore even after 30 idle days.
    assert!(prepare_restore(
        &store,
        &namespace,
        "idle-latest",
        None,
        now + 31 * days,
        DEFAULT_RETENTION_SECS
    )
    .is_ok());
    // Pointer CAS rejects an old publisher, while immutable roots remain readable.
    let mut competing = root.clone();
    competing.generation += 1;
    assert!(publish_root(&store, &competing, None)
        .unwrap_err()
        .contains("CAS conflict"));
}

#[test]
fn unpublished_first_recovery_root_can_be_rebuilt_from_adopted_g0_commits() {
    let store = TestStore::default();
    let id = crate::model::protocol::tests::record(0, 1, 1).identity;
    let namespace = Namespace {
        cluster_id: "no-root".into(),
        region_id: id.storage_shard_id,
        incarnation: id.shard_incarnation,
    };
    let mut state = RecoveryState::empty(namespace.clone());
    let mut events = Vec::new();
    let empty = crate::model::sqlite_image::empty_base_digest(&id);
    append_event(
        &state,
        &mut events,
        1,
        EventPayload::StreamCreated {
            identity: id.clone(),
            manifest_digest: empty,
            created_at_micros: 1,
        },
    );
    archive(&store, &mut state, &events);
    assert!(current_root(&store, &namespace).unwrap().is_none());
    let (recovered, _) =
        prepare_restore(&store, &namespace, "first-root-target", None, 2, 60).unwrap();
    assert_eq!(recovered.cursor.seq, 1);
    assert_eq!(recovered.streams.len(), 1);
}

#[test]
fn replay_reuses_wire_digests_and_preserves_heads_receipts_and_corruption_checks() {
    use crate::model::protocol::ShardStateV1;
    let store = TestStore::default();
    let mut record = crate::model::protocol::tests::record_with_page_size(0, 1, 1, 4096);
    let now = 2_000_000_000_000_000;
    record.client_request = Some(RequestToken {
        id: new_key(now).unwrap(),
        digest: request_digest(b"replay"),
    });
    record.assign_request_identity().unwrap();
    let identity = record.identity.clone();
    let namespace = Namespace {
        cluster_id: "validated-replay".into(),
        region_id: identity.storage_shard_id,
        incarnation: identity.shard_incarnation,
    };
    let initial = RecoveryState::empty(namespace.clone());
    let mut events = Vec::new();
    append_event(
        &initial,
        &mut events,
        now,
        EventPayload::StreamCreated {
            created_at_micros: now,
            identity: identity.clone(),
            manifest_digest: crate::model::sqlite_image::empty_base_digest(&identity),
        },
    );
    append_event(
        &initial,
        &mut events,
        now + 1,
        EventPayload::CommitWal {
            command: record.encode().unwrap(),
        },
    );
    let mut state = initial.clone();
    archive(&store, &mut state, &events);
    let mut expected_head = ShardStateV1::new(identity.clone()).unwrap();
    expected_head
        .initialize_base(
            crate::model::sqlite_image::empty_base_digest(&identity),
            4096,
            1,
        )
        .unwrap();
    expected_head.apply_commit(&record.clone()).unwrap();
    expected_head.archived_lsn = expected_head.commit_lsn;
    expected_head.archived_commit_digest = expected_head.commit_digest;
    assert_eq!(
        state.streams[&StreamKeyV1::from(&identity)].head,
        expected_head
    );
    assert_eq!(state.cursor.event_digest, digest(events.last().unwrap()));
    let receipt = state.receipts.values().next().unwrap();
    assert_eq!(receipt.commit_digest, record.digest().unwrap());
    assert_eq!(receipt.token, record.client_request.unwrap());
    // Per-event/public and archive replay reach the same event cut.
    let mut single = initial.clone();
    for bytes in &events {
        single
            .apply_event(&RegionEvent::decode(bytes).unwrap())
            .unwrap();
    }
    assert_eq!(
        single.streams[&StreamKeyV1::from(&identity)].head,
        expected_head
    );
    assert_eq!(single.receipts, state.receipts);
    let commit_bytes = store
        .read_optional(&namespace.commit_key(1).unwrap(), journal::MAX_COMMIT_BYTES)
        .unwrap()
        .unwrap();
    let commit = ArchiveCommit::decode(&commit_bytes).unwrap();
    let mut corrupt = events.clone();
    *corrupt.last_mut().unwrap().last_mut().unwrap() ^= 1;
    let mut rejected = initial.clone();
    assert!(rejected.apply_archive(&commit, &corrupt).is_err());
    assert_eq!(rejected.encode().unwrap(), initial.encode().unwrap());
    let mut broken_chain = events.clone();
    broken_chain[1][20] ^= 1;
    assert!(rejected.apply_archive(&commit, &broken_chain).is_err());
    assert_eq!(rejected.encode().unwrap(), initial.encode().unwrap());
}

#[test]
fn recovery_enforces_live_gc_base_and_read_view_owner_boundaries() {
    let store = TestStore::default();
    let mut record = crate::model::protocol::tests::record_with_page_size(0, 1, 1, 4096);
    record.assign_request_identity().unwrap();
    let id = record.identity.clone();
    let mut state = RecoveryState::empty(Namespace {
        cluster_id: "transition-boundaries".into(),
        region_id: id.storage_shard_id,
        incarnation: id.shard_incarnation,
    });
    let mut events = Vec::new();
    append_event(
        &state,
        &mut events,
        1,
        EventPayload::StreamCreated {
            identity: id.clone(),
            created_at_micros: 1,
            manifest_digest: crate::model::sqlite_image::empty_base_digest(&id),
        },
    );
    append_event(
        &state,
        &mut events,
        2,
        EventPayload::CommitWal {
            command: record.encode().unwrap(),
        },
    );
    archive(&store, &mut state, &events);
    for payload in [
        EventPayload::GcAdvanced {
            identity: id.clone(),
            head_lsn: 1,
            head_digest: record.digest().unwrap(),
            floor: 1,
        },
        EventPayload::ReadViewChanged {
            identity: id.clone(),
            head_lsn: 1,
            head_digest: record.digest().unwrap(),
            token: [8; 32],
            owner: [9; 32],
            floor: Some(0),
        },
    ] {
        let event = RegionEvent {
            region_seq: state.cursor.seq + 1,
            committed_at_micros: 3,
            previous_digest: state.cursor.event_digest,
            payload,
        };
        let mut rejected = state.clone();
        assert!(
            rejected.apply_event(&event).is_err(),
            "recovery accepted a transition rejected by live apply: {:?}",
            event.payload
        );
        assert_eq!(rejected.encode().unwrap(), state.encode().unwrap());
    }
}
