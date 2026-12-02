use super::*;
use crate::storage::objects::{ObjectStore, TestStore};
use crate::storage::replay::replay_archive;

#[test]
fn compressed_archive_batches_stop_before_the_page_index_overflows() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let namespace = Namespace {
        cluster_id: "compressed-footer".into(),
        region_id: identity.storage_shard_id,
        incarnation: identity.shard_incarnation,
    };
    let mut record = crate::model::protocol::tests::page_batch_record_with_size(identity, 512, 512);
    let mut budget = SegmentBudget::new();
    let mut events = Vec::new();
    let mut chain = [0; 32];
    let mut prefix = None;
    for seq in 1..MAX_EVENTS as u64 {
        record.previous_lsn = seq - 1;
        record.commit_lsn = seq;
        record.assign_request_identity().unwrap();
        let bytes = record.encode().unwrap();
        let wal = ValidatedWalTxn::from_bytes(&bytes).unwrap();
        let event = RegionEvent::encode_validated_wal(seq, chain, seq as i64, &wal).unwrap();
        chain = digest(&event);
        if !budget.push(&event).unwrap() {
            prefix.get_or_insert(events.len());
        }
        events.push(event);
        if prefix.is_some_and(|n| events.len() == n + 32) {
            break;
        }
    }
    let prefix = prefix.expect("index budget must bind before the event count");
    assert!(events.iter().map(Vec::len).sum::<usize>() < TARGET_SEGMENT_BYTES);
    // The old byte-only selection fits its payload target but is unarchivable.
    assert!(build_segment(&namespace, [0; 32], &events)
        .unwrap_err()
        .contains("limit"));
    let layout = segment_layout(&namespace, [0; 32], &events[..prefix], &AnchorMap::new()).unwrap();
    assert!(layout.total - layout.event_end <= budget.footer_bytes as u64);
    assert!(layout.total - layout.event_end <= MAX_FOOTER_BYTES as u64);
    build_segment(&namespace, [0; 32], &events[..prefix]).unwrap();
    // The rejected event starts the next independently bounded batch.
    let mut next = SegmentBudget::new();
    for event in &events[prefix..] {
        assert!(next.push(event).unwrap());
    }
    build_segment(&namespace, [0; 32], &events[prefix..]).unwrap();
}

#[test]
fn page_summaries_never_exclude_written_pages_or_truncation_fences() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    for count in [2, 64, 4096, 32768] {
        let frames = (0..count)
            .map(|i| IndexedFrame {
                length: 4096,
                page_no: 1 + i * 31,
                offset: 0,
                digest: [1; 16],
            })
            .collect::<Vec<_>>();
        let mut index = StreamPageIndex {
            anchors: BTreeMap::new(),
            identity: identity.clone(),
            page_size: 4096,
            transactions: vec![IndexedTxn {
                lsn: 1,
                db_size: 2_000_000,
                frames,
            }],
        };
        let summary = index.page_summary();
        assert!(summary.is_valid());
        for frame in &index.transactions[0].frames {
            assert!(summary.may_affect(frame.page_no));
        }
        if count == 64 {
            assert!((1..1954).filter(|&page| !summary.may_affect(page)).count() > 1800);
        }
        // A shrink followed by growth still invalidates old high pages.
        index.transactions.push(IndexedTxn {
            lsn: 2,
            db_size: 3,
            frames: vec![IndexedFrame {
                length: 4096,
                page_no: 1,
                offset: 0,
                digest: [2; 16],
            }],
        });
        index.transactions.push(IndexedTxn {
            lsn: 3,
            db_size: 2_000_000,
            frames: vec![IndexedFrame {
                length: 4096,
                page_no: 1,
                offset: 0,
                digest: [3; 16],
            }],
        });
        let summary = index.page_summary();
        for page in [4, 500, 1_000_000, u32::MAX] {
            assert!(summary.may_affect(page));
        }
    }
}

fn fixture() -> (Vec<Vec<u8>>, ArchiveCommit, Vec<u8>) {
    let mut record = crate::model::protocol::tests::record(0, 1, 1);
    record.assign_request_identity().unwrap();
    let created = RegionEvent {
        committed_at_micros: 1,
        region_seq: 1,
        previous_digest: [0; 32],
        payload: EventPayload::StreamCreated {
            created_at_micros: 1,
            identity: record.identity.clone(),
            manifest_digest: [1; 32],
        },
    }
    .encode()
    .unwrap();
    let committed = RegionEvent {
        committed_at_micros: 1,
        region_seq: 2,
        previous_digest: digest(&created),
        payload: EventPayload::CommitWal {
            command: record.encode().unwrap(),
        },
    }
    .encode()
    .unwrap();
    let events = vec![created, committed];
    let namespace = Namespace {
        cluster_id: "cluster".into(),
        region_id: 7,
        incarnation: 3,
    };
    let segment = build_segment(&namespace, [0; 32], &events).unwrap();
    let (event_range_digest, last_event_digest, watermarks) =
        summarize(&events, 1, [0; 32]).unwrap();
    let hash = digest(&segment);
    let commit = ArchiveCommit {
        namespace: namespace.clone(),
        revision: 1,
        previous_commit_digest: [0; 32],
        previous_segment_digest: [0; 32],
        first_seq: 1,
        last_seq: 2,
        first_previous_event_digest: [0; 32],
        last_event_digest,
        event_range_digest,
        stream_summary_digest: summary_digest(&watermarks),
        segment: ObjectRef {
            key: namespace.segment_key(1, 2, hash).unwrap(),
            size: segment.len() as u64,
            digest: hash,
        },
    };
    (events, commit, segment)
}
#[test]
fn immutable_formats_round_trip_and_reject_invalid_extents_and_versions() {
    let (events, commit, segment) = fixture();
    assert_eq!(
        hex::encode(digest(&events[0])),
        "af07b65e315b87fbcb0b4d21f6e95f3d47522d585848332d3132382d56310000"
    );
    assert_eq!(decode_segment(&segment, &commit).unwrap(), events);
    assert_eq!(
        ArchiveCommit::decode(&commit.encode().unwrap()).unwrap(),
        commit
    );
    let mut unknown = events[0].clone();
    unknown[11] = (VERSION + 1) as u8;
    assert!(RegionEvent::decode(&unknown).is_err());
    let mut trailing = commit.encode().unwrap();
    trailing.push(0);
    assert!(ArchiveCommit::decode(&trailing).is_err());
    let mut wrong_segment = segment.clone();
    let n = wrong_segment.len();
    wrong_segment[n - 24..n - 16].copy_from_slice(&u64::MAX.to_be_bytes());
    let mut wrong_commit = commit.clone();
    wrong_commit.segment.digest = digest(&wrong_segment);
    assert!(decode_segment(&wrong_segment, &wrong_commit).is_err());
    let mut bad = events.clone();
    bad[1][20] = 9;
    assert!(summarize(&bad, 1, [0; 32]).is_err());
    let mut foreign = commit;
    foreign.namespace.region_id += 1;
    assert!(decode_segment(&segment, &foreign).is_err());
}
#[test]
fn replay_uses_only_adopted_objects_and_missing_segment_is_not_a_chain_end() {
    let (events, commit, segment) = fixture();
    let store = TestStore::default();
    store.put_immutable(&commit.segment.key, &segment).unwrap();
    assert_eq!(
        replay_archive(&store, &commit.namespace, |_| panic!(
            "orphan must not replay"
        ))
        .unwrap(),
        (0, 0)
    );
    let key = commit.namespace.commit_key(1).unwrap();
    store
        .put_immutable(&key, &commit.encode().unwrap())
        .unwrap();
    let mut replayed = Vec::new();
    assert_eq!(
        replay_archive(&store, &commit.namespace, |event| {
            replayed.push(event.encode()?);
            Ok(())
        })
        .unwrap(),
        (1, 2)
    );
    assert_eq!(replayed, events);
    store.0.lock().unwrap().remove(&commit.segment.key);
    assert!(replay_archive(&store, &commit.namespace, |_| Ok(()))
        .unwrap_err()
        .contains("missing"));
}

#[test]
fn prepared_archive_reuses_summary_and_preserves_chain_boundaries() {
    let (events, commit, original) = fixture();
    let (bytes, summary) =
        build_segment_with_summary(&commit.namespace, commit.previous_segment_digest, &events)
            .unwrap();
    assert_eq!(bytes, original);
    assert_eq!(
        summary,
        summarize(
            &events,
            commit.first_seq,
            commit.first_previous_event_digest
        )
        .unwrap()
    );
    assert_eq!(decode_segment(&bytes, &commit).unwrap(), events);
    let (extents, checked) = analyze_segment(&commit, &events).unwrap();
    assert_eq!(checked, summary);
    let previous = JournalState::default();
    let (built, prepared) = prepare_archive(&commit.namespace, &previous, &events).unwrap();
    assert_eq!(built, original);
    assert_eq!(prepared.commit, commit);
    assert_eq!(prepared.projection.extents, extents);
    assert_eq!(prepared.projection.watermarks, checked.2);
    assert_eq!(
        prepared.event_bytes,
        events.iter().map(|event| event.len() as u64).sum::<u64>()
    );
    let unrelated = JournalState {
        archived_event_digest: [1; 32],
        ..previous
    };
    assert!(prepare_archive(&commit.namespace, &unrelated, &events).is_err());
    let mut wrong = commit.clone();
    wrong.first_previous_event_digest = [99; 32];
    assert!(analyze_segment(&wrong, &events).is_err());
    wrong = commit.clone();
    wrong.first_seq += 1;
    wrong.last_seq += 1;
    assert!(analyze_segment(&wrong, &events).is_err());
}

#[test]
fn metadata_access_does_not_weaken_event_frame_validation() {
    let mut record = crate::model::protocol::tests::record(0, 1, 1);
    record.assign_request_identity().unwrap();
    let command = record.encode().unwrap();
    assert_eq!(
        WalTxnRecordV1::encoded_identity(&command).unwrap(),
        record.identity
    );
    assert_eq!(
        WalTxnRecordV1::encoded_position(&command).unwrap(),
        (record.commit_lsn, record.digest().unwrap())
    );
    let event = RegionEvent {
        region_seq: 1,
        committed_at_micros: 1,
        previous_digest: [0; 32],
        payload: EventPayload::CommitWal { command },
    };
    let mut bytes = event.encode().unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    assert!(RegionEvent::decode(&bytes).is_err());
}

#[test]
fn read_view_floor_roundtrip_does_not_alias_maximum_lsn_with_release() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    for floor in [None, Some(0), Some(u64::MAX)] {
        let event = RegionEvent {
            region_seq: 1,
            committed_at_micros: 1,
            previous_digest: [0; 32],
            payload: EventPayload::ReadViewChanged {
                identity: identity.clone(),
                head_lsn: u64::MAX,
                head_digest: [1; 32],
                token: [2; 32],
                owner: [3; 32],
                floor,
            },
        };
        let decoded = RegionEvent::decode(&event.encode().unwrap()).unwrap();
        assert_eq!(event, decoded);
    }
}
