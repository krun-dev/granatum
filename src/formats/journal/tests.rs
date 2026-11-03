use super::*;
use crate::storage::objects::{ObjectStore, TestStore};
use crate::storage::replay::replay_archive;

#[test]
fn page_summaries_never_exclude_written_pages_or_truncation_fences() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    for count in [2, 64, 4096, 32768] {
        let frames = (0..count)
            .map(|i| IndexedFrame {
                page_no: 1 + i * 31,
                offset: 0,
                digest: [1; 32],
            })
            .collect::<Vec<_>>();
        let mut index = StreamPageIndex {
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
                page_no: 1,
                offset: 0,
                digest: [2; 32],
            }],
        });
        index.transactions.push(IndexedTxn {
            lsn: 3,
            db_size: 2_000_000,
            frames: vec![IndexedFrame {
                page_no: 1,
                offset: 0,
                digest: [3; 32],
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
        "c899cb49fe7fae4ae423d0f70adc4d45f413eefce4948eefdc4138d4d292a423"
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
