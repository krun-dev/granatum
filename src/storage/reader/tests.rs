use super::*;
use crate::formats::journal::{ArchiveCommit, EventPayload, Namespace, RegionEvent};
use crate::model::objects::ObjectRef;
use crate::model::protocol::{
    tests::{noise_page, page_record, randomize_record},
    StreamKeyV1,
};
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;

#[derive(Default)]
struct Ranges {
    objects: crate::storage::objects::TestStore,
    reads: Mutex<Vec<(String, u64, u64)>>,
    short: AtomicBool,
}
impl ObjectStore for Ranges {
    fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
        self.objects.put_immutable(key, bytes)
    }
    fn read_optional(&self, _: &str, _: usize) -> Result<Option<Vec<u8>>, String> {
        Err("page reads must not fetch complete objects".into())
    }
    fn read_range(
        &self,
        key: &str,
        size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        self.reads
            .lock()
            .unwrap()
            .push((key.into(), offset, length));
        let mut bytes = self.objects.read_range(key, size, offset, length)?;
        if self.short.swap(false, Ordering::SeqCst) {
            bytes.pop();
        }
        Ok(bytes)
    }
}
fn fixture() -> (Arc<Ranges>, WalIdentityV1, ArchiveExtent, ArchiveExtent) {
    let mut identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    identity.storage_shard_id = 41;
    let mut other = identity.clone();
    other.db_id = "other-stream".into();
    let records = [
        page_record(identity.clone(), 0, 1, 2, 2, 7),
        page_record(other.clone(), 0, 1, 1, 1, 99),
        page_record(identity.clone(), 1, 2, 1, 1, 8),
        page_record(identity.clone(), 2, 3, 1, 2, 9),
    ];
    let (store, extents) = fixture_records(records.to_vec());
    (
        store,
        identity.clone(),
        extents[&StreamKeyV1::from(&identity)].clone(),
        extents[&StreamKeyV1::from(&other)].clone(),
    )
}
fn fixture_records(
    records: Vec<crate::model::protocol::WalTxnRecordV1>,
) -> (
    Arc<Ranges>,
    std::collections::BTreeMap<StreamKeyV1, ArchiveExtent>,
) {
    let identity = records[0].identity.clone();
    let mut chain = [0; 32];
    let events = records
        .into_iter()
        .enumerate()
        .map(|(i, record)| {
            let bytes = RegionEvent {
                committed_at_micros: 1,
                region_seq: i as u64 + 1,
                previous_digest: chain,
                payload: EventPayload::CommitWal {
                    command: record.encode().unwrap(),
                },
            }
            .encode()
            .unwrap();
            chain = crate::model::objects::digest(&bytes);
            bytes
        })
        .collect::<Vec<_>>();
    let namespace = Namespace {
        cluster_id: "range-tests".into(),
        region_id: identity.storage_shard_id,
        incarnation: identity.shard_incarnation,
    };
    let segment = journal::build_segment(&namespace, [0; 32], &events).unwrap();
    let hash = crate::model::objects::digest(&segment);
    let (range, last, watermarks) = journal::summarize(&events, 1, [0; 32]).unwrap();
    let commit = ArchiveCommit {
        namespace: namespace.clone(),
        revision: 1,
        previous_commit_digest: [0; 32],
        previous_segment_digest: [0; 32],
        first_seq: 1,
        last_seq: events.len() as u64,
        first_previous_event_digest: [0; 32],
        last_event_digest: last,
        event_range_digest: range,
        stream_summary_digest: journal::summary_digest(&watermarks),
        segment: ObjectRef {
            key: namespace.segment_key(1, events.len() as u64, hash).unwrap(),
            size: segment.len() as u64,
            digest: hash,
        },
    };
    journal::decode_segment(&segment, &commit).unwrap();
    let extents = journal::segment_extents(&commit, &events).unwrap();
    let store = Arc::new(Ranges::default());
    store.put_immutable(&commit.segment.key, &segment).unwrap();
    (store, extents)
}
fn plan(identity: WalIdentityV1, extent: ArchiveExtent, lsn: u64, page: u32) -> PageReadPlan {
    PageReadPlan {
        identity,
        base_lsn: 0,
        at_lsn: lsn,
        page_nos: vec![page],
        local: vec![None],
        extents: vec![extent],
        archive_cursor: None,
        page_base: None,
    }
}
#[test]
fn ranges_are_stream_scoped_snapshot_fixed_and_preserve_truncate_fences() {
    let (store, identity, extent, other) = fixture();
    let reader = ArchiveReader::new(store.clone());
    assert!(
        matches!(&reader.resolve(plan(identity.clone(),extent.clone(),1,2)).unwrap()[0],PageLookup::Found {page,source_lsn:1} if page==&vec![7;4096])
    );
    assert!(matches!(
        reader
            .resolve(plan(identity.clone(), extent.clone(), 3, 2))
            .unwrap()[0],
        PageLookup::PageAbsent
    ));
    assert!(
        matches!(&reader.resolve(plan(identity.clone(),extent.clone(),3,1)).unwrap()[0],PageLookup::Found {page,source_lsn:3} if page==&vec![9;4096])
    );
    let reads = store.reads.lock().unwrap();
    assert!(reads
        .iter()
        .all(|(_, offset, length)| (*offset, *length) != (other.index.offset, other.index.length)));
    assert!(reads
        .iter()
        .all(|(_, _, length)| *length < extent.segment.size));
    assert_eq!(
        reads
            .iter()
            .filter(|(_, offset, _)| *offset == extent.index.offset)
            .count(),
        1
    );
    assert!(reader.stats().index_cache_hits >= 2);
    drop(reads);
    let mut local = plan(identity, extent, 4, 2);
    local.local[0] = Some(PageLookup::Found {
        page: vec![10; 4096],
        source_lsn: 4,
    });
    let before = reader.stats().range_requests;
    reader.resolve(local).unwrap();
    assert_eq!(reader.stats().range_requests, before);
}
#[test]
fn warm_archive_indexes_still_validate_the_requested_identity_and_extent() {
    let (store, identity, extent, _) = fixture();
    let reader = ArchiveReader::new(store);
    let original = reader.index(&extent, &identity).unwrap();

    let mut other_identity = identity.clone();
    other_identity.placement_epoch += 1;
    assert!(reader.index(&extent, &other_identity).is_err());
    let mut other_extent = extent.clone();
    other_extent.logical_page_count += 1;
    assert!(reader.index(&other_extent, &identity).is_err());
    let mut other_extent = extent.clone();
    other_extent.index.digest[0] ^= 1;
    assert!(reader.index(&other_extent, &identity).is_err());
    let mut other_extent = extent.clone();
    other_extent.segment.size += 1;
    assert!(reader.index(&other_extent, &identity).is_err());

    let cached = reader.index(&extent, &identity).unwrap();
    assert!(Arc::ptr_eq(&original, &cached));
    assert_eq!(reader.stats().index_cache_hits, 1);
}

#[test]
fn compaction_windows_preserve_snapshot_truncation_and_shared_physical_metrics() {
    let (store, identity, extent, _) = fixture();
    let foreground = ArchiveReader::new(store.clone());
    // Fill metadata using the original narrow index read before compaction.
    foreground.index(&extent, &identity).unwrap();
    let compact = foreground.for_compaction();
    assert!(
        matches!(&compact.resolve(plan(identity.clone(), extent.clone(), 1, 2)).unwrap()[0],
        PageLookup::Found { page, source_lsn: 1 } if page == &vec![7;4096])
    );
    assert!(
        matches!(&compact.resolve(plan(identity.clone(), extent.clone(), 3, 1)).unwrap()[0],
        PageLookup::Found { page, source_lsn: 3 } if page == &vec![9;4096])
    );
    assert_eq!(
        compact
            .resolve(plan(identity.clone(), extent.clone(), 3, 2))
            .unwrap(),
        vec![PageLookup::PageAbsent]
    );
    assert_eq!(foreground.stats().range_requests, 2);
    assert_eq!(store.reads.lock().unwrap().len(), 2);
    // Cancelling a fresh reconstruction must not issue even a speculative GET.
    assert!(compact
        .resolve_cancellable(plan(identity.clone(), extent.clone(), 1, 2), || true)
        .is_err());
    assert_eq!(foreground.stats().range_requests, 2);
    drop(compact);
    foreground.resolve(plan(identity, extent, 1, 2)).unwrap();
    assert_eq!(foreground.stats().range_requests, 3);
    assert!(store.reads.lock().unwrap().last().unwrap().2 < 4096);
}

#[test]
fn short_index_or_page_ranges_fail_without_falling_back_to_an_older_page() {
    let (store, identity, extent, _) = fixture();
    let reader = ArchiveReader::new(store.clone());
    store.short.store(true, Ordering::SeqCst);
    assert!(reader
        .resolve(plan(identity.clone(), extent.clone(), 1, 2))
        .is_err());
    reader
        .resolve(plan(identity.clone(), extent.clone(), 1, 2))
        .unwrap();
    store.short.store(true, Ordering::SeqCst);
    assert!(reader.resolve(plan(identity, extent, 3, 1)).is_err());
}

#[test]
fn negative_summary_avoids_io_inside_the_page_range_and_for_a_page_batch() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let records = vec![
        page_record(identity.clone(), 0, 1, 1, 1000, 7),
        page_record(identity.clone(), 1, 2, 1000, 1000, 9),
    ];
    let (store, extents) = fixture_records(records);
    let extent = extents[&StreamKeyV1::from(&identity)].clone();
    let reader = ArchiveReader::new(store);
    // Both pages fall within the coarse [1, 1000] range. Only the Bloom
    // filter can rule them out without downloading the exact page index.
    let mut batch = plan(identity.clone(), extent.clone(), 2, 500);
    batch.page_nos.push(501);
    batch.local.push(None);
    assert_eq!(
        reader.resolve(batch).unwrap(),
        vec![PageLookup::NotInTail, PageLookup::NotInTail]
    );
    assert_eq!(reader.stats().range_requests, 0);
    assert_eq!(reader.stats().summary_skips, 1);

    // A batch that also needs an actual frame must still load the index.
    let mut batch = plan(identity, extent, 2, 500);
    batch.page_nos.push(1000);
    batch.local.push(None);
    let result = reader.resolve(batch).unwrap();
    assert_eq!(result[0], PageLookup::NotInTail);
    assert!(
        matches!(&result[1], PageLookup::Found { page, source_lsn: 2 } if page == &vec![9;4096])
    );
    assert_eq!(reader.stats().range_requests, 2);
}

#[test]
fn cancelled_page_reconstruction_does_not_start_remote_io() {
    let (store, identity, extent, _) = fixture();
    let reader = ArchiveReader::new(store);
    assert!(reader
        .resolve_cancellable(plan(identity, extent, 1, 2), || true)
        .unwrap_err()
        .contains("cancelled"));
    assert_eq!(reader.stats().range_requests, 0);
}

#[test]
fn adjacent_transaction_pages_share_a_bounded_range_read() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let (store, extents) = fixture_records(vec![crate::model::protocol::tests::page_batch_record(
        identity.clone(),
        64,
    )]);
    let extent = extents[&StreamKeyV1::from(&identity)].clone();
    let reader = ArchiveReader::new(store.clone());
    let mut read = plan(identity, extent, 1, 1);
    read.page_nos = (1..=64).rev().collect();
    read.local = vec![None; 64];
    let pages = reader.resolve(read).unwrap();
    for (i, value) in pages.iter().enumerate() {
        assert!(
            matches!(value,PageLookup::Found{page,source_lsn:1} if page==&vec![(64-i) as u8;4096])
        );
    }
    assert_eq!(reader.stats().range_requests, 2); // one index, one shared data range.
    assert!(store
        .reads
        .lock()
        .unwrap()
        .iter()
        .all(|(_, _, length)| *length <= 1024 * 1024));
}

#[test]
fn summaries_keep_truncation_visible_across_segments_and_historical_cuts() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let (old_store, old_extents) =
        fixture_records(vec![page_record(identity.clone(), 0, 1, 2, 2, 7)]);
    let (new_store, new_extents) = fixture_records(vec![
        page_record(identity.clone(), 1, 2, 1, 1, 8),
        page_record(identity.clone(), 2, 3, 1, 2, 9),
    ]);
    let old = old_extents[&StreamKeyV1::from(&identity)].clone();
    let new = new_extents[&StreamKeyV1::from(&identity)].clone();
    let bytes = old_store
        .objects
        .read_optional(&old.segment.key, old.segment.size as usize)
        .unwrap()
        .unwrap();
    new_store.put_immutable(&old.segment.key, &bytes).unwrap();
    let reader = ArchiveReader::new(new_store);
    let mut read = plan(identity.clone(), new, 3, 2);
    read.extents.push(old.clone());
    assert_eq!(reader.resolve(read).unwrap(), vec![PageLookup::PageAbsent]);
    // No frame for page 2 exists in the new segment, but its shrink fence
    // must prevent reading the stale version from the old segment.
    assert_eq!(reader.stats().range_requests, 1);
    assert!(
        matches!(&reader.resolve(plan(identity,old,1,2)).unwrap()[0],PageLookup::Found {page,source_lsn:1} if page==&vec![7;4096])
    );
}

#[test]
fn selected_pages_across_transactions_share_one_range_and_keep_their_lsn() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let (store, extents) = fixture_records(vec![
        page_record(identity.clone(), 0, 1, 1, 2, 11),
        page_record(identity.clone(), 1, 2, 2, 2, 22),
    ]);
    let extent = extents[&StreamKeyV1::from(&identity)].clone();
    let reader = ArchiveReader::new(store);
    let mut read = plan(identity, extent, 2, 1);
    read.page_nos = vec![1, 2];
    read.local = vec![None, None];
    let result = reader.resolve(read).unwrap();
    assert_eq!(
        result,
        vec![
            PageLookup::Found {
                page: vec![11; 4096],
                source_lsn: 1
            },
            PageLookup::Found {
                page: vec![22; 4096],
                source_lsn: 2
            }
        ]
    );
    assert_eq!(
        reader.stats().range_requests,
        2,
        "one index and one cross-transaction range"
    );
}

#[test]
fn disjoint_foreground_ranges_keep_order_and_reuse_across_read_plans() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let (store, extents) = fixture_records(vec![randomize_record(
        crate::model::protocol::tests::page_batch_record(identity.clone(), 128),
    )]);
    let extent = extents[&StreamKeyV1::from(&identity)].clone();
    let reader = ArchiveReader::new(store);
    let read = || {
        let mut p = plan(identity.clone(), extent.clone(), 1, 1);
        p.page_nos = vec![120, 2, 90, 30, 80, 50, 60, 70, 10];
        p.local = vec![None; p.page_nos.len()];
        p
    };
    for _ in 0..2 {
        for (page_no, found) in read().page_nos.iter().zip(reader.resolve(read()).unwrap()) {
            assert!(
                matches!(found, PageLookup::Found { page, source_lsn: 1 } if page == noise_page(*page_no as u8,4096))
            );
        }
        assert_eq!(
            reader.stats().range_requests,
            10,
            "one index + nine disjoint pages; repeat must reuse them"
        );
    }
}

#[test]
fn logical_scan_with_scattered_physical_frames_does_not_widen_every_get() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let mut other = identity.clone();
    other.db_id = "interleaved".into();
    let mut records = Vec::new();
    for i in 0..16 {
        records.push(page_record(
            identity.clone(),
            i,
            i + 1,
            i as u32 + 1,
            16,
            i as u8 + 1,
        ));
        records.push(page_record(other.clone(), i, i + 1, 1, 1, 99));
    }
    let (store, extents) = fixture_records(records.into_iter().map(randomize_record).collect());
    let extent = extents[&StreamKeyV1::from(&identity)].clone();
    let index_offset = extent.index.offset;
    let reader = ArchiveReader::new(store.clone());
    let mut p = plan(identity, extent, 16, 1);
    p.page_nos = (1..=16).collect();
    p.local = vec![None; 16];
    for (i, found) in reader.resolve(p).unwrap().into_iter().enumerate() {
        assert!(
            matches!(found, PageLookup::Found { page, .. } if page == noise_page(i as u8 + 1,4096))
        );
    }
    let reads = store.reads.lock().unwrap();
    assert_eq!(reads.len(), 17);
    assert!(reads
        .iter()
        .filter(|(_, offset, _)| *offset != index_offset)
        .all(|(_, _, length)| *length == 4096 + crate::model::page_codec::HEADER_BYTES as u64));
}

#[test]
fn sequential_foreground_batches_reuse_one_physical_scan_window() {
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let (store, extents) = fixture_records(vec![randomize_record(
        crate::model::protocol::tests::page_batch_record(identity.clone(), 128),
    )]);
    let extent = extents[&StreamKeyV1::from(&identity)].clone();
    let reader = ArchiveReader::new(store.clone());
    for start in [1, 17] {
        let mut p = plan(identity.clone(), extent.clone(), 1, start);
        p.page_nos = (start..start + 16).collect();
        p.local = vec![None; 16];
        for (i, found) in reader.resolve(p).unwrap().into_iter().enumerate() {
            assert!(
                matches!(found, PageLookup::Found { page, source_lsn: 1 } if page == noise_page((start as usize + i) as u8,4096))
            );
        }
        assert_eq!(
            reader.stats().range_requests,
            2,
            "one index and one shared scan window"
        );
    }
    assert_eq!(store.reads.lock().unwrap()[1].2, 256 * 1024);
}
