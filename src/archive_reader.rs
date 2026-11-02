//! Resolve a fixed page view from a local tail and immutable per-stream Segment indexes.
use crate::journal::{self, ArchiveExtent, JournalObjectStore, StreamPageIndex};
use crate::protocol::WalIdentityV1;
use crate::raft_state::RegionPageLookup;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const INDEX_CACHE_BYTES: usize = 8 * 1024 * 1024;
const INDEX_CACHE_ENTRIES: usize = 128;

pub struct PageReadPlan {
    pub identity: WalIdentityV1,
    pub base_lsn: u64,
    pub at_lsn: u64,
    pub page_nos: Vec<u32>,
    pub local: Vec<Option<RegionPageLookup>>,
    pub extents: Vec<ArchiveExtent>,
    pub archive_cursor: Option<crate::raft_state::ArchiveExtentCursor>,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ReadStats {
    pub range_requests: u64,
    pub range_bytes: u64,
    pub index_cache_hits: u64,
    pub summary_skips: u64,
}

struct CacheEntry {
    extent: ArchiveExtent,
    index: Arc<StreamPageIndex>,
    bytes: usize,
}

#[derive(Default)]
struct Cache {
    entries: VecDeque<CacheEntry>,
    bytes: usize,
}

pub struct ArchiveReader {
    store: Arc<dyn JournalObjectStore>,
    cache: Mutex<Cache>,
    requests: AtomicU64,
    bytes: AtomicU64,
    hits: AtomicU64,
    skips: AtomicU64,
}

impl ArchiveReader {
    pub fn new(store: Arc<dyn JournalObjectStore>) -> Self {
        Self {
            store,
            cache: Mutex::new(Cache::default()),
            requests: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            skips: AtomicU64::new(0),
        }
    }
    pub fn stats(&self) -> ReadStats {
        ReadStats {
            range_requests: self.requests.load(Ordering::Relaxed),
            range_bytes: self.bytes.load(Ordering::Relaxed),
            index_cache_hits: self.hits.load(Ordering::Relaxed),
            summary_skips: self.skips.load(Ordering::Relaxed),
        }
    }
    fn range(&self, extent: &ArchiveExtent, offset: u64, length: u64) -> Result<Vec<u8>, String> {
        let bytes =
            self.store
                .read_range(&extent.segment.key, extent.segment.size, offset, length)?;
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        if bytes.len() as u64 != length {
            return Err("short archive range response".into());
        }
        Ok(bytes)
    }
    fn index(
        &self,
        extent: &ArchiveExtent,
        identity: &WalIdentityV1,
    ) -> Result<Arc<StreamPageIndex>, String> {
        {
            let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(position) = cache
                .entries
                .iter()
                .position(|e| e.extent == *extent && e.index.identity == *identity)
            {
                let entry = cache.entries.remove(position).expect("cache entry exists");
                let index = entry.index.clone();
                cache.entries.push_back(entry);
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(index);
            }
        }
        let bytes = self.range(extent, extent.index.offset, extent.index.length)?;
        let index = Arc::new(StreamPageIndex::decode(&bytes, extent, identity)?);
        let cached_bytes = std::mem::size_of::<CacheEntry>()
            + extent.segment.key.len()
            + std::mem::size_of::<StreamPageIndex>()
            + index.identity.tenant_id.len()
            + index.identity.db_id.len()
            + index.identity.timeline_id.len()
            + index.transactions.capacity() * std::mem::size_of::<journal::IndexedTxn>()
            + index
                .transactions
                .iter()
                .map(|tx| tx.frames.capacity() * std::mem::size_of::<journal::IndexedFrame>())
                .sum::<usize>();
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        // Concurrent misses may have fetched the same immutable index; keep one copy.
        if !cache.entries.iter().any(|entry| entry.extent == *extent) {
            while cache.bytes.saturating_add(cached_bytes) > INDEX_CACHE_BYTES
                || cache.entries.len() >= INDEX_CACHE_ENTRIES
            {
                let Some(entry) = cache.entries.pop_front() else {
                    break;
                };
                cache.bytes -= entry.bytes;
            }
            if cached_bytes <= INDEX_CACHE_BYTES {
                cache.bytes += cached_bytes;
                cache.entries.push_back(CacheEntry {
                    extent: extent.clone(),
                    index: index.clone(),
                    bytes: cached_bytes,
                });
            }
        }
        Ok(index)
    }
    pub fn resolve(&self, mut plan: PageReadPlan) -> Result<Vec<RegionPageLookup>, String> {
        let mut extents = std::mem::take(&mut plan.extents);
        loop {
            if plan.local.iter().all(Option::is_some) {
                break;
            }
            for extent in &extents {
                if plan.local.iter().all(Option::is_some) {
                    break;
                }
                if !plan
                    .page_nos
                    .iter()
                    .enumerate()
                    .any(|(i, &page)| plan.local[i].is_none() && extent.pages.may_affect(page))
                {
                    self.skips.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                let index = self.index(extent, &plan.identity)?;
                for tx in index
                    .transactions
                    .iter()
                    .rev()
                    .filter(|tx| tx.lsn > plan.base_lsn && tx.lsn <= plan.at_lsn)
                {
                    for (position, &page_no) in plan.page_nos.iter().enumerate() {
                        if plan.local[position].is_some() {
                            continue;
                        }
                        if tx.db_size < page_no {
                            plan.local[position] = Some(RegionPageLookup::PageAbsent);
                        } else if let Ok(frame) = tx
                            .frames
                            .binary_search_by_key(&page_no, |frame| frame.page_no)
                        {
                            let frame = &tx.frames[frame];
                            let bytes = self.range(extent, frame.offset, index.page_size as u64)?;
                            if journal::digest(&bytes) != frame.digest {
                                return Err("indexed page digest disagrees with range bytes".into());
                            }
                            plan.local[position] = Some(RegionPageLookup::Found {
                                page: bytes,
                                source_lsn: tx.lsn,
                            });
                        }
                    }
                }
            }
            if plan.local.iter().all(Option::is_some) {
                break;
            }
            extents = match plan.archive_cursor.as_mut() {
                Some(cursor) => cursor.next_batch()?,
                None => break,
            };
            if extents.is_empty() {
                break;
            }
        }
        Ok(plan
            .local
            .into_iter()
            .map(|page| page.unwrap_or(RegionPageLookup::NotInTail))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::{ArchiveCommit, EventPayload, Namespace, ObjectRef, RegionEvent};
    use crate::protocol::{tests::page_record, StreamKeyV1};
    use std::sync::atomic::AtomicBool;

    #[derive(Default)]
    struct Ranges {
        objects: journal::TestStore,
        reads: Mutex<Vec<(String, u64, u64)>>,
        short: AtomicBool,
    }
    impl JournalObjectStore for Ranges {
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
        let mut identity = crate::protocol::tests::record(0, 1, 1).identity;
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
        records: Vec<crate::protocol::WalTxnRecordV1>,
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
                    region_seq: i as u64 + 1,
                    previous_digest: chain,
                    payload: EventPayload::CommitWal {
                        command: record.encode().unwrap(),
                    },
                }
                .encode()
                .unwrap();
                chain = journal::digest(&bytes);
                bytes
            })
            .collect::<Vec<_>>();
        let namespace = Namespace {
            cluster_id: "range-tests".into(),
            region_id: identity.storage_shard_id,
            incarnation: identity.shard_incarnation,
        };
        let segment = journal::build_segment(&namespace, [0; 32], &events).unwrap();
        let hash = journal::digest(&segment);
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
        }
    }
    #[test]
    fn ranges_are_stream_scoped_snapshot_fixed_and_preserve_truncate_fences() {
        let (store, identity, extent, other) = fixture();
        let reader = ArchiveReader::new(store.clone());
        assert!(
            matches!(&reader.resolve(plan(identity.clone(),extent.clone(),1,2)).unwrap()[0],RegionPageLookup::Found {page,source_lsn:1} if page==&vec![7;4096])
        );
        assert!(matches!(
            reader
                .resolve(plan(identity.clone(), extent.clone(), 3, 2))
                .unwrap()[0],
            RegionPageLookup::PageAbsent
        ));
        assert!(
            matches!(&reader.resolve(plan(identity.clone(),extent.clone(),3,1)).unwrap()[0],RegionPageLookup::Found {page,source_lsn:3} if page==&vec![9;4096])
        );
        let reads = store.reads.lock().unwrap();
        assert!(reads
            .iter()
            .all(|(_, offset, length)| (*offset, *length)
                != (other.index.offset, other.index.length)));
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
        local.local[0] = Some(RegionPageLookup::Found {
            page: vec![10; 4096],
            source_lsn: 4,
        });
        let before = reader.stats().range_requests;
        reader.resolve(local).unwrap();
        assert_eq!(reader.stats().range_requests, before);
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
        assert!(reader.resolve(plan(identity, extent, 1, 2)).is_err());
    }

    #[test]
    fn negative_summary_avoids_io_inside_the_page_range_and_for_a_page_batch() {
        let identity = crate::protocol::tests::record(0, 1, 1).identity;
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
            vec![RegionPageLookup::NotInTail, RegionPageLookup::NotInTail]
        );
        assert_eq!(reader.stats().range_requests, 0);
        assert_eq!(reader.stats().summary_skips, 1);

        // A batch that also needs an actual frame must still load the index.
        let mut batch = plan(identity, extent, 2, 500);
        batch.page_nos.push(1000);
        batch.local.push(None);
        let result = reader.resolve(batch).unwrap();
        assert_eq!(result[0], RegionPageLookup::NotInTail);
        assert!(
            matches!(&result[1], RegionPageLookup::Found { page, source_lsn: 2 } if page == &vec![9;4096])
        );
        assert_eq!(reader.stats().range_requests, 2);
    }

    #[test]
    fn summaries_keep_truncation_visible_across_segments_and_historical_cuts() {
        let identity = crate::protocol::tests::record(0, 1, 1).identity;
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
        assert_eq!(
            reader.resolve(read).unwrap(),
            vec![RegionPageLookup::PageAbsent]
        );
        // No frame for page 2 exists in the new segment, but its shrink fence
        // must prevent reading the stale version from the old segment.
        assert_eq!(reader.stats().range_requests, 1);
        assert!(
            matches!(&reader.resolve(plan(identity,old,1,2)).unwrap()[0],RegionPageLookup::Found {page,source_lsn:1} if page==&vec![7;4096])
        );
    }
}
