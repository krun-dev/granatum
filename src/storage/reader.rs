//! Resolve a fixed page view from a local tail and immutable per-stream Segment indexes.
use crate::formats::journal::{self, ArchiveExtent, StreamPageIndex};
use crate::model::{objects::ObjectRef, protocol::WalIdentityV1};
use crate::storage::object_cache::ObjectCache;
use crate::storage::objects::ObjectStore;

use moka::{policy::EvictionPolicy, sync::Cache, Equivalent};
use std::borrow::Borrow;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const INDEX_CACHE_BYTES: usize = 32 * 1024 * 1024;
const INDEX_CACHE_ENTRIES: usize = 4096;

pub trait ExtentCursor: Send {
    fn next_batch(&mut self) -> Result<Vec<ArchiveExtent>, String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageLookup {
    Found {
        page: Vec<u8>,
        source_lsn: u64,
    },
    /// A retained commit truncated the database below this page. Callers must
    /// not fall back to an older tail record or the S3 base, which would
    /// resurrect bytes that SQLite had already discarded.
    PageAbsent,
    NotInTail,
}

pub struct PageReadPlan {
    pub identity: WalIdentityV1,
    pub base_lsn: u64,
    pub at_lsn: u64,
    pub page_nos: Vec<u32>,
    pub local: Vec<Option<PageLookup>>,
    pub extents: Vec<ArchiveExtent>,
    pub archive_cursor: Option<Box<dyn ExtentCursor>>,
    pub page_base: Option<crate::formats::page_base::InstalledBase>,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ReadStats {
    pub range_requests: u64,
    pub range_bytes: u64,
    pub index_cache_hits: u64,
    pub summary_skips: u64,
    pub base_cache_hits: u64,
    pub base_range_requests: u64,
    pub object_cache_hits: u64,
    pub object_cache_downloads: u64,
    pub object_cache_download_bytes: u64,
    pub object_cache_evictions: u64,
    pub object_cache_corruptions: u64,
    pub object_cache_install_failures: u64,
    pub object_cache_resident_bytes: u64,
    pub journal_cache_hits: u64,
    pub journal_cache_evictions: u64,
    pub journal_cache_corruptions: u64,
    pub journal_cache_install_failures: u64,
    pub journal_cache_resident_bytes: u64,
}

#[derive(PartialEq, Eq)]
struct IndexKey<E, I>(E, I);

impl<E: Borrow<ArchiveExtent>, I> Hash for IndexKey<E, I> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let extent = self.0.borrow();
        extent.segment.digest.hash(state);
        extent.index.offset.hash(state);
        extent.index.digest.hash(state);
    }
}

impl Equivalent<IndexKey<ArchiveExtent, WalIdentityV1>>
    for IndexKey<&ArchiveExtent, &WalIdentityV1>
{
    fn equivalent(&self, key: &IndexKey<ArchiveExtent, WalIdentityV1>) -> bool {
        self.0 == &key.0 && self.1 == &key.1
    }
}

impl IndexKey<ArchiveExtent, WalIdentityV1> {
    fn weight(&self, index: &StreamPageIndex) -> u32 {
        let identity_bytes = |identity: &WalIdentityV1| {
            identity.tenant_id.capacity()
                + identity.db_id.capacity()
                + identity.timeline_id.capacity()
        };
        let bytes = std::mem::size_of::<Self>()
            + self.0.segment.key.capacity()
            + identity_bytes(&self.1)
            + std::mem::size_of::<StreamPageIndex>()
            + identity_bytes(&index.identity)
            + index
                .anchors
                .values()
                .map(|b| b.capacity() + 48)
                .sum::<usize>()
            + index.transactions.capacity() * std::mem::size_of::<journal::IndexedTxn>()
            + index
                .transactions
                .iter()
                .map(|tx| tx.frames.capacity() * std::mem::size_of::<journal::IndexedFrame>())
                .sum::<usize>();
        // The minimum weight also caps the number of resident entries.
        u32::try_from(bytes.max(INDEX_CACHE_BYTES / INDEX_CACHE_ENTRIES)).unwrap_or(u32::MAX)
    }
}

pub struct ArchiveReader {
    store: Arc<dyn ObjectStore>,
    pub(crate) bases: Arc<crate::storage::base_reader::BaseReader>,
    journal_disk: Option<Arc<ObjectCache>>,
    cache: Cache<IndexKey<ArchiveExtent, WalIdentityV1>, Arc<StreamPageIndex>>,
    ranges: Arc<crate::storage::range_cache::RangeStats>,
    foreground: Arc<crate::storage::range_cache::RangeCache>,
    prefetch: Option<crate::storage::range_cache::RangeCache>,
    hits: Arc<AtomicU64>,
    skips: Arc<AtomicU64>,
}

impl Drop for ArchiveReader {
    fn drop(&mut self) {
        if self.prefetch.is_none() {
            if let Some(disk) = &self.journal_disk {
                disk.wait_for_download();
            }
        }
    }
}

impl ArchiveReader {
    pub(crate) fn uses_store(&self, store: &Arc<dyn ObjectStore>) -> bool {
        Arc::ptr_eq(&self.store, store)
    }

    pub fn with_disk_cache(
        store: Arc<dyn ObjectStore>,
        root: &std::path::Path,
        namespace: String,
        capacity: u64,
    ) -> Result<Self, String> {
        let mut reader = Self::new(store.clone());
        let bases = crate::storage::base_reader::BaseReader::new(store)
            .with_disk_cache(root, namespace, capacity)?;
        reader.bases = Arc::new(bases);
        Ok(reader)
    }
    pub(crate) fn enable_journal_disk_cache(
        &mut self,
        root: &std::path::Path,
        namespace: String,
        capacity: u64,
    ) -> Result<(), String> {
        let disk = Arc::new(ObjectCache::open_with_limit(
            root,
            namespace,
            capacity,
            journal::MAX_SEGMENT_BYTES as u64,
        )?);
        self.foreground = Arc::new(crate::storage::range_cache::RangeCache::new(
            self.store.clone(),
            self.ranges.clone(),
            Some(disk.clone()),
        ));
        self.journal_disk = Some(disk);
        Ok(())
    }
    pub(crate) fn retain_journal_segment(
        &self,
        store: &dyn ObjectStore,
        object: &ObjectRef,
        bytes: &[u8],
    ) {
        if let Some(cache) = self.journal_disk.as_ref().filter(|_| {
            std::ptr::addr_eq(self.store.as_ref(), store)
                || self.store.cache_namespace() == store.cache_namespace()
        }) {
            cache.retain(object, bytes);
        }
    }

    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        let ranges = Arc::new(crate::storage::range_cache::RangeStats::default());
        Self {
            foreground: Arc::new(crate::storage::range_cache::RangeCache::new(
                store.clone(),
                ranges.clone(),
                None,
            )),
            journal_disk: None,
            bases: Arc::new(crate::storage::base_reader::BaseReader::new(store.clone())),
            store,
            cache: Cache::builder()
                .max_capacity(INDEX_CACHE_BYTES as u64)
                .eviction_policy(EvictionPolicy::lru())
                .weigher(
                    |key: &IndexKey<ArchiveExtent, WalIdentityV1>, index: &Arc<StreamPageIndex>| {
                        key.weight(index)
                    },
                )
                .build(),
            ranges,
            prefetch: None,
            hits: Arc::new(AtomicU64::new(0)),
            skips: Arc::new(AtomicU64::new(0)),
        }
    }
    /// Task-scoped physical windows, with shared metadata and physical I/O metrics.
    /// Foreground physical ranges remain shared across connections and sessions.
    pub(crate) fn for_compaction(&self) -> Self {
        Self {
            foreground: self.foreground.clone(),
            store: self.store.clone(),
            bases: self.bases.clone(),
            journal_disk: self.journal_disk.clone(),
            cache: self.cache.clone(),
            ranges: self.ranges.clone(),
            hits: self.hits.clone(),
            skips: self.skips.clone(),
            prefetch: Some(crate::storage::range_cache::RangeCache::compaction(
                self.store.clone(),
                self.ranges.clone(),
                self.journal_disk.clone(),
            )),
        }
    }
    pub(crate) fn object_store(&self) -> Arc<dyn ObjectStore> {
        self.store.clone()
    }
    pub fn stats(&self) -> ReadStats {
        let (base_requests, base_bytes, base_hits) = self.bases.stats();
        let disk = self.bases.disk_stats();
        let journal = self
            .journal_disk
            .as_ref()
            .map_or_else(Default::default, |cache| cache.stats());
        ReadStats {
            object_cache_hits: disk.hits,
            object_cache_downloads: disk.downloads,
            object_cache_download_bytes: disk.download_bytes,
            object_cache_evictions: disk.evictions,
            object_cache_corruptions: disk.corruptions,
            object_cache_install_failures: disk.install_failures,
            object_cache_resident_bytes: disk.resident_bytes,
            journal_cache_hits: journal.hits,
            journal_cache_evictions: journal.evictions,
            journal_cache_corruptions: journal.corruptions,
            journal_cache_install_failures: journal.install_failures,
            journal_cache_resident_bytes: journal.resident_bytes,
            base_cache_hits: base_hits,
            base_range_requests: base_requests,
            range_requests: self.ranges.requests.load(Ordering::Relaxed)
                + base_requests
                + journal.downloads,
            range_bytes: self.ranges.bytes.load(Ordering::Relaxed)
                + base_bytes
                + journal.download_bytes,
            index_cache_hits: self.hits.load(Ordering::Relaxed),
            summary_skips: self.skips.load(Ordering::Relaxed),
        }
    }
    fn range(&self, extent: &ArchiveExtent, offset: u64, length: u64) -> Result<Vec<u8>, String> {
        if let Some(prefetch) = &self.prefetch {
            return prefetch.read(&extent.segment, offset, length, false);
        }
        self.foreground.read(&extent.segment, offset, length, false)
    }
    fn page_range(
        &self,
        extent: &ArchiveExtent,
        offset: u64,
        length: u64,
        scan: bool,
    ) -> Result<Vec<u8>, String> {
        if self.prefetch.is_some() {
            self.range(extent, offset, length)
        } else {
            self.foreground.read(&extent.segment, offset, length, scan)
        }
    }

    pub(crate) fn index(
        &self,
        extent: &ArchiveExtent,
        identity: &WalIdentityV1,
    ) -> Result<Arc<StreamPageIndex>, String> {
        if let Some(index) = self.cache.get(&IndexKey(extent, identity)) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(index);
        }
        let cached = self
            .cache
            .entry(IndexKey(extent.clone(), identity.clone()))
            .or_try_insert_with(|| {
                let bytes = self.range(extent, extent.index.offset, extent.index.length)?;
                StreamPageIndex::decode(&bytes, extent, identity).map(Arc::new)
            })
            .map_err(Arc::unwrap_or_clone)?;
        if cached.is_fresh() {
            // Apply weighted eviction after admission to limit transient residency.
            self.cache.run_pending_tasks();
        } else {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        Ok(cached.into_value())
    }
    pub fn resolve(&self, plan: PageReadPlan) -> Result<Vec<PageLookup>, String> {
        self.resolve_cancellable(plan, || false)
    }
    pub(crate) fn resolve_cancellable(
        &self,
        mut plan: PageReadPlan,
        cancelled: impl Fn() -> bool,
    ) -> Result<Vec<PageLookup>, String> {
        let scan = plan.page_nos.windows(16).any(|run| {
            run.windows(2)
                .all(|pair| pair[0].checked_add(1) == Some(pair[1]))
        });
        let mut extents = std::mem::take(&mut plan.extents);
        loop {
            if cancelled() {
                return Err("page reconstruction cancelled".into());
            }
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
                if cancelled() {
                    return Err("page reconstruction cancelled".into());
                }
                let index = self.index(extent, &plan.identity)?;
                let mut frames = Vec::new();
                let mut selected = vec![false; plan.page_nos.len()];
                for tx in index
                    .transactions
                    .iter()
                    .rev()
                    .filter(|tx| tx.lsn > plan.base_lsn && tx.lsn <= plan.at_lsn)
                {
                    for (position, &page_no) in plan.page_nos.iter().enumerate() {
                        if plan.local[position].is_some() || selected[position] {
                            continue;
                        }
                        if tx.db_size < page_no {
                            plan.local[position] = Some(PageLookup::PageAbsent);
                        } else if let Ok(i) = tx
                            .frames
                            .binary_search_by_key(&page_no, |frame| frame.page_no)
                        {
                            selected[position] = true;
                            frames.push((position, &tx.frames[i], tx.lsn));
                        }
                    }
                }
                frames.sort_by_key(|(_, frame, _)| frame.offset);
                let mut groups = Vec::new();
                let mut first = 0;
                while first < frames.len() {
                    if cancelled() {
                        return Err("page reconstruction cancelled".into());
                    }
                    let start = frames[first].1.offset;
                    let mut end = start + frames[first].1.length as u64;
                    let mut last = first + 1;
                    // Read adjacent WAL frames together, including their small
                    // record headers. This keeps bulk compaction from issuing
                    // one object-store request per 4 KiB page.
                    while last < frames.len() {
                        let next = frames[last].1.offset;
                        if next > end + 4096
                            || next + frames[last].1.length as u64 - start > 1024 * 1024
                        {
                            break;
                        }
                        end = next + frames[last].1.length as u64;
                        last += 1;
                    }
                    // Logical continuity alone is insufficient: interleaved
                    // streams or scattered updates must retain narrow reads.
                    groups.push((first, last, start, end - start, scan && last - first >= 16));
                    first = last;
                }
                // Only parallelize ranges whose page versions were already
                // selected at this plan's fixed cut. Each batch retains at
                // most four 1 MiB responses; the node cache also caps I/O at 4.
                for batch in groups.chunks(4) {
                    if cancelled() {
                        return Err("page reconstruction cancelled".into());
                    }
                    let responses = if batch.len() == 1 || self.prefetch.is_some() {
                        batch
                            .iter()
                            .map(|&(_, _, start, length, scan)| {
                                self.page_range(extent, start, length, scan)
                            })
                            .collect::<Vec<_>>()
                    } else {
                        std::thread::scope(|scope| {
                            let workers = batch
                                .iter()
                                .map(|&(_, _, start, length, scan)| {
                                    scope
                                        .spawn(move || self.page_range(extent, start, length, scan))
                                })
                                .collect::<Vec<_>>();
                            workers
                                .into_iter()
                                .map(|worker| {
                                    worker.join().unwrap_or_else(|_| {
                                        Err("foreground range worker panicked".into())
                                    })
                                })
                                .collect::<Vec<_>>()
                        })
                    };
                    for (&(first, last, start, _, _), response) in batch.iter().zip(responses) {
                        let bytes = response?;
                        for (position, frame, source_lsn) in &frames[first..last] {
                            let offset = (frame.offset - start) as usize;
                            let block = crate::model::page_codec::PageBlock::parse(
                                &bytes[offset..offset + frame.length as usize],
                            )?;
                            let base = if block.base_seq == 0 {
                                None
                            } else {
                                let encoded = index
                                    .anchors
                                    .get(&(block.base_seq, frame.page_no))
                                    .ok_or("indexed page delta base missing")?;
                                Some(
                                    crate::model::page_codec::PageBlock::parse(encoded)?
                                        .decode_image()?,
                                )
                            };
                            let page = block.decode(base.as_deref())?;
                            if crate::model::objects::checksum(&page) != frame.digest {
                                return Err("indexed page digest disagrees with range bytes".into());
                            }
                            plan.local[*position] = Some(PageLookup::Found {
                                page,
                                source_lsn: *source_lsn,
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
        if let Some(installed) = &plan.page_base {
            let manifest = installed.manifest()?;
            if manifest.position.lsn != plan.base_lsn
                || manifest.position.lsn > plan.at_lsn
                || crate::model::protocol::StreamKeyV1::from(&manifest.identity)
                    != crate::model::protocol::StreamKeyV1::from(&plan.identity)
            {
                return Err("Page Base read plan has a foreign identity/cut".into());
            }
            let missing: Vec<u32> = plan
                .page_nos
                .iter()
                .copied()
                .enumerate()
                .filter(|(i, _)| plan.local[*i].is_none())
                .map(|(_, p)| p)
                .collect();
            let mut resolved = self.bases.read_pages(&manifest, &missing)?;
            let slots: Vec<(usize, u32)> = plan
                .page_nos
                .iter()
                .copied()
                .enumerate()
                .filter(|(i, _)| plan.local[*i].is_none())
                .collect();
            for (slot, (i, page)) in slots.iter().copied().enumerate() {
                if cancelled() {
                    return Err("page reconstruction cancelled".into());
                }
                plan.local[i] = Some(if page > manifest.logical_page_count {
                    PageLookup::PageAbsent
                } else {
                    PageLookup::Found {
                        page: resolved[slot].take().ok_or("page outside database")?,
                        source_lsn: self.bases.page_version(&manifest, page)?,
                    }
                });
            }
        }
        Ok(plan
            .local
            .into_iter()
            .map(|page| page.unwrap_or(PageLookup::NotInTail))
            .collect())
    }
}

#[cfg(test)]
mod tests;
