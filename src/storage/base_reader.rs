use crate::formats::page_base::*;
use crate::model::objects::{digest, ObjectRef};
use crate::storage::objects::ObjectStore;
use moka::{policy::EvictionPolicy, sync::Cache, Equivalent};
use std::borrow::Borrow;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const INDEX_CACHE_BYTES: usize = 32 * 1024 * 1024;
const INDEX_CACHE_ENTRIES: usize = 4096;
const CHUNK_CACHE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_COALESCE_GAP: u64 = 256 * 1024;
const MAX_COALESCE_BYTES: u64 = 1024 * 1024;

#[derive(PartialEq, Eq)]
struct IndexKey<R, S> {
    reference: R,
    tenant_id: S,
    db_id: S,
}

impl<R: Borrow<IndexRef>, S: Hash> Hash for IndexKey<R, S> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let entry = self.reference.borrow();
        entry.object.key.hash(state);
        entry.object.size.hash(state);
        entry.object.digest.hash(state);
        entry.pages.first.hash(state);
        entry.pages.end_exclusive.hash(state);
        self.tenant_id.hash(state);
        self.db_id.hash(state);
    }
}

impl Equivalent<IndexKey<IndexRef, String>> for IndexKey<&IndexRef, &str> {
    fn equivalent(&self, key: &IndexKey<IndexRef, String>) -> bool {
        self.reference == &key.reference
            && self.tenant_id == key.tenant_id
            && self.db_id == key.db_id
    }
}

impl IndexKey<IndexRef, String> {
    fn weight(&self, index: &PageIndex) -> u32 {
        let bytes = std::mem::size_of::<Self>()
            + self.reference.object.key.capacity()
            + self.tenant_id.capacity()
            + self.db_id.capacity()
            + std::mem::size_of::<PageIndex>()
            + index.tenant_id.capacity()
            + index.db_id.capacity()
            + index.chunks.capacity() * std::mem::size_of::<ChunkRef>()
            + index
                .chunks
                .iter()
                .map(|chunk| {
                    chunk.bundle.key.capacity()
                        + chunk.source_lsns.capacity() * std::mem::size_of::<u64>()
                })
                .sum::<usize>();
        // The minimum weight also caps the number of resident entries.
        u32::try_from(bytes.max(INDEX_CACHE_BYTES / INDEX_CACHE_ENTRIES)).unwrap_or(u32::MAX)
    }
}

type ChunkCacheKey = ([u8; 32], u64, u64, u32);

pub struct BaseReader {
    pub(super) store: Arc<dyn ObjectStore>,
    indexes: Cache<IndexKey<IndexRef, String>, Arc<PageIndex>>,
    chunks: Cache<ChunkCacheKey, Arc<Vec<u8>>>,
    requests: AtomicU64,
    bytes: AtomicU64,
    hits: AtomicU64,
    disk: Option<Arc<super::object_cache::ObjectCache>>,
}

impl Drop for BaseReader {
    fn drop(&mut self) {
        if let Some(disk) = &self.disk {
            disk.wait_for_download();
        }
    }
}

impl BaseReader {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            indexes: Cache::builder()
                .max_capacity(INDEX_CACHE_BYTES as u64)
                .eviction_policy(EvictionPolicy::lru())
                .weigher(|key: &IndexKey<IndexRef, String>, index: &Arc<PageIndex>| {
                    key.weight(index)
                })
                .build(),
            chunks: Cache::builder()
                .max_capacity(CHUNK_CACHE_BYTES)
                .eviction_policy(EvictionPolicy::lru())
                .weigher(|_key: &ChunkCacheKey, bytes: &Arc<Vec<u8>>| {
                    u32::try_from(bytes.len().saturating_add(128)).unwrap_or(u32::MAX)
                })
                .build(),
            requests: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            disk: None,
        }
    }
    pub fn stats(&self) -> (u64, u64, u64) {
        let disk = self.disk_stats();
        (
            self.requests.load(Ordering::Relaxed) + disk.downloads,
            self.bytes.load(Ordering::Relaxed) + disk.download_bytes,
            self.hits.load(Ordering::Relaxed),
        )
    }
    pub(crate) fn with_disk_cache(
        mut self,
        root: &std::path::Path,
        namespace: String,
        capacity: u64,
    ) -> Result<Self, String> {
        self.disk = Some(Arc::new(super::object_cache::ObjectCache::open(
            root, namespace, capacity,
        )?));
        Ok(self)
    }
    pub(crate) fn disk_stats(&self) -> super::object_cache::CacheStats {
        self.disk
            .as_ref()
            .map(|disk| disk.stats())
            .unwrap_or_default()
    }

    fn read(
        &self,
        object: &ObjectRef,
        offset: u64,
        length: u64,
        checksum: Option<[u8; 16]>,
    ) -> Result<Vec<u8>, String> {
        if let Some(disk) = &self.disk {
            if disk.accepts(object) {
                match disk.read(self.store.clone(), object, offset, length, checksum) {
                    Ok(bytes) => return Ok(bytes),
                    Err(_) if !disk.accepts(object) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        self.read_uncached(object, offset, length)
    }
    fn read_uncached(
        &self,
        object: &ObjectRef,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        let bytes = self
            .store
            .read_range(&object.key, object.size, offset, length)?;
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        if bytes.len() as u64 != length {
            return Err("short Page Base range response".into());
        }
        Ok(bytes)
    }
    pub fn index(
        &self,
        manifest: &BaseManifest,
        entry: &IndexRef,
    ) -> Result<Arc<PageIndex>, String> {
        let key = IndexKey {
            reference: entry,
            tenant_id: manifest.identity.tenant_id.as_str(),
            db_id: manifest.identity.db_id.as_str(),
        };
        if let Some(index) = self.indexes.get(&key) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(index);
        }
        let cached = self
            .indexes
            .entry(IndexKey {
                reference: entry.clone(),
                tenant_id: key.tenant_id.to_owned(),
                db_id: key.db_id.to_owned(),
            })
            .or_try_insert_with(|| {
                let bytes = self.read(&entry.object, 0, entry.object.size, None)?;
                if bytes.len() as u64 != entry.object.size || digest(&bytes) != entry.object.digest
                {
                    return Err("Page Index size/digest mismatch".into());
                }
                PageIndex::decode(&bytes, &manifest.identity, entry.pages).map(Arc::new)
            })
            .map_err(Arc::unwrap_or_clone)?;
        if cached.is_fresh() {
            // Apply weighted eviction after admission to limit transient residency.
            self.indexes.run_pending_tasks();
        } else {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        Ok(cached.into_value())
    }
    fn index_for_page(&self, base: &BaseManifest, page: u32) -> Result<Arc<PageIndex>, String> {
        let i = base
            .indexes
            .partition_point(|i| i.pages.end_exclusive <= page);
        let entry = base
            .indexes
            .get(i)
            .filter(|i| i.pages.first <= page)
            .ok_or("base page outside index")?;
        self.index(base, entry)
    }
    pub fn chunk(&self, base: &BaseManifest, page: u32) -> Result<ChunkRef, String> {
        let index = self.index_for_page(base, page)?;
        let i = index.chunks.partition_point(|c| c.first + c.count <= page);
        index
            .chunks
            .get(i)
            .filter(|c| c.first <= page)
            .cloned()
            .ok_or("base page outside chunk".into())
    }
    pub fn page_version(&self, base: &BaseManifest, page: u32) -> Result<u64, String> {
        let chunk = self.chunk(base, page)?;
        let version = chunk.source_lsns[(page - chunk.first) as usize];
        if version > base.position.lsn {
            return Err("page source version exceeds Base cut".into());
        }
        Ok(version)
    }
    pub fn read_page(&self, base: &BaseManifest, page: u32) -> Result<Vec<u8>, String> {
        if page == 0 || page > base.logical_page_count {
            return Err("base page outside database".into());
        }
        self.read_pages(base, &[page])?
            .pop()
            .flatten()
            .ok_or_else(|| "base page missing".into())
    }

    /// Read a batch of pages, reading each distinct chunk once. Callers that
    /// walk sequential ranges (compaction, cold scans) hit the same 64 KiB
    /// chunk for up to 16 pages; per-page reads would re-read and re-verify
    /// it every time.
    pub fn read_pages(
        &self,
        base: &BaseManifest,
        pages: &[u32],
    ) -> Result<Vec<Option<Vec<u8>>>, String> {
        struct Pending {
            chunk: ChunkRef,
            pages: Vec<(usize, u32)>,
        }
        let mut order: Vec<(usize, u32)> = pages
            .iter()
            .enumerate()
            .filter(|(_, p)| **p != 0 && **p <= base.logical_page_count)
            .map(|(i, p)| (i, *p))
            .collect();
        order.sort_by_key(|(_, p)| *p);
        let mut batches: Vec<Pending> = Vec::new();
        for (i, page) in order {
            let chunk = self.chunk(base, page)?;
            match batches.last_mut() {
                Some(last)
                    if last.chunk.bundle == chunk.bundle && last.chunk.offset == chunk.offset =>
                {
                    last.pages.push((i, page));
                }
                _ => batches.push(Pending {
                    chunk,
                    pages: vec![(i, page)],
                }),
            }
        }
        let mut out: Vec<Option<Vec<u8>>> = vec![None; pages.len()];
        let mut idx = 0;
        while idx < batches.len() {
            let key = (
                batches[idx].chunk.bundle.digest,
                batches[idx].chunk.bundle.size,
                batches[idx].chunk.offset,
                batches[idx].chunk.length,
            );
            if let Some(cached) = self.chunks.get(&key) {
                self.hits.fetch_add(1, Ordering::Relaxed);
                let blocks = batches[idx].chunk.blocks(&cached)?;
                for &(i, page) in &batches[idx].pages {
                    out[i] =
                        Some(blocks[(page - batches[idx].chunk.first) as usize].decode_image()?);
                }
                idx += 1;
                continue;
            }
            let use_disk = self
                .disk
                .as_ref()
                .is_some_and(|disk| disk.accepts(&batches[idx].chunk.bundle));
            if use_disk {
                let batch = &batches[idx];
                let length = u64::from(batch.chunk.length);
                let disk_bytes =
                    if batch.chunk.bundle.size <= super::object_cache::FOREGROUND_RANGE_THRESHOLD {
                        Some(self.read(
                            &batch.chunk.bundle,
                            batch.chunk.offset,
                            length,
                            Some(batch.chunk.checksum),
                        )?)
                    } else {
                        self.disk
                            .as_ref()
                            .expect("use_disk checked above")
                            .try_read_or_start_background(
                                self.store.clone(),
                                &batch.chunk.bundle,
                                batch.chunk.offset,
                                length,
                                Some(batch.chunk.checksum),
                            )?
                    };
                if let Some(bytes) = disk_bytes {
                    let blocks = batch.chunk.blocks(&bytes)?;
                    for &(i, page) in &batch.pages {
                        out[i] = Some(blocks[(page - batch.chunk.first) as usize].decode_image()?);
                    }
                    self.chunks.insert(key, Arc::new(bytes));
                    idx += 1;
                    continue;
                }
            }
            // Coalesce nearby uncached chunks in the same bundle into a single S3 range GET.
            let group_start = batches[idx].chunk.offset;
            let mut group_end = group_start + u64::from(batches[idx].chunk.length);
            let mut end_idx = idx + 1;
            while end_idx < batches.len() {
                let next = &batches[end_idx].chunk;
                if next.bundle != batches[idx].chunk.bundle {
                    break;
                }
                let next_key = (
                    next.bundle.digest,
                    next.bundle.size,
                    next.offset,
                    next.length,
                );
                if self.chunks.contains_key(&next_key) {
                    break;
                }
                if next.offset < group_end {
                    break;
                }
                let gap = next.offset - group_end;
                let candidate_end = next.offset + u64::from(next.length);
                if gap > MAX_COALESCE_GAP || candidate_end - group_start > MAX_COALESCE_BYTES {
                    break;
                }
                group_end = candidate_end;
                end_idx += 1;
            }
            if end_idx == idx + 1 {
                // Single-flight deduplication on the leading chunk prevents a cold
                // stampede of concurrent readers from firing duplicate S3 Range GETs
                // for hot B-tree root/interior chunks.
                let batch = &batches[idx];
                let cached = self
                    .chunks
                    .entry(key)
                    .or_try_insert_with(|| -> Result<Arc<Vec<u8>>, String> {
                        let range_bytes = if use_disk {
                            let mut extra_chunks: Vec<ChunkRef> = Vec::new();
                            let mut wide_end = group_end;
                            if let Ok(index) = self.index_for_page(base, batch.chunk.first) {
                                let pos = index
                                    .chunks
                                    .partition_point(|c| c.first + c.count <= batch.chunk.first);
                                for next in index.chunks.iter().skip(pos + 1).take(3) {
                                    if next.bundle != batch.chunk.bundle || next.offset < wide_end {
                                        break;
                                    }
                                    let next_key = (
                                        next.bundle.digest,
                                        next.bundle.size,
                                        next.offset,
                                        next.length,
                                    );
                                    if self.chunks.contains_key(&next_key) {
                                        break;
                                    }
                                    let gap = next.offset - wide_end;
                                    let cand_end = next.offset + u64::from(next.length);
                                    if gap > MAX_COALESCE_GAP
                                        || cand_end - group_start
                                            > (512 * 1024).max(group_end - group_start)
                                    {
                                        break;
                                    }
                                    wide_end = cand_end;
                                    extra_chunks.push(next.clone());
                                }
                            }
                            let bytes = self.read_uncached(
                                &batch.chunk.bundle,
                                group_start,
                                wide_end - group_start,
                            )?;
                            for extra in extra_chunks {
                                let rel_start = (extra.offset - group_start) as usize;
                                let rel_end = rel_start + extra.length as usize;
                                if let Some(slice) = bytes.get(rel_start..rel_end) {
                                    if extra.blocks(slice).is_ok() {
                                        self.chunks.insert(
                                            (
                                                extra.bundle.digest,
                                                extra.bundle.size,
                                                extra.offset,
                                                extra.length,
                                            ),
                                            Arc::new(slice.to_vec()),
                                        );
                                    }
                                }
                            }
                            bytes[..batch.chunk.length as usize].to_vec()
                        } else {
                            self.read_uncached(
                                &batch.chunk.bundle,
                                group_start,
                                group_end - group_start,
                            )?
                        };
                        let _ = batch.chunk.blocks(&range_bytes)?;
                        Ok(Arc::new(range_bytes))
                    })
                    .map_err(Arc::unwrap_or_clone)?;
                if !cached.is_fresh() {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                }
                let blocks = batch.chunk.blocks(cached.value())?;
                for &(i, page) in &batch.pages {
                    out[i] = Some(blocks[(page - batch.chunk.first) as usize].decode_image()?);
                }
                idx = end_idx;
                continue;
            }
            let range_bytes = if use_disk {
                // Foreground bypass on a large cold bundle: widen the single S3 Range GET
                // by up to 3 trailing consecutive chunks (<= 512 KiB) from the same bundle
                // so a range scan pays 1 TOS RTT instead of 3-4 serial Range GETs.
                let mut extra_chunks: Vec<ChunkRef> = Vec::new();
                let mut wide_end = group_end;
                let last_chunk = &batches[end_idx - 1].chunk;
                if let Ok(index) = self.index_for_page(base, last_chunk.first) {
                    let pos = index
                        .chunks
                        .partition_point(|c| c.first + c.count <= last_chunk.first);
                    for next in index.chunks.iter().skip(pos + 1).take(3) {
                        if next.bundle != last_chunk.bundle || next.offset < wide_end {
                            break;
                        }
                        let next_key = (
                            next.bundle.digest,
                            next.bundle.size,
                            next.offset,
                            next.length,
                        );
                        if self.chunks.contains_key(&next_key) {
                            break;
                        }
                        let gap = next.offset - wide_end;
                        let cand_end = next.offset + u64::from(next.length);
                        if gap > MAX_COALESCE_GAP
                            || cand_end - group_start > (512 * 1024).max(group_end - group_start)
                        {
                            break;
                        }
                        wide_end = cand_end;
                        extra_chunks.push(next.clone());
                    }
                }
                let bytes = self.read_uncached(
                    &batches[idx].chunk.bundle,
                    group_start,
                    wide_end - group_start,
                )?;
                for extra in extra_chunks {
                    let rel_start = (extra.offset - group_start) as usize;
                    let rel_end = rel_start + extra.length as usize;
                    if let Some(slice) = bytes.get(rel_start..rel_end) {
                        if extra.blocks(slice).is_ok() {
                            self.chunks.insert(
                                (
                                    extra.bundle.digest,
                                    extra.bundle.size,
                                    extra.offset,
                                    extra.length,
                                ),
                                Arc::new(slice.to_vec()),
                            );
                        }
                    }
                }
                bytes
            } else {
                self.read_uncached(
                    &batches[idx].chunk.bundle,
                    group_start,
                    group_end - group_start,
                )?
            };
            for batch in &batches[idx..end_idx] {
                let rel_start = (batch.chunk.offset - group_start) as usize;
                let rel_end = rel_start + batch.chunk.length as usize;
                let slice = &range_bytes[rel_start..rel_end];
                let blocks = batch.chunk.blocks(slice)?;
                for &(i, page) in &batch.pages {
                    out[i] = Some(blocks[(page - batch.chunk.first) as usize].decode_image()?);
                }
                self.chunks.insert(
                    (
                        batch.chunk.bundle.digest,
                        batch.chunk.bundle.size,
                        batch.chunk.offset,
                        batch.chunk.length,
                    ),
                    Arc::new(slice.to_vec()),
                );
            }
            idx = end_idx;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests;
