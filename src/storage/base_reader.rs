use crate::formats::page_base::*;
use crate::model::compaction::PAGE_BYTES;
use crate::model::objects::{digest, ObjectRef};
use crate::storage::objects::ObjectStore;
use moka::{policy::EvictionPolicy, sync::Cache, Equivalent};
use std::borrow::Borrow;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const INDEX_CACHE_BYTES: usize = 8 * 1024 * 1024;
const INDEX_CACHE_ENTRIES: usize = 64;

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

pub struct BaseReader {
    pub(super) store: Arc<dyn ObjectStore>,
    indexes: Cache<IndexKey<IndexRef, String>, Arc<PageIndex>>,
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
    pub fn chunk(&self, base: &BaseManifest, page: u32) -> Result<ChunkRef, String> {
        let i = base
            .indexes
            .partition_point(|i| i.pages.end_exclusive <= page);
        let entry = base
            .indexes
            .get(i)
            .filter(|i| i.pages.first <= page)
            .ok_or("base page outside index")?;
        let index = self.index(base, entry)?;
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
        let chunk = self.chunk(base, page)?;
        // Data blocks are served through the object cache's disk residency
        // (and the OS page cache beneath it); a second in-memory block copy
        // only duplicated that path.
        let length = chunk.count as u64 * PAGE_BYTES as u64;
        let bytes = self.read(&chunk.bundle, chunk.offset, length, Some(chunk.checksum))?;
        if bytes.len() as u64 != length || crate::model::objects::checksum(&bytes) != chunk.checksum
        {
            return Err("Page Bundle chunk size/digest mismatch".into());
        }
        let offset = (page - chunk.first) as usize * PAGE_BYTES;
        Ok(bytes[offset..offset + PAGE_BYTES].to_vec())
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
        for batch in batches {
            let length = batch.chunk.count as u64 * PAGE_BYTES as u64;
            let bytes = self.read(
                &batch.chunk.bundle,
                batch.chunk.offset,
                length,
                Some(batch.chunk.checksum),
            )?;
            if bytes.len() as u64 != length
                || crate::model::objects::checksum(&bytes) != batch.chunk.checksum
            {
                return Err("Page Bundle chunk size/digest mismatch".into());
            }
            for (i, page) in batch.pages {
                let offset = (page - batch.chunk.first) as usize * PAGE_BYTES;
                out[i] = Some(bytes[offset..offset + PAGE_BYTES].to_vec());
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests;
