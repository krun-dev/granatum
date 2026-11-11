use crate::formats::page_base::*;
use crate::model::compaction::PAGE_BYTES;
use crate::model::objects::{digest, ObjectRef};
use crate::storage::objects::ObjectStore;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
type IndexCache = VecDeque<(ObjectRef, usize, Arc<PageIndex>)>;
pub struct BaseReader {
    pub(super) store: Arc<dyn ObjectStore>,
    indexes: Mutex<IndexCache>,
    requests: AtomicU64,
    bytes: AtomicU64,
    hits: AtomicU64,
    disk: Option<super::object_cache::ObjectCache>,
}
impl BaseReader {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            indexes: Mutex::new(VecDeque::new()),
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
        self.disk = Some(super::object_cache::ObjectCache::open(
            root, namespace, capacity,
        )?);
        Ok(self)
    }
    pub(crate) fn disk_stats(&self) -> super::object_cache::CacheStats {
        self.disk
            .as_ref()
            .map(|disk| disk.stats())
            .unwrap_or_default()
    }

    fn read(&self, object: &ObjectRef, offset: u64, length: u64) -> Result<Vec<u8>, String> {
        if let Some(disk) = &self.disk {
            if disk.accepts(object) {
                match disk.read(self.store.as_ref(), object, offset, length) {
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
        let mut cache = self.indexes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(i) = cache.iter().position(|(key, _, _)| key == &entry.object) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            let item = cache.remove(i).unwrap();
            let result = item.2.clone();
            cache.push_back(item);
            if result.tenant_id != manifest.identity.tenant_id
                || result.db_id != manifest.identity.db_id
                || result.pages != entry.pages
            {
                return Err("cached Page Index identity mismatch".into());
            }
            return Ok(result);
        }
        drop(cache);
        let bytes = self.read(&entry.object, 0, entry.object.size)?;
        if bytes.len() as u64 != entry.object.size || digest(&bytes) != entry.object.digest {
            return Err("Page Index size/digest mismatch".into());
        }
        let index = Arc::new(PageIndex::decode(&bytes, &manifest.identity, entry.pages)?);
        let used = std::mem::size_of::<PageIndex>()
            + index.tenant_id.len()
            + index.db_id.len()
            + index.chunks.capacity() * std::mem::size_of::<ChunkRef>()
            + index
                .chunks
                .iter()
                .map(|c| c.bundle.key.len())
                .sum::<usize>();
        let mut cache = self.indexes.lock().unwrap_or_else(|e| e.into_inner());
        while cache.len() >= 64
            || cache.iter().map(|(_, n, _)| *n).sum::<usize>() + used > 8 * 1024 * 1024
        {
            if cache.pop_front().is_none() {
                break;
            }
        }
        if used <= 8 * 1024 * 1024 {
            cache.push_back((entry.object.clone(), used, index.clone()));
        }
        Ok(index)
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
        let bytes = self.read(&chunk.bundle, chunk.offset, length)?;
        if bytes.len() as u64 != length
            || crate::model::objects::checksum(&bytes) != chunk.checksum
        {
            return Err("Page Bundle chunk size/digest mismatch".into());
        }
        let offset = (page - chunk.first) as usize * PAGE_BYTES;
        Ok(bytes[offset..offset + PAGE_BYTES].to_vec())
    }

    /// Prefetch is residency warming: pull each bundle that covers the
    /// requested pages (one whole-object download); read_page then serves
    /// every page from the resident copy. Without residency there is nowhere
    /// to keep prefetched bytes, so it is a no-op.
    pub(crate) fn prefetch(&self, base: &BaseManifest, pages: &[u32]) -> Result<(), String> {
        let Some(disk) = &self.disk else {
            return Ok(());
        };
        let mut bundles: Vec<ObjectRef> = Vec::new();
        for &page in pages {
            let chunk = self.chunk(base, page)?;
            if !bundles.iter().any(|b| b == &chunk.bundle) {
                bundles.push(chunk.bundle.clone());
            }
        }
        for bundle in bundles {
            // A one-byte read drives the whole-object download and install;
            // the requested pages come back from the resident file.
            disk.read(self.store.as_ref(), &bundle, 0, 1.min(bundle.size))?;
        }
        Ok(())
    }

}
