use crate::formats::page_base::*;
use crate::model::compaction::PAGE_BYTES;
use crate::model::objects::{digest, ObjectRef};
use crate::storage::objects::ObjectStore;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
type IndexCache = VecDeque<(ObjectRef, usize, Arc<PageIndex>)>;
type ChunkCache = VecDeque<(ObjectRef, u64, Arc<Vec<u8>>)>;
pub struct BaseReader {
    pub(super) store: Arc<dyn ObjectStore>,
    indexes: Mutex<IndexCache>,
    chunks: Mutex<ChunkCache>,
    requests: AtomicU64,
    bytes: AtomicU64,
    hits: AtomicU64,
}
impl BaseReader {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            indexes: Mutex::new(VecDeque::new()),
            chunks: Mutex::new(VecDeque::new()),
            requests: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            hits: AtomicU64::new(0),
        }
    }
    pub fn stats(&self) -> (u64, u64, u64) {
        (
            self.requests.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
            self.hits.load(Ordering::Relaxed),
        )
    }
    fn read(&self, object: &ObjectRef, offset: u64, length: u64) -> Result<Vec<u8>, String> {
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
    pub fn read_page(&self, base: &BaseManifest, page: u32) -> Result<Vec<u8>, String> {
        if page == 0 || page > base.logical_page_count {
            return Err("base page outside database".into());
        }
        let chunk = self.chunk(base, page)?;
        let mut cache = self.chunks.lock().unwrap_or_else(|e| e.into_inner());
        let bytes = if let Some(i) = cache
            .iter()
            .position(|(o, offset, _)| o == &chunk.bundle && *offset == chunk.offset)
        {
            self.hits.fetch_add(1, Ordering::Relaxed);
            let item = cache.remove(i).unwrap();
            let bytes = item.2.clone();
            cache.push_back(item);
            bytes
        } else {
            drop(cache);
            let length = chunk.count as u64 * PAGE_BYTES as u64;
            let bytes = self.read(&chunk.bundle, chunk.offset, length)?;
            if bytes.len() as u64 != length || digest(&bytes) != chunk.checksum {
                return Err("Page Bundle chunk size/digest mismatch".into());
            }
            let bytes = Arc::new(bytes);
            cache = self.chunks.lock().unwrap_or_else(|e| e.into_inner());
            while cache.len() >= 8 {
                cache.pop_front();
            }
            cache.push_back((chunk.bundle.clone(), chunk.offset, bytes.clone()));
            bytes
        };
        let offset = (page - chunk.first) as usize * PAGE_BYTES;
        Ok(bytes[offset..offset + PAGE_BYTES].to_vec())
    }
}
