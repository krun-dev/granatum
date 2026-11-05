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
    disk: Option<super::object_cache::ObjectCache>,
    fast: Option<super::window_cache::WindowCache>,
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
            disk: None,
            fast: None,
        }
    }
    pub fn stats(&self) -> (u64, u64, u64) {
        let disk = self.disk_stats();
        let fast = self.fast_stats();
        (
            self.requests.load(Ordering::Relaxed) + disk.downloads + fast.gets,
            self.bytes.load(Ordering::Relaxed) + disk.download_bytes + fast.bytes,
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
    pub(crate) fn with_fast_cache(
        self,
        root: &std::path::Path,
        namespace: String,
        capacity: u64,
        window: u64,
        gets: u32,
    ) -> Result<Self, String> {
        // Index objects keep full-object verification. The shared disk budget
        // is split, rather than independently granting each cache the full cap.
        let index_capacity = capacity / 16;
        let mut this =
            self.with_disk_cache(&root.join("indexes"), namespace.clone(), index_capacity)?;
        this.fast = Some(super::window_cache::WindowCache::open(
            &root.join("windows"),
            namespace,
            capacity - index_capacity,
            window,
            gets,
            this.store.clone(),
        )?);
        Ok(this)
    }
    pub(crate) fn fast_stats(&self) -> super::window_cache::WindowStats {
        self.fast.as_ref().map(|c| c.stats()).unwrap_or_default()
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
            let bytes = if let Some(fast) = self.fast.as_ref().filter(|f| f.accepts(&chunk)) {
                match fast.read(&chunk) {
                    Ok(bytes) => bytes,
                    Err(_) if !fast.accepts(&chunk) => {
                        self.read_uncached(&chunk.bundle, chunk.offset, length)?
                    }
                    Err(e) => return Err(e),
                }
            } else if self.fast.is_some() {
                self.read_uncached(&chunk.bundle, chunk.offset, length)?
            } else {
                self.read(&chunk.bundle, chunk.offset, length)?
            };
            if bytes.len() as u64 != length
                || crate::model::objects::checksum(&bytes) != chunk.checksum
            {
                return Err("Page Bundle chunk size/digest mismatch".into());
            }
            let bytes = Arc::new(bytes);
            cache = self.chunks.lock().unwrap_or_else(|e| e.into_inner());
            while cache.len() >= 128
                || cache.iter().map(|(_, _, bytes)| bytes.len()).sum::<usize>() + bytes.len()
                    > 8 * 1024 * 1024
            {
                cache.pop_front();
            }
            cache.push_back((chunk.bundle.clone(), chunk.offset, bytes.clone()));
            bytes
        };
        let offset = (page - chunk.first) as usize * PAGE_BYTES;
        Ok(bytes[offset..offset + PAGE_BYTES].to_vec())
    }

    /// Coalesce adjacent requested verification blocks into bounded Range GETs.
    /// Without disk residency a random miss downloads only one 64 KiB block.
    pub(crate) fn prefetch(&self, base: &BaseManifest, pages: &[u32]) -> Result<(), String> {
        // The streaming window owns speculative widening. Do not wait here for
        // additional blocks before satisfying the caller's actual page list.
        if self.fast.is_some() {
            return Ok(());
        }
        let mut wanted = pages.to_vec();
        // Retain small random reads, but amortize GET latency for a proven
        // sequential run by reading its aligned 1 MiB window once into cache.
        let mut windows = std::collections::BTreeSet::new();
        for run in pages.windows(16) {
            if run.windows(2).all(|pair| pair[1] == pair[0] + 1)
                && (run[0] - 1) / 256 == (run[15] - 1) / 256
            {
                windows.insert((run[0] - 1) / 256);
            }
        }
        for window in windows {
            let first = window * 256 + 1;
            let end = (first + 256).min(base.logical_page_count + 1);
            wanted.extend((first..end).step_by(CHUNK_PAGES as usize));
        }
        let mut chunks = Vec::new();
        for &page in &wanted {
            let chunk = self.chunk(base, page)?;
            if !chunks
                .iter()
                .any(|c: &ChunkRef| c.bundle == chunk.bundle && c.offset == chunk.offset)
                && !self
                    .chunks
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .iter()
                    .any(|(object, offset, _)| object == &chunk.bundle && *offset == chunk.offset)
            {
                chunks.push(chunk);
            }
        }
        chunks.sort_by(|a, b| {
            a.bundle
                .key
                .cmp(&b.bundle.key)
                .then(a.offset.cmp(&b.offset))
        });
        let mut first = 0;
        while first < chunks.len() {
            let start = chunks[first].offset;
            let mut end = start + chunks[first].count as u64 * PAGE_BYTES as u64;
            let mut last = first + 1;
            while last < chunks.len()
                && chunks[last].bundle == chunks[first].bundle
                && chunks[last].offset >= end
                && chunks[last].offset <= end + 64 * 1024
                && chunks[last].offset + chunks[last].count as u64 * PAGE_BYTES as u64 - start
                    <= 1024 * 1024
            {
                end = chunks[last].offset + chunks[last].count as u64 * PAGE_BYTES as u64;
                last += 1;
            }
            let bytes = self.read(&chunks[first].bundle, start, end - start)?;
            for chunk in &chunks[first..last] {
                let offset = (chunk.offset - start) as usize;
                let data = &bytes[offset..offset + chunk.count as usize * PAGE_BYTES];
                if crate::model::objects::checksum(data) != chunk.checksum {
                    return Err("Page Bundle block digest mismatch".into());
                }
                let mut cache = self.chunks.lock().unwrap_or_else(|e| e.into_inner());
                if cache
                    .iter()
                    .any(|(object, offset, _)| object == &chunk.bundle && *offset == chunk.offset)
                {
                    continue;
                }
                while cache.len() >= 128
                    || cache.iter().map(|(_, _, b)| b.len()).sum::<usize>() + data.len()
                        > 8 * 1024 * 1024
                {
                    cache.pop_front();
                }
                cache.push_back((chunk.bundle.clone(), chunk.offset, Arc::new(data.to_vec())));
            }
            first = last;
        }
        Ok(())
    }
}
