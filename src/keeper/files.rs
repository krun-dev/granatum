//! Volatile transactional metadata and zero-copy Arc payload storage.
//! Raft owns durability. Only complete recovery snapshots are written to disk.
use crate::formats::journal::{ArchiveExtent, ArchiveProjection};
use crate::formats::page_base::{BaseManifest, InstalledBase};
use crate::keeper::client::CommitReceipt;
use crate::model::compaction::CompactionPlan;
use crate::model::page_codec::PageBlock;
use crate::model::protocol::{ShardStateV1, StreamKeyV1};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard};
mod checkpoint;

const MAX_BLOB_BYTES: u64 = 512 * 1024 * 1024;
static NEXT_SLICE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
pub(crate) struct EventBlob {
    pub bytes: Arc<Vec<u8>>,
    pub record: Option<(StreamKeyV1, u64, usize)>,
}

#[derive(Debug, Clone)]
pub(crate) struct RecordSlice {
    pub id: u64,
    pub event: Arc<Vec<u8>>,
    pub offset: usize,
    pub len: usize,
}

impl RecordSlice {
    pub fn new(event: Arc<Vec<u8>>, offset: usize, len: usize) -> Result<Self, String> {
        if offset
            .checked_add(len)
            .is_none_or(|end| end > event.len() || event.len() as u64 > MAX_BLOB_BYTES)
        {
            return Err("local payload slice is out of bounds".into());
        }
        Ok(Self {
            id: NEXT_SLICE_ID.fetch_add(1, Ordering::Relaxed),
            event,
            offset,
            len,
        })
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.event[self.offset..self.offset + self.len]
    }

    pub fn cache_key(&self) -> u64 {
        self.id
    }
}

#[derive(Debug, Clone)]
pub(crate) struct AnchorValue {
    pub stream: [u8; 32],
    pub event: Arc<Vec<u8>>,
    pub offset: usize,
    pub len: usize,
    decoded: Arc<OnceLock<Arc<[u8]>>>,
}

impl AnchorValue {
    pub fn new(
        stream: [u8; 32],
        event: Arc<Vec<u8>>,
        offset: usize,
        len: usize,
    ) -> Result<Self, String> {
        if offset
            .checked_add(len)
            .is_none_or(|end| end > event.len() || event.len() as u64 > MAX_BLOB_BYTES)
        {
            return Err("anchor payload slice is out of bounds".into());
        }
        Ok(Self {
            stream,
            event,
            offset,
            len,
            decoded: Arc::new(OnceLock::new()),
        })
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.event[self.offset..self.offset + self.len]
    }

    pub(crate) fn decoded_bytes(&self) -> usize {
        self.decoded.get().map_or(0, |image| image.len())
    }

    /// Decode and cache the full base image on first use.
    pub fn decoded_image(&self, retained: &AtomicU64) -> Result<Arc<[u8]>, String> {
        if let Some(image) = self.decoded.get() {
            return Ok(Arc::clone(image));
        }
        let image: Arc<[u8]> = Arc::from(PageBlock::parse(self.as_slice())?.decode_image()?);
        if self.decoded.set(Arc::clone(&image)).is_ok() {
            retained.fetch_add(image.len() as u64, Ordering::Relaxed);
        }
        Ok(image)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct BaseEntry {
    pub installed: InstalledBase,
    pub manifest: Arc<BaseManifest>,
}

impl BaseEntry {
    pub fn new(installed: InstalledBase) -> Result<Self, String> {
        let manifest = Arc::new(installed.manifest()?);
        Ok(Self {
            installed,
            manifest,
        })
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        self.installed.bytes.capacity() + 256
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct MemStore {
    pub heads: HashMap<StreamKeyV1, ShardStateV1>,
    pub receipt_floors: HashMap<StreamKeyV1, u64>,
    pub receipts: HashMap<StreamKeyV1, BTreeMap<u64, CommitReceipt>>,
    pub journal: BTreeMap<u64, EventBlob>,
    pub records: HashMap<StreamKeyV1, BTreeMap<u64, RecordSlice>>,
    pub anchors: BTreeMap<(u64, u32), AnchorValue>,
    pub archive_extents: HashMap<StreamKeyV1, BTreeMap<u64, Arc<ArchiveExtent>>>,
    pub page_bases: HashMap<StreamKeyV1, BTreeMap<u64, Arc<BaseEntry>>>,
    pub compaction_plans: HashMap<StreamKeyV1, CompactionPlan>,
    pub client_receipts: BTreeMap<Vec<u8>, Vec<u8>>,
    pub anchor_watermark: u64,
    pub journal_local_bytes: u64,
    pub journal_gc_through: Option<u64>,
    pub archive_projection: Option<Arc<ArchiveProjection>>,
    pub gc_history_through: BTreeMap<StreamKeyV1, u64>,
    pub gc_receipts_through: BTreeMap<StreamKeyV1, u64>,
}

// Keep incremental admission accounting in the same units as the full census.
pub(crate) const RECEIPT_BYTES: usize = 128;
pub(crate) const RECORD_BYTES: usize = 64;
pub(crate) const EXTENT_BYTES: usize = 512;
pub(crate) const JOURNAL_ROW_BYTES: usize = 96;
pub(crate) const ANCHOR_ROW_BYTES: usize = 96;

impl MemStore {
    pub(crate) fn flat_metadata_bytes(&self) -> usize {
        self.heads.len() * 256
            + self.receipt_floors.len() * 64
            + self.journal.len() * JOURNAL_ROW_BYTES
            + self.anchors.len() * ANCHOR_ROW_BYTES
            + self.compaction_plans.len() * 256
    }

    pub fn clear(&mut self) {
        self.heads.clear();
        self.receipt_floors.clear();
        self.receipts.clear();
        self.journal.clear();
        self.records.clear();
        self.anchors.clear();
        self.archive_extents.clear();
        self.page_bases.clear();
        self.compaction_plans.clear();
        self.client_receipts.clear();
        self.anchor_watermark = 0;
        self.journal_local_bytes = 0;
        self.journal_gc_through = None;
        self.archive_projection = None;
        self.gc_history_through.clear();
        self.gc_receipts_through.clear();
    }

    pub fn memory_bytes(&self) -> (u64, usize) {
        let mut seen = HashSet::<usize>::new();
        let mut payload_bytes = 0usize;
        let mut decoded_bytes = 0usize;
        let mut track = |arc: &Arc<Vec<u8>>| {
            let ptr = Arc::as_ptr(arc) as usize;
            if seen.insert(ptr) {
                payload_bytes = payload_bytes.saturating_add(arc.capacity());
            }
        };
        for event in self.journal.values() {
            track(&event.bytes);
        }
        for stream_records in self.records.values() {
            for slice in stream_records.values() {
                track(&slice.event);
            }
        }
        for anchor in self.anchors.values() {
            track(&anchor.event);
            decoded_bytes = decoded_bytes.saturating_add(anchor.decoded_bytes());
        }
        payload_bytes = payload_bytes.saturating_add(decoded_bytes);
        let receipt_count: usize = self.receipts.values().map(BTreeMap::len).sum();
        let record_count: usize = self.records.values().map(BTreeMap::len).sum();
        let extent_count: usize = self.archive_extents.values().map(BTreeMap::len).sum();
        let base_bytes: usize = self
            .page_bases
            .values()
            .flat_map(|m| m.values())
            .map(|b| b.memory_bytes())
            .sum();
        let client_bytes: usize = self
            .client_receipts
            .iter()
            .map(|(k, v)| k.capacity() + v.capacity() + 64)
            .sum();
        let metadata_bytes = (self.flat_metadata_bytes()
            + receipt_count * RECEIPT_BYTES
            + record_count * RECORD_BYTES
            + extent_count * EXTENT_BYTES
            + base_bytes
            + client_bytes) as u64;
        (metadata_bytes, payload_bytes)
    }
}

#[derive(Debug)]
pub struct LocalStore {
    store: RwLock<MemStore>,
    checkpoint: checkpoint::Checkpoint,
}

impl LocalStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let checkpoint = checkpoint::Checkpoint::open(path.as_ref())?;
        Ok(Self {
            store: RwLock::new(MemStore::default()),
            checkpoint,
        })
    }

    pub(crate) fn read(&self) -> RwLockReadGuard<'_, MemStore> {
        self.store.read().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn write(&self) -> RwLockWriteGuard<'_, MemStore> {
        self.store.write().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn read_checkpoint_parts(
        &self,
    ) -> Result<Option<checkpoint::CheckpointParts>, String> {
        self.checkpoint.read()
    }

    pub(crate) fn publish_checkpoint_parts(
        &self,
        index: Option<u64>,
        metadata: &[u8],
        parts: &[Vec<u8>],
    ) -> Result<bool, String> {
        self.checkpoint.publish(index, metadata, parts)
    }

    #[cfg(test)]
    pub(crate) fn read_checkpoint(&self) -> Result<Option<Vec<u8>>, String> {
        Ok(self.checkpoint.read()?.map(|(metadata, _)| metadata))
    }

    #[cfg(test)]
    pub(crate) fn publish_checkpoint(
        &self,
        index: Option<u64>,
        bytes: &[u8],
    ) -> Result<bool, String> {
        self.checkpoint.publish(index, bytes, &[])
    }

    /// Estimated metadata bytes plus live unique payload capacities.
    pub fn memory_bytes(&self) -> (u64, usize) {
        self.read().memory_bytes()
    }
}

#[cfg(test)]
mod tests;
