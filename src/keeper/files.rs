//! Volatile transactional metadata and an in-memory payload arena.
//! Raft owns durability. Only complete recovery snapshots are written to disk.
//! Read transactions pin payloads until their MVCC view has been released.
use redb::{Database, ReadableDatabase, StorageBackend};
#[cfg(test)]
use redb::{ReadableTable, TableDefinition, TableHandle};
use std::collections::BTreeMap;
use std::ops::Deref;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
mod checkpoint;

const REF_MAGIC: &[u8; 8] = b"GRMEM001";
const MAX_BLOB_BYTES: u64 = 512 * 1024 * 1024;
const OBJECT_BIT: u64 = 1 << 63;
const METADATA_CACHE_BYTES: usize = 4 * 1024 * 1024;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileRef {
    pub id: u64,
    offset: u64,
    pub length: u64,
    record_length: u64,
    slice_offset: u64,
}
impl FileRef {
    fn encode(self) -> [u8; 48] {
        let mut bytes = [0; 48];
        bytes[..8].copy_from_slice(REF_MAGIC);
        for (chunk, value) in bytes[8..].as_chunks_mut::<8>().0.iter_mut().zip([
            self.id,
            self.offset,
            self.record_length,
            self.slice_offset,
            self.length,
        ]) {
            chunk.copy_from_slice(&value.to_le_bytes());
        }
        bytes
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() != 48 || &bytes[..8] != REF_MAGIC {
            return Err("invalid local file reference; old payload formats are unsupported".into());
        }
        let n = |offset: usize| u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap());
        let value = Self {
            id: n(8),
            offset: n(16),
            record_length: n(24),
            slice_offset: n(32),
            length: n(40),
        };
        if value.id & !OBJECT_BIT == 0
            || value.offset < 16
            || value.record_length > MAX_BLOB_BYTES
            || value
                .slice_offset
                .checked_add(value.length)
                .is_none_or(|end| end > value.record_length)
        {
            return Err("local file reference is out of bounds".into());
        }
        value
            .offset
            .checked_add(value.record_length)
            .ok_or("local file reference overflow")?;
        Ok(value)
    }
    pub fn slice(self, offset: u64, length: u64) -> Result<[u8; 48], String> {
        if offset
            .checked_add(length)
            .is_none_or(|end| end > self.length)
        {
            return Err("local payload slice is out of bounds".into());
        }
        Ok(Self {
            slice_offset: self.slice_offset + offset,
            length,
            ..self
        }
        .encode())
    }
}

#[derive(Debug, Default)]
struct Writer {
    next_id: u64,
    blobs: BTreeMap<u64, Arc<Vec<u8>>>,
    retired: BTreeMap<u64, u64>,
}
#[derive(Debug, Default)]
struct Pins {
    epoch: u64,
    active: BTreeMap<u64, usize>,
}
#[derive(Debug, Default)]
pub(crate) struct FileStore {
    writer: Mutex<Writer>,
    gc_gate: Mutex<Pins>,
    gc_run: Mutex<()>,
    dirty: AtomicBool,
}
#[derive(Debug)]
pub(crate) struct FilePin {
    store: Arc<FileStore>,
    epoch: u64,
}
impl Drop for FilePin {
    fn drop(&mut self) {
        let mut pins = self.store.gc_gate.lock().unwrap_or_else(|e| e.into_inner());
        let count = pins
            .active
            .get_mut(&self.epoch)
            .expect("registered file pin");
        *count -= 1;
        if *count == 0 {
            pins.active.remove(&self.epoch);
        }
    }
}
pub(crate) struct FileBatch<'a> {
    writer: MutexGuard<'a, Writer>,
}
impl FileBatch<'_> {
    pub fn append(&mut self, bytes: &[u8]) -> Result<[u8; 48], String> {
        if bytes.len() as u64 > MAX_BLOB_BYTES {
            return Err("payload exceeds size limit".into());
        }
        self.append_shared(Arc::new(bytes.to_vec()))
    }
    /// Retain the immutable event buffer without copying its payload. The arena
    /// owns a reference independently of the originating apply transaction.
    pub fn append_shared(&mut self, bytes: Arc<Vec<u8>>) -> Result<[u8; 48], String> {
        if bytes.len() as u64 > MAX_BLOB_BYTES {
            return Err("payload exceeds size limit".into());
        }
        let id = self
            .writer
            .next_id
            .checked_add(1)
            .filter(|id| *id < OBJECT_BIT)
            .ok_or("payload sequence exhausted")?;
        self.writer.next_id = id;
        let length = bytes.len() as u64;
        self.writer.blobs.insert(id, bytes);
        Ok(FileRef {
            id,
            offset: 16,
            length,
            record_length: length,
            slice_offset: 0,
        }
        .encode())
    }
}
impl FileStore {
    pub fn pin(self: &Arc<Self>) -> FilePin {
        let mut pins = self.gc_gate.lock().unwrap_or_else(|e| e.into_inner());
        let epoch = pins.epoch;
        *pins.active.entry(epoch).or_default() += 1;
        FilePin {
            store: self.clone(),
            epoch,
        }
    }
    pub fn batch(&self) -> FileBatch<'_> {
        FileBatch {
            writer: self.writer.lock().unwrap_or_else(|e| e.into_inner()),
        }
    }
    pub fn read(&self, encoded: &[u8]) -> Result<Vec<u8>, String> {
        self.read_range(encoded, 0, FileRef::decode(encoded)?.length as usize)
    }
    pub fn read_range(
        &self,
        encoded: &[u8],
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, String> {
        let reference = FileRef::decode(encoded)?;
        if reference.offset != 16
            || offset
                .checked_add(length as u64)
                .is_none_or(|end| end > reference.length)
        {
            return Err("payload range is out of bounds".into());
        }
        let writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let bytes = writer
            .blobs
            .get(&reference.id)
            .ok_or("payload no longer retained")?;
        if bytes.len() as u64 != reference.record_length {
            return Err("payload length mismatch".into());
        }
        let start = (reference.slice_offset + offset) as usize;
        Ok(bytes[start..start + length].to_vec())
    }
    pub fn dirty_for_gc(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }
    pub fn request_gc(&self) {
        self.dirty.store(true, Ordering::Release);
    }
    pub(crate) fn memory_bytes(&self) -> usize {
        self.writer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .blobs
            .values()
            .map(|bytes| bytes.capacity())
            .sum()
    }
}

#[derive(Debug, Clone)]
struct MemoryBackend(Arc<redb::backends::InMemoryBackend>);
impl StorageBackend for MemoryBackend {
    fn len(&self) -> std::io::Result<u64> {
        self.0.len()
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
        self.0.read(offset, out)
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        self.0.write(offset, data)
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> std::io::Result<()> {
        Ok(())
    }
}
#[derive(Debug)]
pub struct LocalStore {
    metadata: Database,
    memory: MemoryBackend,
    checkpoint: checkpoint::Checkpoint,
    pub(crate) files: Arc<FileStore>,
    gc: Mutex<std::sync::Weak<crate::keeper::state::GcController>>,
}
impl Deref for LocalStore {
    type Target = Database;
    fn deref(&self) -> &Database {
        &self.metadata
    }
}
pub struct FileReadTransaction {
    transaction: redb::ReadTransaction,
    _pin: FilePin,
}
impl Deref for FileReadTransaction {
    type Target = redb::ReadTransaction;
    fn deref(&self) -> &Self::Target {
        &self.transaction
    }
}
impl FileReadTransaction {
    pub fn into_metadata(self) -> redb::ReadTransaction {
        self.transaction
    }
}
impl LocalStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let checkpoint = checkpoint::Checkpoint::open(path.as_ref())?;
        let memory = MemoryBackend(Arc::new(redb::backends::InMemoryBackend::new()));
        let metadata = Database::builder()
            .set_cache_size(METADATA_CACHE_BYTES)
            .create_with_backend(memory.clone())
            .map_err(|e| e.to_string())?;
        Ok(Self {
            metadata,
            memory,
            checkpoint,
            files: Arc::default(),
            gc: Mutex::new(std::sync::Weak::new()),
        })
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
    /// Backend image plus live payload capacities; excludes redb cache, BTree
    /// allocations, state structs, Raft, and snapshot construction buffers.
    pub fn memory_bytes(&self) -> (u64, usize) {
        (self.memory.len().unwrap_or(0), self.files.memory_bytes())
    }
    pub(crate) fn register_gc(&self, controller: &Arc<crate::keeper::state::GcController>) {
        *self.gc.lock().unwrap_or_else(|e| e.into_inner()) = Arc::downgrade(controller);
    }
    pub(crate) fn request_file_gc(self: &Arc<Self>) {
        self.files.request_gc();
        let controller = self.gc.lock().unwrap_or_else(|e| e.into_inner()).upgrade();
        if let Some(controller) = controller {
            controller.schedule(self.clone());
        } else {
            let _ = self.gc_files();
        }
    }
    pub fn begin_read(&self) -> Result<FileReadTransaction, redb::TransactionError> {
        let pin = self.files.pin();
        Ok(FileReadTransaction {
            transaction: self.metadata.begin_read()?,
            _pin: pin,
        })
    }
    pub(crate) fn gc_files(&self) -> Result<bool, String> {
        self.gc_files_with_hook(|| {})
    }
    fn gc_files_with_hook(&self, after_scan: impl FnOnce()) -> Result<bool, String> {
        if !self.files.dirty.load(Ordering::Acquire) {
            return Ok(false);
        }
        let _run = self.files.gc_run.lock().unwrap_or_else(|e| e.into_inner());
        let mut pins = self.files.gc_gate.lock().unwrap_or_else(|e| e.into_inner());
        let epoch = pins.epoch;
        let next_epoch = epoch.checked_add(1).ok_or("payload GC epoch exhausted")?;
        let oldest = pins.active.first_key_value().map(|(&epoch, _)| epoch);
        self.files.dirty.store(false, Ordering::Release);
        // Pin registration and the MVCC/high-water cut are one boundary. New
        // readers cannot refer to already retired payloads. Pending publishers
        // retain their old pin until after the metadata commit.
        let cut = self
            .files
            .writer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .next_id;
        let tx = self.metadata.begin_read().map_err(|e| e.to_string())?;
        pins.epoch = next_epoch;
        drop(pins);
        #[allow(unused_mut)]
        let mut live = crate::keeper::state::retained_file_ids(&tx)?;
        #[cfg(test)]
        {
            let table: TableDefinition<u64, &[u8]> = TableDefinition::new("file_store_test_index");
            if tx
                .list_tables()
                .map_err(|e| e.to_string())?
                .any(|t| t.name() == table.name())
            {
                for row in tx
                    .open_table(table)
                    .map_err(|e| e.to_string())?
                    .iter()
                    .map_err(|e| e.to_string())?
                {
                    let (_, bytes) = row.map_err(|e| e.to_string())?;
                    live.insert(FileRef::decode(bytes.value())?.id);
                }
            }
        }
        after_scan();
        let mut writer = self.files.writer.lock().unwrap_or_else(|e| e.into_inner());
        writer.retired.retain(|id, _| !live.contains(id));
        let candidates: Vec<_> = writer
            .blobs
            .range(..=cut)
            .filter(|(id, _)| !live.contains(id) && !writer.retired.contains_key(id))
            .map(|(&id, _)| id)
            .collect();
        for id in candidates {
            writer.retired.insert(id, epoch);
        }
        let reclaim: Vec<_> = writer
            .retired
            .iter()
            .filter(|(_, retired_at)| oldest.is_none_or(|first| **retired_at < first))
            .map(|(&id, _)| id)
            .collect();
        // The mark already visits the complete live set. Finish its reclaimable
        // cut instead of repeating that scan for each 1024 obsolete objects.
        let mut garbage = Vec::with_capacity(reclaim.len());
        for id in reclaim {
            if let Some(bytes) = writer.blobs.remove(&id) {
                garbage.push(bytes);
            }
            writer.retired.remove(&id);
        }
        let more = !writer.retired.is_empty();
        drop(writer);
        // Deallocating large event buffers must not hold up append/read access.
        drop(garbage);
        self.files.dirty.fetch_or(more, Ordering::AcqRel);
        Ok(self.files.dirty.load(Ordering::Acquire))
    }
}
#[cfg(test)]
mod tests;
