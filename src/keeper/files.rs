//! Sequential payload files with transactional redb references.
//!
//! File bytes and directory entries reach disk before a reference is committed.
//! Unreferenced bytes are harmless after a crash. Read transactions pin files
//! until their old redb view is released, so reclamation cannot race readers.
use crate::support::path_safety::reject_symlink_components;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, TableHandle};
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

const REF_MAGIC: &[u8; 8] = b"GRREF001";
const DATA_MAGIC: &[u8; 8] = b"GRDATA01";
const FORMAT: &[u8] = b"granatum-local-files-v1\n";
const SEGMENT_BYTES: u64 = 16 * 1024 * 1024;
const MAX_BLOB_BYTES: u64 = 512 * 1024 * 1024;
const OBJECT_BIT: u64 = 1 << 63;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileRef {
    pub id: u64,
    offset: u64,
    pub length: u64,
}
impl FileRef {
    fn encode(self) -> [u8; 32] {
        let mut bytes = [0; 32];
        bytes[..8].copy_from_slice(REF_MAGIC);
        bytes[8..16].copy_from_slice(&self.id.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.offset.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.length.to_le_bytes());
        bytes
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() != 32 || &bytes[..8] != REF_MAGIC {
            return Err("invalid local file reference; old payload formats are unsupported".into());
        }
        let value = Self {
            id: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
            offset: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            length: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
        };
        if value.id & !OBJECT_BIT == 0 || value.offset < 16 || value.length > MAX_BLOB_BYTES {
            return Err("local file reference is out of bounds".into());
        }
        value
            .offset
            .checked_add(value.length)
            .ok_or("local file reference overflow")?;
        Ok(value)
    }
}

#[derive(Debug)]
struct Writer {
    next_id: u64,
    active: Option<(u64, File, u64)>,
}
#[derive(Debug)]
pub(crate) struct FileStore {
    directory: PathBuf,
    writer: Mutex<Writer>,
    gc_gate: Mutex<()>,
    pins: AtomicUsize,
    dirty: AtomicBool,
    readers: Mutex<VecDeque<(u64, Arc<File>)>>,
}
#[derive(Debug)]
pub(crate) struct FilePin(Arc<FileStore>);
impl Drop for FilePin {
    fn drop(&mut self) {
        self.0.pins.fetch_sub(1, Ordering::Release);
    }
}

pub(crate) struct FileBatch<'a> {
    store: &'a FileStore,
    writer: MutexGuard<'a, Writer>,
}
impl FileBatch<'_> {
    pub fn append(&mut self, bytes: &[u8], separate: bool) -> Result<[u8; 32], String> {
        if bytes.len() as u64 > MAX_BLOB_BYTES {
            return Err("local payload exceeds size limit".into());
        }
        let length = bytes.len() as u64 + 16;
        if separate {
            let id = self.allocate_id()? | OBJECT_BIT;
            let mut file = self.create_file(id)?;
            Self::write_record(&mut file, bytes)?;
            file.sync_all()
                .map_err(|e| format!("sync local object: {e}"))?;
            self.store.sync_directory()?;
            return Ok(FileRef {
                id,
                offset: 16,
                length: bytes.len() as u64,
            }
            .encode());
        }
        if self
            .writer
            .active
            .as_ref()
            .is_some_and(|(_, _, size)| *size > 0 && size.saturating_add(length) > SEGMENT_BYTES)
        {
            self.sync()?;
            self.writer.active = None;
        }
        if self.writer.active.is_none() {
            let id = self.allocate_id()?;
            let file = self.create_file(id)?;
            self.store.sync_directory()?;
            self.writer.active = Some((id, file, 0));
        }
        let (id, file, size) = self.writer.active.as_mut().unwrap();
        let offset = *size + 16;
        if let Err(error) = Self::write_record(file, bytes) {
            // Never append through an uncertain partial write in this process.
            self.writer.active = None;
            return Err(error);
        }
        *size += length;
        Ok(FileRef {
            id: *id,
            offset,
            length: bytes.len() as u64,
        }
        .encode())
    }
    fn allocate_id(&mut self) -> Result<u64, String> {
        let id = self.writer.next_id;
        if id >= OBJECT_BIT {
            return Err("local file sequence exhausted".into());
        }
        self.writer.next_id += 1;
        Ok(id)
    }
    fn create_file(&self, id: u64) -> Result<File, String> {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.store.path(id))
            .map_err(|e| format!("create local payload file: {e}"))
    }
    fn write_record(file: &mut File, bytes: &[u8]) -> Result<(), String> {
        file.write_all(DATA_MAGIC)
            .and_then(|_| file.write_all(&(bytes.len() as u64).to_le_bytes()))
            .and_then(|_| file.write_all(bytes))
            .map_err(|e| format!("append local payload: {e}"))
    }
    pub fn sync(&self) -> Result<(), String> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::PayloadSync);
        if let Some((_, file, _)) = &self.writer.active {
            file.sync_all()
                .map_err(|e| format!("sync local segment: {e}"))?;
        }
        crate::support::failpoint::crash("files-after-payload-sync");
        Ok(())
    }
}

impl FileStore {
    fn open(directory: PathBuf, metadata_exists: bool) -> Result<Self, String> {
        reject_symlink_components(&directory, "local payload directory", true)?;
        if !directory.exists() {
            if metadata_exists {
                return Err(
                    "local payload directory is missing; old stores are unsupported".into(),
                );
            }
            std::fs::create_dir(&directory).map_err(|e| e.to_string())?;
        }
        if !metadata_exists {
            // Resume an interrupted empty bootstrap, but never manufacture
            // metadata for a directory that already contains payload files.
            for entry in std::fs::read_dir(&directory).map_err(|e| e.to_string())? {
                let entry = entry.map_err(|e| e.to_string())?;
                if entry.file_name() != "FORMAT"
                    || !entry.file_type().map_err(|e| e.to_string())?.is_file()
                {
                    return Err("local payload files exist without their metadata database".into());
                }
            }
            reject_symlink_components(&directory.join("FORMAT"), "local payload format", true)?;
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(directory.join("FORMAT"))
                .map_err(|e| e.to_string())?;
            file.write_all(FORMAT)
                .and_then(|_| file.sync_all())
                .map_err(|e| e.to_string())?;
            File::open(&directory)
                .and_then(|f| f.sync_all())
                .map_err(|e| e.to_string())?;
            if let Some(parent) = directory.parent() {
                File::open(parent)
                    .and_then(|f| f.sync_all())
                    .map_err(|e| e.to_string())?;
            }
        }
        reject_symlink_components(&directory.join("FORMAT"), "local payload format", false)?;
        if std::fs::read(directory.join("FORMAT")).map_err(|e| e.to_string())? != FORMAT {
            return Err("unsupported local payload file format".into());
        }
        let mut next_id = 1;
        for entry in std::fs::read_dir(&directory).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            if entry.file_type().map_err(|e| e.to_string())?.is_symlink() {
                return Err("symlink in local payload directory".into());
            }
            if entry.file_name() == "FORMAT" {
                continue;
            }
            let id = Self::parse_name(&entry.file_name().to_string_lossy())?;
            if !entry.file_type().map_err(|e| e.to_string())?.is_file() {
                return Err("unexpected local payload directory entry".into());
            }
            next_id = next_id.max(
                (id & !OBJECT_BIT)
                    .checked_add(1)
                    .ok_or("local file id overflow")?,
            );
        }
        Ok(Self {
            directory,
            writer: Mutex::new(Writer {
                next_id,
                active: None,
            }),
            gc_gate: Mutex::new(()),
            pins: AtomicUsize::new(0),
            dirty: AtomicBool::new(true),
            readers: Mutex::new(VecDeque::new()),
        })
    }
    fn path(&self, id: u64) -> PathBuf {
        let prefix = if id & OBJECT_BIT == 0 {
            "segment"
        } else {
            "object"
        };
        self.directory
            .join(format!("{prefix}-{:016x}.dat", id & !OBJECT_BIT))
    }
    fn parse_name(name: &str) -> Result<u64, String> {
        let (rest, bit) = if let Some(s) = name.strip_prefix("segment-") {
            (s, 0)
        } else if let Some(s) = name.strip_prefix("object-") {
            (s, OBJECT_BIT)
        } else {
            return Err("unexpected local payload file".into());
        };
        let digits = rest
            .strip_suffix(".dat")
            .filter(|s| s.len() == 16)
            .ok_or("invalid local payload filename")?;
        let id = u64::from_str_radix(digits, 16).map_err(|e| e.to_string())?;
        if id == 0 || id >= OBJECT_BIT {
            return Err("invalid local payload file id".into());
        }
        Ok(id | bit)
    }
    fn sync_directory(&self) -> Result<(), String> {
        File::open(&self.directory)
            .and_then(|f| f.sync_all())
            .map_err(|e| e.to_string())
    }
    pub fn pin(self: &Arc<Self>) -> FilePin {
        let _gate = self.gc_gate.lock().unwrap_or_else(|e| e.into_inner());
        self.pins.fetch_add(1, Ordering::Acquire);
        FilePin(self.clone())
    }
    pub fn batch(&self) -> FileBatch<'_> {
        FileBatch {
            store: self,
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
        if offset
            .checked_add(length as u64)
            .is_none_or(|end| end > reference.length)
        {
            return Err("local payload range is out of bounds".into());
        }
        let file = {
            let mut cache = self.readers.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(i) = cache.iter().position(|(id, _)| *id == reference.id) {
                let entry = cache.remove(i).unwrap();
                let file = entry.1.clone();
                cache.push_back(entry);
                file
            } else {
                let path = self.path(reference.id);
                reject_symlink_components(&path, "local payload file", false)?;
                let file = Arc::new(
                    File::open(path).map_err(|e| format!("open referenced payload: {e}"))?,
                );
                while cache.len() >= 32 {
                    cache.pop_front();
                }
                cache.push_back((reference.id, file.clone()));
                file
            }
        };
        if reference.offset + reference.length > file.metadata().map_err(|e| e.to_string())?.len() {
            return Err("referenced local payload is truncated".into());
        }
        let mut header = [0; 16];
        read_at(&file, &mut header, reference.offset - 16).map_err(|e| e.to_string())?;
        if &header[..8] != DATA_MAGIC
            || u64::from_le_bytes(header[8..].try_into().unwrap()) != reference.length
        {
            return Err("local payload framing disagrees with reference".into());
        }
        let mut bytes = vec![0; length];
        read_at(&file, &mut bytes, reference.offset + offset).map_err(|e| e.to_string())?;
        Ok(bytes)
    }
    pub fn dirty_for_gc(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }
    pub fn request_gc(&self) {
        self.dirty.store(true, Ordering::Release);
    }
}

#[derive(Debug)]
pub struct LocalStore {
    metadata: Database,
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
    // Archive directory cursors only retain small metadata, never file refs.
    pub fn into_metadata(self) -> redb::ReadTransaction {
        self.transaction
    }
}
impl LocalStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        reject_symlink_components(path, "local metadata database", true)?;
        let exists = path.exists();
        let files = FileStore::open(path.with_extension("files"), exists)?;
        let metadata = Database::create(path).map_err(|e| e.to_string())?;
        Ok(Self {
            metadata,
            files: Arc::new(files),
            gc: Mutex::new(std::sync::Weak::new()),
        })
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
    /// Returns true while a pin or another deletion batch still needs a retry.
    pub(crate) fn gc_files(&self) -> Result<bool, String> {
        self.gc_files_with_hook(|| {})
    }
    fn gc_files_with_hook(&self, after_scan: impl FnOnce()) -> Result<bool, String> {
        if !self.files.dirty.load(Ordering::Acquire) {
            return Ok(false);
        }
        let _gate = self.files.gc_gate.lock().unwrap_or_else(|e| e.into_inner());
        if self.files.pins.load(Ordering::Acquire) != 0 {
            return Ok(true);
        }
        // Consume only requests that preceded this scan. A concurrent purge
        // may retire another reference while this read snapshot is alive.
        self.files.dirty.store(false, Ordering::Release);
        let tx = self.metadata.begin_read().map_err(|e| e.to_string())?;
        let mut live = crate::keeper::state::retained_file_ids(&tx)?;
        let table: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_log_v2");
        if tx
            .list_tables()
            .map_err(|e| e.to_string())?
            .any(|t| t.name() == "raft_log_v2")
        {
            let table = tx.open_table(table).map_err(|e| e.to_string())?;
            for row in table.iter().map_err(|e| e.to_string())? {
                let (_, bytes) = row.map_err(|e| e.to_string())?;
                live.insert(FileRef::decode(bytes.value())?.id);
            }
        }
        if let Some((id, _, _)) = &self
            .files
            .writer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active
        {
            live.insert(*id);
        }
        after_scan();
        let mut deleted = 0;
        let mut more = false;
        for entry in std::fs::read_dir(&self.files.directory).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            if entry.file_name() == "FORMAT" {
                continue;
            }
            let id = FileStore::parse_name(&entry.file_name().to_string_lossy())?;
            if !live.contains(&id) {
                if deleted >= 4 {
                    more = true;
                    break;
                }
                self.files
                    .readers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .retain(|(cached, _)| *cached != id);
                std::fs::remove_file(entry.path()).map_err(|e| e.to_string())?;
                deleted += 1;
            }
        }
        if deleted > 0 {
            self.files.sync_directory()?;
        }
        self.files.dirty.fetch_or(more, Ordering::AcqRel);
        Ok(self.files.dirty.load(Ordering::Acquire))
    }
}

#[cfg(unix)]
fn read_at(file: &File, bytes: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(bytes, offset)
}
#[cfg(windows)]
fn read_at(file: &File, mut bytes: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !bytes.is_empty() {
        match file.seek_read(bytes, offset) {
            Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                offset += n as u64;
                bytes = &mut bytes[n..];
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
