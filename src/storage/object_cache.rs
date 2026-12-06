//! Disposable, node-wide residency for immutable objects.
//!
//! Multiple distinct cold downloads may run concurrently up to
//! `MAX_CONCURRENT_DOWNLOADS`, while same-object misses coalesce onto one
//! transfer. Hits copy bytes via pread outside the state lock; waiters recheck
//! residency before fetching.
use crate::model::objects::{Fingerprint, ObjectRef};
use crate::storage::objects::ObjectStore;
use crate::support::path_safety::reject_symlink_components;
use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

pub(crate) const MAX_OBJECT_BYTES: u64 = 64 * 1024 * 1024 + 64;
const MAX_ENTRIES: usize = 4096;
const MAX_CONCURRENT_DOWNLOADS: usize = 16;
const MTIME_TOUCH_INTERVAL: Duration = Duration::from_secs(60);
const PARALLEL_DOWNLOAD_THRESHOLD: u64 = 8 * 1024 * 1024;
const PARALLEL_PART_BYTES: u64 = 4 * 1024 * 1024;
const PARALLEL_DOWNLOAD_STREAMS: usize = 16;

fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        while !buf.is_empty() {
            let n = file.write_at(buf, offset)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "zero-byte pwrite writing cached object",
                ));
            }
            buf = &buf[n..];
            offset += n as u64;
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        use std::io::{Seek, SeekFrom};
        let mut handle = file.try_clone()?;
        handle.seek(SeekFrom::Start(offset))?;
        handle.write_all(buf)
    }
}

fn read_exact_at(file: &File, mut offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        let mut done = 0;
        while done < buf.len() {
            let n = file.read_at(&mut buf[done..], offset)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "unexpected EOF reading cached object",
                ));
            }
            done += n;
            offset += n as u64;
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut handle = file.try_clone()?;
        handle.seek(SeekFrom::Start(offset))?;
        handle.read_exact(buf)
    }
}

type BlockChecksums = Arc<Vec<[u8; 16]>>;

struct Entry {
    name: String,
    size: u64,
    checksums: Option<BlockChecksums>,
    last_touch: Instant,
}
#[derive(Default)]
struct State {
    entries: VecDeque<Entry>,
    bytes: u64,
    reserved_bytes: u64,
}
#[derive(Default, Debug, Clone, serde::Serialize)]
pub struct CacheStats {
    pub hits: u64,
    pub downloads: u64,
    pub download_bytes: u64,
    pub evictions: u64,
    pub corruptions: u64,
    pub install_failures: u64,
    pub resident_bytes: u64,
}
#[derive(Default)]
struct DownloadProgress {
    file: Option<Arc<File>>,
    bytes: u64,
    part_written: Vec<u64>,
    result: Option<Result<(), String>>,
}

impl DownloadProgress {
    fn range_ready(&self, offset: u64, length: u64) -> bool {
        let end = offset + length;
        if self.bytes >= end {
            return true;
        }
        if self.part_written.is_empty() {
            return false;
        }
        let first_part = (offset / PARALLEL_PART_BYTES) as usize;
        let last_part = ((end - 1) / PARALLEL_PART_BYTES) as usize;
        if last_part >= self.part_written.len() {
            return false;
        }
        for (part, &written) in self
            .part_written
            .iter()
            .enumerate()
            .take(last_part + 1)
            .skip(first_part)
        {
            let part_start = part as u64 * PARALLEL_PART_BYTES;
            let needed = end.min(part_start + PARALLEL_PART_BYTES) - part_start;
            if written < needed {
                return false;
            }
        }
        true
    }
}

pub(super) const FOREGROUND_RANGE_THRESHOLD: u64 = 2 * 1024 * 1024;

struct Download {
    name: String,
    progress: Mutex<DownloadProgress>,
    changed: Condvar,
}

impl Download {
    fn read(
        &self,
        offset: u64,
        length: u64,
        checksum: Option<[u8; 16]>,
    ) -> Result<Vec<u8>, String> {
        let file = {
            let mut progress = self.progress.lock().unwrap();
            loop {
                if checksum.is_some() && progress.bytes >= offset + length {
                    break;
                }
                if let Some(result) = &progress.result {
                    result.clone()?;
                    break;
                }
                progress = self.changed.wait(progress).unwrap();
            }
            progress
                .file
                .clone()
                .ok_or("missing object download file")?
        };
        let mut bytes = vec![0; length as usize];
        read_exact_at(&file, offset, &mut bytes).map_err(|e| e.to_string())?;
        if checksum.is_some_and(|expected| crate::model::objects::checksum(&bytes) != expected) {
            return Err("Page Bundle chunk digest mismatch".into());
        }
        Ok(bytes)
    }

    fn try_read_ready(
        &self,
        offset: u64,
        length: u64,
        checksum: Option<[u8; 16]>,
    ) -> Result<Option<Vec<u8>>, String> {
        let file = {
            let progress = self.progress.lock().unwrap();
            let ready = if checksum.is_some() && progress.range_ready(offset, length) {
                true
            } else if let Some(result) = &progress.result {
                result.clone()?;
                true
            } else {
                false
            };
            if !ready {
                return Ok(None);
            }
            match progress.file.clone() {
                Some(file) => file,
                None => return Ok(None),
            }
        };
        let mut bytes = vec![0; length as usize];
        read_exact_at(&file, offset, &mut bytes).map_err(|e| e.to_string())?;
        if checksum.is_some_and(|expected| crate::model::objects::checksum(&bytes) != expected) {
            return Err("Page Bundle chunk digest mismatch".into());
        }
        Ok(Some(bytes))
    }
}

#[derive(Default)]
struct DownloadSlot {
    active: Mutex<HashMap<String, Arc<Download>>>,
    available: Condvar,
}

pub struct ObjectCache {
    root: PathBuf,
    namespace: String,
    capacity: u64,
    max_object_bytes: u64,
    state: Mutex<State>,
    download: Arc<DownloadSlot>,
    _owner: File,
    hits: AtomicU64,
    downloads: AtomicU64,
    download_bytes: AtomicU64,
    evictions: AtomicU64,
    corruptions: AtomicU64,
    install_failures: AtomicU64,
}
impl ObjectCache {
    pub fn open(root: &Path, namespace: String, capacity: u64) -> Result<Self, String> {
        Self::open_with_limit(root, namespace, capacity, MAX_OBJECT_BYTES)
    }

    pub(super) fn open_with_limit(
        root: &Path,
        namespace: String,
        capacity: u64,
        max_object_bytes: u64,
    ) -> Result<Self, String> {
        reject_symlink_components(root, "object cache", true)?;
        fs::create_dir_all(root).map_err(|e| e.to_string())?;
        reject_symlink_components(root, "object cache", false)?;
        let owner_path = root.join("LOCK");
        reject_symlink_components(&owner_path, "object cache lock", true)?;
        let owner = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(owner_path)
            .map_err(|e| e.to_string())?;
        owner
            .try_lock()
            .map_err(|e| format!("lock object cache: {e}"))?;
        let mut existing = Vec::new();
        for item in fs::read_dir(root).map_err(|e| e.to_string())? {
            let item = item.map_err(|e| e.to_string())?;
            let name = item
                .file_name()
                .into_string()
                .map_err(|_| "invalid cache filename")?;
            if !item.file_type().map_err(|e| e.to_string())?.is_file() {
                return Err("object cache contains a non-regular file".into());
            }
            if name == "LOCK" {
                continue;
            }
            let valid = |suffix: &str| {
                name.strip_suffix(suffix).is_some_and(|hash| {
                    hash.len() == 64 && hash.bytes().all(|c| c.is_ascii_hexdigit())
                })
            };
            if valid(".part") {
                fs::remove_file(item.path()).map_err(|e| e.to_string())?;
            } else if valid(".blob") {
                let metadata = item.metadata().map_err(|e| e.to_string())?;
                existing.push((
                    metadata.modified().map_err(|e| e.to_string())?,
                    Entry {
                        name,
                        size: metadata.len(),
                        checksums: None,
                        last_touch: Instant::now(),
                    },
                ));
            } else {
                return Err("object cache contains an unrecognized file".into());
            }
        }
        existing.sort_by_key(|(time, _)| *time);
        let entries: VecDeque<_> = existing.into_iter().map(|(_, entry)| entry).collect();
        let bytes = entries.iter().map(|entry| entry.size).sum();
        let cache = Self {
            root: root.to_owned(),
            namespace,
            capacity,
            max_object_bytes,
            state: Mutex::new(State {
                entries,
                bytes,
                reserved_bytes: 0,
            }),
            download: Arc::default(),
            _owner: owner,
            hits: AtomicU64::new(0),
            downloads: AtomicU64::new(0),
            download_bytes: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            corruptions: AtomicU64::new(0),
            install_failures: AtomicU64::new(0),
        };
        cache.make_room(&mut cache.state.lock().unwrap(), 0)?;
        Ok(cache)
    }
    pub fn accepts(&self, object: &ObjectRef) -> bool {
        self.install_failures.load(Ordering::Relaxed) == 0 && self.fits(object)
    }
    fn fits(&self, object: &ObjectRef) -> bool {
        object.size > 0 && object.size <= self.max_object_bytes && object.size <= self.capacity
    }
    fn name(&self, object: &ObjectRef) -> String {
        let mut hash = crate::model::objects::Fingerprint::new();
        for bytes in [
            self.namespace.as_bytes(),
            object.key.as_bytes(),
            &object.size.to_le_bytes(),
            &object.digest,
        ] {
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        format!("{}.blob", hex::encode(hash.finalize()))
    }
    fn remove(&self, state: &mut State, index: usize) -> Result<(), String> {
        let entry = &state.entries[index];
        match fs::remove_file(self.root.join(&entry.name)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.to_string()),
        }
        state.bytes -= entry.size;
        state.entries.remove(index);
        Ok(())
    }
    fn make_room(&self, state: &mut State, size: u64) -> Result<(), String> {
        while !state.entries.is_empty()
            && (state.bytes.saturating_add(state.reserved_bytes)
                > self.capacity.saturating_sub(size)
                || state.entries.len() >= MAX_ENTRIES)
        {
            self.remove(state, 0)?;
            self.evictions.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Lookup only. A Journal miss is still a bounded range GET.
    pub(super) fn lookup(
        &self,
        object: &ObjectRef,
        offset: u64,
        length: u64,
    ) -> Result<Option<Vec<u8>>, String> {
        if !self.fits(object)
            || length == 0
            || offset
                .checked_add(length)
                .is_none_or(|end| end > object.size)
        {
            return Ok(None);
        }
        self.cached(object, &self.name(object), offset, length)
    }

    /// Best effort install from bytes the archiver already holds. The cache
    /// is disposable; a crash or incomplete file is handled by revalidation.
    pub(super) fn retain(&self, object: &ObjectRef, bytes: &[u8]) {
        if !self.fits(object) || bytes.len() as u64 != object.size {
            return;
        }
        let Ok(active) = self.download.active.try_lock() else {
            return;
        };
        let name = self.name(object);
        if active.contains_key(&name) {
            return;
        }
        drop(active);
        if self
            .state
            .lock()
            .unwrap()
            .entries
            .iter()
            .any(|e| e.name == name)
        {
            return;
        }
        let mut fingerprint = Fingerprint::new();
        let checksums = bytes
            .chunks(65536)
            .map(|block| {
                fingerprint.update(block);
                crate::model::objects::checksum(block)
            })
            .collect::<Vec<_>>();
        if fingerprint.finalize() != object.digest {
            self.install_failures.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let temp = self.root.join(name.replace(".blob", ".part"));
        let install = || -> Result<(), String> {
            {
                let mut state = self.state.lock().unwrap();
                if state.reserved_bytes.saturating_add(object.size) > self.capacity {
                    return Ok(());
                }
                self.make_room(&mut state, object.size)?;
            }
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temp)
                .map_err(|e| e.to_string())?;
            if let Err(error) = file
                .write_all(bytes)
                .and_then(|_| file.flush())
                .and_then(|_| fs::rename(&temp, self.root.join(&name)))
            {
                let _ = fs::remove_file(&temp);
                return Err(error.to_string());
            }
            let mut state = self.state.lock().unwrap();
            if state.entries.iter().any(|e| e.name == name) {
                return Ok(());
            }
            self.make_room(&mut state, object.size)?;
            state.bytes += object.size;
            state.entries.push_back(Entry {
                name,
                size: object.size,
                checksums: Some(Arc::new(checksums)),
                last_touch: Instant::now(),
            });
            Ok(())
        };
        if install().is_err() {
            self.install_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn cached(
        &self,
        object: &ObjectRef,
        name: &str,
        offset: u64,
        length: u64,
    ) -> Result<Option<Vec<u8>>, String> {
        let (cached_checksums, should_touch) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(index) = state.entries.iter().position(|entry| entry.name == name) else {
                return Ok(None);
            };
            if state.entries[index].size != object.size {
                self.corruptions.fetch_add(1, Ordering::Relaxed);
                self.remove(&mut state, index)?;
                return Ok(None);
            }
            let mut entry = state.entries.remove(index).unwrap();
            let now = Instant::now();
            let should_touch = now.duration_since(entry.last_touch) >= MTIME_TOUCH_INTERVAL;
            if should_touch {
                entry.last_touch = now;
            }
            let checksums = entry.checksums.clone();
            state.entries.push_back(entry);
            (checksums, should_touch)
        };
        let result = (|| -> std::io::Result<(Vec<u8>, BlockChecksums, bool)> {
            let path = self.root.join(name);
            if !fs::symlink_metadata(&path)?.file_type().is_file() {
                return Err(std::io::Error::other("cache entry is not a regular file"));
            }
            let file = File::open(&path)?;
            if file.metadata()?.len() != object.size {
                return Err(std::io::Error::other("cached object size mismatch"));
            }
            let mut newly_verified = false;
            let checksums = match cached_checksums {
                Some(checksums) => checksums,
                None => {
                    let mut hash = Fingerprint::new();
                    let mut buffer = [0; 64 * 1024];
                    let mut checksums = Vec::with_capacity(object.size.div_ceil(65536) as usize);
                    let mut pos = 0u64;
                    while pos < object.size {
                        let n = (object.size - pos).min(buffer.len() as u64) as usize;
                        read_exact_at(&file, pos, &mut buffer[..n])?;
                        hash.update(&buffer[..n]);
                        checksums.push(crate::model::objects::checksum(&buffer[..n]));
                        pos += n as u64;
                    }
                    if hash.finalize() != object.digest {
                        return Err(std::io::Error::other("cached object digest mismatch"));
                    }
                    newly_verified = true;
                    Arc::new(checksums)
                }
            };
            let first = offset / 65536;
            let end = (offset + length).div_ceil(65536) * 65536;
            let mut bytes = vec![0; (end.min(object.size) - first * 65536) as usize];
            read_exact_at(&file, first * 65536, &mut bytes)?;
            for (i, chunk) in bytes.chunks(65536).enumerate() {
                if crate::model::objects::checksum(chunk) != checksums[first as usize + i] {
                    return Err(std::io::Error::other("cached block checksum mismatch"));
                }
            }
            if should_touch {
                // Best effort recency across restarts; runtime LRU is authoritative.
                let _ = file.set_modified(std::time::SystemTime::now());
            }
            let start = (offset - first * 65536) as usize;
            Ok((
                bytes[start..start + length as usize].to_vec(),
                checksums,
                newly_verified,
            ))
        })();
        match result {
            Ok((bytes, checksums, newly_verified)) => {
                if newly_verified {
                    let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(entry) = state.entries.iter_mut().find(|entry| entry.name == name) {
                        entry.checksums = Some(checksums);
                    }
                }
                self.hits.fetch_add(1, Ordering::Relaxed);
                Ok(Some(bytes))
            }
            Err(error) => {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(index) = state.entries.iter().position(|entry| entry.name == name) {
                    self.corruptions.fetch_add(1, Ordering::Relaxed);
                    self.remove(&mut state, index)?;
                } else if error.kind() != std::io::ErrorKind::NotFound {
                    self.corruptions.fetch_add(1, Ordering::Relaxed);
                }
                Ok(None)
            }
        }
    }
    pub fn read(
        self: &Arc<Self>,
        store: Arc<dyn ObjectStore>,
        object: &ObjectRef,
        offset: u64,
        length: u64,
        checksum: Option<[u8; 16]>,
    ) -> Result<Vec<u8>, String> {
        if !self.accepts(object)
            || length == 0
            || offset
                .checked_add(length)
                .is_none_or(|end| end > object.size)
        {
            return Err("invalid object cache range".into());
        }
        let name = self.name(object);
        if let Some(bytes) = self.cached(object, &name, offset, length)? {
            return Ok(bytes);
        }
        let mut active = self.download.active.lock().unwrap();
        let transfer = loop {
            if !self.accepts(object) {
                return Err("object cache disabled after a disk install failure".into());
            }
            if let Some(bytes) = self.cached(object, &name, offset, length)? {
                return Ok(bytes);
            }
            if let Some(transfer) = active.get(&name) {
                break transfer.clone();
            }
            let can_start = if active.len() >= MAX_CONCURRENT_DOWNLOADS {
                false
            } else {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if state.reserved_bytes.saturating_add(object.size) <= self.capacity {
                    self.make_room(&mut state, object.size)?;
                    state.reserved_bytes += object.size;
                    true
                } else {
                    false
                }
            };
            if !can_start {
                active = self.download.available.wait(active).unwrap();
                continue;
            }
            let transfer = Arc::new(Download {
                name: name.clone(),
                progress: Mutex::default(),
                changed: Condvar::new(),
            });
            active.insert(name.clone(), transfer.clone());
            let reserved_size = object.size;
            let (cache, job, object) = (self.clone(), transfer.clone(), object.clone());
            if let Err(error) = std::thread::Builder::new()
                .name("base-object-download".into())
                .spawn(move || cache.download_object(store.as_ref(), &object, &job))
            {
                active.remove(&name);
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                state.reserved_bytes = state.reserved_bytes.saturating_sub(reserved_size);
                self.download.available.notify_all();
                return Err(format!("start object download: {error}"));
            }
            break transfer;
        };
        drop(active);
        transfer.read(offset, length, checksum)
    }

    /// Non-blocking cache lookup + background download trigger for large bundles.
    ///
    /// Returns `Ok(Some(bytes))` if the requested range is already on disk or
    /// already written to an in-progress `.part` file. Otherwise triggers a
    /// background whole-object download (if slots/capacity allow) and returns
    /// `Ok(None)` immediately so the caller can satisfy the foreground query
    /// with a narrow S3 Range GET (~10 ms) instead of blocking hundreds of ms
    /// waiting for a 64 MiB linear stream to reach `offset`.
    pub(super) fn try_read_or_start_background(
        self: &Arc<Self>,
        store: Arc<dyn ObjectStore>,
        object: &ObjectRef,
        offset: u64,
        length: u64,
        checksum: Option<[u8; 16]>,
    ) -> Result<Option<Vec<u8>>, String> {
        if !self.accepts(object)
            || length == 0
            || offset
                .checked_add(length)
                .is_none_or(|end| end > object.size)
        {
            return Ok(None);
        }
        let name = self.name(object);
        if let Some(bytes) = self.cached(object, &name, offset, length)? {
            return Ok(Some(bytes));
        }
        let existing = {
            let mut active = self.download.active.lock().unwrap();
            if !self.accepts(object) {
                return Ok(None);
            }
            if let Some(bytes) = self.cached(object, &name, offset, length)? {
                return Ok(Some(bytes));
            }
            if let Some(transfer) = active.get(&name) {
                Some(transfer.clone())
            } else {
                let can_start = if active.len() >= MAX_CONCURRENT_DOWNLOADS {
                    false
                } else {
                    let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.reserved_bytes.saturating_add(object.size) <= self.capacity {
                        self.make_room(&mut state, object.size)?;
                        state.reserved_bytes += object.size;
                        true
                    } else {
                        false
                    }
                };
                if can_start {
                    let transfer = Arc::new(Download {
                        name: name.clone(),
                        progress: Mutex::default(),
                        changed: Condvar::new(),
                    });
                    active.insert(name.clone(), transfer.clone());
                    let reserved_size = object.size;
                    let (cache, job, object) = (self.clone(), transfer, object.clone());
                    if std::thread::Builder::new()
                        .name("base-object-download".into())
                        .spawn(move || cache.download_object(store.as_ref(), &object, &job))
                        .is_err()
                    {
                        active.remove(&name);
                        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.reserved_bytes = state.reserved_bytes.saturating_sub(reserved_size);
                        self.download.available.notify_all();
                    }
                }
                None
            }
        };
        if let Some(transfer) = existing {
            return transfer.try_read_ready(offset, length, checksum);
        }
        Ok(None)
    }

    fn download_object(
        self: Arc<Self>,
        store: &dyn ObjectStore,
        object: &ObjectRef,
        job: &Download,
    ) {
        let temp = self.root.join(job.name.replace(".blob", ".part"));
        let result = self.fill_object(store, object, job, &temp);
        if result.is_err() {
            let _ = fs::remove_file(&temp);
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.reserved_bytes = state.reserved_bytes.saturating_sub(object.size);
        }
        let download = self.download.clone();
        // Release the worker's cache ownership before waking teardown callers.
        drop(self);
        let mut active = download.active.lock().unwrap();
        job.progress.lock().unwrap().result = Some(result);
        active.remove(&job.name);
        download.available.notify_all();
        job.changed.notify_all();
    }

    fn fill_object(
        &self,
        store: &dyn ObjectStore,
        object: &ObjectRef,
        job: &Download,
        temp: &Path,
    ) -> Result<(), String> {
        let disk_error = |error: std::io::Error| {
            self.install_failures.fetch_add(1, Ordering::Relaxed);
            error.to_string()
        };
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(temp)
            .map_err(disk_error)?;
        let read_file = Arc::new(File::open(temp).map_err(disk_error)?);
        job.progress.lock().unwrap().file = Some(read_file.clone());
        self.downloads.fetch_add(1, Ordering::Relaxed);
        let checksums = if object.size >= PARALLEL_DOWNLOAD_THRESHOLD {
            self.fill_object_parallel(store, object, &file, &read_file, job)?
        } else {
            let mut hasher = Fingerprint::new();
            let mut checksums = Vec::with_capacity(object.size.div_ceil(65536) as usize);
            let mut block = Vec::with_capacity(65536);
            let mut written = 0;
            store.stream_immutable(object, &mut |chunk| {
                if chunk.len() as u64 > object.size - written - block.len() as u64 {
                    return Err("oversize object download".into());
                }
                hasher.update(chunk);
                for bytes in chunk.chunks(65536) {
                    block.extend_from_slice(bytes);
                    if block.len() >= 65536 {
                        checksums.push(crate::model::objects::checksum(&block[..65536]));
                        file.write_all(&block[..65536]).map_err(disk_error)?;
                        block.drain(..65536);
                        written += 65536;
                    }
                }
                self.download_bytes
                    .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                // Readers with a trusted Page Index checksum may use this prefix.
                let mut progress = job.progress.lock().unwrap();
                if written > progress.bytes {
                    progress.bytes = written;
                    job.changed.notify_all();
                }
                Ok(())
            })?;
            if written + block.len() as u64 != object.size || hasher.finalize() != object.digest {
                return Err("downloaded object size/digest mismatch".into());
            }
            if !block.is_empty() {
                checksums.push(crate::model::objects::checksum(&block));
                file.write_all(&block).map_err(disk_error)?;
            }
            checksums
        };
        // Cache is disposable; crash or incomplete file is caught by revalidation.
        file.flush().map_err(disk_error)?;
        fs::rename(temp, self.root.join(&job.name)).map_err(disk_error)?;
        let mut state = self.state.lock().unwrap();
        state.reserved_bytes = state.reserved_bytes.saturating_sub(object.size);
        state.bytes += object.size;
        state.entries.push_back(Entry {
            name: job.name.clone(),
            size: object.size,
            checksums: Some(Arc::new(checksums)),
            last_touch: Instant::now(),
        });
        Ok(())
    }

    fn fill_object_parallel(
        &self,
        store: &dyn ObjectStore,
        object: &ObjectRef,
        file: &File,
        read_file: &File,
        job: &Download,
    ) -> Result<Vec<[u8; 16]>, String> {
        let disk_error = |error: std::io::Error| {
            self.install_failures.fetch_add(1, Ordering::Relaxed);
            error.to_string()
        };
        file.set_len(object.size).map_err(disk_error)?;
        let num_parts = object.size.div_ceil(PARALLEL_PART_BYTES) as usize;
        {
            let mut progress = job.progress.lock().unwrap();
            progress.part_written = vec![0u64; num_parts];
        }
        let part_results: Mutex<Vec<Option<Vec<[u8; 16]>>>> = Mutex::new(vec![None; num_parts]);
        let first_err: Mutex<Option<String>> = Mutex::new(None);
        let next_part = std::sync::atomic::AtomicUsize::new(0);
        let workers = PARALLEL_DOWNLOAD_STREAMS.min(num_parts);
        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| loop {
                    if first_err.lock().unwrap().is_some() {
                        break;
                    }
                    let idx = next_part.fetch_add(1, Ordering::Relaxed);
                    if idx >= num_parts {
                        break;
                    }
                    let part_offset = idx as u64 * PARALLEL_PART_BYTES;
                    let part_len = (object.size - part_offset).min(PARALLEL_PART_BYTES);
                    let mut local_checksums = Vec::with_capacity(part_len.div_ceil(65536) as usize);
                    let mut block = Vec::with_capacity(65536);
                    let mut written = 0u64;
                    let res = store.stream_range(
                        &object.key,
                        object.size,
                        part_offset,
                        part_len,
                        &mut |chunk| {
                            if chunk.len() as u64 > part_len - written - block.len() as u64 {
                                return Err("oversize object part download".into());
                            }
                            for bytes in chunk.chunks(65536) {
                                block.extend_from_slice(bytes);
                                if block.len() >= 65536 {
                                    local_checksums
                                        .push(crate::model::objects::checksum(&block[..65536]));
                                    write_all_at(file, part_offset + written, &block[..65536])
                                        .map_err(disk_error)?;
                                    block.drain(..65536);
                                    written += 65536;
                                }
                            }
                            self.download_bytes
                                .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                            let mut progress = job.progress.lock().unwrap();
                            if written > progress.part_written[idx] {
                                progress.part_written[idx] = written;
                                if idx == 0 && written > progress.bytes {
                                    progress.bytes = written;
                                }
                                job.changed.notify_all();
                            }
                            Ok(())
                        },
                    );
                    match res {
                        Ok(()) => {
                            if written + block.len() as u64 != part_len {
                                *first_err.lock().unwrap() =
                                    Some("short object part download".into());
                                break;
                            }
                            if !block.is_empty() {
                                local_checksums.push(crate::model::objects::checksum(&block));
                                if let Err(e) = write_all_at(file, part_offset + written, &block)
                                    .map_err(disk_error)
                                {
                                    *first_err.lock().unwrap() = Some(e);
                                    break;
                                }
                                let final_written = written + block.len() as u64;
                                let mut progress = job.progress.lock().unwrap();
                                if final_written > progress.part_written[idx] {
                                    progress.part_written[idx] = final_written;
                                    if idx == 0 && final_written > progress.bytes {
                                        progress.bytes = final_written;
                                    }
                                    job.changed.notify_all();
                                }
                            }
                            part_results.lock().unwrap()[idx] = Some(local_checksums);
                        }
                        Err(e) => {
                            *first_err.lock().unwrap() = Some(e);
                            break;
                        }
                    }
                });
            }
        });
        if let Some(err) = first_err.into_inner().unwrap() {
            return Err(err);
        }
        // Verify full-object digest from hot OS page cache (~4 ms for 32 MiB).
        let mut hasher = Fingerprint::new();
        let mut buf = vec![0u8; 64 * 1024];
        let mut pos = 0u64;
        while pos < object.size {
            let n = (object.size - pos).min(buf.len() as u64) as usize;
            read_exact_at(read_file, pos, &mut buf[..n]).map_err(disk_error)?;
            hasher.update(&buf[..n]);
            pos += n as u64;
        }
        if hasher.finalize() != object.digest {
            return Err("downloaded object size/digest mismatch".into());
        }
        let mut checksums = Vec::with_capacity(object.size.div_ceil(65536) as usize);
        for part in part_results.into_inner().unwrap() {
            checksums.extend(part.ok_or("missing downloaded object part")?);
        }
        Ok(checksums)
    }
    pub(super) fn wait_for_download(&self) {
        let active = self.download.active.lock().unwrap();
        drop(
            self.download
                .available
                .wait_while(active, |jobs| !jobs.is_empty())
                .unwrap(),
        );
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            downloads: self.downloads.load(Ordering::Relaxed),
            download_bytes: self.download_bytes.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            corruptions: self.corruptions.load(Ordering::Relaxed),
            install_failures: self.install_failures.load(Ordering::Relaxed),
            resident_bytes: self.state.lock().unwrap().bytes,
        }
    }
}

#[cfg(test)]
mod tests;
