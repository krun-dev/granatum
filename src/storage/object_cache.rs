//! Disposable, node-wide residency for immutable objects.
//!
//! One cold download is admitted at a time. Hits do not take the download lock;
//! waiters recheck residency before fetching. This bounds both GET concurrency
//! and transient memory to one Bundle (it is not a requests/second limiter).
use crate::model::objects::{Fingerprint, ObjectRef};
use crate::storage::objects::ObjectStore;
use crate::support::path_safety::reject_symlink_components;
use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

pub(crate) const MAX_OBJECT_BYTES: u64 = 64 * 1024 * 1024 + 64;
const MAX_ENTRIES: usize = 4096;

struct Entry {
    name: String,
    size: u64,
    checksums: Option<Vec<[u8; 16]>>,
}
#[derive(Default)]
struct State {
    entries: VecDeque<Entry>,
    bytes: u64,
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
    file: Option<File>,
    bytes: u64,
    result: Option<Result<(), String>>,
}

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
        let file = progress
            .file
            .as_mut()
            .ok_or("missing object download file")?;
        file.seek(SeekFrom::Start(offset))
            .map_err(|e| e.to_string())?;
        let mut bytes = vec![0; length as usize];
        file.read_exact(&mut bytes).map_err(|e| e.to_string())?;
        if checksum.is_some_and(|expected| crate::model::objects::checksum(&bytes) != expected) {
            return Err("Page Bundle chunk digest mismatch".into());
        }
        Ok(bytes)
    }
}

#[derive(Default)]
struct DownloadSlot {
    active: Mutex<Option<Arc<Download>>>,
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
            state: Mutex::new(State { entries, bytes }),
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
        while state.bytes > self.capacity.saturating_sub(size) || state.entries.len() >= MAX_ENTRIES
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
        let Ok(install) = self.download.active.try_lock() else {
            return;
        };
        if install.is_some() {
            return;
        }
        let name = self.name(object);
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
            self.make_room(&mut self.state.lock().unwrap(), object.size)?;
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temp)
                .map_err(|e| e.to_string())?;
            if let Err(error) = file
                .write_all(bytes)
                .and_then(|_| fs::rename(&temp, self.root.join(&name)))
            {
                let _ = fs::remove_file(&temp);
                return Err(error.to_string());
            }
            let mut state = self.state.lock().unwrap();
            state.bytes += object.size;
            state.entries.push_back(Entry {
                name,
                size: object.size,
                checksums: Some(checksums),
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
        // Read and eviction share this lock, so an actively read file cannot
        // be unlinked. No network I/O is performed while holding it.
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(index) = state.entries.iter().position(|entry| entry.name == name) else {
            return Ok(None);
        };
        let entry = &state.entries[index];
        let result = (|| -> std::io::Result<(Vec<u8>, Vec<[u8; 16]>)> {
            let path = self.root.join(name);
            if !fs::symlink_metadata(&path)?.file_type().is_file() {
                return Err(std::io::Error::other("cache entry is not a regular file"));
            }
            let mut file = File::open(path)?;
            if entry.size != object.size || file.metadata()?.len() != object.size {
                return Err(std::io::Error::other("cached object size mismatch"));
            }
            let checksums = if let Some(checksums) = &entry.checksums {
                checksums.clone()
            } else {
                let mut hash = Fingerprint::new();
                let mut buffer = [0; 64 * 1024];
                let mut checksums = Vec::new();
                let mut remaining = object.size;
                while remaining > 0 {
                    let n = remaining.min(buffer.len() as u64) as usize;
                    file.read_exact(&mut buffer[..n])?;
                    hash.update(&buffer[..n]);
                    checksums.push(crate::model::objects::checksum(&buffer[..n]));
                    remaining -= n as u64;
                }
                if hash.finalize() != object.digest {
                    return Err(std::io::Error::other("cached object digest mismatch"));
                }
                checksums
            };
            let first = offset / 65536;
            let end = (offset + length).div_ceil(65536) * 65536;
            file.seek(SeekFrom::Start(first * 65536))?;
            let mut bytes = vec![0; (end.min(object.size) - first * 65536) as usize];
            file.read_exact(&mut bytes)?;
            for (i, chunk) in bytes.chunks(65536).enumerate() {
                if crate::model::objects::checksum(chunk) != checksums[first as usize + i] {
                    return Err(std::io::Error::other("cached block checksum mismatch"));
                }
            }
            // Best effort recency across restarts; runtime LRU is authoritative.
            let _ = file.set_modified(std::time::SystemTime::now());
            let start = (offset - first * 65536) as usize;
            Ok((bytes[start..start + length as usize].to_vec(), checksums))
        })();
        match result {
            Ok((bytes, checksums)) => {
                let mut entry = state.entries.remove(index).unwrap();
                entry.checksums = Some(checksums);
                state.entries.push_back(entry);
                self.hits.fetch_add(1, Ordering::Relaxed);
                Ok(Some(bytes))
            }
            Err(_) => {
                self.corruptions.fetch_add(1, Ordering::Relaxed);
                self.remove(&mut state, index)?;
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
        let mut slot = self.download.active.lock().unwrap();
        let transfer = loop {
            if !self.accepts(object) {
                return Err("object cache disabled after a disk install failure".into());
            }
            if let Some(bytes) = self.cached(object, &name, offset, length)? {
                return Ok(bytes);
            }
            match slot.as_ref() {
                Some(transfer) if transfer.name == name => break transfer.clone(),
                Some(_) => slot = self.download.available.wait(slot).unwrap(),
                None => {
                    let transfer = Arc::new(Download {
                        name,
                        progress: Mutex::default(),
                        changed: Condvar::new(),
                    });
                    *slot = Some(transfer.clone());
                    let (cache, job, object) = (self.clone(), transfer.clone(), object.clone());
                    if let Err(error) = std::thread::Builder::new()
                        .name("base-object-download".into())
                        .spawn(move || cache.download_object(store.as_ref(), &object, &job))
                    {
                        *slot = None;
                        self.download.available.notify_all();
                        return Err(format!("start object download: {error}"));
                    }
                    break transfer;
                }
            }
        };
        drop(slot);
        transfer.read(offset, length, checksum)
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
        }
        let download = self.download.clone();
        // Release the worker's cache ownership before waking teardown callers.
        drop(self);
        let mut slot = download.active.lock().unwrap();
        job.progress.lock().unwrap().result = Some(result);
        *slot = None;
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
        self.make_room(&mut self.state.lock().unwrap(), object.size)?;
        let disk_error = |error: std::io::Error| {
            self.install_failures.fetch_add(1, Ordering::Relaxed);
            error.to_string()
        };
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(temp)
            .map_err(disk_error)?;
        job.progress.lock().unwrap().file = Some(File::open(temp).map_err(disk_error)?);
        self.downloads.fetch_add(1, Ordering::Relaxed);
        let mut hasher = Fingerprint::new();
        let mut checksums = Vec::new();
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
        file.sync_all().map_err(disk_error)?;
        fs::rename(temp, self.root.join(&job.name)).map_err(disk_error)?;
        if let Err(error) = File::open(&self.root).and_then(|dir| dir.sync_all()) {
            let _ = fs::remove_file(self.root.join(&job.name));
            return Err(disk_error(error));
        }
        let mut state = self.state.lock().unwrap();
        state.bytes += object.size;
        state.entries.push_back(Entry {
            name: job.name.clone(),
            size: object.size,
            checksums: Some(checksums),
        });
        Ok(())
    }
    pub(super) fn wait_for_download(&self) {
        let slot = self.download.active.lock().unwrap();
        drop(
            self.download
                .available
                .wait_while(slot, |job| job.is_some())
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
