//! Demand-first, disposable Page Base windows. A verified index supplies every
//! returned block's checksum. A complete window is NOT a verified whole Bundle.
use crate::formats::page_base::ChunkRef;
use crate::model::objects::checksum;
use crate::storage::objects::ObjectStore;
use crate::support::path_safety::reject_symlink_components;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const BLOCK: u64 = 65536;
const HEADER: u64 = 64;
const MAX_ENTRIES: usize = 4096;
const MAX_DOWNLOADS: usize = 2;

#[derive(Default, Debug, Clone, serde::Serialize)]
pub struct WindowStats {
    pub gets: u64,
    pub bytes: u64,
    pub hits: u64,
    pub joined: u64,
    pub early_returns: u64,
    pub failures: u64,
    pub corruptions: u64,
    pub install_failures: u64,
    pub evictions: u64,
    pub active: usize,
    pub resident_bytes: u64,
    pub reserved_bytes: u64,
}
struct Entry {
    name: String,
    size: u64,
}
struct Progress {
    bytes: Vec<u8>,
    // Two ordered, non-overlapping streams: [pivot, suffix), [0, prefix).
    pivot: usize,
    suffix: usize,
    prefix: usize,
    done: Option<Result<(), String>>,
    invalid: bool,
}
struct Job {
    progress: Mutex<Progress>,
    changed: Condvar,
}
struct State {
    entries: VecDeque<Entry>,
    fds: VecDeque<(String, Arc<File>)>,
    jobs: Vec<(String, Arc<Job>)>,
    stats: WindowStats,
    stopped: bool,
    next_get: Instant,
    demand_gets: usize,
}
struct Shared {
    root: PathBuf,
    namespace: String,
    capacity: u64,
    window: u64,
    interval: Duration,
    store: Arc<dyn ObjectStore>,
    state: Mutex<State>,
    changed: Condvar,
    _owner: File,
}
pub struct WindowCache(Arc<Shared>);
impl WindowCache {
    pub fn open(
        root: &Path,
        namespace: String,
        capacity: u64,
        window: u64,
        gets_per_second: u32,
        store: Arc<dyn ObjectStore>,
    ) -> Result<Self, String> {
        if !(BLOCK..=8 * 1024 * 1024).contains(&window)
            || !window.is_multiple_of(BLOCK)
            || capacity < window
            || !(1..=1000).contains(&gets_per_second)
        {
            return Err("invalid fast cache window/capacity/GET rate".into());
        }
        reject_symlink_components(root, "fast cache", true)?;
        fs::create_dir_all(root).map_err(|e| e.to_string())?;
        reject_symlink_components(root, "fast cache", false)?;
        let lock = root.join("LOCK");
        reject_symlink_components(&lock, "fast cache lock", true)?;
        let owner = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(lock)
            .map_err(|e| e.to_string())?;
        owner
            .try_lock()
            .map_err(|e| format!("lock fast cache: {e}"))?;
        let mut entries = Vec::new();
        for item in fs::read_dir(root).map_err(|e| e.to_string())? {
            let item = item.map_err(|e| e.to_string())?;
            let name = item
                .file_name()
                .into_string()
                .map_err(|_| "invalid cache name")?;
            if !item.file_type().map_err(|e| e.to_string())?.is_file() {
                return Err("fast cache contains a non-regular file".into());
            }
            if name == "LOCK" {
                continue;
            }
            let valid = |suffix| {
                name.strip_suffix(suffix)
                    .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            };
            if valid(".part") {
                fs::remove_file(item.path()).map_err(|e| e.to_string())?;
            } else if valid(".window") {
                let meta = item.metadata().map_err(|e| e.to_string())?;
                entries.push((
                    meta.modified().map_err(|e| e.to_string())?,
                    Entry {
                        name,
                        size: meta.len(),
                    },
                ));
            } else {
                return Err("fast cache contains an unrecognized file".into());
            }
        }
        entries.sort_by_key(|(time, _)| *time);
        let entries: VecDeque<_> = entries.into_iter().map(|(_, e)| e).collect();
        let stats = WindowStats {
            resident_bytes: entries.iter().map(|e| e.size).sum(),
            ..Default::default()
        };
        let shared = Arc::new(Shared {
            root: root.into(),
            namespace,
            capacity,
            window,
            interval: Duration::from_secs_f64(1.0 / gets_per_second as f64),
            store,
            state: Mutex::new(State {
                entries,
                fds: VecDeque::new(),
                jobs: Vec::new(),
                stats,
                stopped: false,
                next_get: Instant::now(),
                demand_gets: 0,
            }),
            changed: Condvar::new(),
            _owner: owner,
        });
        {
            let mut state = shared.state.lock().unwrap();
            while state.stats.resident_bytes > capacity || state.entries.len() >= MAX_ENTRIES {
                shared.evict(&mut state, 0)?;
            }
        }
        Ok(Self(shared))
    }
    pub fn accepts(&self, chunk: &ChunkRef) -> bool {
        let state = self.0.state.lock().unwrap();
        chunk.offset >= HEADER
            && (chunk.offset - HEADER).is_multiple_of(BLOCK)
            && chunk.count > 0
            && chunk.count <= 16
            && chunk
                .offset
                .checked_add(chunk.count as u64 * 4096)
                .is_some_and(|e| e <= chunk.bundle.size)
            && state.stats.install_failures == 0
            && !state.stopped
    }
    pub fn stats(&self) -> WindowStats {
        self.0.state.lock().unwrap().stats.clone()
    }
    pub fn read(&self, chunk: &ChunkRef) -> Result<Vec<u8>, String> {
        if !self.accepts(chunk) {
            return Err("fast cache does not accept chunk".into());
        }
        let shared = &self.0;
        let start = HEADER + (chunk.offset - HEADER) / shared.window * shared.window;
        let size = shared.window.min(chunk.bundle.size - start);
        let offset = (chunk.offset - start) as usize;
        let length = chunk.count as usize * 4096;
        let name = shared.name(chunk, start, size);
        let mut state = shared.state.lock().unwrap();
        let job = loop {
            if state.stopped {
                return Err("fast cache stopped".into());
            }
            if let Some(i) = state.entries.iter().position(|e| e.name == name) {
                let result = shared.disk_read(&mut state, &name, size, offset, length);
                if let Ok(bytes) = result {
                    if checksum(&bytes) == chunk.checksum {
                        let entry = state.entries.remove(i).unwrap();
                        state.entries.push_back(entry);
                        state.stats.hits += 1;
                        return Ok(bytes);
                    }
                }
                state.stats.corruptions += 1;
                shared.evict(&mut state, i)?;
            }
            if let Some((_, job)) = state.jobs.iter().find(|(n, _)| *n == name) {
                let job = job.clone();
                state.stats.joined += 1;
                break job;
            }
            if state.stats.install_failures > 0 {
                return Err("fast cache disk disabled".into());
            }
            if state.jobs.len() < MAX_DOWNLOADS
                && state.stats.reserved_bytes + size <= shared.capacity
            {
                while state.stats.resident_bytes + state.stats.reserved_bytes + size
                    > shared.capacity
                    || state.entries.len() + state.jobs.len() >= MAX_ENTRIES
                {
                    shared.evict(&mut state, 0)?;
                }
                let job = Arc::new(Job {
                    progress: Mutex::new(Progress {
                        bytes: vec![0; size as usize],
                        pivot: offset,
                        suffix: offset,
                        prefix: 0,
                        done: None,
                        invalid: false,
                    }),
                    changed: Condvar::new(),
                });
                state.jobs.push((name.clone(), job.clone()));
                state.stats.reserved_bytes += size;
                state.stats.active += 1;
                let (shared, job_clone, chunk, name_clone) =
                    (shared.clone(), job.clone(), chunk.clone(), name.clone());
                let spawned = std::thread::Builder::new()
                    .name("base-window".into())
                    .spawn(move || {
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            shared.download(&job_clone, &chunk, &name_clone, start, size, offset)
                        }))
                        .unwrap_or_else(|_| Err("fast cache worker panicked".into()));
                        shared.finish(&job_clone, &name_clone, size, result);
                    });
                if let Err(e) = spawned {
                    state.jobs.retain(|(n, _)| n != &name);
                    state.stats.reserved_bytes -= size;
                    state.stats.active -= 1;
                    self.0.changed.notify_all();
                    return Err(format!("start cache worker: {e}"));
                }
                break job;
            }
            state = shared.changed.wait(state).unwrap();
        };
        drop(state);
        let mut progress = job.progress.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let end = offset + length;
            if end <= progress.prefix || (offset >= progress.pivot && end <= progress.suffix) {
                let bytes = progress.bytes[offset..end].to_vec();
                if checksum(&bytes) != chunk.checksum {
                    progress.invalid = true;
                    drop(progress);
                    let mut state = shared.state.lock().unwrap();
                    state.stats.corruptions += 1;
                    if let Some(i) = state.entries.iter().position(|e| e.name == name) {
                        shared.evict(&mut state, i)?;
                    }
                    return Err("streamed Page Base block checksum mismatch".into());
                }
                let early = progress.done.is_none();
                drop(progress);
                if early {
                    shared.state.lock().unwrap().stats.early_returns += 1;
                }
                return Ok(bytes);
            }
            if let Some(result) = &progress.done {
                return Err(result
                    .clone()
                    .err()
                    .unwrap_or_else(|| "incomplete fast window".into()));
            }
            progress = job
                .changed
                .wait(progress)
                .unwrap_or_else(|e| e.into_inner());
        }
    }
}
impl Shared {
    fn name(&self, chunk: &ChunkRef, start: u64, size: u64) -> String {
        let mut hash = Sha256::new();
        for bytes in [
            self.namespace.as_bytes(),
            chunk.bundle.key.as_bytes(),
            &chunk.bundle.digest,
            &chunk.bundle.size.to_le_bytes(),
            &start.to_le_bytes(),
            &size.to_le_bytes(),
        ] {
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        format!("{}.window", hex::encode(hash.finalize()))
    }
    fn evict(&self, state: &mut State, i: usize) -> Result<(), String> {
        let entry = state
            .entries
            .get(i)
            .ok_or("cache reservation exceeds capacity")?;
        match fs::remove_file(self.root.join(&entry.name)) {
            Ok(()) => (),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.to_string()),
        }
        state.fds.retain(|(name, _)| name != &entry.name);
        state.stats.resident_bytes -= entry.size;
        state.entries.remove(i);
        state.stats.evictions += 1;
        Ok(())
    }
    fn disk_read(
        &self,
        state: &mut State,
        name: &str,
        size: u64,
        offset: usize,
        length: usize,
    ) -> Result<Vec<u8>, String> {
        let file = if let Some(i) = state.fds.iter().position(|(n, _)| n == name) {
            let entry = state.fds.remove(i).unwrap();
            let file = entry.1.clone();
            state.fds.push_back(entry);
            file
        } else {
            let path = self.root.join(name);
            if !fs::symlink_metadata(&path)
                .map_err(|e| e.to_string())?
                .file_type()
                .is_file()
            {
                return Err("cache entry is not a regular file".into());
            }
            let file = File::open(path).map_err(|e| e.to_string())?;
            if file.metadata().map_err(|e| e.to_string())?.len() != size {
                return Err("window size mismatch".into());
            }
            let file = Arc::new(file);
            while state.fds.len() >= 64 {
                state.fds.pop_front();
            }
            state.fds.push_back((name.into(), file.clone()));
            file
        };
        let mut bytes = vec![0; length];
        file.read_exact_at(&mut bytes, offset as u64)
            .map_err(|e| e.to_string())?;
        Ok(bytes)
    }
    fn admit_get(&self, demand: bool) -> Result<(), String> {
        let mut state = self.state.lock().unwrap();
        if demand {
            state.demand_gets += 1;
        }
        loop {
            if state.stopped {
                if demand {
                    state.demand_gets -= 1;
                }
                self.changed.notify_all();
                return Err("fast cache stopped".into());
            }
            let now = Instant::now();
            if now >= state.next_get && (demand || state.demand_gets == 0) {
                if demand {
                    state.demand_gets -= 1;
                }
                state.next_get = now + self.interval;
                state.stats.gets += 1;
                self.changed.notify_all();
                return Ok(());
            }
            let delay = state
                .next_get
                .saturating_duration_since(now)
                .max(Duration::from_millis(1));
            state = self.changed.wait_timeout(state, delay).unwrap().0;
        }
    }
    fn download(
        &self,
        job: &Job,
        chunk: &ChunkRef,
        name: &str,
        start: u64,
        size: u64,
        pivot: usize,
    ) -> Result<(), String> {
        for (from, to, demand) in [(pivot, size as usize, true), (0, pivot, false)] {
            if from == to {
                continue;
            }
            self.admit_get(demand)?;
            let mut position = from;
            self.store.stream_range(
                &chunk.bundle.key,
                chunk.bundle.size,
                start + from as u64,
                (to - from) as u64,
                &mut |bytes| {
                    {
                        let mut state = self.state.lock().unwrap();
                        state.stats.bytes += bytes.len() as u64;
                        if state.stopped {
                            return Err("fast cache stopped".into());
                        }
                    }
                    let mut progress = job.progress.lock().unwrap_or_else(|e| e.into_inner());
                    if progress.invalid || bytes.len() > to - position {
                        return Err("invalid streamed window".into());
                    }
                    progress.bytes[position..position + bytes.len()].copy_from_slice(bytes);
                    position += bytes.len();
                    let target_end = pivot + chunk.count as usize * 4096;
                    if demand
                        && progress.suffix < target_end
                        && position >= target_end
                        && checksum(&progress.bytes[pivot..target_end]) != chunk.checksum
                    {
                        progress.invalid = true;
                        drop(progress);
                        self.state.lock().unwrap().stats.corruptions += 1;
                        return Err("streamed Page Base block checksum mismatch".into());
                    }
                    if demand {
                        progress.suffix = position;
                    } else {
                        progress.prefix = position;
                    }
                    job.changed.notify_all();
                    Ok(())
                },
            )?;
            if position != to {
                return Err("short streamed window".into());
            }
        }
        let progress = job.progress.lock().unwrap_or_else(|e| e.into_inner());
        if progress.invalid {
            return Err("invalid streamed window".into());
        }
        let bytes = progress.bytes.clone();
        drop(progress);
        let temp = self.root.join(name.replace(".window", ".part"));
        let result = (|| -> std::io::Result<()> {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&temp, self.root.join(name))?;
            File::open(&self.root)?.sync_all()
        })();
        if result.is_err() {
            let _ = fs::remove_file(temp);
            let _ = fs::remove_file(self.root.join(name));
            self.state.lock().unwrap().stats.install_failures += 1;
            // Already received blocks can still be checked against their index.
            return Err("fast cache install failed".into());
        }
        Ok(())
    }
    fn finish(&self, job: &Job, name: &str, size: u64, mut result: Result<(), String>) {
        // Publish only complete files. Every future disk read STILL verifies
        // against its trusted ChunkRef; no downloaded checksum is a trust root.
        let mut state = self.state.lock().unwrap();
        let mut progress = job.progress.lock().unwrap_or_else(|e| e.into_inner());
        if progress.invalid {
            result = Err("invalid streamed window".into());
        }
        if result.is_ok() {
            state.entries.push_back(Entry {
                name: name.into(),
                size,
            });
            state.stats.resident_bytes += size;
        } else {
            state.stats.failures += 1;
            let _ = fs::remove_file(self.root.join(name.replace(".window", ".part")));
            let _ = fs::remove_file(self.root.join(name));
        }
        progress.done = Some(result);
        job.changed.notify_all();
        state.jobs.retain(|(n, _)| n != name);
        state.stats.reserved_bytes -= size;
        state.stats.active -= 1;
        self.changed.notify_all();
    }
}
impl Drop for WindowCache {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        state.stopped = true;
        self.0.changed.notify_all();
        while state.stats.active > 0 {
            state = self.0.changed.wait(state).unwrap();
        }
        // A finished worker may still briefly own Arc<Shared> after releasing
        // the state lock. All its file I/O is done; do not let that Arc delay
        // releasing directory ownership and race an immediate reopen.
        let _ = self.0._owner.unlock();
    }
}

#[cfg(test)]
mod tests;
