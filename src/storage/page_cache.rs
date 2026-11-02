use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::sync::{Condvar, Mutex, MutexGuard};

const CACHE_FILE_NAME: &str = "cache.data";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PageKey {
    /// Exact immutable database version, normally the Region commit LSN.
    pub version: u64,
    /// SQLite page numbers are one-based.
    pub page_no: u64,
}

impl PageKey {
    pub fn new(version: u64, page_no: u64) -> Result<Self, String> {
        if page_no == 0 {
            return Err("SQLite page number must be positive".to_string());
        }
        Ok(Self { version, page_no })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageCacheConfig {
    pub page_size: usize,
    pub max_bytes: u64,
    pub max_pages: usize,
}

impl PageCacheConfig {
    fn validate(self) -> Result<(Self, usize), String> {
        if !(512..=65_536).contains(&self.page_size) || !self.page_size.is_power_of_two() {
            return Err("page cache page_size must be a power of two from 512 to 65536".into());
        }
        let pages_by_bytes = self.max_bytes / self.page_size as u64;
        let capacity = pages_by_bytes.min(self.max_pages as u64) as usize;
        if capacity == 0 {
            return Err("page cache quota must hold at least one page".into());
        }
        Ok((self, capacity))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheUsage {
    pub pages: usize,
    pub resident_bytes: u64,
    /// Logical length of cache.data. It is a high-water mark and is always no
    /// larger than max_bytes. Physical allocation may be lower for sparse slots.
    pub file_bytes: u64,
    pub max_pages: usize,
    pub max_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadOutcome {
    pub short_read: bool,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    slot: usize,
    digest: [u8; 32],
    last_access: u64,
    pins: usize,
}

#[derive(Debug)]
struct CacheState {
    entries: HashMap<PageKey, CacheEntry>,
    loading: HashSet<PageKey>,
    free_slots: Vec<usize>,
    access_clock: u64,
}

impl CacheState {
    fn empty(capacity: usize) -> Self {
        Self {
            entries: HashMap::new(),
            loading: HashSet::new(),
            // Reverse order makes the first pop select slot zero, keeping the
            // cache file's high-water mark proportional to actual residency.
            free_slots: (0..capacity).rev().collect(),
            access_clock: 0,
        }
    }
}

/// A bounded, disposable, versioned SQLite page cache backed by one fixed-slot
/// file. It never creates or emulates a complete SQLite database image.
///
/// `cache.data` contains anonymous fixed-size slots. The page-to-slot index is
/// memory-only and is rebuilt empty on every process start, so stale bytes can
/// never become authoritative. The file's logical length cannot exceed the
/// configured quota, regardless of the logical database size or page numbers.
#[derive(Debug)]
pub struct PageCache {
    config: PageCacheConfig,
    capacity: usize,
    file: Mutex<File>,
    state: Mutex<CacheState>,
    changed: Condvar,
}

impl PageCache {
    pub fn open(root: impl AsRef<Path>, config: PageCacheConfig) -> Result<Self, String> {
        let (config, capacity) = config.validate()?;
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)
            .map_err(|error| format!("create page cache {}: {error}", root.display()))?;
        let root_metadata = fs::symlink_metadata(&root)
            .map_err(|error| format!("inspect page cache {}: {error}", root.display()))?;
        if root_metadata.file_type().is_symlink() || !root_metadata.is_dir() {
            return Err(format!(
                "page cache root is not a dedicated directory: {}",
                root.display()
            ));
        }

        // Never recursively clean or unlink an unknown path here. A deployment
        // typo must fail closed instead of turning a disposable-cache policy
        // into deletion of unrelated user data.
        for item in fs::read_dir(&root)
            .map_err(|error| format!("scan page cache {}: {error}", root.display()))?
        {
            let item = item.map_err(|error| format!("scan page cache entry: {error}"))?;
            if item.file_name().as_os_str() != OsStr::new(CACHE_FILE_NAME) {
                return Err(format!(
                    "page cache directory contains an unknown entry: {}",
                    item.path().display()
                ));
            }
            let file_type = item
                .file_type()
                .map_err(|error| format!("inspect page cache entry: {error}"))?;
            if !file_type.is_file() || file_type.is_symlink() {
                return Err(format!(
                    "page cache data path is not a regular file: {}",
                    item.path().display()
                ));
            }
        }

        let data_path = root.join(CACHE_FILE_NAME);
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&data_path)
            .map_err(|error| format!("open page cache {}: {error}", data_path.display()))?;
        file.try_lock().map_err(|error| {
            format!(
                "page cache {} is already owned by another Runtime: {error}",
                data_path.display()
            )
        })?;
        // Acquire ownership before discarding the disposable index/data. A
        // second process must never truncate the live owner's cache first.
        file.set_len(0)
            .map_err(|error| format!("truncate page cache {}: {error}", data_path.display()))?;
        Ok(Self {
            config,
            capacity,
            file: Mutex::new(file),
            state: Mutex::new(CacheState::empty(capacity)),
            changed: Condvar::new(),
        })
    }

    pub fn page_size(&self) -> usize {
        self.config.page_size
    }

    pub fn usage(&self) -> Result<CacheUsage, String> {
        let state = self.lock_state();
        let file_bytes = self
            .lock_file()
            .metadata()
            .map_err(|error| format!("inspect page cache: {error}"))?
            .len();
        Ok(CacheUsage {
            pages: state.entries.len(),
            resident_bytes: (state.entries.len() as u64)
                .saturating_mul(self.config.page_size as u64),
            file_bytes,
            max_pages: self.capacity,
            max_bytes: self.config.max_bytes,
        })
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn contains(&self, key: PageKey) -> bool {
        self.lock_state().entries.contains_key(&key)
    }

    /// Install an immutable page. Reusing a PageKey with different bytes is an
    /// error: the caller must advance version after a committed page change.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn put_page(&self, key: PageKey, page: &[u8]) -> Result<bool, String> {
        self.validate_page(key, page)?;
        let mut state = self.lock_state();
        while state.loading.contains(&key) {
            state = self.wait(state);
        }
        if let Some(entry) = state.entries.get(&key) {
            let existing = self.read_slot(entry.slot)?;
            if Sha256::digest(&existing).as_slice() != entry.digest {
                let slot = entry.slot;
                state.entries.remove(&key);
                state.free_slots.push(slot);
            } else if existing != page {
                return Err(format!(
                    "immutable cached page conflict at version {}, page {}",
                    key.version, key.page_no
                ));
            } else {
                return Ok(true);
            }
        }
        self.install_locked(&mut state, key, page)
    }

    /// Best-effort fan-out used after fetching a verified multi-page pack.
    /// Unlike `put`, this never waits for another loader or pinned slot. This
    /// property is required to avoid lock cycles when two page misses fetch the
    /// same pack concurrently.
    pub fn try_put(&self, key: PageKey, page: &[u8]) -> Result<bool, String> {
        self.validate_page(key, page)?;
        let mut state = self.lock_state();
        if state.loading.contains(&key) || state.entries.contains_key(&key) {
            return Ok(false);
        }
        self.install_locked(&mut state, key, page)
    }

    /// Read a page and invoke `loader` at most once for concurrent misses of the
    /// same PageKey. The bool result reports whether this call was a cache hit.
    pub fn read_through<F>(&self, key: PageKey, loader: F) -> Result<(Vec<u8>, bool), String>
    where
        F: FnOnce(PageKey) -> Result<Vec<u8>, String>,
    {
        let mut loader = Some(loader);
        loop {
            let mut state = self.lock_state();
            if state.entries.contains_key(&key) {
                state.access_clock = state.access_clock.saturating_add(1);
                let access = state.access_clock;
                let entry = state.entries.get_mut(&key).unwrap();
                entry.last_access = access;
                entry.pins = entry.pins.saturating_add(1);
                let slot = entry.slot;
                let digest = entry.digest;
                drop(state);

                let read = self.read_slot(slot).and_then(|page| {
                    if Sha256::digest(&page).as_slice() == digest {
                        Ok(page)
                    } else {
                        Err("cached page checksum mismatch".to_string())
                    }
                });
                let mut state = self.lock_state();
                if let Some(entry) = state.entries.get_mut(&key) {
                    entry.pins = entry.pins.saturating_sub(1);
                }
                self.changed.notify_all();
                match read {
                    Ok(page) => return Ok((page, true)),
                    Err(_) => {
                        // cache.data is explicitly disposable. External
                        // truncation/corruption turns this entry into a miss.
                        if state
                            .entries
                            .get(&key)
                            .is_some_and(|entry| entry.pins == 0 && entry.slot == slot)
                        {
                            state.entries.remove(&key);
                            state.free_slots.push(slot);
                        }
                        continue;
                    }
                }
            }
            if state.loading.contains(&key) {
                drop(self.wait(state));
                continue;
            }
            state.loading.insert(key);
            drop(state);

            let loaded =
                loader
                    .take()
                    .expect("only the cache-miss owner consumes its loader")(key);
            match loaded {
                Ok(page) => {
                    if let Err(error) = self.validate_page(key, &page) {
                        self.finish_loading(key);
                        return Err(error);
                    }
                    let mut state = self.lock_state();
                    loop {
                        match self.install_locked(&mut state, key, &page) {
                            Ok(true) => break,
                            Ok(false) => state = self.wait(state),
                            Err(error) => {
                                state.loading.remove(&key);
                                self.changed.notify_all();
                                return Err(error);
                            }
                        }
                    }
                    state.loading.remove(&key);
                    self.changed.notify_all();
                    return Ok((page, false));
                }
                Err(error) => {
                    self.finish_loading(key);
                    return Err(error);
                }
            }
        }
    }

    /// Read bytes for SQLite xRead. The loader must return a complete page for
    /// the requested immutable PageKey. The suffix beyond logical EOF is zeroed.
    pub fn read_at<F>(
        &self,
        version: u64,
        logical_size: u64,
        offset: u64,
        output: &mut [u8],
        mut loader: F,
    ) -> Result<ReadOutcome, String>
    where
        F: FnMut(PageKey) -> Result<Vec<u8>, String>,
    {
        let mut outcome = ReadOutcome {
            short_read: false,
            cache_hits: 0,
            cache_misses: 0,
        };
        let mut written = 0_usize;
        while written < output.len() {
            let absolute = offset
                .checked_add(written as u64)
                .ok_or_else(|| "page cache read offset overflow".to_string())?;
            if absolute >= logical_size {
                output[written..].fill(0);
                outcome.short_read = true;
                break;
            }
            let page_no = absolute
                .checked_div(self.config.page_size as u64)
                .and_then(|index| index.checked_add(1))
                .ok_or_else(|| "SQLite page number overflow".to_string())?;
            let in_page = (absolute % self.config.page_size as u64) as usize;
            let count = (self.config.page_size - in_page)
                .min(usize::try_from(logical_size - absolute).unwrap_or(usize::MAX))
                .min(output.len() - written);
            let key = PageKey { version, page_no };
            let (page, hit) = self.read_through(key, &mut loader)?;
            output[written..written + count].copy_from_slice(&page[in_page..in_page + count]);
            if hit {
                outcome.cache_hits = outcome.cache_hits.saturating_add(1);
            } else {
                outcome.cache_misses = outcome.cache_misses.saturating_add(1);
            }
            written += count;
        }
        Ok(outcome)
    }

    /// Drop all cached pages. No authoritative state is affected.
    pub fn clear(&self) -> Result<(), String> {
        let mut state = self.lock_state();
        while state.entries.values().any(|entry| entry.pins > 0) || !state.loading.is_empty() {
            state = self.wait(state);
        }
        self.lock_file()
            .set_len(0)
            .map_err(|error| format!("truncate page cache: {error}"))?;
        *state = CacheState::empty(self.capacity);
        Ok(())
    }

    fn validate_page(&self, key: PageKey, page: &[u8]) -> Result<(), String> {
        if key.page_no == 0 {
            return Err("SQLite page number must be positive".to_string());
        }
        if page.len() != self.config.page_size {
            return Err(format!(
                "page {} at version {} has {} bytes, expected {}",
                key.page_no,
                key.version,
                page.len(),
                self.config.page_size
            ));
        }
        Ok(())
    }

    fn install_locked(
        &self,
        state: &mut CacheState,
        key: PageKey,
        page: &[u8],
    ) -> Result<bool, String> {
        if state.entries.contains_key(&key) {
            return Ok(true);
        }
        let slot = if let Some(slot) = state.free_slots.pop() {
            slot
        } else {
            let victim = state
                .entries
                .iter()
                .filter(|(_, entry)| entry.pins == 0)
                .min_by_key(|(key, entry)| (entry.last_access, **key))
                .map(|(key, entry)| (*key, entry.slot));
            let Some((victim, slot)) = victim else {
                // All slots are pinned. Serve the loaded page without caching.
                return Ok(false);
            };
            state.entries.remove(&victim);
            slot
        };

        if let Err(error) = self.write_slot(slot, page) {
            state.free_slots.push(slot);
            return Err(error);
        }
        state.access_clock = state.access_clock.saturating_add(1);
        state.entries.insert(
            key,
            CacheEntry {
                slot,
                digest: Sha256::digest(page).into(),
                last_access: state.access_clock,
                pins: 0,
            },
        );
        debug_assert!(state.entries.len() <= self.capacity);
        debug_assert!(self
            .lock_file()
            .metadata()
            .map(|metadata| metadata.len() <= self.config.max_bytes)
            .unwrap_or(false));
        Ok(true)
    }

    fn read_slot(&self, slot: usize) -> Result<Vec<u8>, String> {
        let offset = self.slot_offset(slot)?;
        let mut page = vec![0_u8; self.config.page_size];
        let file = self.lock_file();
        let mut read = 0_usize;
        while read < page.len() {
            match file.read_at(&mut page[read..], offset + read as u64) {
                Ok(0) => return Err("cached page slot is truncated".to_string()),
                Ok(count) => read += count,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(format!("read cached page slot: {error}")),
            }
        }
        Ok(page)
    }

    fn write_slot(&self, slot: usize, page: &[u8]) -> Result<(), String> {
        let offset = self.slot_offset(slot)?;
        self.lock_file()
            .write_all_at(page, offset)
            .map_err(|error| format!("write cached page slot: {error}"))?;
        let end = offset
            .checked_add(page.len() as u64)
            .ok_or_else(|| "page cache slot end overflow".to_string())?;
        if end > self.config.max_bytes {
            return Err("page cache write exceeded hard byte quota".to_string());
        }
        Ok(())
    }

    fn slot_offset(&self, slot: usize) -> Result<u64, String> {
        if slot >= self.capacity {
            return Err("page cache slot is outside configured capacity".to_string());
        }
        (slot as u64)
            .checked_mul(self.config.page_size as u64)
            .ok_or_else(|| "page cache slot offset overflow".to_string())
    }

    fn finish_loading(&self, key: PageKey) {
        let mut state = self.lock_state();
        state.loading.remove(&key);
        self.changed.notify_all();
    }

    fn wait<'a>(&self, state: MutexGuard<'a, CacheState>) -> MutexGuard<'a, CacheState> {
        self.changed
            .wait(state)
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn lock_state(&self) -> MutexGuard<'_, CacheState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn lock_file(&self) -> MutexGuard<'_, File> {
        self.file
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
mod tests;
