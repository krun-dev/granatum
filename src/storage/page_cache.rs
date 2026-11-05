use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

const CACHE_FILE_NAME: &str = "cache.data";
const IDENTITY_FILE_NAME: &str = "cache.identity";
const INDEX_FILE_NAME: &str = "cache.index";
const INDEX_RECORD_BYTES: usize = 40;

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

#[derive(Debug, Default, Clone, Copy, serde::Serialize)]
pub struct CacheStats {
    pub ram_hits: u64,
    pub disk_hits: u64,
    pub misses: u64,
    pub disk_write_bytes: u64,
    pub ram_pages: usize,
    pub ram_capacity: usize,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    slot: usize,
    digest: u32,
    referenced: bool,
    resident: Option<Arc<[u8]>>,
    pins: usize,
    visible_through: Option<u64>,
}

#[derive(Debug)]
struct CacheState {
    entries: HashMap<PageKey, CacheEntry>,
    loading: HashSet<PageKey>,
    free_slots: Vec<usize>,
    hand: usize,
    slots: Vec<Option<PageKey>>,
    ram_hand: usize,
    ram_pages: usize,
    stats: CacheStats,
    views: BTreeMap<(u64, u64), u64>,
}

impl CacheState {
    fn empty(capacity: usize) -> Self {
        Self {
            entries: HashMap::new(),
            loading: HashSet::new(),
            // Reverse order makes the first pop select slot zero, keeping the
            // cache file's high-water mark proportional to actual residency.
            free_slots: (0..capacity).rev().collect(),
            hand: 0,
            slots: vec![None; capacity],
            ram_hand: 0,
            ram_pages: 0,
            stats: CacheStats::default(),
            views: BTreeMap::new(),
        }
    }
}

/// Bounded two-level immutable page cache. RAM holds verified pages and disk
/// holds self-checking candidates, recovered on restart. Runtime-owned cache
/// directories fence history identity; only the authoritative MAIN selects keys.
#[derive(Debug)]
pub struct PageCache {
    config: PageCacheConfig,
    capacity: usize,
    file: File,
    index: File,
    ram_capacity: usize,
    state: Mutex<CacheState>,
    changed: Condvar,
}

impl PageCache {
    #[cfg(test)]
    pub fn open(root: impl AsRef<Path>, config: PageCacheConfig) -> Result<Self, String> {
        Self::open_with_ram(root, config, config.max_bytes)
    }

    #[cfg(test)]
    pub fn open_with_ram(
        root: impl AsRef<Path>,
        config: PageCacheConfig,
        ram_bytes: u64,
    ) -> Result<Self, String> {
        Self::open_scoped(root, config, ram_bytes, [0; 32])
    }

    pub fn open_scoped(
        root: impl AsRef<Path>,
        config: PageCacheConfig,
        ram_bytes: u64,
        history: [u8; 32],
    ) -> Result<Self, String> {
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
            if item.file_name().as_os_str() != OsStr::new(CACHE_FILE_NAME)
                && item.file_name().as_os_str() != OsStr::new(INDEX_FILE_NAME)
                && item.file_name().as_os_str() != OsStr::new(IDENTITY_FILE_NAME)
            {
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
        let identity_path = root.join(IDENTITY_FILE_NAME);
        match fs::read(&identity_path) {
            Ok(bytes) if bytes == history => {}
            Ok(_) => return Err("page cache belongs to another history".into()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // No compatibility path: pre-identity candidates are discarded.
                file.set_len(0).map_err(|e| e.to_string())?;
                let old_index = root.join(INDEX_FILE_NAME);
                if old_index.exists() {
                    OpenOptions::new()
                        .write(true)
                        .open(old_index)
                        .and_then(|f| f.set_len(0))
                        .map_err(|e| e.to_string())?;
                }
                fs::write(identity_path, history).map_err(|e| e.to_string())?;
            }
            Err(e) => return Err(format!("read cache history: {e}")),
        }
        let index = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join(INDEX_FILE_NAME))
            .map_err(|e| format!("open cache index: {e}"))?;
        let mut state = CacheState::empty(capacity);
        // Rebuild bounded candidates, not authoritative MAIN references. Bytes are
        // verified lazily on first use after a new Runtime selects the exact key.
        let slots = (index.metadata().map_err(|e| e.to_string())?.len() / INDEX_RECORD_BYTES as u64)
            .min(capacity as u64) as usize;
        for slot in 0..slots {
            let mut bytes = [0u8; INDEX_RECORD_BYTES];
            if index
                .read_exact_at(&mut bytes, (slot * INDEX_RECORD_BYTES) as u64)
                .is_err()
            {
                continue;
            }
            if &bytes[..4] != b"GPC3"
                || crc32c::crc32c(&bytes[..36])
                    != u32::from_le_bytes(bytes[36..40].try_into().unwrap())
            {
                continue;
            }
            let key = PageKey {
                version: u64::from_le_bytes(bytes[4..12].try_into().unwrap()),
                page_no: u64::from_le_bytes(bytes[12..20].try_into().unwrap()),
            };
            if key.page_no == 0
                || u32::from_le_bytes(bytes[24..28].try_into().unwrap()) as usize
                    != config.page_size
                || state.entries.contains_key(&key)
            {
                continue;
            }
            let through = u64::from_le_bytes(bytes[28..36].try_into().unwrap());
            let visible_through =
                (through != u64::MAX && through >= key.version).then_some(through);
            if let Some(cut) = visible_through {
                state.views.insert((key.page_no, key.version), cut);
            }
            state.entries.insert(
                key,
                CacheEntry {
                    slot,
                    digest: u32::from_le_bytes(bytes[20..24].try_into().unwrap()),
                    referenced: false,
                    resident: None,
                    pins: 0,
                    visible_through,
                },
            );
            state.slots[slot] = Some(key);
        }
        state.free_slots = (0..capacity)
            .rev()
            .filter(|s| state.slots[*s].is_none())
            .collect();
        // Quota reduction drops only cache candidates beyond the new bound.
        if file.metadata().map_err(|e| e.to_string())?.len()
            > capacity as u64 * config.page_size as u64
        {
            file.set_len(capacity as u64 * config.page_size as u64)
                .map_err(|e| e.to_string())?;
        }
        index
            .set_len(slots as u64 * INDEX_RECORD_BYTES as u64)
            .map_err(|e| e.to_string())?;
        Ok(Self {
            config,
            capacity,
            file,
            index,
            ram_capacity: (ram_bytes / config.page_size as u64).min(capacity as u64) as usize,
            state: Mutex::new(state),
            changed: Condvar::new(),
        })
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }
    pub fn stats(&self) -> CacheStats {
        let state = self.lock_state();
        CacheStats {
            ram_pages: state.ram_pages,
            ram_capacity: self.ram_capacity,
            ..state.stats
        }
    }

    /// Hot hits copy directly from verified immutable RAM, without allocation or I/O.
    pub fn read_into<F>(
        &self,
        key: PageKey,
        start: usize,
        output: &mut [u8],
        loader: F,
    ) -> Result<bool, String>
    where
        F: FnOnce(PageKey) -> Result<Vec<u8>, String>,
    {
        if start
            .checked_add(output.len())
            .is_none_or(|end| end > self.config.page_size)
        {
            return Err("cache read outside page".into());
        }
        let disk = {
            let mut state = self.lock_state();
            if let Some(entry) = state.entries.get_mut(&key) {
                entry.referenced = true;
                if let Some(page) = &entry.resident {
                    output.copy_from_slice(&page[start..start + output.len()]);
                    state.stats.ram_hits += 1;
                    return Ok(true);
                }
                if self.ram_capacity == 0 && start == 0 && output.len() == self.config.page_size {
                    entry.pins += 1;
                    Some((entry.slot, entry.digest))
                } else {
                    None
                }
            } else {
                None
            }
        };
        if let Some((slot, digest)) = disk {
            // A pinned slot cannot be overwritten. Read directly into SQLite's
            // buffer instead of allocating a temporary Vec and copying again.
            let valid = self
                .data_file()
                .read_exact_at(output, slot as u64 * self.config.page_size as u64)
                .is_ok()
                && crc32c::crc32c(output) == digest;
            let mut state = self.lock_state();
            if let Some(entry) = state.entries.get_mut(&key) {
                entry.pins -= 1;
            }
            self.changed.notify_all();
            if valid {
                state.stats.disk_hits += 1;
                return Ok(true);
            }
            if state
                .entries
                .get(&key)
                .is_some_and(|e| e.slot == slot && e.pins == 0)
            {
                Self::remove_entry(&mut state, key);
                state.free_slots.push(slot);
            }
        }
        let (page, hit) = self.read_through(key, loader)?;
        output.copy_from_slice(&page[start..start + output.len()]);
        Ok(hit)
    }

    fn admit_ram(&self, state: &mut CacheState, key: PageKey, page: &[u8]) {
        if self.ram_capacity == 0 || state.entries.get(&key).is_none_or(|e| e.resident.is_some()) {
            return;
        }
        while state.ram_pages >= self.ram_capacity {
            let slot = state.ram_hand;
            state.ram_hand = (slot + 1) % self.capacity;
            if let Some(victim) = state.slots[slot] {
                if let Some(entry) = state.entries.get_mut(&victim) {
                    if entry.resident.is_some() {
                        if entry.referenced {
                            entry.referenced = false;
                        } else {
                            entry.resident = None;
                            state.ram_pages -= 1;
                        }
                    }
                }
            }
        }
        if let Some(entry) = state.entries.get_mut(&key) {
            entry.resident = Some(Arc::from(page));
            entry.referenced = true;
            state.ram_pages += 1;
        }
    }

    fn remove_entry(state: &mut CacheState, key: PageKey) {
        if let Some(entry) = state.entries.remove(&key) {
            state.ram_pages -= usize::from(entry.resident.is_some());
            state.slots[entry.slot] = None;
            state.views.remove(&(key.page_no, key.version));
        }
    }

    /// A persisted mapping was learned from an authoritative fixed ReadView.
    /// A last-modification version is valid through that cut, never beyond it.
    /// Unversioned absent pages (version zero) are valid only at the exact cut.
    pub fn known_at(&self, view: u64, page_no: u64) -> Option<(PageKey, u32)> {
        let state = self.lock_state();
        let (&(_, version), &through) = state
            .views
            .range((page_no, 0)..=(page_no, view))
            .next_back()?;
        if view > through || (version == 0 && view != through) {
            return None;
        }
        let key = PageKey { version, page_no };
        state.entries.get(&key).map(|e| (key, e.digest))
    }

    pub fn confirm_visible(&self, key: PageKey, view: u64) -> Result<(), String> {
        if view < key.version {
            return Err("page version is after read view".into());
        }
        let mut state = self.lock_state();
        let Some(entry) = state.entries.get_mut(&key) else {
            return Ok(());
        };
        if entry.visible_through.is_some_and(|cut| cut >= view) {
            return Ok(());
        }
        self.write_index(entry.slot, key, entry.digest, Some(view))?;
        entry.visible_through = Some(view);
        state.views.insert((key.page_no, key.version), view);
        state.stats.disk_write_bytes += INDEX_RECORD_BYTES as u64;
        Ok(())
    }

    fn write_index(
        &self,
        slot: usize,
        key: PageKey,
        digest: u32,
        visible: Option<u64>,
    ) -> Result<(), String> {
        let mut metadata = [0u8; INDEX_RECORD_BYTES];
        metadata[..4].copy_from_slice(b"GPC3");
        metadata[4..12].copy_from_slice(&key.version.to_le_bytes());
        metadata[12..20].copy_from_slice(&key.page_no.to_le_bytes());
        metadata[20..24].copy_from_slice(&digest.to_le_bytes());
        metadata[24..28].copy_from_slice(&(self.config.page_size as u32).to_le_bytes());
        metadata[28..36].copy_from_slice(&visible.unwrap_or(u64::MAX).to_le_bytes());
        let checksum = crc32c::crc32c(&metadata[..36]);
        metadata[36..].copy_from_slice(&checksum.to_le_bytes());
        self.index
            .write_all_at(&metadata, (slot * INDEX_RECORD_BYTES) as u64)
            .map_err(|e| format!("write cache candidate: {e}"))
    }

    pub fn page_size(&self) -> usize {
        self.config.page_size
    }

    pub fn usage(&self) -> Result<CacheUsage, String> {
        let state = self.lock_state();
        let file_bytes = self
            .data_file()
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
            if crc32c::crc32c(&existing) != entry.digest {
                let slot = entry.slot;
                Self::remove_entry(&mut state, key);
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
                let entry = state.entries.get_mut(&key).unwrap();
                entry.referenced = true;
                if let Some(page) = &entry.resident {
                    return Ok((page.to_vec(), true));
                }
                entry.pins = entry.pins.saturating_add(1);
                let slot = entry.slot;
                let digest = entry.digest;
                drop(state);

                let read = self.read_slot(slot).and_then(|page| {
                    if crc32c::crc32c(&page) == digest {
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
                    Ok(page) => {
                        state.stats.disk_hits += 1;
                        self.admit_ram(&mut state, key, &page);
                        return Ok((page, true));
                    }
                    Err(_) => {
                        // cache.data is explicitly disposable. External
                        // truncation/corruption turns this entry into a miss.
                        if state
                            .entries
                            .get(&key)
                            .is_some_and(|entry| entry.pins == 0 && entry.slot == slot)
                        {
                            Self::remove_entry(&mut state, key);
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
            state.stats.misses += 1;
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
            let hit = self.read_into(
                key,
                in_page,
                &mut output[written..written + count],
                &mut loader,
            )?;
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
        self.data_file()
            .set_len(0)
            .map_err(|error| format!("truncate page cache: {error}"))?;
        self.index.set_len(0).map_err(|e| e.to_string())?;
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
            let mut victim = None;
            for _ in 0..self.capacity.saturating_mul(2) {
                let slot = state.hand;
                state.hand = (slot + 1) % self.capacity;
                if let Some(key) = state.slots[slot] {
                    let entry = state.entries.get_mut(&key).unwrap();
                    if entry.pins != 0 {
                        continue;
                    }
                    if entry.referenced {
                        entry.referenced = false;
                        continue;
                    }
                    victim = Some((key, slot));
                    break;
                }
            }
            let Some((victim, slot)) = victim else {
                return Ok(false);
            };
            Self::remove_entry(state, victim);
            slot
        };

        if let Err(error) = self.write_slot(slot, page) {
            state.free_slots.push(slot);
            return Err(error);
        }
        if let Err(error) = self.write_index(slot, key, crc32c::crc32c(page), None) {
            state.free_slots.push(slot);
            return Err(error);
        }
        state.slots[slot] = Some(key);
        state.stats.disk_write_bytes += (page.len() + INDEX_RECORD_BYTES) as u64;
        state.entries.insert(
            key,
            CacheEntry {
                slot,
                digest: crc32c::crc32c(page),
                referenced: true,
                resident: None,
                pins: 0,
                visible_through: None,
            },
        );
        self.admit_ram(state, key, page);
        debug_assert!(state.entries.len() <= self.capacity);
        debug_assert!(self
            .data_file()
            .metadata()
            .map(|metadata| metadata.len() <= self.config.max_bytes)
            .unwrap_or(false));
        Ok(true)
    }

    fn read_slot(&self, slot: usize) -> Result<Vec<u8>, String> {
        let offset = self.slot_offset(slot)?;
        let mut page = vec![0_u8; self.config.page_size];
        let file = self.data_file();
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
        self.data_file()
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

    fn data_file(&self) -> &File {
        &self.file
    }
}

#[cfg(test)]
mod tests;
