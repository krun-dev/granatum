//! Node-shared immutable page cache. RAM and metadata credits are global;
//! writers publish sealed extents and never overwrite a reader's disk slot.
use super::node_budget::{Charge, Kind, Limits, NodeBudget};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{IoSlice, Write};
use std::ops::Deref;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::Duration;

const META: usize = 64;
const HEADER: usize = 16;
const ENTRY_CHARGE: u64 = 512;
const MAX_FDS: usize = 64;
const MAX_EXTENTS: usize = 4096;
const MAX_PROOF_EXTENTS: usize = 512;
const MAX_DATA_EXTENTS: usize = MAX_EXTENTS - MAX_PROOF_EXTENTS;
const COMPACT_FILE_THRESHOLD: usize = 256;
const POOL_METADATA_BYTES: u64 = 4 * 1024 * 1024;
pub(crate) trait PrefetchWork: std::fmt::Debug + Send {
    fn run(self: Box<Self>);
}

pub(crate) trait MetadataReclaimer: std::fmt::Debug + Send + Sync {
    fn reclaim(&self);
}

const BATCH_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PageKey {
    pub version: u64,
    pub page_no: u64,
}
impl PageKey {
    pub fn new(version: u64, page_no: u64) -> Result<Self, String> {
        if page_no == 0 {
            return Err("SQLite page number must be positive".into());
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
    fn capacity(self) -> Result<usize, String> {
        if !(512..=65536).contains(&self.page_size) || !self.page_size.is_power_of_two() {
            return Err("invalid cache page size".into());
        }
        let n = (self.max_bytes / self.page_size as u64).min(self.max_pages as u64) as usize;
        if n == 0 {
            return Err("page cache quota must hold one page".into());
        }
        Ok(n)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheUsage {
    pub pages: usize,
    pub resident_bytes: u64,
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
    pub compacted_extents: u64,
    pub superseded_pages: u64,
    pub ram_hits: u64,
    pub disk_hits: u64,
    pub misses: u64,
    pub disk_write_bytes: u64,
    pub ram_pages: usize,
    pub ram_capacity: usize,
    pub pinned_bytes: u64,
    pub pin_acquisitions: u64,
    pub metadata_bytes: u64,
    pub inflight_bytes: u64,
    pub admission_drops: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct ScopedKey {
    history: [u8; 32],
    key: PageKey,
}
#[derive(Debug)]
struct MemoryPage {
    data: bytes::Bytes,
    _charge: Charge,
    pins: AtomicUsize,
}
#[derive(Debug)]
pub struct PinnedPage {
    page: Arc<MemoryPage>,
    pins: Arc<AtomicU64>,
}
impl Deref for PinnedPage {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.page.data
    }
}
impl Drop for PinnedPage {
    fn drop(&mut self) {
        if self.page.pins.fetch_sub(1, Ordering::Relaxed) == 1 {
            self.pins
                .fetch_sub(self.page.data.len() as u64, Ordering::Relaxed);
        }
    }
}
#[derive(Debug, Clone)]
struct Location {
    name: Arc<str>,
    offset: u64,
}
#[derive(Debug)]
struct Entry {
    digest: u32,
    visible: Option<u64>,
    published: Option<u64>,
    certificate: Option<Arc<AtomicU64>>,
    ram: Option<Arc<MemoryPage>>,
    disk: Option<Location>,
    referenced: bool,
    _charge: Charge,
}
impl Entry {
    fn through(&self) -> Option<u64> {
        self.visible.max(
            self.certificate
                .as_ref()
                .map(|cut| cut.load(Ordering::Relaxed)),
        )
    }
}
#[derive(Debug)]
struct Job {
    key: ScopedKey,
    digest: u32,
    data: Option<bytes::Bytes>,
    _charge: Charge,
}
#[derive(Debug, Default)]
struct State {
    entries: HashMap<ScopedKey, Entry>,
    clock: VecDeque<ScopedKey>,
    latest: HashMap<([u8; 32], u64), u64>,
    live_extents: HashMap<Arc<str>, usize>,
    loading: HashSet<ScopedKey>,
    queue: VecDeque<Job>,
    queued: HashSet<ScopedKey>,
    unsealed: HashSet<ScopedKey>,
    busy: bool,
    stats: CacheStats,
    fds: VecDeque<(Arc<str>, Arc<File>)>,
    seen: HashSet<String>,
    scanned: Option<std::time::SystemTime>,
    pressure: [u64; 4],
    prefetch: VecDeque<Box<dyn PrefetchWork>>,
    prefetch_active: usize,
}
#[derive(Debug)]
struct Pool {
    root: PathBuf,
    config: PageCacheConfig,
    capacity: usize,
    budget: Arc<NodeBudget>,
    _index_charge: Charge,
    state: Mutex<State>,
    changed: Condvar,
    pins: Arc<AtomicU64>,
    clients: AtomicUsize,
    stopped: AtomicBool,
    directories: Mutex<Vec<Weak<dyn MetadataReclaimer>>>,
    // Fields drop in declaration order: retire only after all pool-owned
    // charges have been released, leaving external pins accurately charged.
    _retire_budget: RetireBudget,
}
#[derive(Debug)]
struct RetireBudget(Arc<NodeBudget>);
impl Drop for RetireBudget {
    fn drop(&mut self) {
        self.0.retire();
    }
}
#[derive(Debug)]
pub struct PageCachePool(Arc<Pool>);
impl Clone for PageCachePool {
    fn clone(&self) -> Self {
        self.0.clients.fetch_add(1, Ordering::Relaxed);
        Self(self.0.clone())
    }
}
impl Drop for PageCachePool {
    fn drop(&mut self) {
        if self.0.clients.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.stopped.store(true, Ordering::Release);
            let _ = self.0.flush();
        }
    }
}
#[derive(Debug, Clone)]
pub struct PageCache {
    pool: PageCachePool,
    history: [u8; 32],
    current: Arc<Mutex<(Arc<AtomicU64>, u32)>>,
}
static POOLS: OnceLock<Mutex<HashMap<PathBuf, Weak<Pool>>>> = OnceLock::new();

impl PageCachePool {
    pub fn open(
        root: impl AsRef<Path>,
        config: PageCacheConfig,
        ram_bytes: u64,
    ) -> Result<Self, String> {
        let capacity = config.capacity()?;
        crate::support::path_safety::reject_symlink_components(root.as_ref(), "node cache", true)?;
        fs::create_dir_all(root.as_ref()).map_err(|e| e.to_string())?;
        let root = root.as_ref().canonicalize().map_err(|e| e.to_string())?;
        let mut registry = POOLS
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        registry.retain(|_, p| p.strong_count() > 0);
        if let Some(pool) = registry.get(&root).and_then(Weak::upgrade) {
            if pool.clients.load(Ordering::Acquire) == 0 {
                let weak = Arc::downgrade(&pool);
                drop(pool);
                while weak.strong_count() > 0 {
                    std::thread::sleep(Duration::from_millis(1));
                }
            } else {
                if pool.config != config || pool.budget.limits.ram != ram_bytes {
                    return Err("node cache already open with different budgets".into());
                }
                pool.clients.fetch_add(1, Ordering::Relaxed);
                return Ok(Self(pool));
            }
        }
        let limits = Limits {
            ram: ram_bytes,
            metadata: std::env::var("GRANATUM_NODE_METADATA_BYTES")
                .map_or(Ok(64 * 1024 * 1024), |v| {
                    v.parse::<u64>().map_err(|e| e.to_string())
                })?,
            inflight: (ram_bytes / 8).clamp((config.page_size + META) as u64, 16 * 1024 * 1024),
            disk: capacity as u64 * config.page_size as u64,
            page_size: config.page_size,
        };
        let budget = NodeBudget::open(&root, limits)?;
        let index_charge = budget
            .reserve(Kind::Metadata, POOL_METADATA_BYTES)
            .ok_or("node cache metadata budget cannot hold bounded scan/worker structures")?;
        let retire_budget = RetireBudget(budget.clone());
        let pool = Arc::new(Pool {
            root: root.clone(),
            config,
            capacity,
            budget,
            _index_charge: index_charge,
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
            pins: Arc::new(AtomicU64::new(0)),
            clients: AtomicUsize::new(1),
            stopped: AtomicBool::new(false),
            directories: Mutex::default(),
            _retire_budget: retire_budget,
        });
        pool.refresh()?;
        registry.insert(root, Arc::downgrade(&pool));
        for _ in 0..2 {
            let weak = Arc::downgrade(&pool);
            std::thread::Builder::new()
                .name("compute-prefetch".into())
                .stack_size(512 * 1024)
                .spawn(move || loop {
                    let Some(pool) = weak.upgrade() else { break };
                    if pool.stopped.load(Ordering::Acquire) {
                        break;
                    }
                    let task = {
                        let mut state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
                        let task = state.prefetch.pop_front();
                        if task.is_some() {
                            state.prefetch_active += 1;
                        }
                        task
                    };
                    if let Some(task) = task {
                        let _ =
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| task.run()));
                        let mut state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.prefetch_active -= 1;
                        pool.changed.notify_all();
                    } else {
                        drop(pool);
                        std::thread::sleep(Duration::from_millis(10));
                    }
                })
                .map_err(|e| e.to_string())?;
        }

        let weak = Arc::downgrade(&pool);
        std::thread::Builder::new()
            .name("sealed-page-cache".into())
            .spawn(move || {
                let mut next_flush = std::time::Instant::now();
                loop {
                    std::thread::sleep(Duration::from_millis(10));
                    let Some(pool) = weak.upgrade() else { break };
                    if pool.stopped.load(Ordering::Acquire) {
                        break;
                    }
                    pool.reclaim_pressure();
                    if std::time::Instant::now() >= next_flush {
                        // Cache persistence is optional. Coalesce background writes
                        // to avoid a stream of tiny files competing with WAL fsync.
                        let _ = pool.compact_extents();
                        let _ = pool.flush_mode(false);
                        let _ = pool.refresh();
                        next_flush = std::time::Instant::now() + Duration::from_millis(100);
                    }
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(Self(pool))
    }
    pub fn scoped(&self, history: [u8; 32]) -> PageCache {
        PageCache {
            pool: self.clone(),
            history,
            current: Arc::new(Mutex::new((Arc::new(AtomicU64::new(0)), 0))),
        }
    }
}

impl Drop for PageCache {
    fn drop(&mut self) {
        if Arc::strong_count(&self.current) == 1 {
            self.pool.0.queue_certificates(self.history);
        }
    }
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
        ram: u64,
    ) -> Result<Self, String> {
        Self::open_scoped(root, config, ram, [0; 32])
    }
    pub fn open_scoped(
        root: impl AsRef<Path>,
        config: PageCacheConfig,
        ram: u64,
        history: [u8; 32],
    ) -> Result<Self, String> {
        Ok(PageCachePool::open(root, config, ram)?.scoped(history))
    }
    pub(crate) fn prefetch_credit(&self, bytes: u64) -> Option<Charge> {
        self.pool.0.budget.reserve(Kind::Inflight, bytes)
    }
    pub(crate) fn submit_prefetch(&self, task: Box<dyn PrefetchWork>) -> bool {
        let mut state = self.pool.0.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.prefetch.len() >= 8 {
            return false;
        }
        state.prefetch.push_back(task);
        true
    }
    pub(crate) fn register_directory(&self, directory: Weak<dyn MetadataReclaimer>) {
        let mut directories = self
            .pool
            .0
            .directories
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        directories.retain(|d| d.strong_count() > 0);
        directories.push(directory);
    }

    pub(crate) fn metadata_credit(&self, bytes: u64) -> Option<Charge> {
        let pool = &self.pool.0;
        let until = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            if let Some(charge) = pool.budget.reserve(Kind::Metadata, bytes) {
                return Some(charge);
            }
            {
                let mut state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
                let count = bytes
                    .div_ceil(ENTRY_CHARGE)
                    .max(1)
                    .min(state.entries.len() as u64);
                for _ in 0..count {
                    pool.evict(&mut state, true);
                }
                // Reserve before releasing the index mutex: background discovery
                // must not consume the mandatory directory's reclaimed credits.
                if let Some(charge) = pool.budget.reserve(Kind::Metadata, bytes) {
                    return Some(charge);
                }
            }
            pool.reclaim_directories();
            if let Some(charge) = pool.budget.reserve(Kind::Metadata, bytes) {
                return Some(charge);
            }
            // Another process may own reclaimable credits. Its pressure worker
            // gets a bounded opportunity to yield them; pinned bytes never move.
            if std::time::Instant::now() >= until {
                return None;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn scoped(&self, key: PageKey) -> ScopedKey {
        ScopedKey {
            history: self.history,
            key,
        }
    }
    pub fn capacity(&self) -> usize {
        self.pool.0.capacity
    }
    pub fn page_size(&self) -> usize {
        self.pool.0.config.page_size
    }
    pub fn stats(&self) -> CacheStats {
        let pool = &self.pool.0;
        let state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
        let used = pool.budget.used();
        CacheStats {
            ram_pages: (used[0] / self.page_size() as u64) as usize,
            ram_capacity: (pool.budget.limits.ram / self.page_size() as u64) as usize,
            metadata_bytes: used[1],
            inflight_bytes: used[2],
            pinned_bytes: pool.pins.load(Ordering::Relaxed),
            ..state.stats
        }
    }
    pub fn usage(&self) -> Result<CacheUsage, String> {
        let pool = &self.pool.0;
        let state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
        let count = state
            .entries
            .keys()
            .filter(|k| k.history == self.history)
            .count();
        Ok(CacheUsage {
            pages: count,
            resident_bytes: pool.budget.used()[0],
            file_bytes: pool.disk_usage()?,
            max_pages: pool.capacity,
            max_bytes: pool.budget.limits.disk,
        })
    }
    pub fn contains(&self, key: PageKey) -> bool {
        self.pool
            .0
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .contains_key(&self.scoped(key))
    }
    /// Bind cached candidates only after acquiring the authoritative head.
    pub(crate) fn begin_view(&self, head: u64, pages: u32) {
        let mut state = self.pool.0.state.lock().unwrap_or_else(|e| e.into_inner());
        let cut = Arc::new(AtomicU64::new(head));
        for (key, entry) in &mut state.entries {
            if key.history == self.history
                && key.key.version <= head
                && key.key.page_no <= u64::from(pages)
                && entry.through().is_some_and(|end| head <= end)
            {
                entry.visible = entry.through();
                entry.certificate = Some(cut.clone());
            }
        }
        *self.current.lock().unwrap_or_else(|e| e.into_inner()) = (cut, pages);
    }
    /// Called only after durable ACK, with every modified page, including pages
    /// whose optional cache admission failed. Changing pages are invalidated
    /// before advancing the shared certificate for all unchanged candidates.
    pub(crate) fn advance_view(
        &self,
        previous: u64,
        head: u64,
        pages: u32,
        changed: impl IntoIterator<Item = u32>,
    ) {
        let mut state = self.pool.0.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut current = self.current.lock().unwrap_or_else(|e| e.into_inner());
        if current.0.load(Ordering::Relaxed) != previous || head <= previous {
            // A gap provides no unchanged-page proof. Old certificates keep
            // their old, fixed cut; only known new commit pages join this one.
            *current = (Arc::new(AtomicU64::new(head)), pages);
        }
        if pages < current.1 {
            for (key, entry) in &mut state.entries {
                if key.history == self.history && key.key.page_no > u64::from(pages) {
                    entry.visible = entry.through();
                    entry.certificate = None;
                }
            }
        }
        for number in changed {
            let Some(&version) = state.latest.get(&(self.history, u64::from(number))) else {
                continue;
            };
            let key = ScopedKey {
                history: self.history,
                key: PageKey {
                    version,
                    page_no: u64::from(number),
                },
            };
            if version != head || number > pages {
                Pool::remove(&mut state, key);
            } else if let Some(entry) = state.entries.get_mut(&key) {
                entry.certificate = Some(current.0.clone());
            }
        }
        current.0.store(head, Ordering::Relaxed);
        current.1 = pages;
    }
    pub fn known_at(&self, view: u64, page_no: u64) -> Option<(PageKey, u32)> {
        let state = self.pool.0.state.lock().unwrap_or_else(|e| e.into_inner());
        // There is exactly one indexed candidate per history/page. A second
        // ordered version index duplicates latest and adds O(log N) churn to
        // every committed page without making historical candidates available.
        let &version = state.latest.get(&(self.history, page_no))?;
        if version > view {
            return None;
        }
        let key = PageKey { version, page_no };
        let entry = state.entries.get(&self.scoped(key))?;
        let through = entry.through()?;
        if view > through || (version == 0 && through != view) {
            return None;
        }
        Some((key, entry.digest))
    }
    pub fn confirm_visible(&self, key: PageKey, view: u64) -> Result<(), String> {
        if view < key.version {
            return Err("page version is after read view".into());
        }
        let key = self.scoped(key);
        let pool = &self.pool.0;
        let mut state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = state.entries.get_mut(&key) else {
            return Ok(());
        };
        let current = self.current.lock().unwrap_or_else(|e| e.into_inner());
        if current.0.load(Ordering::Relaxed) == view && key.key.page_no <= u64::from(current.1) {
            entry.certificate = Some(current.0.clone());
        }
        drop(current);
        if entry.through().is_some_and(|v| v >= view) && entry.visible.is_some() {
            return Ok(());
        }
        entry.visible = Some(view);
        let digest = entry.digest;
        if !state.queued.contains(&key) {
            if let Some(charge) = pool.budget.reserve(Kind::Inflight, META as u64) {
                state.queued.insert(key);
                state.queue.push_back(Job {
                    key,
                    digest,
                    data: None,
                    _charge: charge,
                });
            }
        }
        Ok(())
    }
    pub fn pin(&self, key: PageKey) -> Option<PinnedPage> {
        let pool = &self.pool.0;
        let mut state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
        let entry = state.entries.get_mut(&self.scoped(key))?;
        let page = entry.ram.clone()?;
        entry.referenced = true;
        if page.pins.fetch_add(1, Ordering::Relaxed) == 0 {
            pool.pins
                .fetch_add(page.data.len() as u64, Ordering::Relaxed);
        }
        state.stats.pin_acquisitions += 1;
        Some(PinnedPage {
            page,
            pins: pool.pins.clone(),
        })
    }
    pub fn read_into<F>(
        &self,
        key: PageKey,
        start: usize,
        out: &mut [u8],
        loader: F,
    ) -> Result<bool, String>
    where
        F: FnOnce(PageKey) -> Result<Vec<u8>, String>,
    {
        if start
            .checked_add(out.len())
            .is_none_or(|end| end > self.page_size())
        {
            return Err("cache read outside page".into());
        }
        {
            let mut state = self.pool.0.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = state.entries.get_mut(&self.scoped(key)) {
                entry.referenced = true;
                if let Some(page) = &entry.ram {
                    out.copy_from_slice(&page.data[start..start + out.len()]);
                    state.stats.ram_hits += 1;
                    return Ok(true);
                }
            }
        }
        let (data, hit) = self.read_through(key, loader)?;
        out.copy_from_slice(&data[start..start + out.len()]);
        Ok(hit)
    }
    pub fn try_put(&self, key: PageKey, page: &[u8]) -> Result<bool, String> {
        self.install(key, page, None)
    }
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn put_page(&self, key: PageKey, page: &[u8]) -> Result<bool, String> {
        self.install(key, page, None)
    }
    /// Admit a final, in-bounds WAL page after ACK. The caller has already
    /// computed this checksum for FrameRef and follows with advance_view for
    /// the complete changed-page set, including any rejected admissions.
    pub(crate) fn admit_committed(
        &self,
        key: PageKey,
        page: &[u8],
        checksum: u32,
    ) -> Result<bool, String> {
        debug_assert_eq!(crc32c::crc32c(page), checksum);
        self.install(key, page, Some(checksum))
    }
    fn install(
        &self,
        key: PageKey,
        page: &[u8],
        committed_digest: Option<u32>,
    ) -> Result<bool, String> {
        if key.page_no == 0 || page.len() != self.page_size() {
            return Err("invalid immutable cache page".into());
        }
        let digest = committed_digest.unwrap_or_else(|| crc32c::crc32c(page));
        let committed_view = committed_digest.map(|_| key.version);
        let key = self.scoped(key);
        let pool = &self.pool.0;
        let mut state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = state.entries.get_mut(&key) {
            if entry.digest != digest {
                return Err("immutable PageKey has different content".into());
            }
            entry.referenced = true;
            entry.visible = entry.visible.max(committed_view);
            if entry.ram.is_some() || entry.disk.is_some() {
                return Ok(true);
            }
        }
        let visible = state
            .entries
            .get(&key)
            .and_then(|e| e.visible)
            .max(committed_view);
        let previous = state.latest.get(&(key.history, key.key.page_no)).copied();
        if previous.is_some_and(|version| version > key.key.version) {
            return Ok(false);
        }
        let old = previous.and_then(|version| {
            if version < key.key.version {
                state.stats.superseded_pages += 1;
            }
            Pool::detach(
                &mut state,
                ScopedKey {
                    history: key.history,
                    key: PageKey { version, ..key.key },
                },
            )
        });
        // The directory slot survives a version replacement. Reuse its credit
        // and an exclusively owned RAM allocation; pinned readers retain their
        // original allocation and charge. Queued L2 jobs may still share Bytes,
        // so only try_into_mut may authorize reusing the underlying bytes.
        let (mut meta, mut resident) = old.map_or((None, None), |entry| {
            (
                Some(entry._charge),
                entry
                    .ram
                    .and_then(|mut page| Arc::get_mut(&mut page).is_some().then_some(page)),
            )
        });
        if state.entries.len() >= pool.capacity {
            pool.evict(&mut state, true);
        }
        if meta.is_none() {
            meta = pool.budget.reserve(Kind::Metadata, ENTRY_CHARGE);
        }
        if meta.is_none() {
            // Independent metadata quotas can fill before the page-count cap.
            // Recycle our own cold index entry rather than reject every new page.
            pool.evict(&mut state, true);
            meta = pool.budget.reserve(Kind::Metadata, ENTRY_CHARGE);
        }
        let Some(meta) = meta else {
            state.stats.admission_drops += 1;
            return Ok(false);
        };
        let mut ram = if resident.is_none() {
            pool.budget.reserve(Kind::Ram, page.len() as u64)
        } else {
            None
        };
        if resident.is_none() && ram.is_none() && pool.budget.limits.ram != 0 {
            pool.evict(&mut state, false);
            ram = pool.budget.reserve(Kind::Ram, page.len() as u64);
        }
        let queue = pool
            .budget
            .reserve(Kind::Inflight, (page.len() + META) as u64);
        if resident.is_none() && ram.is_none() && queue.is_none() {
            state.stats.admission_drops += 1;
            return Ok(false);
        }
        let buffer = resident
            .as_mut()
            .map(|page| std::mem::take(&mut Arc::get_mut(page).expect("exclusive page").data));
        let data = match buffer.and_then(|bytes| bytes.try_into_mut().ok()) {
            Some(mut bytes) => {
                bytes.copy_from_slice(page);
                bytes.freeze()
            }
            None => bytes::Bytes::copy_from_slice(page),
        };
        if let Some(page) = &mut resident {
            Arc::get_mut(page).expect("exclusive page").data = data.clone();
        } else {
            resident = ram.map(|charge| {
                Arc::new(MemoryPage {
                    data: data.clone(),
                    _charge: charge,
                    pins: AtomicUsize::new(0),
                })
            });
        }
        state.entries.insert(
            key,
            Entry {
                digest,
                visible,
                published: None,
                certificate: None,
                ram: resident,
                disk: None,
                referenced: true,
                _charge: meta,
            },
        );
        state
            .latest
            .insert((key.history, key.key.page_no), key.key.version);
        state.clock.push_back(key);
        state.unsealed.insert(key);
        if let Some(charge) = queue {
            state.queued.insert(key);
            state.queue.push_back(Job {
                key,
                digest,
                data: Some(data),
                _charge: charge,
            });
        }
        Ok(true)
    }
    pub fn read_through<F>(&self, key: PageKey, loader: F) -> Result<(Vec<u8>, bool), String>
    where
        F: FnOnce(PageKey) -> Result<Vec<u8>, String>,
    {
        let scoped = self.scoped(key);
        let pool = &self.pool.0;
        loop {
            let mut state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = state.entries.get_mut(&scoped) {
                entry.referenced = true;
                if let Some(page) = &entry.ram {
                    let data = page.data.to_vec();
                    state.stats.ram_hits += 1;
                    return Ok((data, true));
                }
                if let Some(location) = entry.disk.clone() {
                    let digest = entry.digest;
                    drop(state);
                    if let Ok(data) = pool.read_disk(&location, digest) {
                        let mut state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.stats.disk_hits += 1;
                        if let Some(charge) = pool.budget.reserve(Kind::Ram, data.len() as u64) {
                            if let Some(entry) = state.entries.get_mut(&scoped) {
                                entry.ram = Some(Arc::new(MemoryPage {
                                    data: bytes::Bytes::copy_from_slice(&data),
                                    _charge: charge,
                                    pins: AtomicUsize::new(0),
                                }));
                            }
                        }
                        return Ok((data, true));
                    }
                    state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
                    Pool::remove(&mut state, scoped);
                }
            }
            if state.loading.contains(&scoped) {
                drop(pool.changed.wait(state).unwrap_or_else(|e| e.into_inner()));
                continue;
            }
            state.loading.insert(scoped);
            state.stats.misses += 1;
            break;
        }
        struct Loading<'a>(&'a Pool, ScopedKey);
        impl Drop for Loading<'_> {
            fn drop(&mut self) {
                self.0
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .loading
                    .remove(&self.1);
                self.0.changed.notify_all();
            }
        }
        let _loading = Loading(pool, scoped);
        let data = loader(key)?;
        if data.len() != self.page_size() {
            return Err("loader returned a non-page".into());
        }
        let _ = self.try_put(key, &data);
        Ok((data, false))
    }
    pub fn read_at<F>(
        &self,
        version: u64,
        size: u64,
        offset: u64,
        out: &mut [u8],
        mut loader: F,
    ) -> Result<ReadOutcome, String>
    where
        F: FnMut(PageKey) -> Result<Vec<u8>, String>,
    {
        let mut result = ReadOutcome {
            short_read: false,
            cache_hits: 0,
            cache_misses: 0,
        };
        let mut done = 0;
        while done < out.len() {
            let absolute = offset
                .checked_add(done as u64)
                .ok_or("read offset overflow")?;
            if absolute >= size {
                out[done..].fill(0);
                result.short_read = true;
                break;
            }
            let start = (absolute % self.page_size() as u64) as usize;
            let count = (self.page_size() - start)
                .min(out.len() - done)
                .min((size - absolute) as usize);
            let key = PageKey {
                version,
                page_no: absolute / self.page_size() as u64 + 1,
            };
            if self.read_into(key, start, &mut out[done..done + count], &mut loader)? {
                result.cache_hits += 1
            } else {
                result.cache_misses += 1
            }
            done += count;
        }
        Ok(result)
    }
    pub fn drain(&self) -> Result<(), String> {
        let pool = &self.pool.0;
        let mut state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
        while !state.prefetch.is_empty() || state.prefetch_active > 0 {
            state = pool.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        drop(state);
        let until = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            pool.queue_certificates(self.history);
            pool.flush()?;
            let state = pool.state.lock().unwrap_or_else(|e| e.into_inner());
            let pending = state.busy
                || !state.queue.is_empty()
                || state.entries.iter().any(|(key, entry)| {
                    (entry.ram.is_some() && entry.disk.is_none())
                        || (key.history == self.history
                            && entry.disk.is_some()
                            && entry.certificate.is_some()
                            && entry.published < entry.through())
                });
            drop(state);
            if !pending {
                return Ok(());
            }
            if std::time::Instant::now() >= until {
                return Err("L2 drain could not obtain shared in-flight credits".into());
            }
            // Another process or the local index scanner can temporarily hold
            // admission credits. Do not report RAM-only candidates as persisted.
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    pub fn clear(&self) -> Result<(), String> {
        self.drain()?;
        {
            let mut state = self.pool.0.state.lock().unwrap_or_else(|e| e.into_inner());
            state.entries.clear();
            state.unsealed.clear();
            state.latest.clear();
            state.live_extents.clear();
            state.clock.clear();
            state.fds.clear();
            state.seen.clear();
        }
        self.pool.0.budget.with_disk_lock(|root| {
            for item in fs::read_dir(root).map_err(|e| e.to_string())? {
                let item = item.map_err(|e| e.to_string())?;
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(item.path())
                    .map_err(|e| e.to_string())?;
                if file.try_lock().is_ok() {
                    fs::remove_file(item.path()).map_err(|e| e.to_string())?;
                }
            }
            Ok(())
        })
    }
}

impl Pool {
    fn reclaim_directories(&self) {
        let directories = self.directories.lock().unwrap_or_else(|e| e.into_inner());
        for directory in directories.iter().filter_map(Weak::upgrade) {
            directory.reclaim();
        }
    }
    fn reclaim_pressure(&self) {
        let pressure = self.budget.pressure();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let previous = state.pressure;
        if previous == pressure {
            return;
        }
        state.pressure = pressure;
        drop(state);
        let metadata = previous[Kind::Metadata as usize] != pressure[Kind::Metadata as usize];
        if metadata {
            self.reclaim_directories();
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if previous[3] != pressure[3] {
            state.fds.clear();
        }
        // Reclaim the resource requested by another process. RAM or in-flight
        // pressure must not discard a usable sealed-extent index: pinned RAM
        // cannot be reclaimed, but the page remains readable from shared L2.
        if metadata || previous[Kind::Ram as usize] != pressure[Kind::Ram as usize] {
            for _ in 0..16.min(state.entries.len()) {
                self.evict(&mut state, metadata);
            }
        }
        drop(state);
        // Keep reusable local credits until another owner requests them.
        // Returning them every worker tick forces filesystem refills on the
        // commit path even when this is the only Compute on the node.
        let _ = self.budget.reclaim_idle_credits();
    }
    // One indexed candidate per history/page. Historical readers keep their
    // pinned Arc or reconstruct the exact retained version on a miss; obsolete
    // commit versions must not evict the unchanged current working set.
    fn unindex_location(state: &mut State, location: &Location) {
        if let Some(count) = state.live_extents.get_mut(&location.name) {
            *count -= 1;
            if *count == 0 {
                state.live_extents.remove(&location.name);
            }
        }
    }
    fn set_location(state: &mut State, key: ScopedKey, location: Location) {
        let Some(entry) = state.entries.get_mut(&key) else {
            return;
        };
        let old = entry.disk.replace(location.clone());
        if let Some(old) = old {
            Self::unindex_location(state, &old);
        }
        *state.live_extents.entry(location.name).or_default() += 1;
    }
    // Materialize proof metadata at explicit drain / Runtime close, never by
    // scanning the entire working set on every commit or idle worker tick.
    fn queue_certificates(&self, history: [u8; 32]) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut jobs = Vec::new();
        for (&key, entry) in &state.entries {
            if key.history != history
                || entry.disk.is_none()
                || entry.certificate.is_none()
                || entry.published >= entry.through()
                || state.queued.contains(&key)
            {
                continue;
            }
            let Some(charge) = self.budget.reserve(Kind::Inflight, META as u64) else {
                break;
            };
            jobs.push(Job {
                key,
                digest: entry.digest,
                data: None,
                _charge: charge,
            });
        }
        state.queued.extend(jobs.iter().map(|job| job.key));
        state.queue.extend(jobs);
    }
    fn supersede(state: &mut State, key: ScopedKey) -> bool {
        let Some(&version) = state.latest.get(&(key.history, key.key.page_no)) else {
            return true;
        };
        if version > key.key.version {
            return false;
        }
        if version < key.key.version {
            Self::remove(
                state,
                ScopedKey {
                    history: key.history,
                    key: PageKey {
                        version,
                        page_no: key.key.page_no,
                    },
                },
            );
            state.stats.superseded_pages += 1;
        }
        true
    }
    fn remove(state: &mut State, key: ScopedKey) {
        drop(Self::detach(state, key));
    }
    fn detach(state: &mut State, key: ScopedKey) -> Option<Entry> {
        state.unsealed.remove(&key);
        let entry = state.entries.remove(&key)?;
        if let Some(location) = &entry.disk {
            Self::unindex_location(state, location);
        }
        if state.latest.get(&(key.history, key.key.page_no)) == Some(&key.key.version) {
            state.latest.remove(&(key.history, key.key.page_no));
        }
        // Leave cheap CLOCK tombstones, compacting only amortized. Filtering
        // the whole directory on every commit would make writes O(cache size).
        if state.clock.len() > state.entries.len().saturating_mul(2).max(1024) {
            state.clock.clear();
            state.clock.extend(state.entries.keys().copied());
        }
        Some(entry)
    }
    fn evict(&self, state: &mut State, metadata: bool) {
        for _ in 0..state.clock.len().saturating_mul(2) {
            let Some(key) = state.clock.pop_front() else {
                return;
            };
            let Some(entry) = state.entries.get_mut(&key) else {
                continue;
            };
            if entry.referenced {
                entry.referenced = false;
                state.clock.push_back(key);
                continue;
            }
            if metadata {
                // The CLOCK key has already been popped; retaining the entire
                // queue here would make every admission O(cache capacity).
                state.unsealed.remove(&key);
                if let Some(entry) = state.entries.remove(&key) {
                    if let Some(location) = &entry.disk {
                        Self::unindex_location(state, location);
                    }
                }
                state.latest.remove(&(key.history, key.key.page_no));
                return;
            }
            let released = entry.ram.take().is_some();
            state.unsealed.remove(&key);
            state.clock.push_back(key);
            if released {
                return;
            }
        }
    }
    fn read_disk(&self, location: &Location, digest: u32) -> Result<Vec<u8>, String> {
        let file = {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state
                .fds
                .iter()
                .find(|(n, _)| n == &location.name)
                .map(|(_, f)| f.clone())
        };
        let file = match file {
            Some(f) => f,
            None => {
                let f = File::open(self.root.join("extents").join(location.name.as_ref()))
                    .map_err(|e| e.to_string())?;
                f.try_lock_shared().map_err(|e| e.to_string())?;
                let f = Arc::new(f);
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                while state.fds.len() >= MAX_FDS {
                    state.fds.pop_front();
                }
                state.fds.push_back((location.name.clone(), f.clone()));
                f
            }
        };
        let mut bytes = vec![0; self.config.page_size];
        file.read_exact_at(&mut bytes, location.offset)
            .map_err(|e| e.to_string())?;
        if crc32c::crc32c(&bytes) != digest {
            return Err("corrupt sealed page".into());
        }
        Ok(bytes)
    }
    fn disk_usage(&self) -> Result<u64, String> {
        let mut bytes = 0;
        for item in fs::read_dir(self.root.join("extents")).map_err(|e| e.to_string())? {
            let item = item.map_err(|e| e.to_string())?;
            if item.path().extension().is_some_and(|e| e == "data") {
                let size = item.metadata().map_err(|e| e.to_string())?.len();
                bytes += size.saturating_sub(HEADER as u64) / (self.config.page_size + META) as u64
                    * self.config.page_size as u64;
            }
        }
        Ok(bytes)
    }
    /// Repack live records, including fragmented large extents. Scratch is
    /// charged before reading, exclusive file locks protect active readers, and
    /// the replacement is sealed before releasing the node-wide disk lock.
    fn compact_extents(&self) -> Result<(), String> {
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.busy {
                return Ok(());
            }
            state.busy = true;
        }
        let result = self
            .budget
            .with_disk_lock(|root| self.compact_extents_locked(root, 0));
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.busy = false;
        self.changed.notify_all();
        result
    }
    fn compact_extents_locked(&self, root: &Path, incoming: u64) -> Result<(), String> {
        let (live, seen) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            // Only idle descriptors are dropped; readers retain their Arc/lock.
            state.fds.clear();
            (state.live_extents.clone(), state.seen.clone())
        };
        let mut candidates = Vec::new();
        let mut total = 0;
        for item in fs::read_dir(root).map_err(|e| e.to_string())? {
            let item = item.map_err(|e| e.to_string())?;
            let name = item.file_name().to_string_lossy().into_owned();
            if !valid_extent_name(&name) || !item.file_type().map_err(|e| e.to_string())?.is_file()
            {
                return Err("invalid cache compaction input".into());
            }
            if name.ends_with(".data") {
                let size = item.metadata().map_err(|e| e.to_string())?.len();
                let pages =
                    size.saturating_sub(HEADER as u64) / (self.config.page_size + META) as u64;
                total += pages * self.config.page_size as u64;
                // An unimported extent may belong to another process. Do not
                // infer garbage from an index that has never seen its records.
                if seen.contains(&name) {
                    let retained = *live.get(name.as_str()).unwrap_or(&0) as u64;
                    candidates.push((retained, pages, size, name, item.path()));
                }
            }
            if candidates.len() > MAX_EXTENTS {
                return Err("too many cache compaction inputs".into());
            }
        }
        let pressure = total.saturating_add(incoming) > self.budget.limits.disk * 3 / 4;
        let pack_small = incoming == 0 && seen.len() >= COMPACT_FILE_THRESHOLD;
        candidates.retain(|&(live, pages, size, _, _)| {
            (pressure && live < pages) || (pack_small && size < BATCH_BYTES as u64 / 2)
        });
        // Reclaim the most dead bytes per copied live page first.
        candidates.sort_by(|a, b| {
            (u128::from(a.0) * u128::from(b.1.max(1)))
                .cmp(&(u128::from(b.0) * u128::from(a.1.max(1))))
                .then_with(|| a.2.cmp(&b.2))
                .then_with(|| a.3.cmp(&b.3))
        });
        let mut selected = HashMap::new();
        let mut copy_bytes = 0;
        let mut garbage = 0;
        for (retained, pages, _, name, path) in candidates {
            let bytes = retained * (self.config.page_size + META + 96) as u64;
            if selected.len() == 32 {
                break;
            }
            if copy_bytes + bytes > BATCH_BYTES as u64 {
                continue;
            }
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .map_err(|e| e.to_string())?;
            if file.try_lock().is_err() {
                continue;
            }
            selected.insert(name, (file, path));
            copy_bytes += bytes;
            garbage += pages.saturating_sub(retained);
        }
        if selected.is_empty() || (garbage == 0 && selected.len() < 8) {
            return Ok(());
        }
        let mut copies = Vec::new();
        {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            for (&key, entry) in &state.entries {
                let Some(location) = &entry.disk else {
                    continue;
                };
                if !selected.contains_key(location.name.as_ref()) {
                    continue;
                }
                let Some(charge) = self
                    .budget
                    .reserve(Kind::Inflight, (self.config.page_size + META + 96) as u64)
                else {
                    return Ok(());
                };
                copies.push((key, entry.digest, entry.through(), location.clone(), charge));
            }
        }
        let mut jobs = Vec::new();
        let mut visible = Vec::new();
        let mut old_locations = Vec::new();
        for (key, digest, through, location, charge) in copies {
            let mut page = vec![0; self.config.page_size];
            selected[location.name.as_ref()]
                .0
                .read_exact_at(&mut page, location.offset)
                .map_err(|e| e.to_string())?;
            if crc32c::crc32c(&page) != digest {
                return Err("cache compaction checksum mismatch".into());
            }
            jobs.push(Job {
                key,
                digest,
                data: Some(bytes::Bytes::from(page)),
                _charge: charge,
            });
            visible.push(through);
            old_locations.push(location);
        }
        // No temporary disk-quota expansion: retained bytes are protected by
        // charged scratch until the replacement is sealed. Cache loss on crash
        // remains recoverable from authority, as for ordinary cache eviction.
        for (_, path) in selected.values() {
            fs::remove_file(path).map_err(|e| e.to_string())?;
        }
        let result = self.write_extents(root, &jobs, &visible);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        for (i, job) in jobs.iter().enumerate() {
            let Some(entry) = state.entries.get_mut(&job.key) else {
                continue;
            };
            if entry
                .disk
                .as_ref()
                .is_none_or(|loc| loc.name != old_locations[i].name)
            {
                continue;
            }
            match &result {
                Ok(locations) => {
                    entry.published = entry.published.max(visible[i]);
                    Self::set_location(&mut state, job.key, locations[i].clone().unwrap());
                    state.stats.disk_write_bytes += (self.config.page_size + META) as u64;
                }
                Err(_) => {
                    entry.disk = None;
                    entry.published = None;
                    state.unsealed.insert(job.key);
                }
            }
        }
        for name in selected.keys() {
            state.live_extents.remove(name.as_str());
            state.seen.remove(name);
        }
        state.stats.compacted_extents += selected.len() as u64;
        result.map(|_| ())
    }
    fn flush(&self) -> Result<(), String> {
        self.flush_mode(true)
    }
    fn flush_mode(&self, all: bool) -> Result<(), String> {
        loop {
            let (jobs, visible) = {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                while state.busy {
                    state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
                }
                if state.queue.is_empty() {
                    // RAM admission is independent of the bounded L2 queue.
                    // Catch up RAM-only pages after transient queue saturation.
                    let mut jobs = Vec::new();
                    for &key in &state.unsealed {
                        let Some(entry) = state.entries.get(&key) else {
                            continue;
                        };
                        if entry.disk.is_some() {
                            continue;
                        }
                        let Some(page) = &entry.ram else {
                            continue;
                        };
                        let Some(charge) = self
                            .budget
                            .reserve(Kind::Inflight, (page.data.len() + META) as u64)
                        else {
                            break;
                        };
                        jobs.push(Job {
                            key,
                            digest: entry.digest,
                            data: Some(page.data.clone()),
                            _charge: charge,
                        });
                    }
                    state.queued.extend(jobs.iter().map(|j| j.key));
                    state.queue.extend(jobs);
                    if state.queue.is_empty() {
                        return Ok(());
                    }
                }
                state.busy = true;
                let mut jobs = Vec::new();
                let mut visible = Vec::new();
                let mut bytes = 0;
                while bytes < BATCH_BYTES {
                    let Some(job) = state.queue.pop_front() else {
                        break;
                    };
                    state.queued.remove(&job.key);
                    if !state.entries.contains_key(&job.key) {
                        continue;
                    }
                    bytes += job.data.as_ref().map_or(META, |p| p.len() + META);
                    visible.push(state.entries.get(&job.key).and_then(Entry::through));
                    jobs.push(job);
                }
                if jobs.is_empty() {
                    state.busy = false;
                    self.changed.notify_all();
                    continue;
                }
                // Release our idle descriptor pins before attempting reclamation.
                state.fds.clear();
                (jobs, visible)
            };
            let result = self.publish(&jobs, &visible);
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Ok(locations) = &result {
                for ((job, location), through) in jobs.iter().zip(locations).zip(&visible) {
                    if let Some(entry) = state.entries.get_mut(&job.key) {
                        entry.published = entry.published.max(*through);
                    }
                    if let Some(location) = location {
                        state.unsealed.remove(&job.key);
                        Self::set_location(&mut state, job.key, location.clone());
                        state.stats.disk_write_bytes += (self.config.page_size + META) as u64;
                    } else {
                        state.stats.disk_write_bytes += META as u64;
                    }
                }
            } else {
                state.stats.admission_drops += jobs.len() as u64;
            }
            state.busy = false;
            self.changed.notify_all();
            drop(state);
            drop(jobs);
            // Cache disk failures never become transaction failures. Explicit
            // drain reports them so diagnostics cannot silently claim L2 reuse.
            result?;
            if !all {
                return Ok(());
            }
        }
    }
    fn publish(
        &self,
        jobs: &[Job],
        visible: &[Option<u64>],
    ) -> Result<Vec<Option<Location>>, String> {
        self.budget.with_disk_lock(|root| {
            let incoming = jobs.iter().filter(|j| j.data.is_some()).count() as u64
                * self.config.page_size as u64;
            self.compact_extents_locked(root, incoming)?;
            let mut files = Vec::new();
            let mut data_bytes = 0;
            let mut proof_bytes = 0;
            for item in fs::read_dir(root).map_err(|e| e.to_string())? {
                let item = item.map_err(|e| e.to_string())?;
                let name = item.file_name().to_string_lossy().into_owned();
                if !item.file_type().map_err(|e| e.to_string())?.is_file()
                    || !valid_extent_name(&name)
                {
                    return Err("invalid sealed extent entry".into());
                }
                if name.ends_with(".part") {
                    fs::remove_file(item.path()).map_err(|e| e.to_string())?;
                    continue;
                }
                if !name.ends_with(".data") && !name.ends_with(".proof") {
                    return Err("unknown sealed extent entry".into());
                }
                let size = item.metadata().map_err(|e| e.to_string())?.len();
                let charge = if name.ends_with(".data") {
                    size.saturating_sub(HEADER as u64) / (self.config.page_size + META) as u64
                        * self.config.page_size as u64
                } else {
                    0
                };
                data_bytes += charge;
                if charge == 0 {
                    proof_bytes += size;
                }
                if files.len() >= MAX_EXTENTS {
                    return Err("sealed extent directory exceeds metadata file limit".into());
                }
                files.push((name, item.path(), charge, size));
            }
            let live = self
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .live_extents
                .clone();
            files.sort_by(|a, b| {
                let left = *live.get(a.0.as_str()).unwrap_or(&0) as u128;
                let right = *live.get(b.0.as_str()).unwrap_or(&0) as u128;
                (left * u128::from(b.2.max(1)))
                    .cmp(&(right * u128::from(a.2.max(1))))
                    .then_with(|| a.0.cmp(&b.0))
            });
            let incoming = jobs.iter().filter(|j| j.data.is_some()).count() as u64
                * self.config.page_size as u64;
            let incoming_proof =
                jobs.iter().filter(|j| j.data.is_none()).count() as u64 * META as u64;
            let incoming_proof =
                incoming_proof + if incoming_proof > 0 { HEADER as u64 } else { 0 };
            let proof_limit = self.capacity as u64 * (META as u64 + HEADER as u64) * 2;
            let incoming_data_files = usize::from(incoming > 0);
            let incoming_proof_files = usize::from(incoming_proof > 0);
            let mut data_files = files.iter().filter(|f| f.0.ends_with(".data")).count();
            let mut proof_files = files.len() - data_files;
            for (name, path, charge, size) in files {
                if data_bytes + incoming <= self.budget.limits.disk
                    && proof_bytes + incoming_proof <= proof_limit
                    && data_files + incoming_data_files <= MAX_DATA_EXTENTS
                    && proof_files + incoming_proof_files <= MAX_PROOF_EXTENTS
                {
                    break;
                }
                let data = name.ends_with(".data");
                if (data
                    && data_bytes + incoming <= self.budget.limits.disk
                    && data_files + incoming_data_files <= MAX_DATA_EXTENTS)
                    || (!data
                        && proof_bytes + incoming_proof <= proof_limit
                        && proof_files + incoming_proof_files <= MAX_PROOF_EXTENTS)
                {
                    continue;
                }
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)
                    .map_err(|e| e.to_string())?;
                if file.try_lock().is_err() {
                    continue;
                }
                fs::remove_file(path).map_err(|e| e.to_string())?;
                self.state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .live_extents
                    .remove(name.as_str());
                if data {
                    data_files -= 1;
                } else {
                    proof_files -= 1;
                }
                data_bytes -= charge;
                if charge == 0 {
                    proof_bytes -= size;
                }
            }
            if data_bytes + incoming > self.budget.limits.disk
                || proof_bytes + incoming_proof > proof_limit
                || data_files + incoming_data_files > MAX_DATA_EXTENTS
                || proof_files + incoming_proof_files > MAX_PROOF_EXTENTS
            {
                return Err("sealed extents are pinned or disk quota exhausted".into());
            }
            self.write_extents(root, jobs, visible)
        })
    }
    // The caller holds the node-wide disk lock and has made quota room.
    fn write_extents(
        &self,
        root: &Path,
        jobs: &[Job],
        visible: &[Option<u64>],
    ) -> Result<Vec<Option<Location>>, String> {
        let mut locations = vec![None; jobs.len()];
        for data in [true, false] {
            let indices: Vec<_> = jobs
                .iter()
                .enumerate()
                .filter(|(_, j)| j.data.is_some() == data)
                .map(|(i, _)| i)
                .collect();
            if indices.is_empty() {
                continue;
            }
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let time = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|e| e.to_string())?
                .as_nanos();
            let stem = format!(
                "{time:032x}-{:08x}-{:016x}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let name: Arc<str> = format!("{stem}.{}", if data { "data" } else { "proof" }).into();
            let part = root.join(format!("{stem}.part"));
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&part)
                .map_err(|e| e.to_string())?;
            let mut header = [0; HEADER];
            header[..4].copy_from_slice(b"GCX1");
            header[4..8].copy_from_slice(&(indices.len() as u32).to_le_bytes());
            header[8..12].copy_from_slice(&(self.config.page_size as u32).to_le_bytes());
            header[12] = u8::from(data);
            // Job in-flight credits include META bytes per encoded index.
            let mut metadata = Vec::with_capacity(HEADER + indices.len() * META);
            metadata.extend_from_slice(&header);
            for &i in &indices {
                metadata.extend_from_slice(&encode(jobs[i].key, jobs[i].digest, visible[i]));
            }
            file.write_all(&metadata).map_err(|e| e.to_string())?;
            if data {
                for chunk in indices.chunks(512) {
                    let mut slices: Vec<_> = chunk
                        .iter()
                        .map(|&i| IoSlice::new(jobs[i].data.as_ref().unwrap().as_ref()))
                        .collect();
                    let mut pending = slices.as_mut_slice();
                    while !pending.is_empty() {
                        match file.write_vectored(pending) {
                            Ok(0) => return Err("zero-length sealed extent write".into()),
                            Ok(n) => IoSlice::advance_slices(&mut pending, n),
                            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                            Err(e) => return Err(e.to_string()),
                        }
                    }
                }
                for (position, &i) in indices.iter().enumerate() {
                    locations[i] = Some(Location {
                        name: name.clone(),
                        offset: (HEADER + indices.len() * META + position * self.config.page_size)
                            as u64,
                    });
                }
            }
            drop(file);
            fs::rename(part, root.join(name.as_ref())).map_err(|e| e.to_string())?;
            // This process already knows every published candidate. Replaying
            // its own extent only adds lock contention and defeats CLOCK.
            self.state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .seen
                .insert(name.to_string());
        }
        Ok(locations)
    }
    fn refresh(&self) -> Result<(), String> {
        let modified = fs::metadata(self.root.join("extents"))
            .and_then(|m| m.modified())
            .map_err(|e| e.to_string())?;
        if self.state.lock().unwrap_or_else(|e| e.into_inner()).scanned == Some(modified) {
            return Ok(());
        }
        let mut files = Vec::new();
        for item in fs::read_dir(self.root.join("extents")).map_err(|e| e.to_string())? {
            let item = item.map_err(|e| e.to_string())?;
            let name = item.file_name().to_string_lossy().into_owned();
            if !item.file_type().map_err(|e| e.to_string())?.is_file() || !valid_extent_name(&name)
            {
                return Err("unknown sealed extent entry".into());
            }
            if name.ends_with(".data") || name.ends_with(".proof") {
                if files.len() >= MAX_EXTENTS {
                    return Err("sealed extent directory exceeds metadata file limit".into());
                }
                files.push((name, item.path()));
            }
        }
        files.sort_by(|a, b| a.0.cmp(&b.0));
        let names: HashSet<_> = files.iter().map(|(n, _)| n.clone()).collect();
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.seen.retain(|n| names.contains(n));
            state.live_extents.retain(|n, _| names.contains(n.as_ref()));
        }
        let mut complete = true;
        for (name, path) in files {
            if self
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .seen
                .contains(&name)
            {
                continue;
            }
            let Ok(file) = File::open(path) else { continue };
            if file.try_lock_shared().is_err() {
                complete = false;
                continue;
            }
            let mut header = [0; HEADER];
            if file.read_exact_at(&mut header, 0).is_err() || &header[..4] != b"GCX1" {
                continue;
            }
            let count = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
            if count == 0
                || count > self.capacity
                || count > BATCH_BYTES / META + 1
                || u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize
                    != self.config.page_size
            {
                continue;
            }
            let data = header[12] == 1;
            if header[12] > 1 || data != name.ends_with(".data") {
                continue;
            }
            let expected_size = (HEADER
                + count * META
                + if data {
                    count * self.config.page_size
                } else {
                    0
                }) as u64;
            if file.metadata().map_err(|e| e.to_string())?.len() != expected_size {
                continue;
            }
            // Charge staging before decoding an untrusted count-sized index.
            let mut decoded = Vec::new();
            let Some(_decode_charge) = self.budget.reserve(Kind::Inflight, count as u64 * 96)
            else {
                complete = false;
                continue;
            };
            for i in 0..count {
                let mut meta = [0; META];
                if file
                    .read_exact_at(&mut meta, (HEADER + i * META) as u64)
                    .is_err()
                {
                    break;
                }
                let Some((key, digest, visible)) = decode(&meta) else {
                    break;
                };
                decoded.push((key, digest, visible));
            }
            if decoded.len() != count {
                continue;
            }
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut indexed = true;
            for (i, (key, digest, visible)) in decoded.into_iter().enumerate() {
                if !state.entries.contains_key(&key) {
                    if !data {
                        continue;
                    }
                    if !Self::supersede(&mut state, key) {
                        continue;
                    }
                    if state.entries.len() >= self.capacity {
                        self.evict(&mut state, true);
                    }
                    let mut charge = self.budget.reserve(Kind::Metadata, ENTRY_CHARGE);
                    if charge.is_none() {
                        self.evict(&mut state, true);
                        charge = self.budget.reserve(Kind::Metadata, ENTRY_CHARGE);
                    }
                    let Some(charge) = charge else {
                        indexed = false;
                        continue;
                    };
                    state.entries.insert(
                        key,
                        Entry {
                            digest,
                            visible,
                            published: visible,
                            certificate: None,
                            ram: None,
                            disk: None,
                            referenced: false,
                            _charge: charge,
                        },
                    );
                    state
                        .latest
                        .insert((key.history, key.key.page_no), key.key.version);
                    state.clock.push_back(key);
                }
                let entry = state.entries.get_mut(&key).unwrap();
                if entry.digest != digest {
                    continue;
                }
                entry.visible = entry.visible.max(visible);
                entry.published = entry.published.max(visible);
                if data {
                    Self::set_location(
                        &mut state,
                        key,
                        Location {
                            name: Arc::from(name.as_str()),
                            offset: (HEADER + count * META + i * self.config.page_size) as u64,
                        },
                    );
                }
                if data {
                    state.unsealed.remove(&key);
                }
            }
            if indexed {
                state.seen.insert(name);
            } else {
                complete = false;
            }
        }
        self.state.lock().unwrap_or_else(|e| e.into_inner()).scanned = complete.then_some(modified);
        Ok(())
    }
}
fn encode(key: ScopedKey, digest: u32, visible: Option<u64>) -> [u8; META] {
    let mut m = [0; META];
    m[..32].copy_from_slice(&key.history);
    m[32..40].copy_from_slice(&key.key.version.to_le_bytes());
    m[40..48].copy_from_slice(&key.key.page_no.to_le_bytes());
    m[48..52].copy_from_slice(&digest.to_le_bytes());
    m[52..60].copy_from_slice(&visible.unwrap_or(u64::MAX).to_le_bytes());
    let crc = crc32c::crc32c(&m[..60]);
    m[60..].copy_from_slice(&crc.to_le_bytes());
    m
}
fn decode(m: &[u8; META]) -> Option<(ScopedKey, u32, Option<u64>)> {
    if crc32c::crc32c(&m[..60]) != u32::from_le_bytes(m[60..].try_into().ok()?) {
        return None;
    }
    let key = PageKey::new(
        u64::from_le_bytes(m[32..40].try_into().ok()?),
        u64::from_le_bytes(m[40..48].try_into().ok()?),
    )
    .ok()?;
    let visible = u64::from_le_bytes(m[52..60].try_into().ok()?);
    if visible != u64::MAX && visible < key.version {
        return None;
    }
    Some((
        ScopedKey {
            history: m[..32].try_into().ok()?,
            key,
        },
        u32::from_le_bytes(m[48..52].try_into().ok()?),
        (visible != u64::MAX).then_some(visible),
    ))
}
#[cfg(test)]
mod tests;

fn valid_extent_name(name: &str) -> bool {
    let Some((stem, suffix)) = name.rsplit_once('.') else {
        return false;
    };
    if !matches!(suffix, "part" | "data" | "proof") {
        return false;
    }
    let mut parts = stem.split('-');
    for len in [32, 8, 16] {
        let Some(part) = parts.next() else {
            return false;
        };
        if part.len() != len || !part.bytes().all(|c| c.is_ascii_hexdigit()) {
            return false;
        }
    }
    parts.next().is_none()
}
