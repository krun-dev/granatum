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

mod index;
use index::Candidates;

const META: usize = 88;
const HEADER: usize = 16;
const ENTRY_CHARGE: u64 = 512;
const MAX_FDS: usize = 64;
const MAX_EXTENTS: usize = 4096;
const MAX_PROOF_EXTENTS: usize = 512;
const MAX_DATA_EXTENTS: usize = MAX_EXTENTS - MAX_PROOF_EXTENTS;
const COMPACT_FILE_THRESHOLD: usize = 256;
const POOL_METADATA_BYTES: u64 = 4 * 1024 * 1024;
const NUM_SHARDS: usize = 16;

#[inline]
fn shard_index(history: &[u8; 32]) -> usize {
    (history[0] as usize) & (NUM_SHARDS - 1)
}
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
    digest: [u8; 16],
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
    digest: [u8; 16],
    data: Option<bytes::Bytes>,
    _charge: Charge,
}
#[derive(Debug, Default)]
struct Shard {
    entries: Candidates,
    clock: VecDeque<ScopedKey>,
    live_extents: HashMap<Arc<str>, usize>,
    loading: HashSet<ScopedKey>,
    unsealed: HashSet<ScopedKey>,
}

#[derive(Debug, Default)]
struct ShardSlot {
    state: Mutex<Shard>,
    loaded: Condvar,
}

#[derive(Debug, Default)]
struct DiskState {
    queue: VecDeque<Job>,
    queued: HashSet<ScopedKey>,
    busy: bool,
    fds: VecDeque<(Arc<str>, Arc<File>)>,
    seen: HashSet<String>,
    scanned: Option<std::time::SystemTime>,
    pressure: [u64; 4],
}

#[derive(Debug, Default)]
struct PrefetchState {
    queue: VecDeque<Box<dyn PrefetchWork>>,
    active: usize,
}

#[derive(Debug, Default)]
struct AtomicStats {
    compacted_extents: AtomicU64,
    superseded_pages: AtomicU64,
    ram_hits: AtomicU64,
    disk_hits: AtomicU64,
    misses: AtomicU64,
    disk_write_bytes: AtomicU64,
    pin_acquisitions: AtomicU64,
    admission_drops: AtomicU64,
}

#[derive(Debug)]
struct Pool {
    root: PathBuf,
    config: PageCacheConfig,
    capacity: usize,
    budget: Arc<NodeBudget>,
    _index_charge: Charge,
    shards: [ShardSlot; NUM_SHARDS],
    total_entries: AtomicUsize,
    disk: Mutex<DiskState>,
    disk_changed: Condvar,
    prefetch: Mutex<PrefetchState>,
    prefetch_changed: Condvar,
    stats: AtomicStats,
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
            self.0.prefetch_changed.notify_all();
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
            shards: std::array::from_fn(|_| ShardSlot::default()),
            total_entries: AtomicUsize::new(0),
            disk: Mutex::new(DiskState::default()),
            disk_changed: Condvar::new(),
            prefetch: Mutex::new(PrefetchState::default()),
            prefetch_changed: Condvar::new(),
            stats: AtomicStats::default(),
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
                        let mut pf = pool.prefetch.lock().unwrap_or_else(|e| e.into_inner());
                        if pf.queue.is_empty() && !pool.stopped.load(Ordering::Acquire) {
                            let (guard, _) = pool
                                .prefetch_changed
                                .wait_timeout(pf, Duration::from_millis(50))
                                .unwrap_or_else(|e| e.into_inner());
                            pf = guard;
                        }
                        if pool.stopped.load(Ordering::Acquire) {
                            break;
                        }
                        let task = pf.queue.pop_front();
                        if task.is_some() {
                            pf.active += 1;
                        }
                        task
                    };
                    if let Some(task) = task {
                        let _ =
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| task.run()));
                        let mut pf = pool.prefetch.lock().unwrap_or_else(|e| e.into_inner());
                        pf.active -= 1;
                        pool.prefetch_changed.notify_all();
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
        let mut pf = self
            .pool
            .0
            .prefetch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if pf.queue.len() >= 8 {
            return false;
        }
        pf.queue.push_back(task);
        self.pool.0.prefetch_changed.notify_one();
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
        let preferred = shard_index(&self.history);
        loop {
            if let Some(charge) = pool.budget.reserve(Kind::Metadata, bytes) {
                return Some(charge);
            }
            let count = bytes.div_ceil(ENTRY_CHARGE).max(1) as usize;
            let mut evicted = 0usize;
            for offset in 0..NUM_SHARDS {
                if evicted >= count {
                    break;
                }
                let idx = (preferred + offset) & (NUM_SHARDS - 1);
                let mut shard = pool.shards[idx]
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                while evicted < count && pool.evict_shard(&mut shard, true) {
                    evicted += 1;
                }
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

    #[inline]
    fn shard_idx(&self) -> usize {
        shard_index(&self.history)
    }
    #[inline]
    fn shard(&self) -> &ShardSlot {
        &self.pool.0.shards[self.shard_idx()]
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
        let used = pool.budget.used();
        CacheStats {
            compacted_extents: pool.stats.compacted_extents.load(Ordering::Relaxed),
            superseded_pages: pool.stats.superseded_pages.load(Ordering::Relaxed),
            ram_hits: pool.stats.ram_hits.load(Ordering::Relaxed),
            disk_hits: pool.stats.disk_hits.load(Ordering::Relaxed),
            misses: pool.stats.misses.load(Ordering::Relaxed),
            disk_write_bytes: pool.stats.disk_write_bytes.load(Ordering::Relaxed),
            pin_acquisitions: pool.stats.pin_acquisitions.load(Ordering::Relaxed),
            admission_drops: pool.stats.admission_drops.load(Ordering::Relaxed),
            ram_pages: (used[0] / self.page_size() as u64) as usize,
            ram_capacity: (pool.budget.limits.ram / self.page_size() as u64) as usize,
            metadata_bytes: used[1],
            inflight_bytes: used[2],
            pinned_bytes: pool.pins.load(Ordering::Relaxed),
        }
    }
    pub fn usage(&self) -> Result<CacheUsage, String> {
        let pool = &self.pool.0;
        let count = {
            let shard = self.shard().state.lock().unwrap_or_else(|e| e.into_inner());
            shard
                .entries
                .keys()
                .filter(|k| k.history == self.history)
                .count()
        };
        Ok(CacheUsage {
            pages: count,
            resident_bytes: pool.budget.used()[0],
            file_bytes: pool.disk_usage()?,
            max_pages: pool.capacity,
            max_bytes: pool.budget.limits.disk,
        })
    }
    pub fn contains(&self, key: PageKey) -> bool {
        self.shard()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .contains_key(&self.scoped(key))
    }
    /// Bind cached candidates only after acquiring the authoritative head.
    pub(crate) fn begin_view(&self, head: u64, pages: u32) {
        let mut shard = self.shard().state.lock().unwrap_or_else(|e| e.into_inner());
        let cut = Arc::new(AtomicU64::new(head));
        for (key, entry) in shard.entries.iter_mut() {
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
    #[cfg(test)]
    pub(crate) fn advance_view(
        &self,
        previous: u64,
        head: u64,
        pages: u32,
        changed: impl IntoIterator<Item = u32>,
    ) {
        let mut shard = self.shard().state.lock().unwrap_or_else(|e| e.into_inner());
        self.advance_view_locked(&mut shard, previous, head, pages, changed);
    }
    fn advance_view_locked(
        &self,
        shard: &mut Shard,
        previous: u64,
        head: u64,
        pages: u32,
        changed: impl IntoIterator<Item = u32>,
    ) {
        let mut current = self.current.lock().unwrap_or_else(|e| e.into_inner());
        if current.0.load(Ordering::Relaxed) != previous || head <= previous {
            // A gap provides no unchanged-page proof. Old certificates keep
            // their old, fixed cut; only known new commit pages join this one.
            *current = (Arc::new(AtomicU64::new(head)), pages);
        }
        if pages < current.1 {
            for (key, entry) in shard.entries.iter_mut() {
                if key.history == self.history && key.key.page_no > u64::from(pages) {
                    entry.visible = entry.through();
                    entry.certificate = None;
                }
            }
        }
        for number in changed {
            let Some((version, entry)) = shard.entries.current_mut(self.history, u64::from(number))
            else {
                continue;
            };
            if version == head && number <= pages {
                entry.certificate = Some(current.0.clone());
            } else {
                self.pool.0.remove_from_shard(
                    shard,
                    ScopedKey {
                        history: self.history,
                        key: PageKey {
                            version,
                            page_no: u64::from(number),
                        },
                    },
                );
            }
        }
        current.0.store(head, Ordering::Relaxed);
        current.1 = pages;
    }
    /// Batch-admit all final committed pages and advance the view certificate
    /// under a single shard lock acquisition, eliminating per-page lock contention.
    pub(crate) fn admit_committed_and_advance_view(
        &self,
        previous: u64,
        head: u64,
        pages: u32,
        admitted: &[(u32, &[u8], [u8; 16])],
        all_changed: &[u32],
    ) {
        let pool = &self.pool.0;
        let idx = self.shard_idx();
        let mut pending_jobs = Vec::new();
        {
            let mut shard = pool.shards[idx]
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for &(page_no, page_bytes, checksum) in admitted {
                let key = PageKey {
                    version: head,
                    page_no: u64::from(page_no),
                };
                if let Ok((_, Some(job))) =
                    self.install_in_shard(idx, &mut shard, key, page_bytes, Some(checksum))
                {
                    pending_jobs.push(job);
                }
            }
            self.advance_view_locked(
                &mut shard,
                previous,
                head,
                pages,
                all_changed.iter().copied(),
            );
        }
        if !pending_jobs.is_empty() {
            pool.enqueue_disk_jobs(pending_jobs);
        }
    }
    pub fn known_at(&self, view: u64, page_no: u64) -> Option<(PageKey, [u8; 16])> {
        let shard = self.shard().state.lock().unwrap_or_else(|e| e.into_inner());
        let (version, entry) = shard.entries.current(self.history, page_no)?;
        if version > view {
            return None;
        }
        let key = PageKey { version, page_no };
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
        let scoped = self.scoped(key);
        let pool = &self.pool.0;
        let maybe_job = {
            let mut shard = self.shard().state.lock().unwrap_or_else(|e| e.into_inner());
            self.confirm_visible_in_shard(&mut shard, scoped, view)
        };
        if let Some(job) = maybe_job {
            pool.enqueue_disk_job(job);
        }
        Ok(())
    }
    fn confirm_visible_in_shard(
        &self,
        shard: &mut Shard,
        key: ScopedKey,
        view: u64,
    ) -> Option<Job> {
        let entry = shard.entries.get_mut(&key)?;
        let current = self.current.lock().unwrap_or_else(|e| e.into_inner());
        if current.0.load(Ordering::Relaxed) == view && key.key.page_no <= u64::from(current.1) {
            entry.certificate = Some(current.0.clone());
        }
        drop(current);
        if entry.through().is_some_and(|v| v >= view) && entry.visible.is_some() {
            return None;
        }
        entry.visible = Some(view);
        let digest = entry.digest;
        let charge = self.pool.0.budget.reserve(Kind::Inflight, META as u64)?;
        Some(Job {
            key,
            digest,
            data: None,
            _charge: charge,
        })
    }
    pub fn pin(&self, key: PageKey) -> Option<PinnedPage> {
        let pool = &self.pool.0;
        let mut shard = self.shard().state.lock().unwrap_or_else(|e| e.into_inner());
        let entry = shard.entries.get_mut(&self.scoped(key))?;
        let page = entry.ram.clone()?;
        entry.referenced = true;
        if page.pins.fetch_add(1, Ordering::Relaxed) == 0 {
            pool.pins
                .fetch_add(page.data.len() as u64, Ordering::Relaxed);
        }
        pool.stats.pin_acquisitions.fetch_add(1, Ordering::Relaxed);
        Some(PinnedPage {
            page,
            pins: pool.pins.clone(),
        })
    }
    /// Combined visibility confirmation + page read under a single shard lock,
    /// copying page bytes outside all locks on a RAM hit.
    pub(crate) fn read_into_visible<F>(
        &self,
        key: PageKey,
        view: Option<u64>,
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
        if let Some(cut) = view {
            if cut < key.version {
                return Err("page version is after read view".into());
            }
        }
        let scoped = self.scoped(key);
        let pool = &self.pool.0;
        let (ram_hit, maybe_job) = {
            let mut shard = self.shard().state.lock().unwrap_or_else(|e| e.into_inner());
            let job = view.and_then(|cut| self.confirm_visible_in_shard(&mut shard, scoped, cut));
            let ram = shard.entries.get_mut(&scoped).and_then(|entry| {
                entry.referenced = true;
                entry.ram.clone()
            });
            (ram, job)
        };
        if let Some(job) = maybe_job {
            pool.enqueue_disk_job(job);
        }
        if let Some(page) = ram_hit {
            out.copy_from_slice(&page.data[start..start + out.len()]);
            pool.stats.ram_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(true);
        }
        let (data, hit) = self.read_through(key, loader)?;
        out.copy_from_slice(&data[start..start + out.len()]);
        Ok(hit)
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
        self.read_into_visible(key, None, start, out, loader)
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
    #[cfg(test)]
    pub(crate) fn admit_committed(
        &self,
        key: PageKey,
        page: &[u8],
        checksum: [u8; 16],
    ) -> Result<bool, String> {
        debug_assert_eq!(crate::model::objects::checksum(page), checksum);
        self.install(key, page, Some(checksum))
    }
    fn install(
        &self,
        key: PageKey,
        page: &[u8],
        committed_digest: Option<[u8; 16]>,
    ) -> Result<bool, String> {
        let pool = &self.pool.0;
        let idx = self.shard_idx();
        let (admitted, maybe_job) = {
            let mut shard = pool.shards[idx]
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            self.install_in_shard(idx, &mut shard, key, page, committed_digest)?
        };
        if let Some(job) = maybe_job {
            pool.enqueue_disk_job(job);
        }
        Ok(admitted)
    }
    fn install_in_shard(
        &self,
        shard_idx: usize,
        shard: &mut Shard,
        key: PageKey,
        page: &[u8],
        committed_digest: Option<[u8; 16]>,
    ) -> Result<(bool, Option<Job>), String> {
        if key.page_no == 0 || page.len() != self.page_size() {
            return Err("invalid immutable cache page".into());
        }
        let digest = committed_digest.unwrap_or_else(|| crate::model::objects::checksum(page));
        let committed_view = committed_digest.map(|_| key.version);
        let key = self.scoped(key);
        let pool = &self.pool.0;
        let (previous, visible) = match shard.entries.current_mut(key.history, key.key.page_no) {
            Some((version, entry)) if version == key.key.version => {
                if entry.digest != digest {
                    return Err("immutable PageKey has different content".into());
                }
                entry.referenced = true;
                entry.visible = entry.visible.max(committed_view);
                if entry.ram.is_some() || entry.disk.is_some() {
                    return Ok((true, None));
                }
                (Some(version), entry.visible)
            }
            Some((version, _)) if version > key.key.version => return Ok((false, None)),
            Some((version, _)) => (Some(version), committed_view),
            None => (None, committed_view),
        };
        let old = previous.and_then(|version| {
            if version < key.key.version {
                pool.stats.superseded_pages.fetch_add(1, Ordering::Relaxed);
            }
            pool.detach_from_shard(
                shard,
                ScopedKey {
                    history: key.history,
                    key: PageKey { version, ..key.key },
                },
            )
        });
        let (mut meta, mut resident) = old.map_or((None, None), |entry| {
            (
                Some(entry._charge),
                entry
                    .ram
                    .and_then(|mut page| Arc::get_mut(&mut page).is_some().then_some(page)),
            )
        });
        if pool.total_entries.load(Ordering::Relaxed) >= pool.capacity
            && !pool.evict_shard(shard, true)
        {
            pool.evict_other_shards_unlocked(shard_idx, true);
        }
        if meta.is_none() {
            meta = pool.budget.reserve(Kind::Metadata, ENTRY_CHARGE);
        }
        if meta.is_none() {
            if !pool.evict_shard(shard, true) {
                pool.evict_other_shards_unlocked(shard_idx, true);
            }
            meta = pool.budget.reserve(Kind::Metadata, ENTRY_CHARGE);
        }
        let Some(meta) = meta else {
            pool.stats.admission_drops.fetch_add(1, Ordering::Relaxed);
            return Ok((false, None));
        };
        let mut ram = if resident.is_none() {
            pool.budget.reserve(Kind::Ram, page.len() as u64)
        } else {
            None
        };
        if resident.is_none() && ram.is_none() && pool.budget.limits.ram != 0 {
            if !pool.evict_shard(shard, false) {
                pool.evict_other_shards_unlocked(shard_idx, false);
            }
            ram = pool.budget.reserve(Kind::Ram, page.len() as u64);
        }
        let queue = pool
            .budget
            .reserve(Kind::Inflight, (page.len() + META) as u64);
        if resident.is_none() && ram.is_none() && queue.is_none() {
            pool.stats.admission_drops.fetch_add(1, Ordering::Relaxed);
            return Ok((false, None));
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
        shard.entries.insert(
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
        pool.total_entries.fetch_add(1, Ordering::Relaxed);
        shard.clock.push_back(key);
        shard.unsealed.insert(key);
        let job = queue.map(|charge| Job {
            key,
            digest,
            data: Some(data),
            _charge: charge,
        });
        Ok((true, job))
    }
    pub fn read_through<F>(&self, key: PageKey, loader: F) -> Result<(Vec<u8>, bool), String>
    where
        F: FnOnce(PageKey) -> Result<Vec<u8>, String>,
    {
        let scoped = self.scoped(key);
        let pool = &self.pool.0;
        let slot = self.shard();
        loop {
            let mut shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = shard.entries.get_mut(&scoped) {
                entry.referenced = true;
                if let Some(page) = entry.ram.clone() {
                    drop(shard);
                    pool.stats.ram_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok((page.data.to_vec(), true));
                }
                if let Some(location) = entry.disk.clone() {
                    let digest = entry.digest;
                    drop(shard);
                    if let Ok(data) = pool.read_disk(&location, digest) {
                        pool.stats.disk_hits.fetch_add(1, Ordering::Relaxed);
                        if let Some(charge) = pool.budget.reserve(Kind::Ram, data.len() as u64) {
                            let bytes = bytes::Bytes::copy_from_slice(&data);
                            let mut shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                            if let Some(entry) = shard.entries.get_mut(&scoped) {
                                entry.ram = Some(Arc::new(MemoryPage {
                                    data: bytes,
                                    _charge: charge,
                                    pins: AtomicUsize::new(0),
                                }));
                            }
                        }
                        return Ok((data, true));
                    }
                    shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                    pool.remove_from_shard(&mut shard, scoped);
                }
            }
            if shard.loading.contains(&scoped) {
                drop(slot.loaded.wait(shard).unwrap_or_else(|e| e.into_inner()));
                continue;
            }
            shard.loading.insert(scoped);
            pool.stats.misses.fetch_add(1, Ordering::Relaxed);
            break;
        }
        struct Loading<'a>(&'a ShardSlot, ScopedKey);
        impl Drop for Loading<'_> {
            fn drop(&mut self) {
                self.0
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .loading
                    .remove(&self.1);
                self.0.loaded.notify_all();
            }
        }
        let _loading = Loading(slot, scoped);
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
        {
            let mut pf = pool.prefetch.lock().unwrap_or_else(|e| e.into_inner());
            while !pf.queue.is_empty() || pf.active > 0 {
                pf = pool
                    .prefetch_changed
                    .wait(pf)
                    .unwrap_or_else(|e| e.into_inner());
            }
        }
        let until = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            pool.queue_certificates(self.history);
            pool.flush()?;
            let disk_pending = {
                let disk = pool.disk.lock().unwrap_or_else(|e| e.into_inner());
                disk.busy || !disk.queue.is_empty()
            };
            let shard_pending = if disk_pending {
                true
            } else {
                pool.shards.iter().any(|slot| {
                    let shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                    let pending = shard.entries.iter().any(|(key, entry)| {
                        (entry.ram.is_some() && entry.disk.is_none())
                            || (key.history == self.history
                                && entry.disk.is_some()
                                && entry.certificate.is_some()
                                && entry.published < entry.through())
                    });
                    pending
                })
            };
            if !shard_pending {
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
        let pool = &self.pool.0;
        for slot in &pool.shards {
            let mut shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            let removed = shard.entries.len();
            shard.entries.clear();
            shard.unsealed.clear();
            shard.live_extents.clear();
            shard.clock.clear();
            if removed > 0 {
                pool.total_entries.fetch_sub(removed, Ordering::Relaxed);
            }
        }
        {
            let mut disk = pool.disk.lock().unwrap_or_else(|e| e.into_inner());
            disk.fds.clear();
            disk.seen.clear();
        }
        pool.budget.with_disk_lock(|root| {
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
    fn enqueue_disk_job(&self, job: Job) {
        let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
        if disk.queued.insert(job.key) {
            disk.queue.push_back(job);
        }
    }
    fn enqueue_disk_jobs(&self, jobs: Vec<Job>) {
        let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
        for job in jobs {
            if disk.queued.insert(job.key) {
                disk.queue.push_back(job);
            }
        }
    }
    fn aggregate_live_extents(&self) -> HashMap<Arc<str>, usize> {
        let mut live = HashMap::<Arc<str>, usize>::new();
        for slot in &self.shards {
            let shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            for (name, &count) in &shard.live_extents {
                *live.entry(name.clone()).or_default() += count;
            }
        }
        live
    }
    fn reclaim_directories(&self) {
        let directories = self.directories.lock().unwrap_or_else(|e| e.into_inner());
        for directory in directories.iter().filter_map(Weak::upgrade) {
            directory.reclaim();
        }
    }
    fn reclaim_pressure(&self) {
        let pressure = self.budget.pressure();
        let previous = {
            let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
            let prev = disk.pressure;
            if prev == pressure {
                return;
            }
            disk.pressure = pressure;
            if prev[3] != pressure[3] {
                disk.fds.clear();
            }
            prev
        };
        let metadata = previous[Kind::Metadata as usize] != pressure[Kind::Metadata as usize];
        if metadata {
            self.reclaim_directories();
        }
        // Reclaim the resource requested by another process. RAM or in-flight
        // pressure must not discard a usable sealed-extent index: pinned RAM
        // cannot be reclaimed, but the page remains readable from shared L2.
        if metadata || previous[Kind::Ram as usize] != pressure[Kind::Ram as usize] {
            let mut evicted = 0usize;
            for slot in &self.shards {
                if evicted >= 16 {
                    break;
                }
                let mut shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                while evicted < 16 && self.evict_shard(&mut shard, metadata) {
                    evicted += 1;
                }
            }
        }
        // Keep reusable local credits until another owner requests them.
        // Returning them every worker tick forces filesystem refills on the
        // commit path even when this is the only Compute on the node.
        let _ = self.budget.reclaim_idle_credits();
    }
    // One indexed candidate per history/page. Historical readers keep their
    // pinned Arc or reconstruct the exact retained version on a miss; obsolete
    // commit versions must not evict the unchanged current working set.
    fn unindex_location(shard: &mut Shard, location: &Location) {
        if let Some(count) = shard.live_extents.get_mut(&location.name) {
            *count -= 1;
            if *count == 0 {
                shard.live_extents.remove(&location.name);
            }
        }
    }
    fn set_location(shard: &mut Shard, key: ScopedKey, location: Location) {
        let Some(entry) = shard.entries.get_mut(&key) else {
            return;
        };
        let old = entry.disk.replace(location.clone());
        if let Some(old) = old {
            Self::unindex_location(shard, &old);
        }
        *shard.live_extents.entry(location.name).or_default() += 1;
    }
    // Materialize proof metadata at explicit drain / Runtime close, never by
    // scanning the entire working set on every commit or idle worker tick.
    fn queue_certificates(&self, history: [u8; 32]) {
        let idx = shard_index(&history);
        let jobs = {
            let shard = self.shards[idx]
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut jobs = Vec::new();
            for (key, entry) in shard.entries.iter() {
                if key.history != history
                    || entry.disk.is_none()
                    || entry.certificate.is_none()
                    || entry.published >= entry.through()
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
            jobs
        };
        if !jobs.is_empty() {
            self.enqueue_disk_jobs(jobs);
        }
    }
    fn supersede_in_shard(&self, shard: &mut Shard, key: ScopedKey) -> bool {
        let Some(version) = shard.entries.version(key) else {
            return true;
        };
        if version > key.key.version {
            return false;
        }
        if version < key.key.version {
            self.remove_from_shard(
                shard,
                ScopedKey {
                    history: key.history,
                    key: PageKey {
                        version,
                        page_no: key.key.page_no,
                    },
                },
            );
            self.stats.superseded_pages.fetch_add(1, Ordering::Relaxed);
        }
        true
    }
    fn remove_from_shard(&self, shard: &mut Shard, key: ScopedKey) {
        drop(self.detach_from_shard(shard, key));
    }
    fn detach_from_shard(&self, shard: &mut Shard, key: ScopedKey) -> Option<Entry> {
        shard.unsealed.remove(&key);
        let entry = shard.entries.remove(&key)?;
        self.total_entries.fetch_sub(1, Ordering::Relaxed);
        if let Some(location) = &entry.disk {
            Self::unindex_location(shard, location);
        }
        // Leave cheap CLOCK tombstones, compacting only amortized. Filtering
        // the whole directory on every commit would make writes O(cache size).
        if shard.clock.len() > shard.entries.len().saturating_mul(2).max(1024) {
            shard.clock.clear();
            shard.clock.extend(shard.entries.keys());
        }
        Some(entry)
    }
    fn evict_shard(&self, shard: &mut Shard, metadata: bool) -> bool {
        for _ in 0..shard.clock.len().saturating_mul(2) {
            let Some(key) = shard.clock.pop_front() else {
                return false;
            };
            let Some(entry) = shard.entries.get_mut(&key) else {
                continue;
            };
            if entry.referenced {
                entry.referenced = false;
                shard.clock.push_back(key);
                continue;
            }
            if metadata {
                shard.unsealed.remove(&key);
                if let Some(entry) = shard.entries.remove(&key) {
                    self.total_entries.fetch_sub(1, Ordering::Relaxed);
                    if let Some(location) = &entry.disk {
                        Self::unindex_location(shard, location);
                    }
                }
                return true;
            }
            let released = entry.ram.take().is_some();
            shard.unsealed.remove(&key);
            shard.clock.push_back(key);
            if released {
                return true;
            }
        }
        false
    }
    /// Non-blocking steal from other shards (via try_lock) so we never form
    /// lock cycles while the caller holds its own shard lock.
    fn evict_other_shards_unlocked(&self, exclude: usize, metadata: bool) {
        for offset in 1..NUM_SHARDS {
            let idx = (exclude + offset) & (NUM_SHARDS - 1);
            if let Ok(mut shard) = self.shards[idx].state.try_lock() {
                if self.evict_shard(&mut shard, metadata) {
                    return;
                }
            }
        }
    }
    fn read_disk(&self, location: &Location, digest: [u8; 16]) -> Result<Vec<u8>, String> {
        let file = {
            let disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
            disk.fds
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
                let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
                while disk.fds.len() >= MAX_FDS {
                    disk.fds.pop_front();
                }
                disk.fds.push_back((location.name.clone(), f.clone()));
                f
            }
        };
        let mut bytes = vec![0; self.config.page_size];
        file.read_exact_at(&mut bytes, location.offset)
            .map_err(|e| e.to_string())?;
        if crate::model::objects::checksum(&bytes) != digest {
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
            let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
            if disk.busy {
                return Ok(());
            }
            disk.busy = true;
        }
        let result = self
            .budget
            .with_disk_lock(|root| self.compact_extents_locked(root, 0));
        let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
        disk.busy = false;
        self.disk_changed.notify_all();
        result
    }
    fn compact_extents_locked(&self, root: &Path, incoming: u64) -> Result<(), String> {
        let seen = {
            let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
            // Only idle descriptors are dropped; readers retain their Arc/lock.
            disk.fds.clear();
            disk.seen.clone()
        };
        let live = self.aggregate_live_extents();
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
        for slot in &self.shards {
            let shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            for (key, entry) in shard.entries.iter() {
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
            if crate::model::objects::checksum(&page) != digest {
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
        for (_, path) in selected.values() {
            fs::remove_file(path).map_err(|e| e.to_string())?;
        }
        let result = self.write_extents(root, &jobs, &visible);
        let mut written_bytes = 0u64;
        for (i, job) in jobs.iter().enumerate() {
            let idx = shard_index(&job.key.history);
            let mut shard = self.shards[idx]
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(entry) = shard.entries.get_mut(&job.key) else {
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
                    Self::set_location(&mut shard, job.key, locations[i].clone().unwrap());
                    written_bytes += (self.config.page_size + META) as u64;
                }
                Err(_) => {
                    entry.disk = None;
                    entry.published = None;
                    shard.unsealed.insert(job.key);
                }
            }
        }
        if written_bytes > 0 {
            self.stats
                .disk_write_bytes
                .fetch_add(written_bytes, Ordering::Relaxed);
        }
        for slot in &self.shards {
            let mut shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            for name in selected.keys() {
                shard.live_extents.remove(name.as_str());
            }
        }
        {
            let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
            for name in selected.keys() {
                disk.seen.remove(name);
            }
        }
        self.stats
            .compacted_extents
            .fetch_add(selected.len() as u64, Ordering::Relaxed);
        result.map(|_| ())
    }
    fn flush(&self) -> Result<(), String> {
        self.flush_mode(true)
    }
    fn flush_mode(&self, all: bool) -> Result<(), String> {
        loop {
            let raw_jobs = {
                let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
                while disk.busy {
                    disk = self
                        .disk_changed
                        .wait(disk)
                        .unwrap_or_else(|e| e.into_inner());
                }
                if disk.queue.is_empty() {
                    drop(disk);
                    // Catch up RAM-only pages after transient queue saturation.
                    let mut catchup = Vec::new();
                    'outer: for slot in &self.shards {
                        let shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                        for &key in &shard.unsealed {
                            let Some(entry) = shard.entries.get(&key) else {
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
                                break 'outer;
                            };
                            catchup.push(Job {
                                key,
                                digest: entry.digest,
                                data: Some(page.data.clone()),
                                _charge: charge,
                            });
                        }
                    }
                    let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
                    while disk.busy {
                        disk = self
                            .disk_changed
                            .wait(disk)
                            .unwrap_or_else(|e| e.into_inner());
                    }
                    for job in catchup {
                        if disk.queued.insert(job.key) {
                            disk.queue.push_back(job);
                        }
                    }
                    if disk.queue.is_empty() {
                        return Ok(());
                    }
                    disk.busy = true;
                    let mut popped = Vec::new();
                    let mut bytes = 0;
                    while bytes < BATCH_BYTES {
                        let Some(job) = disk.queue.pop_front() else {
                            break;
                        };
                        disk.queued.remove(&job.key);
                        bytes += job.data.as_ref().map_or(META, |p| p.len() + META);
                        popped.push(job);
                    }
                    disk.fds.clear();
                    popped
                } else {
                    disk.busy = true;
                    let mut popped = Vec::new();
                    let mut bytes = 0;
                    while bytes < BATCH_BYTES {
                        let Some(job) = disk.queue.pop_front() else {
                            break;
                        };
                        disk.queued.remove(&job.key);
                        bytes += job.data.as_ref().map_or(META, |p| p.len() + META);
                        popped.push(job);
                    }
                    disk.fds.clear();
                    popped
                }
            };
            let mut jobs = Vec::with_capacity(raw_jobs.len());
            let mut visible = Vec::with_capacity(raw_jobs.len());
            for job in raw_jobs {
                let idx = shard_index(&job.key.history);
                let shard = self.shards[idx]
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(entry) = shard.entries.get(&job.key) {
                    visible.push(entry.through());
                    jobs.push(job);
                }
            }
            if jobs.is_empty() {
                let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
                disk.busy = false;
                self.disk_changed.notify_all();
                continue;
            }
            let result = self.publish(&jobs, &visible);
            if let Ok(locations) = &result {
                let mut written_bytes = 0u64;
                for ((job, location), through) in jobs.iter().zip(locations).zip(&visible) {
                    let idx = shard_index(&job.key.history);
                    let mut shard = self.shards[idx]
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if let Some(entry) = shard.entries.get_mut(&job.key) {
                        entry.published = entry.published.max(*through);
                    }
                    if let Some(location) = location {
                        shard.unsealed.remove(&job.key);
                        Self::set_location(&mut shard, job.key, location.clone());
                        written_bytes += (self.config.page_size + META) as u64;
                    } else {
                        written_bytes += META as u64;
                    }
                }
                if written_bytes > 0 {
                    self.stats
                        .disk_write_bytes
                        .fetch_add(written_bytes, Ordering::Relaxed);
                }
            } else {
                self.stats
                    .admission_drops
                    .fetch_add(jobs.len() as u64, Ordering::Relaxed);
            }
            {
                let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
                disk.busy = false;
                self.disk_changed.notify_all();
            }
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
            let live = self.aggregate_live_extents();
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
                for slot in &self.shards {
                    slot.state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .live_extents
                        .remove(name.as_str());
                }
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
            self.disk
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
        if self.disk.lock().unwrap_or_else(|e| e.into_inner()).scanned == Some(modified) {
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
            let mut disk = self.disk.lock().unwrap_or_else(|e| e.into_inner());
            disk.seen.retain(|n| names.contains(n));
        }
        for slot in &self.shards {
            let mut shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            shard.live_extents.retain(|n, _| names.contains(n.as_ref()));
        }
        let mut complete = true;
        for (name, path) in files {
            if self
                .disk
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
            let mut indexed = true;
            let name_arc: Arc<str> = Arc::from(name.as_str());
            for (i, (key, digest, visible)) in decoded.into_iter().enumerate() {
                let idx = shard_index(&key.history);
                let mut shard = self.shards[idx]
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if !shard.entries.contains_key(&key) {
                    if !data {
                        continue;
                    }
                    if !self.supersede_in_shard(&mut shard, key) {
                        continue;
                    }
                    if self.total_entries.load(Ordering::Relaxed) >= self.capacity
                        && !self.evict_shard(&mut shard, true)
                    {
                        self.evict_other_shards_unlocked(idx, true);
                    }
                    let mut charge = self.budget.reserve(Kind::Metadata, ENTRY_CHARGE);
                    if charge.is_none() {
                        if !self.evict_shard(&mut shard, true) {
                            self.evict_other_shards_unlocked(idx, true);
                        }
                        charge = self.budget.reserve(Kind::Metadata, ENTRY_CHARGE);
                    }
                    let Some(charge) = charge else {
                        indexed = false;
                        continue;
                    };
                    shard.entries.insert(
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
                    self.total_entries.fetch_add(1, Ordering::Relaxed);
                    shard.clock.push_back(key);
                }
                let entry = shard.entries.get_mut(&key).unwrap();
                if entry.digest != digest {
                    continue;
                }
                entry.visible = entry.visible.max(visible);
                entry.published = entry.published.max(visible);
                if data {
                    Self::set_location(
                        &mut shard,
                        key,
                        Location {
                            name: name_arc.clone(),
                            offset: (HEADER + count * META + i * self.config.page_size) as u64,
                        },
                    );
                    shard.unsealed.remove(&key);
                }
            }
            if indexed {
                self.disk
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .seen
                    .insert(name);
            } else {
                complete = false;
            }
        }
        self.disk.lock().unwrap_or_else(|e| e.into_inner()).scanned = complete.then_some(modified);
        Ok(())
    }
}
fn encode(key: ScopedKey, digest: [u8; 16], visible: Option<u64>) -> [u8; META] {
    let mut m = [0; META];
    m[..32].copy_from_slice(&key.history);
    m[32..40].copy_from_slice(&key.key.version.to_le_bytes());
    m[40..48].copy_from_slice(&key.key.page_no.to_le_bytes());
    m[48..64].copy_from_slice(&digest);
    m[64..72].copy_from_slice(&visible.unwrap_or(u64::MAX).to_le_bytes());
    let crc = crate::model::objects::checksum(&m[..72]);
    m[72..].copy_from_slice(&crc);
    m
}
fn decode(m: &[u8; META]) -> Option<(ScopedKey, [u8; 16], Option<u64>)> {
    let stored: Option<[u8; 16]> = m[72..88].try_into().ok();
    if crate::model::objects::checksum(&m[..72]) != stored? {
        return None;
    }
    let key = PageKey::new(
        u64::from_le_bytes(m[32..40].try_into().ok()?),
        u64::from_le_bytes(m[40..48].try_into().ok()?),
    )
    .ok()?;
    let visible = u64::from_le_bytes(m[64..72].try_into().ok()?);
    if visible != u64::MAX && visible < key.version {
        return None;
    }
    Some((
        ScopedKey {
            history: m[..32].try_into().ok()?,
            key,
        },
        m[48..64].try_into().ok()?,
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
