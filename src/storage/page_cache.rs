//! Node-shared, in-memory immutable page cache.
use super::node_budget::{Charge, Kind, Limits, NodeBudget};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::Duration;

use std::collections::hash_map;

#[derive(Debug, Default)]
struct Candidates(HashMap<([u8; 32], u64), (u64, Entry)>);

impl Candidates {
    fn current(&self, history: [u8; 32], page: u64) -> Option<(u64, &Entry)> {
        self.0.get(&(history, page)).map(|(v, e)| (*v, e))
    }
    fn current_mut(&mut self, history: [u8; 32], page: u64) -> Option<(u64, &mut Entry)> {
        self.0.get_mut(&(history, page)).map(|(v, e)| (*v, e))
    }
    fn get(&self, key: &ScopedKey) -> Option<&Entry> {
        self.current(key.history, key.key.page_no)
            .filter(|(v, _)| *v == key.key.version)
            .map(|(_, e)| e)
    }
    fn get_mut(&mut self, key: &ScopedKey) -> Option<&mut Entry> {
        self.current_mut(key.history, key.key.page_no)
            .filter(|(v, _)| *v == key.key.version)
            .map(|(_, e)| e)
    }
    fn contains_key(&self, key: &ScopedKey) -> bool {
        self.get(key).is_some()
    }
    fn insert(&mut self, key: ScopedKey, entry: Entry) {
        let previous = self
            .0
            .insert((key.history, key.key.page_no), (key.key.version, entry));
        debug_assert!(
            previous.is_none(),
            "candidate must be detached before replacement"
        );
    }
    fn remove(&mut self, key: &ScopedKey) -> Option<Entry> {
        match self.0.entry((key.history, key.key.page_no)) {
            hash_map::Entry::Occupied(slot) if slot.get().0 == key.key.version => {
                Some(slot.remove().1)
            }
            _ => None,
        }
    }
    fn iter(&self) -> impl Iterator<Item = (ScopedKey, &Entry)> {
        self.0
            .iter()
            .map(|(&(history, page_no), (version, entry))| {
                (
                    ScopedKey {
                        history,
                        key: PageKey {
                            version: *version,
                            page_no,
                        },
                    },
                    entry,
                )
            })
    }
    fn iter_mut(&mut self) -> impl Iterator<Item = (ScopedKey, &mut Entry)> {
        self.0
            .iter_mut()
            .map(|(&(history, page_no), (version, entry))| {
                (
                    ScopedKey {
                        history,
                        key: PageKey {
                            version: *version,
                            page_no,
                        },
                    },
                    entry,
                )
            })
    }
    fn keys(&self) -> impl Iterator<Item = ScopedKey> + '_ {
        self.iter().map(|(key, _)| key)
    }
}

const ENTRY_CHARGE: u64 = 512;
const POOL_METADATA_BYTES: u64 = 4 * 1024 * 1024;
const NUM_SHARDS: usize = 16;

#[inline]
fn shard_index(history: &[u8; 32], page_no: u64) -> usize {
    ((history[0] as u64 ^ page_no) as usize) & (NUM_SHARDS - 1)
}
pub(crate) trait PrefetchWork: std::fmt::Debug + Send {
    fn run(self: Box<Self>);
}

pub(crate) trait MetadataReclaimer: std::fmt::Debug + Send + Sync {
    fn reclaim(&self);
}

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
#[derive(Debug)]
struct Entry {
    digest: [u8; 16],
    visible: Option<u64>,
    certificate: Option<Arc<AtomicU64>>,
    ram: Option<Arc<MemoryPage>>,
    last_used: u64,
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
#[derive(Debug, Default)]
struct Shard {
    entries: Candidates,
    loading: HashSet<ScopedKey>,
}

#[derive(Debug, Default)]
struct ShardSlot {
    state: Mutex<Shard>,
    loaded: Condvar,
}

#[derive(Debug, Default)]
struct PrefetchState {
    queue: VecDeque<Box<dyn PrefetchWork>>,
    active: usize,
}

#[derive(Debug, Default)]
struct AtomicStats {
    superseded_pages: AtomicU64,
    ram_hits: AtomicU64,
    misses: AtomicU64,
    pin_acquisitions: AtomicU64,
    admission_drops: AtomicU64,
}

#[derive(Debug)]
struct Pool {
    config: PageCacheConfig,
    capacity: usize,
    budget: Arc<NodeBudget>,
    _index_charge: Charge,
    shards: [ShardSlot; NUM_SHARDS],
    total_entries: AtomicUsize,
    tick: AtomicU64,
    admission: Mutex<()>,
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
        let ram_bytes = ram_bytes.min(capacity as u64 * config.page_size as u64);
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
            inflight: (ram_bytes / 8).clamp(config.page_size as u64, 16 * 1024 * 1024),
            disk: capacity as u64 * config.page_size as u64,
            page_size: config.page_size,
        };
        let budget = NodeBudget::open(&root, limits)?;
        let index_charge = budget
            .reserve(Kind::Metadata, POOL_METADATA_BYTES)
            .ok_or("node cache metadata budget cannot hold bounded scan/worker structures")?;
        let retire_budget = RetireBudget(budget.clone());
        let pool = Arc::new(Pool {
            config,
            capacity,
            budget,
            _index_charge: index_charge,
            shards: std::array::from_fn(|_| ShardSlot::default()),
            total_entries: AtomicUsize::new(0),
            tick: AtomicU64::new(0),
            admission: Mutex::new(()),
            prefetch: Mutex::new(PrefetchState::default()),
            prefetch_changed: Condvar::new(),
            stats: AtomicStats::default(),
            pins: Arc::new(AtomicU64::new(0)),
            clients: AtomicUsize::new(1),
            stopped: AtomicBool::new(false),
            directories: Mutex::default(),
            _retire_budget: retire_budget,
        });
        registry.insert(root, Arc::downgrade(&pool));
        for _ in 0..2 {
            let weak = Arc::downgrade(&pool);
            std::thread::Builder::new()
                .name("compute-prefetch".into())
                .stack_size(512 * 1024)
                .spawn(move || {
                    let mut pressure = [0; 4];
                    loop {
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
                        let next_pressure = pool.budget.pressure();
                        if next_pressure != pressure {
                            if next_pressure[Kind::Metadata as usize]
                                != pressure[Kind::Metadata as usize]
                            {
                                pool.reclaim_directories();
                            }
                            if next_pressure[Kind::Metadata as usize]
                                != pressure[Kind::Metadata as usize]
                                || next_pressure[Kind::Ram as usize] != pressure[Kind::Ram as usize]
                            {
                                for slot in &pool.shards {
                                    let mut shard =
                                        slot.state.lock().unwrap_or_else(|e| e.into_inner());
                                    pool.evict_shard(&mut shard, true);
                                }
                            }
                            let _ = pool.budget.reclaim_idle_credits();
                            pressure = next_pressure;
                        }
                        if let Some(task) = task {
                            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                task.run()
                            }));
                            let mut pf = pool.prefetch.lock().unwrap_or_else(|e| e.into_inner());
                            pf.active -= 1;
                            pool.prefetch_changed.notify_all();
                        }
                    }
                })
                .map_err(|e| e.to_string())?;
        }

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
        let preferred = shard_index(&self.history, 0);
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
    fn shard_idx(&self, page_no: u64) -> usize {
        shard_index(&self.history, page_no)
    }
    #[inline]
    fn shard(&self, page_no: u64) -> &ShardSlot {
        &self.pool.0.shards[self.shard_idx(page_no)]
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
            compacted_extents: 0,
            superseded_pages: pool.stats.superseded_pages.load(Ordering::Relaxed),
            ram_hits: pool.stats.ram_hits.load(Ordering::Relaxed),
            disk_hits: 0,
            misses: pool.stats.misses.load(Ordering::Relaxed),
            disk_write_bytes: 0,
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
        let count = pool
            .shards
            .iter()
            .map(|slot| {
                let shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                shard
                    .entries
                    .keys()
                    .filter(|key| key.history == self.history)
                    .count()
            })
            .sum();
        Ok(CacheUsage {
            pages: count,
            resident_bytes: pool.budget.used()[0],
            file_bytes: 0,
            max_pages: pool.capacity,
            max_bytes: pool.budget.limits.disk,
        })
    }
    pub fn contains(&self, key: PageKey) -> bool {
        self.shard(key.page_no)
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .contains_key(&self.scoped(key))
    }
    /// Bind cached candidates only after acquiring the authoritative head.
    pub(crate) fn begin_view(&self, head: u64, pages: u32) {
        let pool = &self.pool.0;
        let _admission = pool.admission.lock().unwrap_or_else(|e| e.into_inner());
        let mut shards: Vec<_> = pool
            .shards
            .iter()
            .map(|slot| slot.state.lock().unwrap_or_else(|e| e.into_inner()))
            .collect();
        let cut = Arc::new(AtomicU64::new(head));
        for shard in &mut shards {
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
        }
        *self.current.lock().unwrap_or_else(|e| e.into_inner()) = (cut, pages);
    }
    #[cfg(test)]
    fn advance_view(
        &self,
        previous: u64,
        head: u64,
        pages: u32,
        changed: impl IntoIterator<Item = u32>,
    ) {
        let _admission = self
            .pool
            .0
            .admission
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.advance_view_locked(previous, head, pages, changed);
    }
    fn advance_view_locked(
        &self,
        previous: u64,
        head: u64,
        pages: u32,
        changed: impl IntoIterator<Item = u32>,
    ) {
        let pool = &self.pool.0;
        let mut shards: Vec<_> = pool
            .shards
            .iter()
            .map(|slot| slot.state.lock().unwrap_or_else(|e| e.into_inner()))
            .collect();
        let mut current = self.current.lock().unwrap_or_else(|e| e.into_inner());
        if current.0.load(Ordering::Relaxed) != previous || head <= previous {
            *current = (Arc::new(AtomicU64::new(head)), pages);
        }
        if pages < current.1 {
            for shard in &mut shards {
                for (key, entry) in shard.entries.iter_mut() {
                    if key.history == self.history && key.key.page_no > u64::from(pages) {
                        entry.visible = entry.through();
                        entry.certificate = None;
                    }
                }
            }
        }
        for number in changed {
            let shard = &mut shards[self.shard_idx(u64::from(number))];
            if let Some((version, entry)) =
                shard.entries.current_mut(self.history, u64::from(number))
            {
                if version == head && number <= pages {
                    entry.certificate = Some(current.0.clone());
                } else {
                    pool.remove_from_shard(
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
        }
        current.0.store(head, Ordering::Relaxed);
        current.1 = pages;
    }
    pub(crate) fn admit_committed_and_advance_view(
        &self,
        previous: u64,
        head: u64,
        pages: u32,
        admitted: &[(u32, &[u8], [u8; 16])],
        all_changed: &[u32],
    ) {
        let pool = &self.pool.0;
        let _admission = pool.admission.lock().unwrap_or_else(|e| e.into_inner());
        for &(page_no, page_bytes, checksum) in admitted {
            let key = PageKey {
                version: head,
                page_no: u64::from(page_no),
            };
            let idx = self.shard_idx(key.page_no);
            let mut shard = pool.shards[idx]
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _ = self.install_in_shard(idx, &mut shard, key, page_bytes, Some(checksum));
        }
        self.advance_view_locked(previous, head, pages, all_changed.iter().copied());
    }
    pub fn known_at(&self, view: u64, page_no: u64) -> Option<(PageKey, [u8; 16])> {
        let shard = self
            .shard(page_no)
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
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
        let mut shard = self
            .shard(key.page_no)
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.confirm_visible_in_shard(&mut shard, self.scoped(key), view);
        Ok(())
    }
    fn confirm_visible_in_shard(&self, shard: &mut Shard, key: ScopedKey, view: u64) {
        let Some(entry) = shard.entries.get_mut(&key) else {
            return;
        };
        let current = self.current.lock().unwrap_or_else(|e| e.into_inner());
        if current.0.load(Ordering::Relaxed) == view && key.key.page_no <= u64::from(current.1) {
            entry.certificate = Some(current.0.clone());
        }
        entry.visible = entry.visible.max(Some(view));
    }
    pub fn pin(&self, key: PageKey) -> Option<PinnedPage> {
        let pool = &self.pool.0;
        let mut shard = self
            .shard(key.page_no)
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = shard.entries.get_mut(&self.scoped(key))?;
        let page = entry.ram.clone()?;
        entry.last_used = pool.next_tick();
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
        let ram_hit = {
            let mut shard = self
                .shard(key.page_no)
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(cut) = view {
                self.confirm_visible_in_shard(&mut shard, scoped, cut);
            }
            shard.entries.get_mut(&scoped).and_then(|entry| {
                entry.last_used = pool.next_tick();
                entry.ram.clone()
            })
        };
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
        let _admission = pool.admission.lock().unwrap_or_else(|e| e.into_inner());
        let idx = self.shard_idx(key.page_no);
        let mut shard = pool.shards[idx]
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.install_in_shard(idx, &mut shard, key, page, committed_digest)
    }
    fn install_in_shard(
        &self,
        idx: usize,
        shard: &mut Shard,
        key: PageKey,
        page: &[u8],
        digest: Option<[u8; 16]>,
    ) -> Result<bool, String> {
        if key.page_no == 0 || page.len() != self.page_size() {
            return Err("invalid immutable cache page".into());
        }
        let digest_value = digest.unwrap_or_else(|| crate::model::objects::checksum(page));
        let scoped = self.scoped(key);
        let pool = &self.pool.0;
        if let Some((version, entry)) = shard.entries.current_mut(self.history, key.page_no) {
            if version > key.version {
                return Ok(false);
            }
            if version == key.version {
                if entry.digest != digest_value {
                    return Err("immutable PageKey has different content".into());
                }
                entry.last_used = pool.next_tick();
                entry.visible = entry.visible.max(digest.map(|_| key.version));
                return Ok(true);
            }
            pool.remove_from_shard(
                shard,
                ScopedKey {
                    history: self.history,
                    key: PageKey {
                        version,
                        page_no: key.page_no,
                    },
                },
            );
            pool.stats.superseded_pages.fetch_add(1, Ordering::Relaxed);
        }
        while pool.total_entries.load(Ordering::Relaxed) >= pool.capacity {
            if !pool.evict_one(idx, shard) {
                pool.stats.admission_drops.fetch_add(1, Ordering::Relaxed);
                return Ok(false);
            }
        }
        let mut meta = pool.budget.reserve(Kind::Metadata, ENTRY_CHARGE);
        let mut ram = pool.budget.reserve(Kind::Ram, page.len() as u64);
        while meta.is_none() || ram.is_none() {
            if !pool.evict_one(idx, shard) {
                pool.stats.admission_drops.fetch_add(1, Ordering::Relaxed);
                return Ok(false);
            }
            if meta.is_none() {
                meta = pool.budget.reserve(Kind::Metadata, ENTRY_CHARGE);
            }
            if ram.is_none() {
                ram = pool.budget.reserve(Kind::Ram, page.len() as u64);
            }
        }
        shard.entries.insert(
            scoped,
            Entry {
                digest: digest_value,
                visible: digest.map(|_| key.version),
                certificate: None,
                ram: Some(Arc::new(MemoryPage {
                    data: bytes::Bytes::copy_from_slice(page),
                    _charge: ram.unwrap(),
                    pins: AtomicUsize::new(0),
                })),
                last_used: pool.next_tick(),
                _charge: meta.unwrap(),
            },
        );
        pool.total_entries.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }
    pub fn read_through<F>(&self, key: PageKey, loader: F) -> Result<(Vec<u8>, bool), String>
    where
        F: FnOnce(PageKey) -> Result<Vec<u8>, String>,
    {
        let scoped = self.scoped(key);
        let pool = &self.pool.0;
        let slot = self.shard(key.page_no);
        loop {
            let mut shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = shard.entries.get_mut(&scoped) {
                entry.last_used = pool.next_tick();
                if let Some(page) = entry.ram.clone() {
                    drop(shard);
                    pool.stats.ram_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok((page.data.to_vec(), true));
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
        Ok(())
    }
    pub fn clear(&self) -> Result<(), String> {
        let pool = &self.pool.0;
        for slot in &pool.shards {
            let mut shard = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            let keys: Vec<_> = shard
                .entries
                .keys()
                .filter(|key| key.history == self.history)
                .collect();
            for key in keys {
                pool.remove_from_shard(&mut shard, key);
            }
        }
        Ok(())
    }
}
impl Pool {
    fn next_tick(&self) -> u64 {
        self.tick.fetch_add(1, Ordering::Relaxed)
    }
    fn reclaim_directories(&self) {
        let directories = self.directories.lock().unwrap_or_else(|e| e.into_inner());
        for directory in directories.iter().filter_map(Weak::upgrade) {
            directory.reclaim();
        }
    }
    fn remove_from_shard(&self, shard: &mut Shard, key: ScopedKey) {
        if shard.entries.remove(&key).is_some() {
            self.total_entries.fetch_sub(1, Ordering::Relaxed);
        }
    }
    fn evict_shard(&self, shard: &mut Shard, _metadata: bool) -> bool {
        let victim = shard
            .entries
            .iter()
            .filter(|(_, entry)| {
                entry
                    .ram
                    .as_ref()
                    .is_some_and(|page| page.pins.load(Ordering::Relaxed) == 0)
            })
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(key, _)| key);
        if let Some(key) = victim {
            self.remove_from_shard(shard, key);
            true
        } else {
            false
        }
    }
    fn evict_one(&self, idx: usize, shard: &mut Shard) -> bool {
        loop {
            let candidate = |entries: &Candidates, i| {
                entries
                    .iter()
                    .filter(|(_, e)| {
                        e.ram
                            .as_ref()
                            .is_some_and(|p| p.pins.load(Ordering::Relaxed) == 0)
                    })
                    .min_by_key(|(_, e)| e.last_used)
                    .map(|(key, e)| (e.last_used, i, key))
            };
            let mut victim = candidate(&shard.entries, idx);
            for (i, slot) in self.shards.iter().enumerate() {
                if i == idx {
                    continue;
                }
                let other = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(next) = candidate(&other.entries, i) {
                    if victim.is_none_or(|old| next.0 < old.0) {
                        victim = Some(next);
                    }
                }
            }
            let Some((used, i, key)) = victim else {
                return false;
            };
            if i == idx {
                self.remove_from_shard(shard, key);
                return true;
            }
            let mut other = self.shards[i]
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if other.entries.get(&key).is_some_and(|e| {
                e.last_used == used
                    && e.ram
                        .as_ref()
                        .is_some_and(|p| p.pins.load(Ordering::Relaxed) == 0)
            }) {
                self.remove_from_shard(&mut other, key);
                return true;
            }
        }
    }
}

#[cfg(test)]
mod tests;
