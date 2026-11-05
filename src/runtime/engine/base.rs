//! Pinned MAIN images, page-cache reads and connection lifecycle.
use super::*;
#[derive(Debug, Clone)]
pub(super) enum BaseImage {
    /// A deterministic one-page empty WAL-mode SQLite image. This lets a new
    /// Region start directly in WAL mode without ever creating a local DB.
    Empty,
    Remote(RemoteSnapshot),
    /// A fixed Region-journal prefix overlays the last installed S3 image.
    /// This is the MAIN view for a fresh local SQLite WAL session; it lets the
    /// local WAL rotate without requiring S3 archive or page compaction.
    RegionOverlay {
        base: Option<RemoteSnapshot>,
        base_lsn: u64,
        head_lsn: u64,
        page_size: u32,
        logical_page_count: u32,
    },
}

#[derive(Debug, Clone)]
pub struct PinnedBase {
    image: BaseImage,
    readahead: Arc<Mutex<ReadAhead>>,
}

#[derive(Debug, Default)]
struct ReadAhead {
    next: u64,
    window: usize,
}

#[cfg(test)]
mod tests {
    use super::ReadAhead;
    #[test]
    fn readahead_requires_continuity_and_respects_small_cache_quotas() {
        let mut read = ReadAhead::default();
        assert_eq!(read.count(100, 1024), 1);
        assert_eq!(read.count(101, 1024), 16);
        assert_eq!(read.count(117, 1024), 64);
        assert_eq!(read.count(900, 1024), 1);
        assert_eq!(read.count(901, 4), 1);
        assert_eq!(ReadAhead::default().count(1, 1), 1);
    }
}
impl ReadAhead {
    fn count(&mut self, page: u64, capacity: usize) -> usize {
        self.window = if self.next == page {
            (self.window * 4).clamp(16, 64)
        } else {
            1
        };
        let count = self.window.min((capacity / 4).max(1));
        self.next = page.saturating_add(count as u64);
        count
    }
}

#[derive(Debug, Default)]
pub(super) struct MainLifecycleState {
    active: usize,
    transitioning: bool,
}

#[derive(Debug, Default)]
pub(super) struct MainLifecycle {
    state: Mutex<MainLifecycleState>,
    changed: Condvar,
}

pub(super) struct MainTransitionGuard<'a> {
    lifecycle: &'a MainLifecycle,
}

impl Drop for MainTransitionGuard<'_> {
    fn drop(&mut self) {
        let mut state = self
            .lifecycle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.transitioning = false;
        self.lifecycle.changed.notify_all();
    }
}

impl BaseImage {
    pub(super) fn version(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::Remote(snapshot) => snapshot.manifest().head_lsn,
            Self::RegionOverlay { head_lsn, .. } => *head_lsn,
        }
    }

    pub(super) fn page_size(&self) -> usize {
        match self {
            Self::Empty => SQLITE_PAGE_SIZE,
            Self::Remote(snapshot) => snapshot.manifest().page_size as usize,
            Self::RegionOverlay { page_size, .. } => *page_size as usize,
        }
    }

    pub(super) fn logical_size(&self) -> u64 {
        match self {
            Self::Empty => SQLITE_PAGE_SIZE as u64,
            Self::Remote(snapshot) => snapshot.logical_size(),
            Self::RegionOverlay {
                page_size,
                logical_page_count,
                ..
            } => u64::from(*page_size) * u64::from(*logical_page_count),
        }
    }
}

impl Runtime {
    pub(crate) fn can_release_wal_connection(&self, owned: usize) -> bool {
        let state = self
            .main_lifecycle
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        !state.transitioning && state.active == owned
    }

    #[cfg(feature = "benchmarks")]
    pub fn rpc_stats(&self) -> crate::keeper::rpc::RpcStats {
        self.keeper_rpc.stats()
    }
    pub fn main_logical_size(&self) -> u64 {
        self.base
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .logical_size()
    }

    pub fn pin_main_base(&self) -> PinnedBase {
        let mut lifecycle = self
            .main_lifecycle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while lifecycle.transitioning {
            lifecycle = self
                .main_lifecycle
                .changed
                .wait(lifecycle)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        lifecycle.active = lifecycle.active.saturating_add(1);
        drop(lifecycle);
        PinnedBase {
            readahead: Arc::default(),
            image: self
                .base
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone(),
        }
    }

    pub fn release_main_base(&self) {
        let mut lifecycle = self
            .main_lifecycle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert!(lifecycle.active > 0, "unbalanced main-base release");
        lifecycle.active -= 1;
        self.main_lifecycle.changed.notify_all();
    }

    pub(super) fn begin_main_transition(&self) -> MainTransitionGuard<'_> {
        let mut lifecycle = self
            .main_lifecycle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while lifecycle.transitioning {
            lifecycle = self
                .main_lifecycle
                .changed
                .wait(lifecycle)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        lifecycle.transitioning = true;
        while lifecycle.active != 0 {
            lifecycle = self
                .main_lifecycle
                .changed
                .wait(lifecycle)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        drop(lifecycle);
        MainTransitionGuard {
            lifecycle: &self.main_lifecycle,
        }
    }

    pub(super) fn try_begin_idle_main_transition(&self) -> Option<MainTransitionGuard<'_>> {
        let mut lifecycle = self
            .main_lifecycle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while lifecycle.transitioning {
            lifecycle = self
                .main_lifecycle
                .changed
                .wait(lifecycle)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        if lifecycle.active != 0 {
            return None;
        }
        lifecycle.transitioning = true;
        drop(lifecycle);
        Some(MainTransitionGuard {
            lifecycle: &self.main_lifecycle,
        })
    }

    pub fn pinned_main_logical_size(base: &PinnedBase) -> u64 {
        base.image.logical_size()
    }

    pub(super) fn read_snapshot_page(
        &self,
        snapshot: &RemoteSnapshot,
        key: PageKey,
    ) -> Result<Vec<u8>, String> {
        let pack_no = (key.page_no - 1) / snapshot::PACK_PAGES;
        let pack = snapshot.pack_ref(pack_no)?;
        let bytes = snapshot.read_pack(&pack)?;
        let page_size = self.page_cache.page_size();
        for index in 0..pack.page_count as usize {
            let page_no = pack.first_page + index as u64;
            let range = index * page_size..(index + 1) * page_size;
            if page_no != key.page_no {
                let _ = self
                    .page_cache
                    .try_put(PageKey::new(key.version, page_no)?, &bytes[range.clone()])?;
            }
        }
        let index = usize::try_from(key.page_no - pack.first_page)
            .map_err(|_| "page pack index overflow".to_string())?;
        let range = index * page_size..(index + 1) * page_size;
        let mut state = self.lock_state();
        state.remote_reads = state.remote_reads.saturating_add(1);
        state.remote_read_bytes = state.remote_read_bytes.saturating_add(bytes.len() as u64);
        Ok(bytes[range].to_vec())
    }

    pub fn read_main_at(
        &self,
        pinned: &PinnedBase,
        offset: u64,
        output: &mut [u8],
    ) -> Result<ReadOutcome, String> {
        let base = pinned.image.clone();
        let version = base.version();
        let logical_size = base.logical_size();
        if base.page_size() != self.page_cache.page_size() {
            return Err("remote base page size disagrees with the local cache".to_string());
        }
        let outcome = self
            .page_cache
            .read_at(version, logical_size, offset, output, |key| match &base {
                BaseImage::Empty => {
                    if key.page_no != 1 {
                        return Err("empty base only contains SQLite page 1".to_string());
                    }
                    Ok(empty_sqlite_page())
                }
                BaseImage::Remote(snapshot) => self.read_snapshot_page(snapshot, key),
                BaseImage::RegionOverlay {
                    base,
                    base_lsn,
                    head_lsn,
                    page_size,
                    ..
                } => {
                    let page_no = u32::try_from(key.page_no)
                        .map_err(|_| "SQLite page number does not fit u32".to_string())?;
                    let count = pinned
                        .readahead
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .count(key.page_no, self.page_cache.usage()?.max_pages);
                    let end = key
                        .page_no
                        .saturating_add(count as u64)
                        .min(logical_size / *page_size as u64 + 1);
                    let pages = (key.page_no..end)
                        .filter(|page| {
                            *page == key.page_no
                                || !self.page_cache.contains(PageKey {
                                    version,
                                    page_no: *page,
                                })
                        })
                        .map(|p| p as u32)
                        .collect();
                    let entries = crate::support::rotation::measure_read(
                        crate::support::rotation::Read::KeeperPages,
                        || {
                            self.keeper_rpc.read_pages(
                                &self.keeper_endpoint,
                                &self.identity,
                                pages,
                                *base_lsn,
                                *head_lsn,
                            )
                        },
                        |entries| {
                            entries
                                .iter()
                                .map(|entry| match &entry.result {
                                    ReadPageResult::Found { page, .. } => page.len(),
                                    _ => 0,
                                })
                                .sum()
                        },
                    )
                    .map_err(|e| format!("read Region overlay pages: {e}"))?;
                    let mut requested = None;
                    for entry in entries {
                        let page_key = PageKey::new(version, entry.page_no as u64)?;
                        let result = match entry.result {
                            ReadPageResult::Found { page, .. } => Ok(page),
                            ReadPageResult::PageAbsent => Ok(vec![0; *page_size as usize]),
                            ReadPageResult::NotInTail => match base {
                                Some(snapshot) => self.read_snapshot_page(snapshot, page_key),
                                None if entry.page_no == 1 => Ok(empty_sqlite_page()),
                                None => Err("empty base only contains SQLite page 1".to_string()),
                            },
                        };
                        if entry.page_no == page_no {
                            requested = Some(result?);
                        } else if let Ok(bytes) = result {
                            let _ = self.page_cache.try_put(page_key, &bytes)?;
                        }
                    }
                    requested.ok_or_else(|| "Region batch omitted requested page".to_string())
                }
            })?;
        let mut state = self.lock_state();
        state.page_cache_hits = state.page_cache_hits.saturating_add(outcome.cache_hits);
        state.page_cache_misses = state.page_cache_misses.saturating_add(outcome.cache_misses);
        Ok(outcome)
    }

    pub(super) fn base_snapshot(&self) -> Option<RemoteSnapshot> {
        match &*self
            .base
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
        {
            BaseImage::Empty => None,
            BaseImage::Remote(snapshot) => Some(snapshot.clone()),
            BaseImage::RegionOverlay { base, .. } => base.clone(),
        }
    }

    pub(super) fn install_base(&self, snapshot: RemoteSnapshot) -> Result<(), String> {
        if snapshot.manifest().stream != snapshot::StreamIdentity::from(&self.identity)
            || snapshot.manifest().page_size as usize != self.page_cache.page_size()
        {
            return Err("cannot install a snapshot for another stream or page size".to_string());
        }
        // PageKey includes the immutable LSN; transitions retain bounded old views.
        *self
            .base
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = BaseImage::Remote(snapshot);
        Ok(())
    }
}
