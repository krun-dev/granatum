//! Stable MAIN handles, immutable remote baselines and connection lifecycle.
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
pub struct MainHandle {
    pub(super) main: Arc<RwLock<virtual_main::MainDirectory>>,
    pub(super) readahead: Arc<Mutex<ReadAhead>>,
}

#[derive(Debug, Default)]
pub(super) struct ReadAhead {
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
    pub(super) fn count(&mut self, page: u64, capacity: usize) -> usize {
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
    #[cfg(feature = "benchmarks")]
    pub fn page_rpc_calls(&self) -> u64 {
        self.page_rpc_calls
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "benchmarks")]
    pub fn cache_stats(&self) -> crate::storage::page_cache::CacheStats {
        self.page_cache.stats()
    }

    pub fn directory_usage(&self) -> crate::storage::page_directory::DirectoryUsage {
        self.main
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .pages
            .usage()
    }

    #[cfg(feature = "benchmarks")]
    pub fn rpc_stats(&self) -> crate::keeper::rpc::RpcStats {
        self.keeper_rpc.stats()
    }
    pub fn main_logical_size(&self) -> u64 {
        self.main
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .logical_size
    }

    pub fn open_main_handle(&self) -> MainHandle {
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
        MainHandle {
            readahead: Arc::default(),
            main: self.main.clone(),
        }
    }

    pub fn close_main_handle(&self) {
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

    pub fn main_handle_size(base: &MainHandle) -> u64 {
        base.main
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .logical_size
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
                let _ = self.page_cache.try_put(
                    PageKey::new(snapshot.manifest().head_lsn, page_no)?,
                    &bytes[range.clone()],
                )?;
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
        pinned: &MainHandle,
        offset: u64,
        output: &mut [u8],
    ) -> Result<ReadOutcome, String> {
        self.read_virtual_main(pinned, offset, output)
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
        // The standalone snapshot publisher has drained MAIN handles here.
        // Native checkpoint overrides from the next WAL generation survive.
        let mut main = self.main.write().unwrap_or_else(|e| e.into_inner());
        // Resolver advancement is applied at lookup, not by rewriting every
        // directory entry when an immutable physical Base is installed.
        main.base = Some(Arc::new(BaseImage::Remote(snapshot.clone())));
        main.base_limit = snapshot.logical_size();
        drop(main);
        *self
            .base
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = BaseImage::Remote(snapshot);
        Ok(())
    }
}
