//! Stable MAIN handles, immutable remote baselines and connection lifecycle.
use super::*;
#[derive(Debug)]
pub(super) struct BaseImage {
    pub(super) head_lsn: u64,
    pub(super) logical_page_count: u32,
}
#[derive(Debug, Clone)]
pub struct MainHandle {
    pub(super) main: Arc<RwLock<virtual_main::MainDirectory>>,
    pub(super) readahead: Arc<Mutex<ReadAhead>>,
    fetches: Arc<Mutex<std::collections::HashMap<(u64, usize), FetchPin>>>,
}

#[derive(Debug)]
struct FetchPin {
    _page: crate::storage::page_cache::PinnedPage,
    _charge: crate::storage::node_budget::Charge,
    count: usize,
}

#[derive(Debug, Default)]
pub(super) struct ReadAhead {
    next: u64,
    window: usize,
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

impl BaseImage {
    pub(super) fn version(&self) -> u64 {
        self.head_lsn
    }
    pub(super) fn logical_size(&self) -> u64 {
        u64::from(self.logical_page_count) * SQLITE_PAGE_SIZE as u64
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

    pub fn drain_page_cache(&self) -> Result<(), String> {
        self.page_cache.drain()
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
        MainHandle {
            readahead: Arc::default(),
            fetches: Arc::default(),
            main: self.main.clone(),
        }
    }

    pub fn main_handle_size(base: &MainHandle) -> u64 {
        base.main
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .logical_size
    }

    /// xFetch borrows only an already-resident immutable page. A miss returns
    /// NULL so SQLite uses xRead; it never maps the disposable anchor file.
    pub(crate) fn fetch_main(
        &self,
        handle: &MainHandle,
        offset: u64,
        amount: usize,
    ) -> Result<Option<usize>, String> {
        if amount != SQLITE_PAGE_SIZE || !offset.is_multiple_of(SQLITE_PAGE_SIZE as u64) {
            return Ok(None);
        }
        let main = handle.main.read().unwrap_or_else(|e| e.into_inner());
        if offset
            .checked_add(amount as u64)
            .is_none_or(|end| end > main.logical_size)
        {
            return Ok(None);
        }
        let Some(reference) = main.pages.get(offset / SQLITE_PAGE_SIZE as u64 + 1)? else {
            return Ok(None);
        };
        let Some(page) = self.page_cache.pin(reference.key) else {
            return Ok(None);
        };
        if let Some(cut) = main.view_lsn {
            let _ = self.page_cache.confirm_visible(reference.key, cut);
        }
        let pointer = page.as_ptr() as usize;
        let mut fetches = handle.fetches.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = fetches.get_mut(&(offset, pointer)) {
            existing.count = existing
                .count
                .checked_add(1)
                .ok_or("xFetch reference overflow")?;
        } else {
            let Some(charge) = self.page_cache.metadata_credit(128) else {
                return Ok(None);
            };
            fetches.insert(
                (offset, pointer),
                FetchPin {
                    _page: page,
                    _charge: charge,
                    count: 1,
                },
            );
        }
        Ok(Some(pointer))
    }

    pub(crate) fn unfetch_main(
        handle: &MainHandle,
        offset: u64,
        pointer: usize,
    ) -> Result<(), String> {
        let mut fetches = handle.fetches.lock().unwrap_or_else(|e| e.into_inner());
        if pointer == 0 {
            // SQLite only discards mappings when no borrowed references remain.
            return if fetches.is_empty() {
                Ok(())
            } else {
                Err("xUnfetch discard with live pins".into())
            };
        }
        let entry = fetches
            .get_mut(&(offset, pointer))
            .ok_or("unbalanced xUnfetch")?;
        entry.count -= 1;
        if entry.count == 0 {
            fetches.remove(&(offset, pointer));
        }
        Ok(())
    }

    pub fn read_main_at(
        &self,
        pinned: &MainHandle,
        offset: u64,
        output: &mut [u8],
    ) -> Result<ReadOutcome, String> {
        self.read_virtual_main(pinned, offset, output)
    }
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
