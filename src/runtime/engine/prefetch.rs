//! Optional bounded lookahead. Late responses populate only immutable versions;
//! they never mutate MAIN or select the foreground SQL snapshot.
use super::*;
use crate::storage::node_budget::Charge;
use crate::storage::page_cache::PrefetchWork;
#[derive(Debug)]
struct Task {
    rpc: RpcClient,
    endpoint: String,
    identity: WalIdentityV1,
    cache: PageCache,
    session: Arc<session::SessionClock>,
    base_lsn: u64,
    at_lsn: u64,
    retained: Arc<session::ReadView>,
    pages: Vec<u32>,
    calls: Arc<std::sync::atomic::AtomicU64>,
    _credit: Charge,
}
impl PrefetchWork for Task {
    fn run(self: Box<Self>) {
        if !self.session.valid() {
            return;
        }
        self.calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Ok(entries) = self.rpc.read_pages(
            &self.endpoint,
            &self.identity,
            self.pages.clone(),
            self.base_lsn,
            self.at_lsn,
            self.retained.token,
        ) else {
            return;
        };
        let Ok(pages) = virtual_main::decode_pages(entries, self.at_lsn, None) else {
            return;
        };
        if !self.session.valid() {
            return;
        }
        for (page, bytes) in pages {
            virtual_main::cache_page(&self.cache, page, &bytes, Some(self.at_lsn));
        }
    }
}
impl Runtime {
    pub(super) fn prefetch_baseline(
        &self,
        base_lsn: u64,
        at_lsn: u64,
        pages: Vec<u32>,
        retained: Arc<session::ReadView>,
    ) {
        if pages.is_empty() || pages.len() > 64 {
            return;
        }
        // Account both encoded response and decoded page vectors plus records.
        let Some(credit) = self
            .page_cache
            .prefetch_credit(pages.len() as u64 * (2 * SQLITE_PAGE_SIZE as u64 + 512))
        else {
            return;
        };
        let task = Task {
            rpc: self
                .keeper_rpc
                .with_timeout(std::time::Duration::from_secs(2)),
            endpoint: self.keeper_endpoint.clone(),
            identity: self.identity.clone(),
            cache: self.page_cache.clone(),
            session: self.session_clock(),
            base_lsn,
            at_lsn,
            retained,
            pages,
            calls: self.page_rpc_calls.clone(),
            _credit: credit,
        };
        self.page_cache.submit_prefetch(Box::new(task));
    }
}
