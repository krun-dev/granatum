use super::*;
use crate::keeper::rpc::MAX_WRITER_RENEWALS;
use std::collections::BTreeSet;
use std::sync::{Condvar, OnceLock, Weak};

pub(super) const RENEW_INTERVAL_NS: u64 = 1_000_000_000;
const RETRY_INTERVAL_NS: u64 = 100_000_000;
const COALESCE_NS: u64 = 100_000_000;
const POLL: Duration = Duration::from_millis(50);
const RPC_TIMEOUT: Duration = Duration::from_millis(250);
const RENEW_WORKERS: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct RegionKey {
    routing_client: usize,
    region_id: u64,
    incarnation: u64,
}

impl RegionKey {
    pub(super) fn for_stream(client: &Arc<KeeperClient>, identity: &WalIdentityV1) -> Self {
        // for_region creates separate wrappers over the same cluster routing client.
        Self {
            routing_client: Arc::as_ptr(client) as usize,
            region_id: identity.storage_shard_id,
            incarnation: identity.shard_incarnation,
        }
    }
}

#[derive(Default)]
struct Queue {
    sessions: Vec<Weak<Renewal>>,
    active_regions: BTreeSet<RegionKey>,
}

#[derive(Default)]
struct Scheduler {
    queue: Mutex<Queue>,
    wake: Condvar,
}

static SCHEDULER: OnceLock<Result<Arc<Scheduler>, String>> = OnceLock::new();

pub(super) fn register(session: &Arc<Renewal>) -> Result<(), String> {
    let scheduler = SCHEDULER
        .get_or_init(|| {
            let scheduler = Arc::new(Scheduler::default());
            for _ in 0..RENEW_WORKERS {
                let worker = scheduler.clone();
                std::thread::Builder::new()
                    .name("writer-renewal".into())
                    .spawn(move || worker.renew())
                    .map_err(|error| error.to_string())?;
            }
            let worker = scheduler.clone();
            std::thread::Builder::new()
                .name("read-view-retirement".into())
                .spawn(move || worker.retire_views())
                .map_err(|error| error.to_string())?;
            Ok(scheduler)
        })
        .as_ref()
        .map_err(Clone::clone)?;
    scheduler
        .queue
        .lock()
        .unwrap()
        .sessions
        .push(Arc::downgrade(session));
    scheduler.wake.notify_one();
    Ok(())
}

impl Renewal {
    fn region(&self) -> RegionKey {
        RegionKey::for_stream(&self.routing_client, &self.request.identity)
    }

    fn active(&self) -> bool {
        !self.clock.stopped.load(Ordering::Acquire) && !self.clock.failed.load(Ordering::Acquire)
    }
}

impl Scheduler {
    fn renew(&self) {
        loop {
            let mut queue = self.queue.lock().unwrap();
            let (region, batch) = loop {
                let current = now().unwrap_or(0);
                queue.sessions.retain(|session| session.strong_count() != 0);
                let mut pending: Vec<_> = queue
                    .sessions
                    .iter()
                    .filter_map(Weak::upgrade)
                    .filter(|session| {
                        session.active() && !queue.active_regions.contains(&session.region())
                    })
                    .collect();
                pending
                    .sort_unstable_by_key(|session| session.clock.deadline.load(Ordering::Acquire));
                if let Some(first) = pending
                    .iter()
                    .find(|s| s.next.load(Ordering::Acquire) <= current)
                {
                    let region = first.region();
                    let batch: Vec<_> = pending
                        .into_iter()
                        .filter(|session| {
                            session.region() == region
                                && session.next.load(Ordering::Acquire)
                                    <= current.saturating_add(COALESCE_NS)
                        })
                        .take(MAX_WRITER_RENEWALS)
                        .collect();
                    queue.active_regions.insert(region);
                    break (region, batch);
                }
                drop(pending);
                queue = self.wake.wait_timeout(queue, POLL).unwrap().0;
            };
            drop(queue);
            renew_batch(&batch);
            self.queue.lock().unwrap().active_regions.remove(&region);
            self.wake.notify_all();
        }
    }

    fn retire_views(&self) {
        loop {
            std::thread::sleep(POLL);
            let sessions: Vec<_> = self
                .queue
                .lock()
                .unwrap()
                .sessions
                .iter()
                .filter_map(Weak::upgrade)
                .collect();
            for session in sessions.into_iter().filter(|session| session.active()) {
                let token = session
                    .views
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|view| Arc::strong_count(view) == 1)
                    .map(|view| view.token);
                let Some(token) = token else { continue };
                let result = session.rpc.with_timeout(RPC_TIMEOUT).call(
                    &session.endpoint,
                    RpcRequest::RetainView {
                        identity: session.request.identity.clone(),
                        owner: session.request.owner,
                        token,
                        floor: None,
                    },
                );
                if matches!(result, Ok(RpcResponse::ReadViewRetained { token: got }) if got == token)
                {
                    session
                        .views
                        .lock()
                        .unwrap()
                        .retain(|view| view.token != token);
                }
            }
        }
    }
}

fn renew_batch(batch: &[Arc<Renewal>]) {
    use crate::support::timing::{events, Phase, Timer};
    let _timing = Timer::start(Phase::WriterRenewal);
    events(Phase::WriterRenewalStreams, batch.len());
    let first = &batch[0];
    let identity = &first.request.identity;
    let Ok(sent) = now() else {
        return;
    };
    let response = first.rpc.with_timeout(RPC_TIMEOUT).call(
        &first.endpoint,
        RpcRequest::RenewWriterSessions {
            region_id: identity.storage_shard_id,
            incarnation: identity.shard_incarnation,
            sessions: batch.iter().map(|lease| lease.request.clone()).collect(),
        },
    );
    let deadline = sent.saturating_add(CLIENT_LEASE_NS);
    let results = match response {
        Ok(RpcResponse::WriterSessionsRenewed(results))
            if results.len() == batch.len() && now().is_ok_and(|current| current < deadline) =>
        {
            results
        }
        _ => vec![Err(RpcError::Unavailable("writer renewal unconfirmed".into())); batch.len()],
    };
    for (lease, result) in batch.iter().zip(results) {
        match result {
            Ok(()) => {
                lease.clock.deadline.fetch_max(deadline, Ordering::AcqRel);
                lease
                    .next
                    .store(sent.saturating_add(RENEW_INTERVAL_NS), Ordering::Release);
            }
            Err(
                RpcError::Fenced { .. }
                | RpcError::StalePlacement { .. }
                | RpcError::StreamNotFound,
            ) => {
                lease.clock.failed.store(true, Ordering::Release);
            }
            Err(_) => {
                lease.next.store(
                    now().unwrap_or(sent).saturating_add(RETRY_INTERVAL_NS),
                    Ordering::Release,
                );
            }
        }
    }
}
