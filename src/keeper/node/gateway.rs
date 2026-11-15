//! Group-commit gateway for Region writes.
//!
//! Concurrent `Commit` RPCs arrive while the leader is still fsyncing the
//! previous Raft entry. openraft serializes every `client_write`, so without a
//! gateway each waiter pays its own append+fsync round trip. The gateway
//! piggybacks instead of waiting: while one batch is in flight, arriving
//! requests join the next batch, and the in-flight time itself is the
//! collection window — a lone writer never pays any added delay.
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

use crate::keeper::client::{AppendCommitRequest, CommitReceipt, RpcError};

/// Upper bound on requests joining one batch. Surplus waiters stay queued for
/// the next batch, which starts as soon as the current flush finishes.
const MAX_BATCH: usize = 16;

pub(super) type FlushFuture =
    Pin<Box<dyn Future<Output = Vec<Result<CommitReceipt, RpcError>>> + Send>>;
pub(super) type FlushFn = Arc<dyn Fn(Vec<AppendCommitRequest>) -> FlushFuture + Send + Sync>;

struct Waiter {
    request: AppendCommitRequest,
    response: oneshot::Sender<Result<CommitReceipt, RpcError>>,
    #[cfg(feature = "benchmarks")]
    enqueued_at: Option<u64>,
}

#[derive(Default)]
struct GatewayState {
    queue: VecDeque<Waiter>,
    /// A flusher task owns the drain; the first arrival while idle starts it.
    flushing: bool,
}

#[derive(Default)]
pub struct CommitGateway {
    state: Mutex<GatewayState>,
}

impl CommitGateway {
    pub fn new() -> Self {
        Self::default()
    }

    /// Join the next batch and await this request's receipt. The first arrival
    /// while idle becomes the flusher: it submits the drained batch as one
    /// CommitBatch Raft command. While that flush is in flight (the real
    /// fsync/replication latency), later arrivals queue up and are picked up
    /// by the next drain iteration — no timers, no added latency for a lone
    /// writer.
    pub async fn submit(
        self: &Arc<Self>,
        request: AppendCommitRequest,
        flush: FlushFn,
    ) -> Result<CommitReceipt, RpcError> {
        #[cfg(feature = "benchmarks")]
        let enqueued_at = crate::support::commit_trace::now();
        let (tx, rx) = oneshot::channel();
        let mut launch = false;
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.queue.push_back(Waiter {
                request,
                response: tx,
                #[cfg(feature = "benchmarks")]
                enqueued_at,
            });
            if !state.flushing {
                state.flushing = true;
                launch = true;
            }
        }
        if launch {
            let gateway = self.clone();
            tokio::spawn(async move {
                gateway.drain(flush).await;
            });
        }
        rx.await
            .map_err(|_| RpcError::Unavailable("commit batch dropped".into()))?
    }

    async fn drain(self: Arc<Self>, flush: FlushFn) {
        loop {
            let waiters: Vec<Waiter> = {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if state.queue.is_empty() {
                    state.flushing = false;
                    return;
                }
                let take = state.queue.len().min(MAX_BATCH);
                state.queue.drain(..take).collect()
            };
            let requests: Vec<_> = waiters.iter().map(|w| w.request.clone()).collect();
            let count = requests.len();
            #[cfg(feature = "benchmarks")]
            {
                use crate::support::commit_trace::{self, RequestPhase};
                let now = commit_trace::now();
                for waiter in &waiters {
                    commit_trace::request(
                        (waiter.request.region_id, waiter.request.request_id),
                        RequestPhase::GatewayQueue,
                        waiter.enqueued_at,
                        now,
                        None,
                    );
                }
            }
            let receipts = flush(requests).await;
            #[cfg(feature = "benchmarks")]
            let ready_at = crate::support::commit_trace::now();
            for (waiter, receipt) in waiters
                .into_iter()
                .zip(receipts.into_iter().chain(std::iter::repeat_with(|| {
                    Err(RpcError::Unavailable("commit batch lost a receipt".into()))
                })))
                .take(count)
            {
                #[cfg(feature = "benchmarks")]
                crate::support::commit_trace::request(
                    (waiter.request.region_id, waiter.request.request_id),
                    crate::support::commit_trace::RequestPhase::GatewayReply,
                    ready_at,
                    crate::support::commit_trace::now(),
                    None,
                );
                let _ = waiter.response.send(receipt);
            }
        }
    }
}
