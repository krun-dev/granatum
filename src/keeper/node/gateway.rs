//! Bounded group commit for independent database streams within a Region.
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::{oneshot, Notify};

use crate::keeper::client::{AppendCommitRequest, CommitReceipt, RpcError};
use crate::model::protocol::StreamKeyV1;

const MAX_BATCH: usize = 64;
const OVERLAP_MIN_BATCH: usize = 4;
const MAX_IN_FLIGHT: usize = 4;

type CommitResult = Result<CommitReceipt, RpcError>;
pub(super) type FlushFuture = Pin<Box<dyn Future<Output = Vec<CommitResult>> + Send>>;
pub(super) type FlushFn = Arc<dyn Fn(Vec<AppendCommitRequest>) -> FlushFuture + Send + Sync>;

struct Waiter {
    stream: StreamKeyV1,
    request: AppendCommitRequest,
    response: oneshot::Sender<CommitResult>,
    #[cfg(feature = "benchmarks")]
    enqueued_at: Option<u64>,
}

#[derive(Default)]
struct GatewayState {
    queue: VecDeque<Waiter>,
    queued_bytes: usize,
    flushing: bool,
}

fn request_payload_bytes(request: &AppendCommitRequest) -> usize {
    // The wire request keeps the entire WAL command in a single encoded buffer.
    request.command.len() + 256
}

pub struct CommitGateway {
    state: Mutex<GatewayState>,
    batch_ready: Notify,
    max_queued_requests: usize,
    max_queued_bytes: usize,
}

impl Default for CommitGateway {
    fn default() -> Self {
        Self::with_limits(
            crate::keeper::queue_limit("GRANATUM_GATEWAY_MAX_QUEUED_REQUESTS", 1024),
            crate::keeper::queue_limit("GRANATUM_GATEWAY_MAX_QUEUED_BYTES", 128 * 1024 * 1024),
        )
    }
}

impl CommitGateway {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_limits(max_queued_requests: usize, max_queued_bytes: usize) -> Self {
        Self {
            state: Mutex::default(),
            batch_ready: Notify::new(),
            max_queued_requests,
            max_queued_bytes,
        }
    }

    pub async fn submit(
        self: &Arc<Self>,
        stream: StreamKeyV1,
        request: AppendCommitRequest,
        flush: FlushFn,
    ) -> CommitResult {
        #[cfg(feature = "benchmarks")]
        let enqueued_at = crate::support::commit_trace::now();
        let req_bytes = request_payload_bytes(&request);
        let (tx, rx) = oneshot::channel();
        let (launch, batch_ready) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.queue.len() >= self.max_queued_requests
                || (!state.queue.is_empty()
                    && state.queued_bytes.saturating_add(req_bytes) > self.max_queued_bytes)
            {
                return Err(RpcError::Rejected(
                    "commit gateway queue limit exceeded".into(),
                ));
            }
            state.queued_bytes += req_bytes;
            state.queue.push_back(Waiter {
                stream,
                request,
                response: tx,
                #[cfg(feature = "benchmarks")]
                enqueued_at,
            });
            let launch = !state.flushing;
            state.flushing = true;
            (launch, state.queue.len() == OVERLAP_MIN_BATCH)
        };
        if launch {
            let gateway = self.clone();
            tokio::spawn(async move { gateway.drain(flush).await });
        } else if batch_ready {
            self.batch_ready.notify_one();
        }
        rx.await.map_err(|_| {
            RpcError::OutcomeUnknown("commit gateway lost the original response".into())
        })?
    }

    async fn drain(self: Arc<Self>, flush: FlushFn) {
        let mut in_flight = FuturesUnordered::new();
        let mut active_streams = HashSet::new();
        loop {
            if in_flight.len() < MAX_IN_FLIGHT {
                let waiters = {
                    let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if in_flight.is_empty() && state.queue.is_empty() {
                        state.flushing = false;
                        return;
                    }
                    let take = state.queue.len().min(MAX_BATCH);
                    // A lone write starts immediately. Overlap only a substantial
                    // FIFO batch of independent streams to preserve per-stream
                    // order and avoid turning group commits into tiny proposals.
                    if in_flight.is_empty()
                        || (take >= OVERLAP_MIN_BATCH
                            && state
                                .queue
                                .iter()
                                .take(take)
                                .all(|w| !active_streams.contains(&w.stream)))
                    {
                        let GatewayState {
                            queue,
                            queued_bytes,
                            ..
                        } = &mut *state;
                        if take == queue.len() {
                            *queued_bytes = 0;
                            queue.drain(..take).collect::<Vec<_>>()
                        } else {
                            queue
                                .drain(..take)
                                .inspect(|w| {
                                    *queued_bytes -= request_payload_bytes(&w.request);
                                })
                                .collect()
                        }
                    } else {
                        Vec::new()
                    }
                };
                if !waiters.is_empty() {
                    active_streams.extend(waiters.iter().map(|w| w.stream.clone()));
                    let flush = flush.clone();
                    in_flight.push(async move { Self::flush_batch(waiters, flush).await });
                }
            }
            tokio::select! {
                biased;
                Some(streams) = in_flight.next() => {
                    for stream in streams {
                        active_streams.remove(&stream);
                    }
                }
                () = self.batch_ready.notified(), if in_flight.len() < MAX_IN_FLIGHT => {}
            }
        }
    }

    async fn flush_batch(waiters: Vec<Waiter>, flush: FlushFn) -> Vec<StreamKeyV1> {
        let mut requests = Vec::with_capacity(waiters.len());
        let mut replies = Vec::with_capacity(waiters.len());
        let mut streams = Vec::with_capacity(waiters.len());
        #[cfg(feature = "benchmarks")]
        let now = crate::support::commit_trace::now();
        for waiter in waiters {
            #[cfg(feature = "benchmarks")]
            let key = (waiter.request.region_id, waiter.request.request_id);
            #[cfg(feature = "benchmarks")]
            crate::support::commit_trace::request(
                key,
                crate::support::commit_trace::RequestPhase::GatewayQueue,
                waiter.enqueued_at,
                now,
                None,
            );
            #[cfg(feature = "benchmarks")]
            replies.push((waiter.response, key));
            #[cfg(not(feature = "benchmarks"))]
            replies.push(waiter.response);
            requests.push(waiter.request);
            streams.push(waiter.stream);
        }
        let receipts = flush(requests).await;
        let complete = receipts.len() == replies.len();
        #[cfg(feature = "benchmarks")]
        let ready_at = crate::support::commit_trace::now();
        let mut receipts = receipts.into_iter();
        for reply in replies {
            #[cfg(feature = "benchmarks")]
            let (reply, key) = reply;
            let receipt = if complete {
                receipts.next().expect("validated batch result count")
            } else {
                Err(RpcError::OutcomeUnknown(
                    "commit batch returned the wrong number of results".into(),
                ))
            };
            #[cfg(feature = "benchmarks")]
            crate::support::commit_trace::request(
                key,
                crate::support::commit_trace::RequestPhase::GatewayReply,
                ready_at,
                crate::support::commit_trace::now(),
                None,
            );
            let _ = reply.send(receipt);
        }
        streams
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::sync::mpsc;

    fn request(stream: usize, id: u8) -> (StreamKeyV1, AppendCommitRequest) {
        let stream = StreamKeyV1 {
            tenant_id: "t".into(),
            db_id: stream.to_string(),
            timeline_id: "main".into(),
        };
        let request = AppendCommitRequest {
            region_id: 1,
            placement_epoch: 1,
            writer_epoch: 1,
            previous_lsn: 0,
            commit_lsn: 1,
            request_id: [id; 16],
            request_digest: [id; 32],
            command_digest: [id; 32],
            command: Vec::new(),
        };
        (stream, request)
    }

    fn receipts(requests: Vec<AppendCommitRequest>) -> Vec<CommitResult> {
        requests
            .into_iter()
            .map(|request| {
                Ok(CommitReceipt {
                    region_seq: 1,
                    region_id: request.region_id,
                    commit_lsn: request.commit_lsn,
                    request_id: request.request_id,
                    request_digest: request.request_digest,
                    leader_id: 1,
                    term: 1,
                })
            })
            .collect()
    }

    fn submit(
        gateway: &Arc<CommitGateway>,
        flush: &FlushFn,
        stream: usize,
        id: u8,
    ) -> tokio::task::JoinHandle<CommitResult> {
        let gateway = gateway.clone();
        let flush = flush.clone();
        tokio::spawn(async move {
            let (stream, request) = request(stream, id);
            gateway.submit(stream, request, flush).await
        })
    }

    #[tokio::test]
    async fn queue_limits_reject_and_recover_after_drain() {
        let flush: FlushFn = Arc::new(|requests| Box::pin(async move { receipts(requests) }));
        let payload = 17;
        for (count, budget) in [(2, usize::MAX), (3, 2 * (256 + payload))] {
            let gateway = Arc::new(CommitGateway::with_limits(count, budget));
            let submit = || {
                let (stream, mut req) = request(0, 1);
                req.command.resize(payload, 1);
                gateway.submit(stream, req, flush.clone())
            };
            for _ in 0..2 {
                let first = submit();
                let second = submit();
                tokio::pin!(first, second);
                assert!(futures_util::poll!(&mut first).is_pending());
                assert!(futures_util::poll!(&mut second).is_pending());
                assert_eq!(
                    submit().await.unwrap_err(),
                    RpcError::Rejected("commit gateway queue limit exceeded".into())
                );
                for reply in [first.await, second.await] {
                    assert_eq!(reply.unwrap().request_id, [1; 16]);
                }
                assert_eq!(gateway.state.lock().unwrap().queued_bytes, 0);
            }
        }
    }

    #[tokio::test]
    async fn independent_batches_overlap_and_same_stream_waits_for_apply() {
        let gateway = Arc::new(CommitGateway::new());
        let (events, mut batches) = mpsc::unbounded_channel();
        let flush: FlushFn = Arc::new(move |requests| {
            let (applied, wait) = oneshot::channel();
            events.send(applied).unwrap();
            Box::pin(async move {
                wait.await.unwrap();
                receipts(requests)
            })
        });
        let first = submit(&gateway, &flush, 0, 1);
        let deadline = Duration::from_secs(5);
        let finish_first = tokio::time::timeout(deadline, batches.recv())
            .await
            .unwrap()
            .unwrap();
        let second: Vec<_> = (1..=MAX_BATCH)
            .map(|stream| submit(&gateway, &flush, stream, stream as u8 + 1))
            .collect();
        let finish_second = tokio::time::timeout(deadline, batches.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(!first.is_finished());

        let third: Vec<_> = (0..MAX_BATCH)
            .map(|stream| submit(&gateway, &flush, stream, stream as u8 + 32))
            .collect();
        finish_second.send(()).unwrap();
        for (i, result) in second.into_iter().enumerate() {
            assert_eq!(result.await.unwrap().unwrap().request_id, [i as u8 + 2; 16]);
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(30), batches.recv())
                .await
                .is_err()
        );
        finish_first.send(()).unwrap();
        assert_eq!(first.await.unwrap().unwrap().request_id, [1; 16]);
        tokio::time::timeout(deadline, batches.recv())
            .await
            .unwrap()
            .unwrap()
            .send(())
            .unwrap();
        for (i, result) in third.into_iter().enumerate() {
            assert_eq!(
                result.await.unwrap().unwrap().request_id,
                [i as u8 + 32; 16]
            );
        }
    }
}
