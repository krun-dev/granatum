//! Bounded streaming AppendEntries. OpenRaft owns the log and acknowledgement ordering.
use super::*;
use crate::keeper::log::LogId;
use crate::keeper::rpc::{append_stream as wire, DEFAULT_RPC_TIMEOUT};
use futures_util::stream::{self, BoxStream};
use futures_util::{Stream, StreamExt};
use openraft::errors::{Fatal, RPCError};
use openraft::raft::{AppendError, AppendResult, StreamAppendResult};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};

const MAX_PENDING: usize = 8;
const WINDOW_BYTES: usize = 2 * 1024 * 1024;
const LARGE_APPEND: usize = 256 * 1024;

type Request = AppendEntriesRequest<RaftTypeConfig>;
type Reply = Result<StreamAppendResult<RaftTypeConfig>, Fatal<RaftTypeConfig>>;
pub(super) type StreamItem = Result<AppendResult<RaftTypeConfig>, RPCError<RaftTypeConfig>>;

async fn reserve(window: &Arc<Semaphore>, bytes: usize) -> OwnedSemaphorePermit {
    let weight = bytes.clamp(WINDOW_BYTES / MAX_PENDING, WINDOW_BYTES);
    window
        .clone()
        .acquire_many_owned(weight as u32)
        .await
        .expect("private append stream semaphore cannot close")
}

struct Pending {
    prev: Option<LogId>,
    last: Option<LogId>,
    deadline: tokio::time::Instant,
    #[cfg(feature = "benchmarks")]
    trace: Option<Trace>,
    _permit: OwnedSemaphorePermit,
}

#[cfg(feature = "benchmarks")]
struct Trace {
    region: (u64, u64),
    first_index: u64,
    start: u64,
}

struct Writer(tokio::task::JoinHandle<()>);
impl Drop for Writer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(super) fn transport_error(error: impl fmt::Display) -> RPCError<RaftTypeConfig> {
    Unreachable::new(&io::Error::other(error.to_string())).into()
}

fn checked_reply(reply: Reply, pending: &Pending) -> Result<AppendResult<RaftTypeConfig>, String> {
    let result = reply
        .map_err(|fatal| fatal.to_string())?
        .map_err(AppendError::from);
    match &result {
        Ok(acked) if *acked == pending.last => {}
        Err(AppendError::Conflict { log_id, .. }) if pending.prev == Some(*log_id) => {}
        Err(AppendError::HigherVote(_)) => {}
        _ => return Err("Raft stream acknowledgement outside the request range".into()),
    }
    Ok(result)
}

pub(super) fn pipeline<S>(
    socket: TcpStream,
    mut input: S,
    timeout: Duration,
    group: RaftGroup,
    target: NodeId,
) -> BoxStream<'static, StreamItem>
where
    S: Stream<Item = Request> + Send + Unpin + 'static,
{
    let (reader, mut writer) = socket.into_split();
    let (tx, rx) = mpsc::channel(MAX_PENDING);
    let window = Arc::new(Semaphore::new(WINDOW_BYTES));
    #[cfg(not(feature = "benchmarks"))]
    let _ = (group, target);
    let task = Writer(tokio::spawn(async move {
        while let Some(request) = input.next().await {
            let result = async {
                let length = encoded_size(&request)?;
                let permit = reserve(&window, length).await;
                let prev = request.prev_log_id;
                let last = request.last_log_id();
                #[cfg(feature = "benchmarks")]
                let trace = {
                    use crate::support::commit_trace;
                    match (group, request.entries.first()) {
                        (
                            RaftGroup::Region {
                                region_id,
                                incarnation,
                            },
                            Some(first),
                        ) => commit_trace::now().map(|start| Trace {
                            region: (region_id, incarnation),
                            first_index: first.log_id.index,
                            start,
                        }),
                        _ => None,
                    }
                };
                let (bytes, timeout) = if length >= LARGE_APPEND {
                    let bytes = tokio::task::spawn_blocking(move || encode(&request))
                        .await
                        .map_err(io::Error::other)?;
                    (bytes, DEFAULT_RPC_TIMEOUT.max(timeout))
                } else {
                    (encode(&request), timeout)
                };
                let bytes = bytes.map_err(io::Error::other)?;
                let deadline = tokio::time::Instant::now() + timeout;
                tokio::time::timeout_at(deadline, wire::write(&mut writer, &bytes))
                    .await
                    .map_err(io::Error::other)??;
                Ok::<_, io::Error>(Pending {
                    prev,
                    last,
                    deadline,
                    #[cfg(feature = "benchmarks")]
                    trace,
                    _permit: permit,
                })
            }
            .await;
            let failed = result.is_err();
            if tx.send(result).await.is_err() || failed {
                return;
            }
        }
        let _ = writer.shutdown().await;
    }));

    stream::unfold(Some((reader, rx, task)), move |state| async move {
        let (mut reader, mut rx, task) = state?;
        let pending = match rx.recv().await? {
            Ok(pending) => pending,
            Err(error) => return Some((Err(transport_error(error)), None)),
        };
        let reply = async {
            let bytes = tokio::time::timeout_at(pending.deadline, wire::read_reply(&mut reader))
                .await
                .map_err(transport_error)?
                .map_err(transport_error)?;
            let reply = decode(&bytes).map_err(transport_error)?;
            checked_reply(reply, &pending).map_err(transport_error)
        }
        .await;
        let complete = matches!(&reply, Ok(Ok(acked)) if *acked == pending.last);
        #[cfg(feature = "benchmarks")]
        if complete {
            use crate::support::commit_trace;
            if let (Some(trace), Some(last), Some(end)) =
                (pending.trace, pending.last, commit_trace::now())
            {
                commit_trace::append_ack(
                    trace.region,
                    (trace.first_index, last.index),
                    target,
                    trace.start,
                    end,
                );
            }
        }
        let next = complete.then_some((reader, rx, task));
        Some((reply, next))
    })
    .boxed()
}

pub(in crate::keeper::node) async fn serve(
    raft: AppRaft,
    socket: TcpStream,
    group: RaftGroup,
    target: NodeId,
) {
    let (reader, mut writer) = socket.into_split();
    let (tx, mut rx) = mpsc::channel(MAX_PENDING);
    let window = Arc::new(Semaphore::new(WINDOW_BYTES));
    let (cancel, canceled) = tokio::sync::oneshot::channel::<()>();
    let input = stream::unfold(
        (reader, tx, window),
        |(mut reader, tx, window)| async move {
            let length = wire::read_request_length(&mut reader).await.ok()?;
            let permit = reserve(&window, length).await;
            let bytes =
                tokio::time::timeout(DEFAULT_RPC_TIMEOUT, wire::read_body(&mut reader, length))
                    .await
                    .ok()?
                    .ok()?;
            let request: Request = if length >= LARGE_APPEND {
                tokio::task::spawn_blocking(move || decode(&bytes))
                    .await
                    .ok()?
            } else {
                decode(&bytes)
            }
            .ok()?;
            let index = request.entries.last().map(|entry| entry.log_id.index);
            tx.send((permit, index)).await.ok()?;
            Some((request, (reader, tx, window)))
        },
    )
    .take_until(canceled);
    let mut replies = std::pin::pin!(raft.stream_append(input));
    while let Some(reply) = replies.next().await {
        let Some((_permit, index)) = rx.recv().await else {
            break;
        };
        delay_ack(group, target, index).await;
        let reply: Reply = reply.map(|result| result.map_err(Into::into));
        let Ok(bytes) = encode(&reply) else {
            break;
        };
        if !matches!(
            tokio::time::timeout(DEFAULT_RPC_TIMEOUT, wire::write(&mut writer, &bytes)).await,
            Ok(Ok(()))
        ) {
            break;
        }
    }
    let _ = cancel.send(());
}

pub(in crate::keeper::node) async fn delay_ack(
    group: RaftGroup,
    target: NodeId,
    index: Option<u64>,
) {
    #[cfg(feature = "benchmarks")]
    {
        static DELAY_MS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
        let delay = *DELAY_MS.get_or_init(|| {
            std::env::var("GRANATUM_BENCH_STAGGER_APPEND_ACK_MS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0)
        });
        if delay != 0
            && matches!(group, RaftGroup::Region { .. })
            && matches!(target, 2 | 3)
            && index.is_some_and(|index| index % 32 == 3 - target)
        {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
    }
    #[cfg(not(feature = "benchmarks"))]
    let _ = (group, target, index);
}
