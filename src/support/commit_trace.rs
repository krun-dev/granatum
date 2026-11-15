//! Bounded, opt-in Keeper timings for the SQL benchmark.
use serde::Serialize;
use std::collections::VecDeque;
use std::sync::{Mutex, OnceLock};

pub(crate) type Region = (u64, u64);
pub(crate) type RequestKey = (u64, [u8; 16]);

#[derive(Clone, Copy, Serialize)]
pub(crate) enum Phase {
    Sync,
    AppendAck,
    Apply,
    ArchiveDecision,
    ArchiveConfirm,
    Commit,
    AppendQueue,
    Append,
    ApplyLock,
    ApplyCommand,
    MetadataWait,
    MetadataUpdate,
    MetadataCommit,
    ApplyComplete,
}

#[derive(Clone, Copy, Serialize)]
pub(crate) enum RequestPhase {
    SqlCommit,
    ComputePrepare,
    ComputeRpc,
    ComputePublish,
    RpcEncode,
    RpcExchange,
    RpcDecode,
    ServerDecode,
    ServerHandle,
    ServerWrite,
    GatewayQueue,
    GatewayReply,
    Proposal,
    Admission,
    RaftEncode,
}

#[derive(Clone, Copy, Serialize)]
struct RequestEvent {
    region: u64,
    request_id: [u8; 16],
    phase: RequestPhase,
    start_ns: u64,
    end_ns: u64,
    index: Option<u64>,
}

#[derive(Clone, Copy, Serialize)]
struct Event {
    phase: Phase,
    first_index: u64,
    last_index: u64,
    start_ns: u64,
    end_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    peer: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    keeper_start_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit_lsns: Option<(u64, u64)>,
}

struct Trace {
    capacity: usize,
    history: Mutex<History>,
}

#[derive(Default)]
struct History {
    events: VecDeque<(Region, Event)>,
    dropped: u64,
    requests: VecDeque<RequestEvent>,
    dropped_requests: u64,
}

fn trace() -> Option<&'static Trace> {
    static TRACE: OnceLock<Option<Trace>> = OnceLock::new();
    TRACE
        .get_or_init(|| {
            (std::env::var("GRANATUM_BENCH_COMMIT_TRACE").as_deref() == Ok("1")).then(|| Trace {
                capacity: std::env::var("GRANATUM_BENCH_COMMIT_TRACE_EVENTS")
                    .ok()
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(8192)
                    .clamp(1024, 1_048_576),
                history: Mutex::new(History::default()),
            })
        })
        .as_ref()
}

pub(crate) fn now() -> Option<u64> {
    trace()?;
    // Only compare these timestamps across processes on the SAME host/boot.
    // Process-relative Instant epochs cannot join Compute and Keeper spans.
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut time) } != 0 {
        return None;
    }
    Some(time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64)
}

thread_local! {
    static SQL_REQUEST: std::cell::Cell<Option<RequestKey>> = const { std::cell::Cell::new(None) };
}

pub(crate) fn sql_begin() -> Option<u64> {
    let start = now()?;
    SQL_REQUEST.with(|key| key.set(None));
    Some(start)
}

pub(crate) fn sql_request(key: RequestKey) {
    if trace().is_some() {
        SQL_REQUEST.with(|slot| slot.set(Some(key)));
    }
}

pub(crate) fn sql_end(start: Option<u64>) {
    if let Some(key) = SQL_REQUEST.with(|slot| slot.take()) {
        request(key, RequestPhase::SqlCommit, start, now(), None);
    }
}

pub(crate) fn request(
    key: RequestKey,
    phase: RequestPhase,
    start: Option<u64>,
    end: Option<u64>,
    index: Option<u64>,
) {
    let (Some(trace), Some(start_ns), Some(end_ns)) = (trace(), start, end) else {
        return;
    };
    let mut history = trace.history.lock().unwrap_or_else(|e| e.into_inner());
    if history.requests.len() == trace.capacity {
        history.requests.pop_front();
        history.dropped_requests += 1;
    }
    history.requests.push_back(RequestEvent {
        region: key.0,
        request_id: key.1,
        phase,
        start_ns,
        end_ns,
        index,
    });
}

pub(crate) fn record(
    region: Region,
    phase: Phase,
    indexes: (u64, u64),
    start_ns: u64,
    end_ns: u64,
) {
    push(
        region,
        Event {
            phase,
            first_index: indexes.0,
            last_index: indexes.1,
            start_ns,
            end_ns,
            peer: None,
            keeper_start_ns: None,
            commit_lsns: None,
        },
    );
}

pub(crate) fn append_ack(
    region: Region,
    indexes: (u64, u64),
    peer: u64,
    start_ns: u64,
    end_ns: u64,
) {
    push(
        region,
        Event {
            phase: Phase::AppendAck,
            first_index: indexes.0,
            last_index: indexes.1,
            start_ns,
            end_ns,
            peer: Some(peer),
            keeper_start_ns: None,
            commit_lsns: None,
        },
    );
}

pub(crate) fn commit(
    region: Region,
    index: u64,
    lsns: (u64, u64),
    keeper_start_ns: u64,
    start_ns: u64,
    end_ns: u64,
) {
    push(
        region,
        Event {
            phase: Phase::Commit,
            first_index: index,
            last_index: index,
            start_ns,
            end_ns,
            peer: None,
            keeper_start_ns: Some(keeper_start_ns),
            commit_lsns: Some(lsns),
        },
    );
}

fn push(region: Region, event: Event) {
    if let Some(trace) = trace() {
        let mut history = trace.history.lock().unwrap_or_else(|e| e.into_inner());
        if history.events.len() == trace.capacity {
            history.events.pop_front();
            history.dropped += 1;
        }
        history.events.push_back((region, event));
    }
}

#[derive(Serialize)]
pub(crate) struct Snapshot {
    enabled: bool,
    dropped: u64,
    events: Vec<Event>,
    clock: &'static str,
    requests: Vec<RequestEvent>,
    dropped_requests: u64,
}

pub(crate) fn snapshot(region: Region) -> Snapshot {
    let Some(trace) = trace() else {
        return Snapshot {
            enabled: false,
            dropped: 0,
            events: Vec::new(),
            clock: "CLOCK_MONOTONIC same-host only",
            requests: Vec::new(),
            dropped_requests: 0,
        };
    };
    let history = trace.history.lock().unwrap_or_else(|e| e.into_inner());
    Snapshot {
        enabled: true,
        dropped: history.dropped,
        events: history
            .events
            .iter()
            .filter_map(|(group, event)| (*group == region).then_some(*event))
            .collect(),
        clock: "CLOCK_MONOTONIC same-host only",
        requests: history
            .requests
            .iter()
            .filter(|event| event.region == region.0)
            .copied()
            .collect(),
        dropped_requests: history.dropped_requests,
    }
}
