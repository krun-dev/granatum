//! Bounded, opt-in Keeper timings for the SQL benchmark.
use serde::Serialize;
use std::collections::VecDeque;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

const CAPACITY: usize = 8192;
pub(crate) type Region = (u64, u64);

#[derive(Clone, Copy, Serialize)]
pub(crate) enum Phase {
    Sync,
    AppendAck,
    Apply,
    ArchiveDecision,
    ArchiveConfirm,
    Commit,
    SnapshotRead,
    SnapshotValidate,
    SnapshotEncode,
    SnapshotPublish,
    ApplyFileLock,
    ApplyMetadata,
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
    epoch: Instant,
    history: Mutex<History>,
}

#[derive(Default)]
struct History {
    events: VecDeque<(Region, Event)>,
    dropped: u64,
}

fn trace() -> Option<&'static Trace> {
    static TRACE: OnceLock<Option<Trace>> = OnceLock::new();
    TRACE
        .get_or_init(|| {
            (std::env::var("GRANATUM_BENCH_COMMIT_TRACE").as_deref() == Ok("1")).then(|| Trace {
                epoch: Instant::now(),
                history: Mutex::new(History {
                    events: VecDeque::with_capacity(CAPACITY),
                    dropped: 0,
                }),
            })
        })
        .as_ref()
}

pub(crate) fn now() -> Option<u64> {
    trace().map(|t| t.epoch.elapsed().as_nanos() as u64)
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

pub(crate) fn record_slow(region: Option<(Region, u64)>, phase: Phase, start: Option<u64>) {
    if let (Some((region, index)), Some(start), Some(end)) = (region, start, now()) {
        if end - start >= 250_000 {
            record(region, phase, (index, index), start, end);
        }
    }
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
        if history.events.len() == CAPACITY {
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
}

pub(crate) fn snapshot(region: Region) -> Snapshot {
    let Some(trace) = trace() else {
        return Snapshot {
            enabled: false,
            dropped: 0,
            events: Vec::new(),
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
    }
}
