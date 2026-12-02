//! Inclusive benchmark-only timings; parallel/nested spans must not be added as wall time.
#[derive(Clone, Copy)]
#[repr(usize)]
pub enum Phase {
    Rpc,
    RaftWait,
    RaftAppend,
    Apply,
    ApplyMetadata,
    PayloadSync,
    Archive,
    ArchiveBuild,
    ArchiveUpload,
    ArchiveDecide,
    ArchiveConfirm,
    Recovery,
    Compaction,
    CompactionSource,
    CompactionUpload,
    RangeRead,
    ObjectGet,
    ObjectPut,
    AdmissionWait,
    ComputePrepare,
    KeeperValidate,
    ApplyCommand,
    RecoveryLoad,
    RecoveryReplay,
    RecoveryPublish,
    ComputePublish,
    CheckpointPublish,
    CheckpointReuse,
    RaftReclaim,
    WalWire,
    WalLogical,
    WalVerifyBases,
    WalIndexBases,
    WriterRenewal,
    WriterRenewalStreams,
    WriterLeaseExpired,
    CommitRpc,
    CommitRpcItems,
}
#[cfg(feature = "benchmarks")]
const PHASES: [&str; 38] = [
    "rpc",
    "raft_wait",
    "raft_append",
    "apply",
    "apply_metadata",
    "payload_sync",
    "archive",
    "archive_build",
    "archive_upload",
    "archive_decide",
    "archive_confirm",
    "recovery",
    "compaction",
    "compaction_source",
    "compaction_upload",
    "range_read",
    "object_get",
    "object_put",
    "admission_wait",
    "compute_prepare",
    "keeper_validate",
    "apply_command",
    "recovery_load",
    "recovery_replay",
    "recovery_publish",
    "compute_publish",
    "checkpoint_publish",
    "checkpoint_reuse",
    "raft_reclaim",
    "wal_wire",
    "wal_logical",
    "wal_verify_bases",
    "wal_index_bases",
    "writer_renewal",
    "writer_renewal_streams",
    "writer_lease_expired",
    "commit_rpc",
    "commit_rpc_items",
];
#[cfg(feature = "benchmarks")]
struct Counter {
    calls: std::sync::atomic::AtomicU64,
    ns: std::sync::atomic::AtomicU64,
    bytes: std::sync::atomic::AtomicU64,
}
#[cfg(feature = "benchmarks")]
static COUNTERS: [Counter; PHASES.len()] = [const {
    Counter {
        calls: std::sync::atomic::AtomicU64::new(0),
        ns: std::sync::atomic::AtomicU64::new(0),
        bytes: std::sync::atomic::AtomicU64::new(0),
    }
}; PHASES.len()];
pub struct Timer {
    #[cfg(feature = "benchmarks")]
    phase: Phase,
    #[cfg(feature = "benchmarks")]
    start: std::time::Instant,
}
impl Timer {
    #[inline]
    pub fn start(phase: Phase) -> Self {
        let _ = phase;
        Self {
            #[cfg(feature = "benchmarks")]
            phase,
            #[cfg(feature = "benchmarks")]
            start: std::time::Instant::now(),
        }
    }
}
impl Drop for Timer {
    fn drop(&mut self) {
        #[cfg(feature = "benchmarks")]
        {
            use std::sync::atomic::Ordering::Relaxed;
            let c = &COUNTERS[self.phase as usize];
            c.calls.fetch_add(1, Relaxed);
            c.ns.fetch_add(
                self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                Relaxed,
            );
        }
    }
}
#[inline]
pub fn bytes(phase: Phase, size: usize) {
    let _ = (phase, size);
    #[cfg(feature = "benchmarks")]
    COUNTERS[phase as usize]
        .bytes
        .fetch_add(size as u64, std::sync::atomic::Ordering::Relaxed);
}
#[inline]
pub fn events(phase: Phase, count: usize) {
    let _ = (phase, count);
    #[cfg(feature = "benchmarks")]
    COUNTERS[phase as usize]
        .calls
        .fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
}
#[cfg(feature = "benchmarks")]
#[derive(serde::Serialize)]
pub struct Sample {
    calls: u64,
    ms: f64,
    bytes: u64,
}
#[cfg(feature = "benchmarks")]
pub fn snapshot() -> std::collections::BTreeMap<&'static str, Sample> {
    use std::sync::atomic::Ordering::Relaxed;
    PHASES
        .iter()
        .enumerate()
        .map(|(i, name)| {
            (
                *name,
                Sample {
                    calls: COUNTERS[i].calls.load(Relaxed),
                    ms: COUNTERS[i].ns.load(Relaxed) as f64 / 1e6,
                    bytes: COUNTERS[i].bytes.load(Relaxed),
                },
            )
        })
        .collect()
}

/// Process-wide Linux CPU ticks and kernel I/O counters, outside timed SQL loops.
#[cfg(feature = "benchmarks")]
pub fn process_usage() -> serde_json::Value {
    let io = std::fs::read_to_string("/proc/self/io")
        .unwrap_or_default()
        .lines()
        .filter_map(|line| line.split_once(':'))
        .filter_map(|(key, value)| {
            value
                .trim()
                .parse::<u64>()
                .ok()
                .map(|v| (key.to_owned(), v))
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields = stat
        .rsplit_once(')')
        .map(|(_, tail)| tail.split_whitespace().collect::<Vec<_>>())
        .unwrap_or_default();
    let ticks = |index: usize| fields.get(index).and_then(|s| s.parse::<u64>().ok());
    let memory = std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .filter_map(|line| line.split_once(':'))
        .filter(|(key, _)| matches!(*key, "VmRSS" | "VmHWM" | "RssAnon" | "RssFile"))
        .filter_map(|(key, value)| {
            value
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
                .map(|bytes| (key.to_owned(), bytes * 1024))
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    serde_json::json!({"cpu_user_ticks":ticks(11),"cpu_system_ticks":ticks(12),"io":io,"memory_bytes":memory})
}
