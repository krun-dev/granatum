#![allow(clippy::result_large_err)]
use crate::keeper::files::{FileRef, LocalStore};
mod anchors;
mod commands;
mod page_index;
mod recovery;
mod requests;
use crate::model::request::{ReceiptState, RequestReceipt, RequestToken};
pub use recovery::RecoveryPublication;
mod open;
mod schema;
use commands::encode_response;
pub use commands::{decode_response, encode_request, RaftAppRequest, RaftAppResponse};
use schema::*;

mod apply;
mod archive;
mod checkpoint;
mod compaction;
mod gc;
mod reads;
mod snapshot_rows;
mod snapshots;
use checkpoint::read_snapshot;
use snapshots::*;

use crate::formats::page_base::InstalledBase;
use crate::model::compaction::{BaseVersion, CompactionPlan, InstallBaseRequest, Position};
use crate::storage::reader::PageLookup;

use crate::formats::journal::{
    self, ArchiveCommit, EventPayload, JournalBatch, JournalState, PendingArchive, RegionEvent,
};
use crate::keeper::client::{
    AppendCommitRequest, ClusterMap, CommitReceipt, CommitStatus, RequestId, RpcError,
    MAX_REGION_READ_PAGES,
};
use crate::keeper::log::{Entry, LogId, NodeId, RaftTypeConfig};
use crate::model::protocol::{ShardStateV1, StreamKeyV1, WalIdentityV1, WalTxnRecordV1};
use openraft::storage::RaftStateMachine;
use openraft::{EntryPayload, ErrorSubject, ErrorVerb, RaftSnapshotBuilder, StorageError};
type SnapshotMeta = openraft::type_config::alias::SnapshotMetaOf<RaftTypeConfig>;
type Snapshot = openraft::type_config::alias::SnapshotOf<RaftTypeConfig, Cursor<Vec<u8>>>;
type StoredMembership = openraft::type_config::alias::StoredMembershipOf<RaftTypeConfig>;
use redb::{Durability, ReadableTable, TableDefinition, TableHandle};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, Cursor};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::RwLock;

fn ensure_snapshot_budget_with_limit(size: usize, limit: usize) -> Result<(), String> {
    if size > limit {
        Err("Raft snapshot exceeds the total serialized safety limit".to_string())
    } else {
        Ok(())
    }
}

fn ensure_snapshot_budget(size: usize) -> Result<(), String> {
    ensure_snapshot_budget_with_limit(size, MAX_SNAPSHOT_BYTES)
}
type GcMarker = (StreamKeyV1, Vec<u8>, u64);

fn append_journal_event(
    region: &mut RegionState,
    changes: &mut StateChanges,
    payload: EventPayload,
) -> Result<(), RpcError> {
    let seq = region
        .journal
        .region_seq
        .checked_add(1)
        .ok_or_else(|| RpcError::Rejected("Region journal sequence overflow".into()))?;
    let proposed_time = match &payload {
        EventPayload::StreamCreated {
            created_at_micros, ..
        } => *created_at_micros,
        EventPayload::CommitWal { .. } => {
            return Err(RpcError::Protocol(
                "WAL events require a validated command".into(),
            ));
        }
        EventPayload::RequestCompleted { now, .. } => *now,
        EventPayload::ReceiptExpiryAdvanced { cutoff, .. } => *cutoff,
        _ => region.journal.committed_at_micros,
    };
    let committed_at_micros = proposed_time.max(region.journal.committed_at_micros);
    let event = RegionEvent {
        committed_at_micros,
        region_seq: seq,
        previous_digest: region.journal.event_digest,
        payload,
    };
    let bytes = event.encode().map_err(RpcError::Protocol)?;
    append_journal_bytes(
        region,
        changes,
        seq,
        committed_at_micros,
        JournalWrite {
            bytes: Arc::new(bytes),
            record: None,
        },
    )
}

fn append_journal_commit(
    region: &mut RegionState,
    changes: &mut StateChanges,
    wal: &crate::model::protocol::ValidatedWalTxn<'_>,
    stream: &StreamKeyV1,
) -> Result<(), RpcError> {
    let seq = region
        .journal
        .region_seq
        .checked_add(1)
        .ok_or_else(|| RpcError::Rejected("Region journal sequence overflow".into()))?;
    let time = wal
        .record()
        .commit_timestamp_micros
        .max(region.journal.committed_at_micros);
    let bytes = RegionEvent::encode_validated_wal(seq, region.journal.event_digest, time, wal)
        .map_err(RpcError::Protocol)?;
    let offset = bytes.len() - wal.encoded().len();
    let key = stream_record_key(stream, wal.record().commit_lsn).map_err(RpcError::Protocol)?;
    append_journal_bytes(
        region,
        changes,
        seq,
        time,
        JournalWrite {
            bytes: Arc::new(bytes),
            record: Some((key, offset)),
        },
    )
}

fn append_journal_bytes(
    region: &mut RegionState,
    changes: &mut StateChanges,
    seq: u64,
    committed_at_micros: i64,
    event: JournalWrite,
) -> Result<(), RpcError> {
    let length = event.bytes.len() as u64;
    let unarchived_bytes = region
        .journal
        .unarchived_bytes
        .checked_add(length)
        .filter(|bytes| *bytes <= journal::MAX_UNARCHIVED_JOURNAL_BYTES)
        .ok_or(RpcError::ArchiveBackpressure {
            unarchived_bytes: region.journal.unarchived_bytes,
            attempted_bytes: length,
            limit_bytes: journal::MAX_UNARCHIVED_JOURNAL_BYTES,
        })?;
    region.journal.unarchived_bytes = unarchived_bytes;
    region.journal.region_seq = seq;
    region.journal.committed_at_micros = committed_at_micros;
    region.journal.event_digest = crate::model::objects::digest(&event.bytes);
    changes.events.insert(seq, event);
    Ok(())
}

fn decode_journal_counter(bytes: &[u8]) -> Result<u64, String> {
    Ok(u64::from_be_bytes(
        bytes
            .try_into()
            .map_err(|_| "invalid journal counter length")?,
    ))
}

fn validate_journal_rows(
    state: &JournalState,
    rows: &[(Vec<u8>, Vec<u8>)],
    region_id: u64,
    incarnation: u64,
    projection: Option<&journal::ArchiveProjection>,
    anchors: &journal::AnchorMap,
) -> Result<(), String> {
    if state.archived_seq > state.region_seq
        || rows.len() as u64 != state.region_seq - state.archived_seq
    {
        return Err("snapshot Region journal suffix/cursor mismatch".into());
    }
    let empty_archive = state.archived_seq == 0;
    if empty_archive != (state.archive_revision == 0)
        || empty_archive != (state.archived_event_digest == [0; 32])
        || empty_archive != (state.archive_commit_digest == [0; 32])
        || empty_archive != (state.segment_digest == [0; 32])
    {
        return Err("snapshot Region journal archive anchor mismatch".into());
    }
    let mut previous = state.archived_event_digest;
    let mut unarchived_bytes = 0u64;
    for (index, (key, bytes)) in rows.iter().enumerate() {
        unarchived_bytes = unarchived_bytes
            .checked_add(bytes.len() as u64)
            .ok_or("journal byte count overflow")?;
        let seq = state
            .archived_seq
            .checked_add(index as u64 + 1)
            .ok_or("journal sequence overflow")?;
        let event = RegionEvent::decode(bytes)?;
        let identity = event.payload.identity()?;
        if key.as_slice() != seq.to_be_bytes()
            || event.region_seq != seq
            || event.previous_digest != previous
            || identity.storage_shard_id != region_id
            || identity.shard_incarnation != incarnation
        {
            return Err("snapshot Region journal suffix has an identity or chain conflict".into());
        }
        previous = crate::model::objects::digest(bytes);
    }
    if unarchived_bytes != state.unarchived_bytes
        || unarchived_bytes > journal::MAX_UNARCHIVED_JOURNAL_BYTES
        || previous != state.event_digest
    {
        return Err("snapshot Region journal backlog/digest mismatch".into());
    }
    if state.pending.is_some() != projection.is_some() {
        return Err("archive decision/projection presence mismatch".into());
    }
    if let Some(pending) = &state.pending {
        let commit = ArchiveCommit::decode(&pending.bytes)?;
        if commit.namespace.region_id != region_id
            || commit.namespace.incarnation != incarnation
            || commit.revision
                != state
                    .archive_revision
                    .checked_add(1)
                    .ok_or("archive revision overflow")?
            || commit.first_seq
                != state
                    .archived_seq
                    .checked_add(1)
                    .ok_or("archive sequence overflow")?
            || commit.last_seq > state.region_seq
            || commit.previous_commit_digest != state.archive_commit_digest
            || commit.previous_segment_digest != state.segment_digest
            || commit.first_previous_event_digest != state.archived_event_digest
        {
            return Err("snapshot pending archive disagrees with journal cursor".into());
        }
        let count = usize::try_from(commit.last_seq - state.archived_seq)
            .map_err(|_| "pending archive count overflow")?;
        let events: Vec<_> = rows
            .get(..count)
            .ok_or("pending archive events missing")?
            .iter()
            .map(|(_, bytes)| bytes.clone())
            .collect();
        let bytes = events.iter().try_fold(0u64, |total, event| {
            total
                .checked_add(event.len() as u64)
                .ok_or_else(|| "archive byte count overflow".to_string())
        })?;
        let (range, last, watermarks) = journal::summarize(
            &events,
            commit.first_seq,
            commit.first_previous_event_digest,
        )?;
        if bytes != pending.event_bytes
            || range != commit.event_range_digest
            || last != commit.last_event_digest
            || projection.map(|p| &p.watermarks) != Some(&watermarks)
            || projection.map(|p| &p.extents)
                != Some(&journal::analyze_segment_with_anchors(&commit, &events, anchors)?.0)
            || journal::summary_digest(&watermarks) != commit.stream_summary_digest
        {
            return Err("snapshot pending archive projection mismatch".into());
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegionState {
    pub journal: JournalState,
    pub requests: ReceiptState,
    pub recovery: RecoveryPublication,
    pub region_id: u64,
    pub shard_incarnation: u64,
    /// Creation-only seed. Per-stream heads are persisted in DB_HEAD_TABLE and
    /// this map is drained before the small group metadata is serialized.
    #[serde(skip)]
    pub streams: BTreeMap<StreamKeyV1, ShardStateV1>,
}

enum ApplyFailure {
    Business(RpcError),
    Storage(StorageError<RaftTypeConfig>),
}

impl From<RpcError> for ApplyFailure {
    fn from(error: RpcError) -> Self {
        Self::Business(error)
    }
}

impl From<StorageError<RaftTypeConfig>> for ApplyFailure {
    fn from(error: StorageError<RaftTypeConfig>) -> Self {
        Self::Storage(error)
    }
}

type ApplyResult<T> = Result<T, ApplyFailure>;

fn finish_apply_result<T>(
    result: ApplyResult<T>,
) -> Result<Result<T, RpcError>, StorageError<RaftTypeConfig>> {
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(ApplyFailure::Business(error)) => Ok(Err(error)),
        Err(ApplyFailure::Storage(error)) => Err(error),
    }
}

#[derive(Debug)]
struct JournalWrite {
    bytes: Arc<Vec<u8>>,
    // Stream/Lsn key and WAL offset derived from the validated command.
    record: Option<(Vec<u8>, usize)>,
}

#[derive(Debug, Default)]
struct StateChanges {
    anchors: BTreeMap<[u8; 12], anchors::Change>,
    client_receipts: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    events: BTreeMap<u64, JournalWrite>,
    archive_projection: Option<journal::ArchiveProjection>,
    clear_archive_projection: bool,
    gc_journal_through: Option<u64>,
    archive_extents: Vec<(StreamKeyV1, journal::ArchiveExtent)>,
    page_bases: Vec<(StreamKeyV1, u64, InstalledBase)>,
    compaction_plans: BTreeMap<StreamKeyV1, Option<CompactionPlan>>,
    heads: BTreeMap<StreamKeyV1, ShardStateV1>,
    receipt_floors: BTreeMap<StreamKeyV1, u64>,
    commits: BTreeMap<(StreamKeyV1, u64), CommitReceipt>,
    gc_history_through: BTreeMap<StreamKeyV1, u64>,
    gc_receipts_through: BTreeMap<StreamKeyV1, u64>,
}

impl RegionState {
    fn new(identity: WalIdentityV1) -> Result<Self, String> {
        identity.validate()?;
        let key = StreamKeyV1::from(&identity);
        let region_id = identity.storage_shard_id;
        let shard_incarnation = identity.shard_incarnation;
        let mut streams = BTreeMap::new();
        streams.insert(key, ShardStateV1::new(identity)?);
        Ok(Self {
            region_id,
            shard_incarnation,
            streams,
            journal: JournalState::default(),
            requests: ReceiptState::default(),
            recovery: RecoveryPublication::default(),
        })
    }

    fn bootstrap(identity: WalIdentityV1, commands: &[Vec<u8>]) -> Result<Self, String> {
        if !commands.is_empty() {
            return Err(
                "pre-release inline Region bootstrap was removed; initialize through Raft"
                    .to_string(),
            );
        }
        Self::new(identity)
    }

    fn validate_region_identity(&self, identity: &WalIdentityV1) -> Result<(), RpcError> {
        identity.validate().map_err(RpcError::Protocol)?;
        if identity.storage_shard_id != self.region_id {
            return Err(RpcError::Rejected(
                "request belongs to another Region".to_string(),
            ));
        }
        if identity.shard_incarnation != self.shard_incarnation {
            return Err(RpcError::Rejected(
                "request has a stale shard incarnation".into(),
            ));
        }
        Ok(())
    }
}

fn validate_stream_placement(
    head: &ShardStateV1,
    identity: &WalIdentityV1,
) -> Result<(), RpcError> {
    if StreamKeyV1::from(&head.identity) != StreamKeyV1::from(identity)
        || head.identity.storage_shard_id != identity.storage_shard_id
        || head.identity.shard_incarnation != identity.shard_incarnation
    {
        return Err(RpcError::Rejected(
            "database head routing identity mismatch".to_string(),
        ));
    }
    if head.identity.placement_epoch != identity.placement_epoch {
        return Err(RpcError::StalePlacement {
            current_epoch: head.identity.placement_epoch,
        });
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GroupState {
    Meta {
        cluster_map: Option<ClusterMap>,
        regions: BTreeMap<u64, WalIdentityV1>,
    },
    Region(Box<RegionState>),
}

impl GroupState {
    pub fn meta() -> Self {
        Self::Meta {
            cluster_map: None,
            regions: BTreeMap::new(),
        }
    }

    pub fn region(identity: WalIdentityV1, commands: &[Vec<u8>]) -> Result<Self, String> {
        Ok(Self::Region(Box::new(RegionState::bootstrap(
            identity, commands,
        )?)))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistentState {
    magic: [u8; 8],
    format_version: u32,
    last_applied_log: Option<LogId>,
    last_membership: StoredMembership,
    group: GroupState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredSnapshot {
    meta: SnapshotMeta,
    #[serde(with = "serde_bytes")]
    data: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StateMachineSnapshot {
    anchors: Vec<anchors::SnapshotAnchor>,
    magic: [u8; 8],
    format_version: u32,
    state: PersistentState,
    #[serde(with = "snapshot_rows")]
    heads: Vec<(Vec<u8>, Vec<u8>)>,
    receipt_floors: Vec<(Vec<u8>, u64)>,
    #[serde(with = "snapshot_rows")]
    receipts: Vec<(Vec<u8>, Vec<u8>)>,
    #[serde(with = "snapshot_rows")]
    journal: Vec<(Vec<u8>, Vec<u8>)>,
    #[serde(with = "snapshot_rows")]
    archive_extents: Vec<(Vec<u8>, Vec<u8>)>,
    #[serde(with = "snapshot_rows")]
    page_bases: Vec<(Vec<u8>, Vec<u8>)>,
    #[serde(with = "snapshot_rows")]
    compaction_plans: Vec<(Vec<u8>, Vec<u8>)>,
    #[serde(with = "snapshot_rows")]
    client_receipts: Vec<(Vec<u8>, Vec<u8>)>,
    archive_projection: Option<journal::ArchiveProjection>,
}

pub struct CompactionContext {
    pub expected_base: BaseVersion,
    pub target: Position,
    pub logical_page_count: u32,
    pub journal: JournalState,
    pub previous: Option<InstalledBase>,
    pub pending: Option<CompactionPlan>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegionView {
    pub identity: WalIdentityV1,
    pub base_lsn: u64,
    pub base_manifest_digest: [u8; 32],
    pub archived_lsn: u64,
    pub commit_lsn: u64,
    pub writer_epoch: u64,
    pub writer_owner: [u8; 32],
    pub wal_generation: u64,
    pub generation_start_lsn: u64,
    pub generation_start_page_count: u32,
    pub wal_session_command_bytes: u64,
    pub page_size: u32,
    pub logical_page_count: u32,
    pub commit_digest: [u8; 32],
    pub last_applied_index: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegionStorageStats {
    pub compacted_lsn: u64,
    pub retained_records: u64,
    pub retained_bytes: u64,
    pub oldest_lsn: Option<u64>,
}

#[derive(Debug)]
pub struct PersistentStateMachine {
    database: Arc<LocalStore>,
    state: Arc<RwLock<PersistentState>>,
    current_snapshot: Arc<RwLock<Option<SnapshotMeta>>>,
    staged_archive: Arc<Mutex<Option<journal::PreparedArchive>>>,
    snapshot_index: Arc<AtomicU64>,
    page_indexes: Arc<Mutex<page_index::PageIndexes>>,
    gc: Arc<GcController>,
    node_id: NodeId,
}

pub(crate) fn retained_file_ids(
    tx: &redb::ReadTransaction,
) -> Result<std::collections::BTreeSet<u64>, String> {
    let mut ids = std::collections::BTreeSet::new();
    if !tx
        .list_tables()
        .map_err(|e| e.to_string())?
        .any(|t| t.name() == STATE_TABLE.name())
    {
        return Ok(ids);
    }
    for definition in [JOURNAL_TABLE, REGION_RECORD_TABLE] {
        let table = tx.open_table(definition).map_err(|e| e.to_string())?;
        for row in table.iter().map_err(|e| e.to_string())? {
            let (_, value) = row.map_err(|e| e.to_string())?;
            ids.insert(FileRef::decode(value.value())?.id);
        }
    }
    let anchors = tx
        .open_table(PAGE_ANCHOR_TABLE)
        .map_err(|e| e.to_string())?;
    for row in anchors.iter().map_err(|e| e.to_string())? {
        let (_, value) = row.map_err(|e| e.to_string())?;
        let anchor: anchors::Anchor =
            bincode::deserialize(value.value()).map_err(|e| e.to_string())?;
        ids.insert(FileRef::decode(&anchor.reference)?.id);
    }
    let table = tx.open_table(STATE_TABLE).map_err(|e| e.to_string())?;
    if let Some(value) = table
        .get(ARCHIVE_PROJECTION_KEY)
        .map_err(|e| e.to_string())?
    {
        ids.insert(FileRef::decode(value.value())?.id);
    }
    Ok(ids)
}

#[derive(Debug)]
pub(crate) struct GcController {
    signals: Arc<GcSignals>,
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
}

#[derive(Debug)]
struct GcSignals {
    running: AtomicBool,
    requested: AtomicBool,
    cancelled: AtomicBool,
}

impl GcController {
    fn new() -> Self {
        Self {
            signals: Arc::new(GcSignals {
                running: AtomicBool::new(false),
                requested: AtomicBool::new(false),
                cancelled: AtomicBool::new(false),
            }),
            worker: Mutex::new(None),
        }
    }
}

impl Drop for GcController {
    fn drop(&mut self) {
        self.signals.cancelled.store(true, Ordering::Release);
        let slot = self
            .worker
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let worker = slot.take();
        if let Some(worker) = worker {
            // The worker owns only GcSignals plus the database, never the
            // controller, so controller drop cannot run on the worker itself.
            let _ = worker.join();
        }
    }
}

struct GcRunGuard {
    signals: Arc<GcSignals>,
}

impl Drop for GcRunGuard {
    fn drop(&mut self) {
        self.signals.running.store(false, Ordering::Release);
    }
}

impl Clone for PersistentStateMachine {
    fn clone(&self) -> Self {
        Self {
            database: self.database.clone(),
            state: self.state.clone(),
            current_snapshot: self.current_snapshot.clone(),
            staged_archive: self.staged_archive.clone(),
            snapshot_index: self.snapshot_index.clone(),
            page_indexes: self.page_indexes.clone(),
            gc: self.gc.clone(),
            node_id: self.node_id,
        }
    }
}

fn storage_error(
    subject: ErrorSubject<RaftTypeConfig>,
    verb: ErrorVerb,
    error: impl fmt::Display,
) -> StorageError<RaftTypeConfig> {
    StorageError::from_io_error(subject, verb, io::Error::other(error.to_string()))
}

#[cfg(test)]
mod tests;
