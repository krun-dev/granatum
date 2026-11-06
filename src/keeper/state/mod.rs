#![allow(clippy::result_large_err)]
use crate::keeper::files::{FileRef, LocalStore};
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
mod compaction;
mod gc;
mod reads;
mod snapshots;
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
use crate::keeper::log::{NodeId, RaftTypeConfig};
use crate::model::objects::Fingerprint;
use crate::model::protocol::{
    catalog_commit_object_key, manifest_object_key, validate_logical_database_size,
    CatalogCommitV1, FrozenGenerationV1, RaftCommandV1, ShardStateV1, StreamKeyV1, WalIdentityV1,
    WalTxnRecordV1, CATALOG_FORMAT_VERSION,
};
use openraft::storage::{RaftStateMachine, Snapshot};
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, RaftSnapshotBuilder,
    SnapshotMeta, StorageError, StoredMembership,
};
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
    if region.journal.checkpoint_used {
        return Ok(());
    }
    let seq = region
        .journal
        .region_seq
        .checked_add(1)
        .ok_or_else(|| RpcError::Rejected("Region journal sequence overflow".into()))?;
    let proposed_time = match &payload {
        EventPayload::StreamCreated {
            created_at_micros, ..
        } => *created_at_micros,
        EventPayload::CommitWal { command } => {
            WalTxnRecordV1::decode(command)
                .map_err(RpcError::Protocol)?
                .commit_timestamp_micros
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
    append_journal_bytes(region, changes, seq, committed_at_micros, bytes)
}

fn append_journal_commit(
    region: &mut RegionState,
    changes: &mut StateChanges,
    wal: &crate::model::protocol::ValidatedWalTxn<'_>,
) -> Result<(), RpcError> {
    if region.journal.checkpoint_used {
        return Ok(());
    }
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
    append_journal_bytes(region, changes, seq, time, bytes)
}

fn append_journal_bytes(
    region: &mut RegionState,
    changes: &mut StateChanges,
    seq: u64,
    committed_at_micros: i64,
    bytes: Vec<u8>,
) -> Result<(), RpcError> {
    let unarchived_bytes = region
        .journal
        .unarchived_bytes
        .checked_add(bytes.len() as u64)
        .filter(|bytes| *bytes <= journal::MAX_UNARCHIVED_JOURNAL_BYTES)
        .ok_or(RpcError::ArchiveBackpressure {
            unarchived_bytes: region.journal.unarchived_bytes,
            attempted_bytes: bytes.len() as u64,
            limit_bytes: journal::MAX_UNARCHIVED_JOURNAL_BYTES,
        })?;
    region.journal.unarchived_bytes = unarchived_bytes;
    region.journal.region_seq = seq;
    region.journal.committed_at_micros = committed_at_micros;
    region.journal.event_digest = crate::model::objects::digest(&bytes);
    changes.events.insert(seq, Arc::new(bytes));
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
                .ok_or("archive byte count overflow")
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
            || projection.map(|p| &p.extents) != Some(&journal::segment_extents(&commit, &events)?)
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
    #[serde(skip)]
    pub catalogs: BTreeMap<StreamKeyV1, CatalogStateV1>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CheckpointDecisionV1 {
    pub decision_id: [u8; 32],
    pub catalog_commit_bytes: Vec<u8>,
    pub revision: u64,
    pub previous_catalog_commit_digest: [u8; 32],
    pub base_lsn: u64,
    pub base_manifest_digest: [u8; 32],
    pub head_lsn: u64,
    pub head_commit_digest: [u8; 32],
    pub writer_epoch: u64,
    pub wal_generation: u64,
    pub page_size: u32,
    pub logical_page_count: u32,
    pub manifest_digest: [u8; 32],
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogStateV1 {
    pub sealed: CheckpointDecisionV1,
    /// A catalog commit accepted by Raft but not yet confirmed visible in S3.
    /// Only one publication may be in flight for a stream.
    pub pending_decision: Option<CheckpointDecisionV1>,
}

impl CheckpointDecisionV1 {
    fn validate(&self) -> Result<(), String> {
        if self.decision_id == [0; 32]
            || self.revision == 0
            || self.manifest_digest == [0; 32]
            || self.base_manifest_digest == [0; 32]
            || self.writer_epoch == 0
            || !(512..=65_536).contains(&self.page_size)
            || !self.page_size.is_power_of_two()
            || self.logical_page_count == 0
            || self.base_lsn > self.head_lsn
        {
            return Err("checkpoint decision contains invalid metadata".to_string());
        }
        validate_logical_database_size(self.page_size, self.logical_page_count)?;
        if (self.revision == 1 && self.previous_catalog_commit_digest != [0; 32])
            || (self.revision > 1 && self.previous_catalog_commit_digest == [0; 32])
        {
            return Err("checkpoint decision catalog chain is incomplete".to_string());
        }
        if (self.head_lsn == 0) != (self.head_commit_digest == [0; 32]) {
            return Err("checkpoint decision head digest is invalid".to_string());
        }
        Ok(())
    }

    fn validate_catalog_bytes(&self, identity: &WalIdentityV1) -> Result<(), String> {
        const MAX_CATALOG_COMMIT_BYTES: usize = 64 * 1024;
        identity.validate()?;
        if self.catalog_commit_bytes.is_empty()
            || self.catalog_commit_bytes.len() > MAX_CATALOG_COMMIT_BYTES
        {
            return Err("catalog commit bytes are empty or too large".to_string());
        }
        let observed: [u8; 32] = Fingerprint::digest(&self.catalog_commit_bytes);
        if observed != self.decision_id {
            return Err(
                "checkpoint decision id is not the catalog commit XXH3-128 fingerprint".to_string(),
            );
        }
        let commit: CatalogCommitV1 = serde_json::from_slice(&self.catalog_commit_bytes)
            .map_err(|error| format!("decode catalog commit bytes: {error}"))?;
        let canonical = serde_json::to_vec(&commit)
            .map_err(|error| format!("encode canonical catalog commit: {error}"))?;
        if canonical != self.catalog_commit_bytes {
            return Err("catalog commit bytes are not canonical JSON".to_string());
        }
        let previous_is_valid = if self.revision == 1 {
            commit.previous_revision.is_none()
                && commit.previous_commit_key.is_none()
                && commit.previous_commit_digest.is_none()
                && self.previous_catalog_commit_digest == [0; 32]
        } else {
            commit.previous_revision == Some(self.revision - 1)
                && commit.previous_commit_key.as_deref()
                    == Some(catalog_commit_object_key(identity, self.revision - 1).as_str())
                && commit.previous_commit_digest.as_deref()
                    == Some(hex::encode(self.previous_catalog_commit_digest).as_str())
        };
        if commit.format_version != CATALOG_FORMAT_VERSION
            || commit.revision != self.revision
            || !previous_is_valid
            || commit.manifest_key != manifest_object_key(identity, self.manifest_digest)
            || commit.manifest_digest != hex::encode(self.manifest_digest)
            || commit.archived_lsn != self.head_lsn
            || commit.archived_commit_digest != hex::encode(self.head_commit_digest)
        {
            return Err("catalog commit bytes disagree with checkpoint decision".to_string());
        }
        Ok(())
    }
}

fn validate_catalog_state(head: &ShardStateV1, catalog: &CatalogStateV1) -> Result<(), String> {
    catalog.sealed.validate()?;
    catalog.sealed.validate_catalog_bytes(&head.identity)?;
    let generation_chain_is_valid = match &head.frozen_generation {
        Some(frozen) => {
            catalog.sealed.wal_generation < frozen.wal_generation
                && frozen.wal_generation < head.wal_generation
        }
        None => catalog.sealed.wal_generation < head.wal_generation,
    };
    if catalog.sealed.head_lsn > head.base_lsn
        || (catalog.sealed.head_lsn == head.base_lsn
            && catalog.sealed.manifest_digest != head.base_manifest_digest)
        || catalog.sealed.writer_epoch > head.writer_epoch
        || !generation_chain_is_valid
        || catalog.sealed.page_size != head.page_size
    {
        return Err("sealed catalog decision disagrees with database head".to_string());
    }
    if let Some(pending) = &catalog.pending_decision {
        pending.validate()?;
        pending.validate_catalog_bytes(&head.identity)?;
        let target_matches = match &head.frozen_generation {
            Some(frozen) => {
                pending.wal_generation == frozen.wal_generation
                    && pending.head_lsn == frozen.end_lsn
                    && pending.head_commit_digest == frozen.end_commit_digest
                    && pending.page_size == frozen.page_size
                    && pending.logical_page_count == frozen.logical_page_count
            }
            None => false,
        };
        if pending.base_lsn != head.base_lsn
            || pending.base_manifest_digest != head.base_manifest_digest
            || pending.writer_epoch > head.writer_epoch
            || !target_matches
            || pending.revision != catalog.sealed.revision.saturating_add(1)
            || pending.previous_catalog_commit_digest != catalog.sealed.decision_id
        {
            return Err("pending catalog decision disagrees with database head".to_string());
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct CommitEffect {
    command: Vec<u8>,
    receipt: CommitReceipt,
}

enum ApplyFailure {
    Business(RpcError),
    Storage(StorageError<NodeId>),
}

impl From<RpcError> for ApplyFailure {
    fn from(error: RpcError) -> Self {
        Self::Business(error)
    }
}

impl From<StorageError<NodeId>> for ApplyFailure {
    fn from(error: StorageError<NodeId>) -> Self {
        Self::Storage(error)
    }
}

type ApplyResult<T> = Result<T, ApplyFailure>;

fn finish_apply_result<T>(
    result: ApplyResult<T>,
) -> Result<Result<T, RpcError>, StorageError<NodeId>> {
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(ApplyFailure::Business(error)) => Ok(Err(error)),
        Err(ApplyFailure::Storage(error)) => Err(error),
    }
}

#[derive(Debug, Default)]
struct StateChanges {
    client_receipts: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    events: BTreeMap<u64, Arc<Vec<u8>>>,
    archive_projection: Option<journal::ArchiveProjection>,
    clear_archive_projection: bool,
    gc_journal_through: Option<u64>,
    archive_extents: Vec<(StreamKeyV1, journal::ArchiveExtent)>,
    page_bases: Vec<(StreamKeyV1, u64, InstalledBase)>,
    compaction_plans: BTreeMap<StreamKeyV1, Option<CompactionPlan>>,
    heads: BTreeMap<StreamKeyV1, ShardStateV1>,
    catalogs: BTreeMap<StreamKeyV1, CatalogStateV1>,
    receipt_floors: BTreeMap<StreamKeyV1, u64>,
    commits: BTreeMap<(StreamKeyV1, RequestId), CommitEffect>,
    gc_records_through: BTreeMap<StreamKeyV1, u64>,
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
            catalogs: BTreeMap::new(),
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

    pub fn region_from_checkpoint(checkpoint: RegionCheckpoint) -> Result<Self, String> {
        checkpoint.validate()?;
        let identity = checkpoint.identity;
        let key = StreamKeyV1::from(&identity);
        let region_id = identity.storage_shard_id;
        let shard_incarnation = identity.shard_incarnation;
        let mut shard = ShardStateV1::new(identity)?;
        shard.base_lsn = checkpoint.head_lsn;
        shard.archived_lsn = checkpoint.head_lsn;
        shard.commit_lsn = checkpoint.head_lsn;
        shard.writer_epoch = checkpoint.writer_epoch;
        shard.wal_generation = checkpoint.wal_generation;
        shard.generation_start_lsn = checkpoint.head_lsn;
        shard.generation_start_page_count = checkpoint.logical_page_count;
        shard.generation_command_bytes = 0;
        shard.frozen_generation = None;
        shard.page_size = checkpoint.page_size;
        shard.logical_page_count = checkpoint.logical_page_count;
        shard.commit_digest = checkpoint.commit_digest;
        shard.archived_commit_digest = checkpoint.commit_digest;
        shard.base_manifest_digest = checkpoint.manifest_digest;
        shard.validate()?;
        let sealed = CheckpointDecisionV1 {
            decision_id: checkpoint.decision_id,
            catalog_commit_bytes: checkpoint.catalog_commit_bytes,
            revision: checkpoint.catalog_revision,
            previous_catalog_commit_digest: checkpoint.previous_catalog_commit_digest,
            base_lsn: checkpoint.head_lsn,
            base_manifest_digest: checkpoint.manifest_digest,
            head_lsn: checkpoint.head_lsn,
            head_commit_digest: checkpoint.commit_digest,
            writer_epoch: checkpoint.writer_epoch,
            wal_generation: checkpoint.wal_generation.saturating_sub(1),
            page_size: checkpoint.page_size,
            logical_page_count: checkpoint.logical_page_count,
            manifest_digest: checkpoint.manifest_digest,
        };
        Ok(Self::Region(Box::new(RegionState {
            requests: ReceiptState::default(),
            recovery: RecoveryPublication::default(),
            journal: JournalState {
                checkpoint_used: true,
                ..JournalState::default()
            },
            region_id,
            shard_incarnation,
            streams: BTreeMap::from([(key.clone(), shard)]),
            catalogs: BTreeMap::from([(
                key,
                CatalogStateV1 {
                    sealed,
                    pending_decision: None,
                },
            )]),
        })))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegionCheckpoint {
    pub identity: WalIdentityV1,
    pub decision_id: [u8; 32],
    pub catalog_commit_bytes: Vec<u8>,
    pub previous_catalog_commit_digest: [u8; 32],
    pub catalog_revision: u64,
    pub head_lsn: u64,
    pub writer_epoch: u64,
    pub wal_generation: u64,
    pub page_size: u32,
    pub logical_page_count: u32,
    pub commit_digest: [u8; 32],
    pub manifest_digest: [u8; 32],
}

impl RegionCheckpoint {
    pub fn validate(&self) -> Result<(), String> {
        self.identity.validate()?;
        if self.decision_id == [0; 32]
            || self.catalog_revision == 0
            || self.writer_epoch == 0
            || self.wal_generation == 0
        {
            return Err("checkpoint writer epoch and generation must be positive".to_string());
        }
        if (self.catalog_revision == 1 && self.previous_catalog_commit_digest != [0; 32])
            || (self.catalog_revision > 1 && self.previous_catalog_commit_digest == [0; 32])
        {
            return Err("checkpoint catalog chain is incomplete".to_string());
        }
        let decision = CheckpointDecisionV1 {
            decision_id: self.decision_id,
            catalog_commit_bytes: self.catalog_commit_bytes.clone(),
            revision: self.catalog_revision,
            previous_catalog_commit_digest: self.previous_catalog_commit_digest,
            base_lsn: self.head_lsn,
            base_manifest_digest: self.manifest_digest,
            head_lsn: self.head_lsn,
            head_commit_digest: self.commit_digest,
            writer_epoch: self.writer_epoch,
            wal_generation: self.wal_generation.saturating_sub(1),
            page_size: self.page_size,
            logical_page_count: self.logical_page_count,
            manifest_digest: self.manifest_digest,
        };
        decision.validate()?;
        decision.validate_catalog_bytes(&self.identity)?;
        if self.head_lsn == 0 {
            if self.page_size != 4096
                || self.logical_page_count != 1
                || self.commit_digest != [0; 32]
                || self.manifest_digest == [0; 32]
            {
                return Err("empty checkpoint is missing the canonical EmptyBase".to_string());
            }
        } else if !(512..=65_536).contains(&self.page_size)
            || !self.page_size.is_power_of_two()
            || self.logical_page_count == 0
            || self.commit_digest == [0; 32]
            || self.manifest_digest == [0; 32]
        {
            return Err("non-empty checkpoint is missing geometry or digests".to_string());
        }
        validate_logical_database_size(self.page_size, self.logical_page_count)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistentState {
    magic: [u8; 8],
    format_version: u32,
    last_applied_log: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
    group: GroupState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredSnapshot {
    meta: SnapshotMeta<NodeId, BasicNode>,
    data: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StateMachineSnapshot {
    magic: [u8; 8],
    format_version: u32,
    state: PersistentState,
    heads: Vec<(Vec<u8>, Vec<u8>)>,
    catalogs: Vec<(Vec<u8>, Vec<u8>)>,
    receipt_floors: Vec<(Vec<u8>, u64)>,
    records: Vec<(Vec<u8>, Vec<u8>)>,
    receipts: Vec<(Vec<u8>, Vec<u8>)>,
    journal: Vec<(Vec<u8>, Vec<u8>)>,
    archive_extents: Vec<(Vec<u8>, Vec<u8>)>,
    page_bases: Vec<(Vec<u8>, Vec<u8>)>,
    compaction_plans: Vec<(Vec<u8>, Vec<u8>)>,
    client_receipts: Vec<(Vec<u8>, Vec<u8>)>,
    archive_projection: Option<journal::ArchiveProjection>,
}

fn decode_persistent_state(bytes: &[u8]) -> Result<PersistentState, String> {
    let state: PersistentState = bincode::deserialize(bytes).map_err(|error| {
        format!("incompatible Raft state format; clear the pre-release store: {error}")
    })?;
    if state.magic != PERSISTENT_STATE_MAGIC
        || state.format_version != STATE_MACHINE_SNAPSHOT_VERSION
    {
        return Err("incompatible Raft state format; clear the pre-release store".to_string());
    }
    Ok(state)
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
    pub catalog: CatalogStateV1,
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
    pub generation_command_bytes: u64,
    pub frozen_generation: Option<FrozenGenerationV1>,
    pub page_size: u32,
    pub logical_page_count: u32,
    pub commit_digest: [u8; 32],
    pub last_applied_index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegionRecordsPage {
    pub commands: Vec<Vec<u8>>,
    pub next_lsn: u64,
    pub has_more: bool,
    pub compacted_lsn: u64,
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
    current_snapshot: Arc<RwLock<Option<SnapshotMeta<NodeId, BasicNode>>>>,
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
            snapshot_index: self.snapshot_index.clone(),
            page_indexes: self.page_indexes.clone(),
            gc: self.gc.clone(),
            node_id: self.node_id,
        }
    }
}

fn storage_error(
    subject: ErrorSubject<NodeId>,
    verb: ErrorVerb,
    error: impl fmt::Display,
) -> StorageError<NodeId> {
    StorageError::from_io_error(subject, verb, io::Error::other(error.to_string()))
}

#[cfg(test)]
mod tests;
