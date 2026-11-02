#![allow(clippy::result_large_err)]

use crate::journal::{
    self, ArchiveCommit, EventPayload, JournalBatch, JournalState, PendingArchive, RegionEvent,
};
use crate::keeper::{
    AppendCommitRequest, ClusterMap, CommitReceipt, CommitStatus, RequestId, RpcError,
    MAX_REGION_READ_PAGES,
};
use crate::protocol::{
    catalog_commit_object_key, manifest_object_key, validate_logical_database_size,
    CatalogCommitV1, FrozenGenerationV1, RaftCommandV1, ShardStateV1, StreamKeyV1, WalIdentityV1,
    WalTxnRecordV1, CATALOG_FORMAT_VERSION,
};
use crate::raft_store::{NodeId, RaftTypeConfig};
use openraft::storage::{RaftStateMachine, Snapshot};
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, RaftSnapshotBuilder,
    SnapshotMeta, StorageError, StoredMembership,
};
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition, TableHandle};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, Cursor};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::RwLock;

const STATE_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_state_machine_v11");
const REGION_RECORD_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("region_records_v11");
const REGION_RECEIPT_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("region_receipts_v11");
const REGION_REQUEST_TABLE: TableDefinition<&[u8], u64> =
    TableDefinition::new("region_request_index_v11");
const DB_HEAD_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("db_heads_v11");
const DB_CATALOG_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("db_catalog_v11");
const DB_RECEIPT_FLOOR_TABLE: TableDefinition<&[u8], u64> =
    TableDefinition::new("db_receipt_floor_v11");
const DB_RECORD_GC_TABLE: TableDefinition<&[u8], u64> = TableDefinition::new("db_record_gc_v11");
const DB_RECEIPT_GC_TABLE: TableDefinition<&[u8], u64> = TableDefinition::new("db_receipt_gc_v11");
const JOURNAL_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("region_journal_v11");
const ARCHIVE_EXTENT_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("archive_extents_v11");
const STATE_KEY: &str = "state";
const SNAPSHOT_KEY: &str = "snapshot";
const ARCHIVE_PROJECTION_KEY: &str = "pending_archive_projection";
const JOURNAL_GC_KEY: &str = "journal_gc_through";
const JOURNAL_LOCAL_BYTES_KEY: &str = "journal_local_bytes";
const STATE_MACHINE_SNAPSHOT_MAGIC: [u8; 8] = *b"GRSM0011";
const SNAPSHOT_DATA_MAGIC: [u8; 8] = *b"GRSD0011";
const SNAPSHOT_DATA_HEADER_BYTES: usize = 8 + 4 + 8 + 32 + 32;
const STATE_MACHINE_SNAPSHOT_VERSION: u32 = 11;
#[cfg(not(test))]
const RECEIPT_RETENTION_LSNS: u64 = 4096;
#[cfg(test)]
const RECEIPT_RETENTION_LSNS: u64 = 3;
const PERSISTENT_STATE_MAGIC: [u8; 8] = *b"GRST0011";
const MAX_SNAPSHOT_ROWS: usize = 2_000_000;
const MAX_SNAPSHOT_BYTES: usize = 512 * 1024 * 1024;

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
    let event = RegionEvent {
        region_seq: seq,
        previous_digest: region.journal.event_digest,
        payload,
    };
    let bytes = event.encode().map_err(RpcError::Protocol)?;
    let unarchived_bytes = region.journal.unarchived_bytes.checked_add(bytes.len() as u64)
        .filter(|bytes| *bytes <= journal::MAX_UNARCHIVED_JOURNAL_BYTES)
        .ok_or_else(|| RpcError::Rejected("unarchived Region journal backlog limit reached; archive confirmation is required before accepting more writes".into()))?;
    region.journal.unarchived_bytes = unarchived_bytes;
    region.journal.region_seq = seq;
    region.journal.event_digest = journal::digest(&bytes);
    changes.events.insert(seq, bytes);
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
        previous = journal::digest(bytes);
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

fn encode_stream_key(stream: &StreamKeyV1) -> Result<Vec<u8>, String> {
    stream.validate()?;
    let mut key = vec![1];
    for value in [&stream.tenant_id, &stream.db_id, &stream.timeline_id] {
        let length = u16::try_from(value.len())
            .map_err(|_| "stream key component is too long".to_string())?;
        key.extend_from_slice(&length.to_be_bytes());
        key.extend_from_slice(value.as_bytes());
    }
    Ok(key)
}

fn decode_stream_key(key: &[u8]) -> Result<StreamKeyV1, String> {
    if key.first() != Some(&1) {
        return Err("unsupported stream key version".to_string());
    }
    let mut offset = 1usize;
    let mut components = Vec::with_capacity(3);
    for _ in 0..3 {
        let end = offset
            .checked_add(2)
            .ok_or_else(|| "stream key length overflow".to_string())?;
        let length_bytes: [u8; 2] = key
            .get(offset..end)
            .ok_or_else(|| "truncated stream key length".to_string())?
            .try_into()
            .unwrap();
        offset = end;
        let length = u16::from_be_bytes(length_bytes) as usize;
        let end = offset
            .checked_add(length)
            .ok_or_else(|| "stream key length overflow".to_string())?;
        let value = std::str::from_utf8(
            key.get(offset..end)
                .ok_or_else(|| "truncated stream key component".to_string())?,
        )
        .map_err(|_| "stream key component is not UTF-8".to_string())?;
        components.push(value.to_string());
        offset = end;
    }
    if offset != key.len() {
        return Err("stream key has trailing bytes".to_string());
    }
    let stream = StreamKeyV1 {
        tenant_id: components.remove(0),
        db_id: components.remove(0),
        timeline_id: components.remove(0),
    };
    stream.validate()?;
    Ok(stream)
}

fn stream_record_key(stream: &StreamKeyV1, lsn: u64) -> Result<Vec<u8>, String> {
    let mut key = encode_stream_key(stream)?;
    key.extend_from_slice(&lsn.to_be_bytes());
    Ok(key)
}

fn stream_request_key(stream: &StreamKeyV1, request_id: RequestId) -> Result<Vec<u8>, String> {
    let mut key = encode_stream_key(stream)?;
    key.extend_from_slice(&request_id);
    Ok(key)
}

fn record_key_lsn(stream: &StreamKeyV1, key: &[u8]) -> Result<u64, String> {
    let prefix = encode_stream_key(stream)?;
    if key.len() != prefix.len() + 8 || !key.starts_with(&prefix) {
        return Err("invalid Region record key".to_string());
    }
    Ok(u64::from_be_bytes(key[prefix.len()..].try_into().unwrap()))
}

fn stream_key_range(
    stream: &StreamKeyV1,
    first: u64,
    last: u64,
) -> Result<(Vec<u8>, Vec<u8>), String> {
    Ok((
        stream_record_key(stream, first)?,
        stream_record_key(stream, last)?,
    ))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RaftAppRequest {
    RegisterRegion {
        identity: WalIdentityV1,
        map: ClusterMap,
    },
    DecideArchive {
        commit_bytes: Vec<u8>,
    },
    ConfirmArchiveCommit {
        decision_digest: [u8; 32],
    },
    SetClusterMap {
        map: ClusterMap,
    },
    Commit {
        request: AppendCommitRequest,
    },
    FreezeGeneration {
        identity: WalIdentityV1,
        expected_head_lsn: u64,
        expected_head_commit_digest: [u8; 32],
        new_generation: u64,
    },
    RotateWalSession {
        identity: WalIdentityV1,
        expected_head_lsn: u64,
        expected_head_commit_digest: [u8; 32],
    },
    DecideCheckpoint {
        identity: WalIdentityV1,
        decision_id: [u8; 32],
        catalog_commit_bytes: Vec<u8>,
        revision: u64,
        head_lsn: u64,
        head_commit_digest: [u8; 32],
        manifest_digest: [u8; 32],
    },
    ConfirmPublished {
        identity: WalIdentityV1,
        decision_id: [u8; 32],
    },
    InitializeBase {
        identity: WalIdentityV1,
        decision_id: [u8; 32],
        catalog_commit_bytes: Vec<u8>,
        manifest_digest: [u8; 32],
        page_size: u32,
        logical_page_count: u32,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RaftAppResponse {
    ArchiveDecision(Result<[u8; 32], RpcError>),
    ArchiveConfirmed(Result<[u8; 32], RpcError>),
    Empty,
    MetaRevision(Result<u64, RpcError>),
    Commit(Result<CommitReceipt, RpcError>),
    GenerationFrozen(Result<FrozenGenerationV1, RpcError>),
    WalSessionRotated(Result<u64, RpcError>),
    Decision(Result<[u8; 32], RpcError>),
    Published(Result<[u8; 32], RpcError>),
    Base(Result<[u8; 32], RpcError>),
}

pub fn encode_request(request: &RaftAppRequest) -> Result<Vec<u8>, String> {
    bincode::serialize(request).map_err(|error| format!("encode Raft application request: {error}"))
}

pub fn decode_response(bytes: &[u8]) -> Result<RaftAppResponse, String> {
    bincode::deserialize(bytes)
        .map_err(|error| format!("decode Raft application response: {error}"))
}

fn encode_response(response: &RaftAppResponse) -> Result<Vec<u8>, String> {
    bincode::serialize(response)
        .map_err(|error| format!("encode Raft application response: {error}"))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegionState {
    pub journal: JournalState,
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
    pub previous_catalog_commit_sha: [u8; 32],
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
        if (self.revision == 1 && self.previous_catalog_commit_sha != [0; 32])
            || (self.revision > 1 && self.previous_catalog_commit_sha == [0; 32])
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
        let observed: [u8; 32] = Sha256::digest(&self.catalog_commit_bytes).into();
        if observed != self.decision_id {
            return Err("checkpoint decision id is not the catalog commit SHA-256".to_string());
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
                && commit.previous_commit_sha256.is_none()
                && self.previous_catalog_commit_sha == [0; 32]
        } else {
            commit.previous_revision == Some(self.revision - 1)
                && commit.previous_commit_key.as_deref()
                    == Some(catalog_commit_object_key(identity, self.revision - 1).as_str())
                && commit.previous_commit_sha256.as_deref()
                    == Some(hex::encode(self.previous_catalog_commit_sha).as_str())
        };
        if commit.format_version != CATALOG_FORMAT_VERSION
            || commit.revision != self.revision
            || !previous_is_valid
            || commit.manifest_key != manifest_object_key(identity, self.manifest_digest)
            || commit.manifest_sha256 != hex::encode(self.manifest_digest)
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
    if catalog.sealed.head_lsn != head.base_lsn
        || catalog.sealed.manifest_digest != head.base_manifest_digest
        || catalog.sealed.writer_epoch != head.writer_epoch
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
            || pending.writer_epoch != head.writer_epoch
            || !target_matches
            || pending.revision != catalog.sealed.revision.saturating_add(1)
            || pending.previous_catalog_commit_sha != catalog.sealed.decision_id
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
    events: BTreeMap<u64, Vec<u8>>,
    archive_projection: Option<journal::ArchiveProjection>,
    clear_archive_projection: bool,
    gc_journal_through: Option<u64>,
    archive_extents: Vec<(StreamKeyV1, journal::ArchiveExtent)>,
    heads: BTreeMap<StreamKeyV1, ShardStateV1>,
    catalogs: BTreeMap<StreamKeyV1, CatalogStateV1>,
    receipt_floors: BTreeMap<StreamKeyV1, u64>,
    commits: BTreeMap<(StreamKeyV1, RequestId), CommitEffect>,
    gc_records_through: BTreeMap<StreamKeyV1, u64>,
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
            previous_catalog_commit_sha: checkpoint.previous_catalog_commit_sha,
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
    pub previous_catalog_commit_sha: [u8; 32],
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
        if (self.catalog_revision == 1 && self.previous_catalog_commit_sha != [0; 32])
            || (self.catalog_revision > 1 && self.previous_catalog_commit_sha == [0; 32])
        {
            return Err("checkpoint catalog chain is incomplete".to_string());
        }
        let decision = CheckpointDecisionV1 {
            decision_id: self.decision_id,
            catalog_commit_bytes: self.catalog_commit_bytes.clone(),
            revision: self.catalog_revision,
            previous_catalog_commit_sha: self.previous_catalog_commit_sha,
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

fn snapshot_meta_digest(meta: &SnapshotMeta<NodeId, BasicNode>) -> Result<[u8; 32], String> {
    let bytes =
        bincode::serialize(meta).map_err(|error| format!("encode snapshot meta: {error}"))?;
    Ok(Sha256::digest(bytes).into())
}

fn snapshot_data_payload(bytes: &[u8]) -> Result<(&[u8], [u8; 32]), String> {
    ensure_snapshot_budget(bytes.len())?;
    if bytes.len() < SNAPSHOT_DATA_HEADER_BYTES
        || bytes[..8] != SNAPSHOT_DATA_MAGIC
        || u32::from_be_bytes(bytes[8..12].try_into().unwrap()) != STATE_MACHINE_SNAPSHOT_VERSION
    {
        return Err("unsupported Raft snapshot data envelope".to_string());
    }
    let payload_len = usize::try_from(u64::from_be_bytes(bytes[12..20].try_into().unwrap()))
        .map_err(|_| "Raft snapshot payload length overflows usize".to_string())?;
    if payload_len != bytes.len() - SNAPSHOT_DATA_HEADER_BYTES {
        return Err("Raft snapshot payload length disagrees with its envelope".to_string());
    }
    let meta_digest: [u8; 32] = bytes[20..52].try_into().unwrap();
    let expected_payload_digest: [u8; 32] = bytes[52..84].try_into().unwrap();
    let payload = &bytes[SNAPSHOT_DATA_HEADER_BYTES..];
    let observed_payload_digest: [u8; 32] = Sha256::digest(payload).into();
    if observed_payload_digest != expected_payload_digest {
        return Err("Raft snapshot payload digest mismatch".to_string());
    }
    Ok((payload, meta_digest))
}

fn validate_snapshot_data_for_meta(
    bytes: &[u8],
    meta: &SnapshotMeta<NodeId, BasicNode>,
) -> Result<(), String> {
    let (_, encoded_meta_digest) = snapshot_data_payload(bytes)?;
    if encoded_meta_digest != snapshot_meta_digest(meta)? {
        return Err("Raft snapshot meta digest mismatch".to_string());
    }
    Ok(())
}

fn encode_snapshot_data(
    meta: &SnapshotMeta<NodeId, BasicNode>,
    payload: &StateMachineSnapshot,
) -> Result<Vec<u8>, String> {
    let payload_len = usize::try_from(
        bincode::serialized_size(payload)
            .map_err(|error| format!("measure Raft snapshot payload: {error}"))?,
    )
    .map_err(|_| "Raft snapshot payload length overflows usize".to_string())?;
    let total_len = SNAPSHOT_DATA_HEADER_BYTES
        .checked_add(payload_len)
        .ok_or_else(|| "Raft snapshot size overflow".to_string())?;
    ensure_snapshot_budget(total_len)?;
    let payload_bytes = bincode::serialize(payload)
        .map_err(|error| format!("encode Raft snapshot payload: {error}"))?;
    if payload_bytes.len() != payload_len {
        return Err("Raft snapshot measured size changed during serialization".to_string());
    }
    let mut bytes = Vec::with_capacity(total_len);
    bytes.extend_from_slice(&SNAPSHOT_DATA_MAGIC);
    bytes.extend_from_slice(&STATE_MACHINE_SNAPSHOT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&(payload_len as u64).to_be_bytes());
    bytes.extend_from_slice(&snapshot_meta_digest(meta)?);
    bytes.extend_from_slice(&Sha256::digest(&payload_bytes));
    bytes.extend_from_slice(&payload_bytes);
    Ok(bytes)
}

fn decode_snapshot_payload(bytes: &[u8]) -> Result<StateMachineSnapshot, String> {
    let (payload_bytes, _) = snapshot_data_payload(bytes)?;
    let payload: StateMachineSnapshot = bincode::deserialize(payload_bytes).map_err(|error| {
        format!("incompatible Raft snapshot format; clear the pre-release store: {error}")
    })?;
    validate_snapshot_payload(&payload)?;
    Ok(payload)
}

fn ensure_log_not_ahead(
    older: &Option<LogId<NodeId>>,
    newer: &Option<LogId<NodeId>>,
    label: &str,
) -> Result<(), String> {
    match (older, newer) {
        (None, _) => Ok(()),
        (Some(_), None) => Err(format!("{label} is ahead of uninitialized state")),
        (Some(older), Some(newer)) if older.index < newer.index => Ok(()),
        (Some(older), Some(newer)) if older.index == newer.index && older == newer => Ok(()),
        _ => Err(format!(
            "{label} is ahead of or conflicts with persistent state"
        )),
    }
}

fn validate_stored_snapshot_against_state(
    stored: &StoredSnapshot,
    state: &PersistentState,
) -> Result<(), String> {
    validate_snapshot_data_for_meta(&stored.data, &stored.meta)?;
    ensure_log_not_ahead(
        &stored.meta.last_log_id,
        &state.last_applied_log,
        "Raft snapshot last log",
    )?;
    ensure_log_not_ahead(
        stored.meta.last_membership.log_id(),
        &stored.meta.last_log_id,
        "Raft snapshot membership",
    )?;
    ensure_log_not_ahead(
        stored.meta.last_membership.log_id(),
        state.last_membership.log_id(),
        "Raft snapshot membership",
    )?;
    if stored.meta.last_membership.log_id() == state.last_membership.log_id()
        && stored.meta.last_membership != state.last_membership
    {
        return Err("Raft snapshot membership conflicts with persistent state".to_string());
    }
    if stored.meta.last_log_id == state.last_applied_log
        && stored.meta.last_membership != state.last_membership
    {
        return Err("Raft snapshot metadata conflicts at the current applied log".to_string());
    }
    Ok(())
}

fn validate_region_registry(
    map: Option<&ClusterMap>,
    regions: &BTreeMap<u64, WalIdentityV1>,
) -> Result<(), String> {
    if regions.len() > crate::keeper::MAX_HOSTED_REGIONS {
        return Err("Region registry exceeds hosted Region limit".into());
    }
    for (&id, seed) in regions {
        seed.validate()?;
        if id != seed.storage_shard_id {
            return Err("Region registry key disagrees with bootstrap identity".into());
        }
    }
    if !regions.is_empty() {
        let map = map.ok_or("registered Regions have no ClusterMap")?;
        map.validate()?;
        let actual: std::collections::BTreeSet<_> =
            map.regions.iter().map(|r| r.region_id).collect();
        if actual != regions.keys().copied().collect() {
            return Err("ClusterMap disagrees with Region registry".into());
        }
    }
    Ok(())
}

fn validate_snapshot_payload(payload: &StateMachineSnapshot) -> Result<(), String> {
    if payload.magic != STATE_MACHINE_SNAPSHOT_MAGIC
        || payload.format_version != STATE_MACHINE_SNAPSHOT_VERSION
        || payload.state.magic != PERSISTENT_STATE_MAGIC
        || payload.state.format_version != STATE_MACHINE_SNAPSHOT_VERSION
    {
        return Err("unsupported state-machine snapshot envelope".to_string());
    }
    if let GroupState::Meta {
        cluster_map,
        regions,
    } = &payload.state.group
    {
        validate_region_registry(cluster_map.as_ref(), regions)?;
    }
    let GroupState::Region(region) = &payload.state.group else {
        if !payload.heads.is_empty()
            || !payload.catalogs.is_empty()
            || !payload.receipt_floors.is_empty()
            || !payload.records.is_empty()
            || !payload.receipts.is_empty()
            || !payload.journal.is_empty()
            || !payload.archive_extents.is_empty()
            || payload.archive_projection.is_some()
        {
            return Err("Meta snapshot contains Region data".to_string());
        }
        return Ok(());
    };
    if region.region_id == 0 || region.shard_incarnation == 0 {
        return Err("snapshot contains invalid Region metadata".to_string());
    }
    if !region.streams.is_empty() || !region.catalogs.is_empty() {
        return Err("snapshot duplicated per-stream state inside Region metadata".to_string());
    }

    validate_journal_rows(
        &region.journal,
        &payload.journal,
        region.region_id,
        region.shard_incarnation,
        payload.archive_projection.as_ref(),
    )?;
    let mut heads = BTreeMap::<Vec<u8>, ShardStateV1>::new();
    for (key, value) in &payload.heads {
        let head: ShardStateV1 = bincode::deserialize(value)
            .map_err(|error| format!("decode snapshot database head: {error}"))?;
        head.validate()?;
        if head.identity.storage_shard_id != region.region_id
            || head.identity.shard_incarnation != region.shard_incarnation
            || *key != encode_stream_key(&StreamKeyV1::from(&head.identity))?
            || heads.insert(key.clone(), head).is_some()
        {
            return Err("snapshot contains an invalid or duplicate database head".to_string());
        }
    }
    if heads.is_empty() {
        return Err("Region snapshot contains no database heads".to_string());
    }
    let mut extent_ends = BTreeMap::new();
    for (key, bytes) in &payload.archive_extents {
        let extent: journal::ArchiveExtent =
            bincode::deserialize(bytes).map_err(|e| e.to_string())?;
        let head_key = key
            .get(..key.len().checked_sub(8).ok_or("short archive extent key")?)
            .ok_or("short archive extent key")?;
        let head = heads
            .get(head_key)
            .ok_or("snapshot archive extent has no matching database")?;
        let stream = StreamKeyV1::from(&head.identity);
        if *key != stream_record_key(&stream, extent.first_lsn)?
            || extent.first_lsn == 0
            || !extent.pages.is_valid()
            || extent.last_lsn < extent.first_lsn
            || extent.last_lsn > head.archived_lsn
            || extent.segment.size > journal::MAX_SEGMENT_BYTES as u64
            || extent.segment.digest == [0; 32]
            || extent.index.length == 0
            || extent.index.length > journal::MAX_FOOTER_BYTES as u64
            || extent.index.digest == [0; 32]
            || extent
                .index
                .offset
                .checked_add(extent.index.length)
                .is_none_or(|end| end > extent.segment.size)
            || extent_ends.get(head_key).copied().unwrap_or(0) + 1 != extent.first_lsn
        {
            return Err("snapshot archive extent range/coverage conflict".into());
        }
        extent_ends.insert(head_key.to_vec(), extent.last_lsn);
    }
    if region.journal.archive_revision > 0 {
        for (key, head) in &heads {
            if extent_ends.get(key).copied().unwrap_or(0) != head.archived_lsn {
                return Err("snapshot archived database has incomplete extent coverage".into());
            }
        }
    }
    let mut catalogs = BTreeMap::<Vec<u8>, CatalogStateV1>::new();
    for (key, value) in &payload.catalogs {
        let catalog_state: CatalogStateV1 = bincode::deserialize(value)
            .map_err(|error| format!("decode snapshot catalog state: {error}"))?;
        let head = heads
            .get(key)
            .ok_or_else(|| "catalog state has no database head".to_string())?;
        validate_catalog_state(head, &catalog_state)?;
        if catalogs.insert(key.clone(), catalog_state).is_some() {
            return Err("snapshot contains a duplicate catalog state".to_string());
        }
    }
    for (key, head) in &heads {
        if head.base_manifest_digest != [0; 32] && !catalogs.contains_key(key) {
            return Err("initialized database head has no catalog state".to_string());
        }
    }
    let mut floors = BTreeMap::<Vec<u8>, u64>::new();
    for (key, floor) in &payload.receipt_floors {
        let head = heads
            .get(key)
            .ok_or_else(|| "receipt floor has no database head".to_string())?;
        if *floor > head.commit_lsn || floors.insert(key.clone(), *floor).is_some() {
            return Err("snapshot contains an invalid receipt floor".to_string());
        }
    }

    let mut records_by_stream = BTreeMap::<Vec<u8>, Vec<WalTxnRecordV1>>::new();
    let mut active_bytes_by_stream = BTreeMap::<Vec<u8>, u64>::new();
    let mut session_bytes_by_stream = BTreeMap::<Vec<u8>, u64>::new();
    let mut frozen_bytes_by_stream = BTreeMap::<Vec<u8>, u64>::new();
    for (key, value) in &payload.records {
        let command = RaftCommandV1::decode(value)
            .map_err(|error| format!("decode snapshot Region record: {error}"))?;
        let RaftCommandV1::CommitWal(record) = command;
        record.validate()?;
        let stream = StreamKeyV1::from(&record.identity);
        let head_key = encode_stream_key(&stream)?;
        let head = heads
            .get(&head_key)
            .ok_or_else(|| "snapshot Region record has no database head".to_string())?;
        let in_frozen_generation = head
            .frozen_generation
            .as_ref()
            .is_some_and(|frozen| record.commit_lsn <= frozen.end_lsn);
        let expected_generation = head
            .frozen_generation
            .as_ref()
            .filter(|_| in_frozen_generation)
            .map(|frozen| frozen.wal_generation)
            .unwrap_or(head.wal_generation);
        if record.identity != head.identity
            || record.commit_lsn <= head.retained_floor_lsn()
            || record.commit_lsn > head.commit_lsn
            || record.writer_epoch != head.writer_epoch
            || record.wal_generation != expected_generation
            || record.page_size != head.page_size
            || *key != stream_record_key(&stream, record.commit_lsn)?
        {
            return Err("snapshot Region record disagrees with database head".to_string());
        }
        let retained_bytes = if in_frozen_generation {
            frozen_bytes_by_stream.entry(head_key.clone()).or_default()
        } else {
            active_bytes_by_stream.entry(head_key.clone()).or_default()
        };
        *retained_bytes = retained_bytes
            .checked_add(value.len() as u64)
            .ok_or_else(|| "snapshot Region byte budget overflow".to_string())?;
        if record.commit_lsn > head.generation_start_lsn {
            let session_bytes = session_bytes_by_stream.entry(head_key.clone()).or_default();
            *session_bytes = session_bytes
                .checked_add(value.len() as u64)
                .ok_or_else(|| "snapshot WAL session byte budget overflow".to_string())?;
        }
        records_by_stream.entry(head_key).or_default().push(*record);
    }
    for (key, head) in &heads {
        let mut expected = head.retained_floor_lsn().saturating_add(1);
        let mut previous_frame = 0u32;
        let mut previous_salt = [0; 8];
        let mut previous_checksum = [0; 2];
        let mut last_digest = None;
        let mut frozen_end_record = None;
        for record in records_by_stream.get(key).into_iter().flatten() {
            if record.commit_lsn == head.generation_start_lsn
                && record.db_size_after_commit != head.generation_start_page_count
            {
                return Err("snapshot WAL session MAIN geometry disagrees with its cut".into());
            }
            if record.commit_lsn != expected
                || record.previous_lsn.saturating_add(1) != record.commit_lsn
            {
                return Err("snapshot Region tail is not contiguous".to_string());
            }
            if record.start_frame == 1 {
                previous_frame = 0;
                previous_salt = [0; 8];
                previous_checksum = [0; 2];
            }
            if previous_frame == 0 {
                if record.start_frame != 1
                    && expected != head.retained_floor_lsn().saturating_add(1)
                {
                    return Err("snapshot WAL generation does not start at frame 1".into());
                }
            } else if record.start_frame != previous_frame.saturating_add(1)
                || record.wal_salt != previous_salt
                || record.checksum_start != previous_checksum
            {
                return Err("snapshot WAL checksum chain is discontinuous".into());
            }
            previous_frame = record.end_frame;
            previous_salt = record.wal_salt;
            previous_checksum = record.checksum_end;
            last_digest = Some(record.digest()?);
            if head
                .frozen_generation
                .as_ref()
                .is_some_and(|frozen| record.commit_lsn == frozen.end_lsn)
            {
                frozen_end_record = Some(record);
            }
            expected = expected.saturating_add(1);
        }
        if expected != head.commit_lsn.saturating_add(1) {
            return Err("snapshot Region tail stops before commit_lsn".to_string());
        }
        if head.retained_floor_lsn() == head.base_lsn
            && active_bytes_by_stream.get(key).copied().unwrap_or(0)
                != head.generation_command_bytes
        {
            return Err("snapshot Region byte budget disagrees with retained WAL".to_string());
        }
        if session_bytes_by_stream.get(key).copied().unwrap_or(0) != head.wal_session_command_bytes
        {
            return Err("snapshot WAL session budget disagrees with retained WAL".to_string());
        }
        match &head.frozen_generation {
            Some(frozen) => {
                let end = frozen_end_record.ok_or_else(|| {
                    "snapshot frozen generation has no final WAL record".to_string()
                })?;
                if frozen_bytes_by_stream.get(key).copied().unwrap_or(0) != frozen.command_bytes
                    || end.digest()? != frozen.end_commit_digest
                    || end.db_size_after_commit != frozen.logical_page_count
                {
                    return Err(
                        "snapshot frozen generation does not reproduce its descriptor".into(),
                    );
                }
            }
            None if frozen_bytes_by_stream.get(key).copied().unwrap_or(0) != 0 => {
                return Err("snapshot has frozen WAL without a frozen descriptor".into())
            }
            None => {}
        }
        if head.commit_lsn > head.generation_start_lsn
            && (previous_frame != head.last_frame
                || previous_salt != head.wal_salt
                || previous_checksum != head.checksum_end
                || last_digest != Some(head.commit_digest))
        {
            return Err("snapshot Region tail does not reproduce database head".into());
        }
        if let Some(catalog) = catalogs.get(key) {
            for decision in catalog.pending_decision.iter() {
                let record = records_by_stream
                    .get(key)
                    .and_then(|records| {
                        records
                            .iter()
                            .find(|record| record.commit_lsn == decision.head_lsn)
                    })
                    .ok_or_else(|| "catalog decision has no retained WAL record".to_string())?;
                if record.digest()? != decision.head_commit_digest {
                    return Err("catalog decision digest disagrees with WAL record".into());
                }
            }
        }
    }
    let mut receipt_ids = BTreeMap::<Vec<u8>, ()>::new();
    let mut receipts_by_record = BTreeMap::<(Vec<u8>, u64), CommitReceipt>::new();
    for (key, value) in &payload.receipts {
        let receipt: CommitReceipt = bincode::deserialize(value)
            .map_err(|error| format!("decode snapshot receipt: {error}"))?;
        let head_key = key
            .get(
                ..key.len().checked_sub(8).ok_or_else(|| {
                    "snapshot receipt key is shorter than its LSN suffix".to_string()
                })?,
            )
            .ok_or_else(|| "snapshot receipt key is malformed".to_string())?;
        let head = heads
            .get(head_key)
            .ok_or_else(|| "snapshot receipt has no database head".to_string())?;
        let floor = floors.get(head_key).copied().unwrap_or(0);
        if receipt.region_id != region.region_id
            || receipt.commit_lsn <= floor
            || receipt.commit_lsn > head.commit_lsn
            || receipt.request_id == [0; 16]
            || receipt.leader_id == 0
            || receipt.term == 0
            || *key != stream_record_key(&StreamKeyV1::from(&head.identity), receipt.commit_lsn)?
        {
            return Err("snapshot contains an invalid receipt".to_string());
        }
        let request_key =
            stream_request_key(&StreamKeyV1::from(&head.identity), receipt.request_id)?;
        if receipt_ids.insert(request_key, ()).is_some() {
            return Err("snapshot contains a duplicate receipt request".to_string());
        }
        if receipt.commit_lsn > head.retained_floor_lsn() {
            let record = records_by_stream
                .get(head_key)
                .and_then(|records| {
                    records
                        .iter()
                        .find(|record| record.commit_lsn == receipt.commit_lsn)
                })
                .ok_or_else(|| "snapshot receipt has no retained WAL record".to_string())?;
            if record.request_id != receipt.request_id
                || record.request_digest != receipt.request_digest
            {
                return Err("snapshot receipt disagrees with WAL request identity".into());
            }
        }
        receipts_by_record.insert((head_key.to_vec(), receipt.commit_lsn), receipt);
    }
    for (head_key, records) in &records_by_stream {
        let floor = floors.get(head_key).copied().unwrap_or(0);
        for record in records {
            if record.commit_lsn > floor
                && !receipts_by_record.contains_key(&(head_key.clone(), record.commit_lsn))
            {
                return Err("snapshot retained WAL record has no request receipt".into());
            }
        }
    }
    Ok(())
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegionPageLookup {
    Found {
        page: Vec<u8>,
        source_lsn: u64,
    },
    /// A retained commit truncated the database below this page. Callers must
    /// not fall back to an older tail record or the S3 base, which would
    /// resurrect bytes that SQLite had already discarded.
    PageAbsent,
    NotInTail,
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
    database: Arc<Database>,
    state: Arc<RwLock<PersistentState>>,
    current_snapshot: Arc<RwLock<Option<StoredSnapshot>>>,
    snapshot_index: Arc<AtomicU64>,
    gc: Arc<GcController>,
    node_id: NodeId,
}

#[derive(Debug)]
struct GcController {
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
            gc: self.gc.clone(),
            node_id: self.node_id,
        }
    }
}

/// One immutable directory snapshot, traversed in bounded batches without a
/// total history limit. It does not hold the Region state lock during S3 I/O.
pub struct ArchiveExtentCursor {
    transaction: redb::ReadTransaction,
    stream: StreamKeyV1,
    before_lsn: u64,
    expected_cut: u64,
    base_lsn: u64,
    initial: bool,
    finished: bool,
}

impl ArchiveExtentCursor {
    pub fn next_batch(&mut self) -> Result<Vec<journal::ArchiveExtent>, String> {
        const BATCH_SIZE: usize = 128;
        if self.finished {
            return Ok(Vec::new());
        }
        let table = self
            .transaction
            .open_table(ARCHIVE_EXTENT_TABLE)
            .map_err(|e| e.to_string())?;
        let (first, last) = stream_key_range(&self.stream, 0, self.before_lsn)?;
        let mut extents = Vec::with_capacity(BATCH_SIZE);
        for row in table
            .range(first.as_slice()..=last.as_slice())
            .map_err(|e| e.to_string())?
            .rev()
        {
            let (key, bytes) = row.map_err(|e| e.to_string())?;
            let extent: journal::ArchiveExtent =
                bincode::deserialize(bytes.value()).map_err(|e| e.to_string())?;
            if extent.first_lsn == 0
                || !extent.pages.is_valid()
                || extent.first_lsn > self.expected_cut
                || extent.last_lsn < self.expected_cut
                || (!self.initial && extent.last_lsn != self.expected_cut)
                || record_key_lsn(&self.stream, key.value())? != extent.first_lsn
            {
                return Err("archive extent directory has a gap/overlap".into());
            }
            self.initial = false;
            self.expected_cut = extent.first_lsn - 1;
            extents.push(extent);
            if self.expected_cut <= self.base_lsn {
                self.finished = true;
                break;
            }
            if extents.len() == BATCH_SIZE {
                break;
            }
        }
        if !self.finished && extents.len() < BATCH_SIZE {
            return Err("archived page range has no complete extent directory".into());
        }
        self.before_lsn = self.expected_cut;
        Ok(extents)
    }
}

impl PersistentStateMachine {
    pub fn create(
        database: Arc<Database>,
        node_id: NodeId,
        initial_group: GroupState,
    ) -> Result<Self, String> {
        Self::open_inner(database, node_id, Some(initial_group))
    }

    pub fn open_existing(database: Arc<Database>, node_id: NodeId) -> Result<Self, String> {
        Self::open_inner(database, node_id, None)
    }

    fn open_inner(
        database: Arc<Database>,
        node_id: NodeId,
        initial_group: Option<GroupState>,
    ) -> Result<Self, String> {
        let existing_tables = {
            let transaction = database
                .begin_read()
                .map_err(|error| format!("begin Raft schema inspection: {error}"))?;
            let tables = transaction
                .list_tables()
                .map_err(|error| format!("list Raft state tables: {error}"))?
                .map(|table| table.name().to_string())
                .collect::<std::collections::BTreeSet<_>>();
            tables
        };
        let required = [
            "raft_state_machine_v11",
            "region_journal_v11",
            "archive_extents_v11",
            "region_records_v11",
            "region_receipts_v11",
            "region_request_index_v11",
            "db_heads_v11",
            "db_catalog_v11",
            "db_receipt_floor_v11",
            "db_record_gc_v11",
            "db_receipt_gc_v11",
        ];
        let is_state_family = |name: &str| {
            name.starts_with("archive_extents_")
                || name.starts_with("region_journal_")
                || name.starts_with("raft_state_machine_")
                || name.starts_with("region_records_")
                || name.starts_with("region_receipts_")
                || name.starts_with("region_request_index_")
                || name.starts_with("db_heads_")
                || name.starts_with("db_catalog_")
                || name.starts_with("db_receipt_floor_")
                || name.starts_with("db_record_gc_")
                || name.starts_with("db_receipt_gc_")
        };
        let incompatible = existing_tables
            .iter()
            .filter(|name| is_state_family(name) && !required.contains(&name.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        if !incompatible.is_empty() {
            return Err(format!(
                "incompatible pre-release Raft state tables coexist with v11; clear the store: {}",
                incompatible.join(", ")
            ));
        }
        let has_current_state = existing_tables.contains(required[0]);
        if has_current_state {
            let missing = required
                .iter()
                .filter(|name| !existing_tables.contains(**name))
                .copied()
                .collect::<Vec<_>>();
            if !missing.is_empty() {
                return Err(format!(
                    "incompatible or corrupt Raft state schema; missing tables: {}",
                    missing.join(", ")
                ));
            }
        } else {
            if initial_group.is_none() {
                return Err("required Raft state machine is missing".to_string());
            }
        }
        let mut transaction = database
            .begin_write()
            .map_err(|error| format!("begin Raft state initialization: {error}"))?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|error| format!("set Raft state durability: {error}"))?;
        let (mut state, snapshot) = {
            let table = transaction
                .open_table(STATE_TABLE)
                .map_err(|error| format!("open Raft state table: {error}"))?;
            let encoded_state = table
                .get(STATE_KEY)
                .map_err(|error| format!("read Raft state: {error}"))?
                .map(|value| value.value().to_vec());
            let state = match (encoded_state, initial_group) {
                (Some(_), Some(_)) => {
                    return Err("Raft state machine is already initialized".to_string());
                }
                (Some(value), None) => decode_persistent_state(&value)?,
                (None, Some(group)) => PersistentState {
                    magic: PERSISTENT_STATE_MAGIC,
                    format_version: STATE_MACHINE_SNAPSHOT_VERSION,
                    last_applied_log: None,
                    last_membership: StoredMembership::default(),
                    group,
                },
                (None, None) => {
                    return Err("required Raft state machine is missing".to_string());
                }
            };
            let snapshot: Option<StoredSnapshot> = table
                .get(SNAPSHOT_KEY)
                .map_err(|error| format!("read Raft snapshot: {error}"))?
                .map(|value| {
                    ensure_snapshot_budget(value.value().len())?;
                    bincode::deserialize(value.value())
                        .map_err(|error| format!("decode Raft snapshot: {error}"))
                })
                .transpose()?;
            (state, snapshot)
        };
        let (initial_heads, initial_catalogs) = match &mut state.group {
            GroupState::Region(region) => (
                std::mem::take(&mut region.streams),
                std::mem::take(&mut region.catalogs),
            ),
            GroupState::Meta { .. } => (BTreeMap::new(), BTreeMap::new()),
        };
        transaction
            .open_table(JOURNAL_TABLE)
            .map_err(|error| format!("open Region journal table: {error}"))?;
        transaction
            .open_table(REGION_RECORD_TABLE)
            .map_err(|error| format!("open Region record table: {error}"))?;
        transaction
            .open_table(REGION_RECEIPT_TABLE)
            .map_err(|error| format!("open Region receipt table: {error}"))?;
        transaction
            .open_table(REGION_REQUEST_TABLE)
            .map_err(|error| format!("open Region request table: {error}"))?;
        {
            let mut heads = transaction
                .open_table(DB_HEAD_TABLE)
                .map_err(|error| format!("open database head table: {error}"))?;
            for (stream, head) in initial_heads {
                let key = encode_stream_key(&stream)?;
                let value = bincode::serialize(&head)
                    .map_err(|error| format!("encode initial database head: {error}"))?;
                heads
                    .insert(key.as_slice(), value.as_slice())
                    .map_err(|error| format!("write initial database head: {error}"))?;
            }
        }
        {
            let mut catalog = transaction
                .open_table(DB_CATALOG_TABLE)
                .map_err(|error| format!("open database catalog table: {error}"))?;
            for (stream, catalog_state) in initial_catalogs {
                let key = encode_stream_key(&stream)?;
                let value = bincode::serialize(&catalog_state)
                    .map_err(|error| format!("encode initial catalog state: {error}"))?;
                catalog
                    .insert(key.as_slice(), value.as_slice())
                    .map_err(|error| format!("write initial catalog state: {error}"))?;
            }
        }
        transaction
            .open_table(ARCHIVE_EXTENT_TABLE)
            .map_err(|e| e.to_string())?;
        transaction
            .open_table(DB_RECEIPT_FLOOR_TABLE)
            .map_err(|error| format!("open receipt floor table: {error}"))?;
        transaction
            .open_table(DB_RECORD_GC_TABLE)
            .map_err(|error| format!("open record GC table: {error}"))?;
        transaction
            .open_table(DB_RECEIPT_GC_TABLE)
            .map_err(|error| format!("open receipt GC table: {error}"))?;
        if let Some(stored) = &snapshot {
            validate_stored_snapshot_against_state(stored, &state)?;
        }
        let encoded = bincode::serialize(&state)
            .map_err(|error| format!("encode initialized Raft state: {error}"))?;
        {
            let mut table = transaction
                .open_table(STATE_TABLE)
                .map_err(|error| format!("open Raft state table: {error}"))?;
            if has_current_state {
                if table
                    .get(JOURNAL_LOCAL_BYTES_KEY)
                    .map_err(|e| e.to_string())?
                    .is_none()
                {
                    return Err("required journal local accounting is missing".into());
                }
            } else {
                table
                    .insert(JOURNAL_LOCAL_BYTES_KEY, 0u64.to_be_bytes().as_slice())
                    .map_err(|e| e.to_string())?;
            }
            table
                .insert(STATE_KEY, encoded.as_slice())
                .map_err(|error| format!("write initialized Raft state: {error}"))?;
        }
        transaction
            .commit()
            .map_err(|error| format!("commit Raft state initialization: {error}"))?;
        let validation_state = state.clone();
        let machine = Self {
            database,
            state: Arc::new(RwLock::new(state)),
            current_snapshot: Arc::new(RwLock::new(snapshot)),
            snapshot_index: Arc::new(AtomicU64::new(0)),
            gc: Arc::new(GcController::new()),
            node_id,
        };
        machine.validate_opened_state(&validation_state)?;
        let has_pending_gc = Self::journal_gc_pending_on(&machine.database)
            .map_err(|error| error.to_string())?
            || machine
                .next_gc_marker(DB_RECORD_GC_TABLE)
                .map_err(|error| format!("read pending record GC: {error}"))?
                .is_some()
            || machine
                .next_gc_marker(DB_RECEIPT_GC_TABLE)
                .map_err(|error| format!("read pending receipt GC: {error}"))?
                .is_some();
        if has_pending_gc {
            machine.schedule_gc();
        }
        Ok(machine)
    }

    /// Startup validation is O(number of streams), not O(retained WAL). Full
    /// record/receipt validation is performed when snapshots are built or
    /// installed and can also be exposed as an offline scrub.
    fn validate_opened_state(&self, state: &PersistentState) -> Result<(), String> {
        if let GroupState::Meta {
            cluster_map,
            regions,
        } = &state.group
        {
            validate_region_registry(cluster_map.as_ref(), regions)?;
        }

        let transaction = self
            .database
            .begin_read()
            .map_err(|error| format!("begin state validation: {error}"))?;
        {
            let table = transaction
                .open_table(STATE_TABLE)
                .map_err(|e| e.to_string())?;
            let local = table
                .get(JOURNAL_LOCAL_BYTES_KEY)
                .map_err(|e| e.to_string())?
                .ok_or("required journal local accounting is missing")?;
            let local = decode_journal_counter(local.value())?;
            let through = table
                .get(JOURNAL_GC_KEY)
                .map_err(|e| e.to_string())?
                .map(|value| decode_journal_counter(value.value()))
                .transpose()?;
            match &state.group {
                GroupState::Region(region)
                    if region.journal.unarchived_bytes <= journal::MAX_UNARCHIVED_JOURNAL_BYTES
                        && region.journal.unarchived_bytes <= local
                        && through
                            .is_none_or(|cut| cut > 0 && cut <= region.journal.archived_seq) => {}
                GroupState::Meta { .. } if local == 0 && through.is_none() => {}
                _ => {
                    return Err(
                        "journal local accounting/prune cursor conflicts with Raft state".into(),
                    )
                }
            }
        }
        let heads = transaction
            .open_table(DB_HEAD_TABLE)
            .map_err(|error| format!("open database heads for validation: {error}"))?;
        let catalogs = transaction
            .open_table(DB_CATALOG_TABLE)
            .map_err(|error| format!("open catalogs for validation: {error}"))?;
        let mut head_count = 0usize;
        for row in heads
            .iter()
            .map_err(|error| format!("scan database heads: {error}"))?
        {
            let (key, value) = row.map_err(|error| format!("read database head: {error}"))?;
            let stream = decode_stream_key(key.value())?;
            let head: ShardStateV1 = bincode::deserialize(value.value())
                .map_err(|error| format!("decode database head: {error}"))?;
            head.validate()?;
            if StreamKeyV1::from(&head.identity) != stream {
                return Err("database head key disagrees with identity".to_string());
            }
            match &state.group {
                GroupState::Region(region)
                    if head.identity.storage_shard_id == region.region_id
                        && head.identity.shard_incarnation == region.shard_incarnation => {}
                GroupState::Region(_) => {
                    return Err(
                        "database head does not belong to the persisted Region incarnation"
                            .to_string(),
                    )
                }
                GroupState::Meta { .. } => {
                    return Err("Meta group unexpectedly contains database heads".to_string())
                }
            }
            let catalog = catalogs
                .get(key.value())
                .map_err(|error| format!("read database catalog: {error}"))?;
            if head.base_manifest_digest == [0; 32] {
                if catalog.is_some() || head.commit_lsn != 0 || head.page_size != 0 {
                    return Err("uninitialized database head has persistent state".to_string());
                }
            } else {
                let catalog = catalog
                    .ok_or_else(|| "initialized database head has no catalog state".to_string())?;
                let catalog: CatalogStateV1 = bincode::deserialize(catalog.value())
                    .map_err(|error| format!("decode database catalog: {error}"))?;
                validate_catalog_state(&head, &catalog)?;
            }
            head_count = head_count.saturating_add(1);
        }
        for row in catalogs
            .iter()
            .map_err(|error| format!("scan database catalogs: {error}"))?
        {
            let (key, _) = row.map_err(|error| format!("read database catalog: {error}"))?;
            if heads
                .get(key.value())
                .map_err(|error| format!("read catalog database head: {error}"))?
                .is_none()
            {
                return Err("catalog state has no database head".to_string());
            }
        }
        match &state.group {
            GroupState::Region(_) if head_count == 0 => {
                Err("Region state has no database heads".to_string())
            }
            GroupState::Meta { .. } if head_count != 0 => {
                Err("Meta group unexpectedly contains database heads".to_string())
            }
            _ => Ok(()),
        }
    }

    pub async fn cluster_map(&self) -> Result<Option<ClusterMap>, String> {
        let state = self.state.read().await;
        match &state.group {
            GroupState::Meta { cluster_map, .. } => Ok(cluster_map.clone()),
            GroupState::Region(_) => Err("Region state machine has no ClusterMap".to_string()),
        }
    }

    pub async fn registered_regions(&self) -> Result<BTreeMap<u64, WalIdentityV1>, String> {
        let state = self.state.read().await;
        match &state.group {
            GroupState::Meta { regions, .. } => Ok(regions.clone()),
            _ => Err("Region state machine has no Region registry".into()),
        }
    }

    /// Only an unpublished, empty creation may be resumed without a Meta registration.
    pub async fn validate_unpublished_region(&self, seed: &WalIdentityV1) -> Result<(), String> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err("Meta is not a Region".into());
        };
        region
            .validate_region_identity(seed)
            .map_err(|e| e.to_string())?;
        let head = self
            .load_head(&StreamKeyV1::from(seed))
            .map_err(|e| e.to_string())?
            .ok_or("unpublished Region seed is missing")?;
        if head.identity != *seed
            || head.commit_lsn != 0
            || head.base_lsn != 0
            || head.base_manifest_digest != [0; 32]
            || region.journal.region_seq != 0
            || region.journal.checkpoint_used
        {
            return Err("unregistered Region store contains committed data".into());
        }
        Ok(())
    }

    pub async fn region_identity(&self) -> Result<(u64, u64), String> {
        let state = self.state.read().await;
        match &state.group {
            GroupState::Region(region) => Ok((region.region_id, region.shard_incarnation)),
            _ => Err("Meta state machine has no Region identity".into()),
        }
    }

    fn validate_region_identity(
        region: &RegionState,
        identity: &WalIdentityV1,
    ) -> Result<StreamKeyV1, RpcError> {
        region.validate_region_identity(identity)?;
        Ok(StreamKeyV1::from(identity))
    }

    fn load_head(&self, stream: &StreamKeyV1) -> Result<Option<ShardStateV1>, RpcError> {
        let key = encode_stream_key(stream).map_err(RpcError::Protocol)?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin database head read: {error}")))?;
        let table = transaction
            .open_table(DB_HEAD_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open database head table: {error}")))?;
        let head: Option<ShardStateV1> = table
            .get(key.as_slice())
            .map_err(|error| RpcError::Protocol(format!("read database head: {error}")))?
            .map(|value| {
                bincode::deserialize(value.value())
                    .map_err(|error| RpcError::Protocol(format!("decode database head: {error}")))
            })
            .transpose()?;
        if let Some(head) = &head {
            head.validate().map_err(RpcError::Protocol)?;
            if StreamKeyV1::from(&head.identity) != *stream {
                return Err(RpcError::Protocol(
                    "database head key disagrees with identity".to_string(),
                ));
            }
        }
        Ok(head)
    }

    fn load_catalog(&self, stream: &StreamKeyV1) -> Result<Option<CatalogStateV1>, RpcError> {
        let key = encode_stream_key(stream).map_err(RpcError::Protocol)?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin catalog state read: {error}")))?;
        let table = transaction
            .open_table(DB_CATALOG_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open catalog state table: {error}")))?;
        table
            .get(key.as_slice())
            .map_err(|error| RpcError::Protocol(format!("read catalog state: {error}")))?
            .map(|value| {
                bincode::deserialize(value.value())
                    .map_err(|error| RpcError::Protocol(format!("decode catalog state: {error}")))
            })
            .transpose()
    }

    pub async fn journal_state(&self) -> Result<JournalState, String> {
        let state = self.state.read().await;
        match &state.group {
            GroupState::Region(region) => Ok(region.journal.clone()),
            GroupState::Meta { .. } => Err("Meta group has no Region journal".into()),
        }
    }

    pub async fn journal_batch(&self) -> Result<JournalBatch, RpcError> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err(RpcError::Protocol(
                "Meta group has no Region journal".into(),
            ));
        };
        if region.journal.checkpoint_used {
            return Err(RpcError::Rejected("Region has frozen-checkpoint history; journal export requires a fresh current-format Region".into()));
        }
        let journal_state = region.journal.clone();
        if journal_state.pending.is_some() {
            return Ok(JournalBatch {
                state: journal_state,
                events: Vec::new(),
            });
        }
        let tx = self
            .database
            .begin_read()
            .map_err(|e| RpcError::Protocol(e.to_string()))?;
        let table = tx
            .open_table(JOURNAL_TABLE)
            .map_err(|e| RpcError::Protocol(e.to_string()))?;
        let first = journal_state
            .archived_seq
            .checked_add(1)
            .ok_or_else(|| RpcError::Protocol("journal sequence overflow".into()))?;
        let mut events = Vec::new();
        let mut bytes = 0usize;
        for seq in first..=journal_state.region_seq {
            let key = seq.to_be_bytes();
            let row = table
                .get(key.as_slice())
                .map_err(|e| RpcError::Protocol(e.to_string()))?
                .ok_or_else(|| RpcError::Protocol("Region journal has a hole".into()))?;
            if !events.is_empty()
                && (events.len() >= journal::MAX_EVENTS
                    || bytes.saturating_add(row.value().len()) > journal::TARGET_SEGMENT_BYTES)
            {
                break;
            }
            bytes = bytes
                .checked_add(row.value().len())
                .ok_or_else(|| RpcError::Protocol("journal byte count overflow".into()))?;
            events.push(row.value().to_vec());
        }
        Ok(JournalBatch {
            state: journal_state,
            events,
        })
    }

    fn decide_archive_for_apply(
        &self,
        region: &mut RegionState,
        changes: &mut StateChanges,
        log_id: LogId<NodeId>,
        bytes: Vec<u8>,
    ) -> ApplyResult<[u8; 32]> {
        let commit = ArchiveCommit::decode(&bytes).map_err(RpcError::Protocol)?;
        let hash = journal::digest(&bytes);
        if region.journal.checkpoint_used {
            return Err(RpcError::Rejected(
                "frozen-checkpoint history cannot be archived as Region journal".into(),
            )
            .into());
        }
        if commit.namespace.region_id != region.region_id
            || commit.namespace.incarnation != region.shard_incarnation
        {
            return Err(RpcError::Rejected("archive Region identity mismatch".into()).into());
        }
        if commit.revision == region.journal.archive_revision
            && hash == region.journal.archive_commit_digest
        {
            return Ok(hash);
        }
        if let Some(pending) = &region.journal.pending {
            return if pending.bytes == bytes {
                Ok(hash)
            } else {
                Err(
                    RpcError::Rejected("another exact archive decision is already pending".into())
                        .into(),
                )
            };
        }
        if commit.revision
            != region
                .journal
                .archive_revision
                .checked_add(1)
                .ok_or_else(|| RpcError::Rejected("archive revision overflow".into()))?
            || commit.first_seq
                != region
                    .journal
                    .archived_seq
                    .checked_add(1)
                    .ok_or_else(|| RpcError::Rejected("archive sequence overflow".into()))?
            || commit.last_seq > region.journal.region_seq
            || commit.previous_commit_digest != region.journal.archive_commit_digest
            || commit.previous_segment_digest != region.journal.segment_digest
            || commit.first_previous_event_digest != region.journal.archived_event_digest
        {
            return Err(RpcError::Rejected(
                "archive decision does not extend the continuous journal prefix".into(),
            )
            .into());
        }
        let tx = self
            .database
            .begin_read()
            .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?;
        let table = tx
            .open_table(JOURNAL_TABLE)
            .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?;
        let mut events = Vec::new();
        for seq in commit.first_seq..=commit.last_seq {
            if let Some(event) = changes.events.get(&seq) {
                events.push(event.clone());
            } else {
                let key = seq.to_be_bytes();
                let row = table
                    .get(key.as_slice())
                    .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?
                    .ok_or_else(|| {
                        storage_error(
                            ErrorSubject::Apply(log_id),
                            ErrorVerb::Read,
                            "journal event missing",
                        )
                    })?;
                events.push(row.value().to_vec());
            }
        }
        let (range, last, watermarks) = journal::summarize(
            &events,
            commit.first_seq,
            commit.first_previous_event_digest,
        )
        .map_err(RpcError::Protocol)?;
        if range != commit.event_range_digest
            || last != commit.last_event_digest
            || journal::summary_digest(&watermarks) != commit.stream_summary_digest
        {
            return Err(RpcError::Rejected(
                "archive event range or stream summary mismatch".into(),
            )
            .into());
        }
        let extents = journal::segment_extents(&commit, &events).map_err(RpcError::Protocol)?;
        changes.archive_projection = Some(journal::ArchiveProjection {
            watermarks,
            extents,
        });
        let event_bytes = events.iter().try_fold(0u64, |total, event| {
            total
                .checked_add(event.len() as u64)
                .ok_or_else(|| RpcError::Protocol("archive event byte count overflow".into()))
        })?;
        region.journal.pending = Some(PendingArchive { bytes, event_bytes });
        Ok(hash)
    }

    fn confirm_archive_for_apply(
        &self,
        region: &mut RegionState,
        changes: &mut StateChanges,
        log_id: LogId<NodeId>,
        decision_digest: [u8; 32],
    ) -> ApplyResult<[u8; 32]> {
        if decision_digest != [0; 32] && decision_digest == region.journal.archive_commit_digest {
            return Ok(decision_digest);
        }
        let pending = region
            .journal
            .pending
            .clone()
            .ok_or_else(|| RpcError::Rejected("archive decision is not pending".into()))?;
        if decision_digest != journal::digest(&pending.bytes) {
            return Err(RpcError::Rejected("archive confirmation digest mismatch".into()).into());
        }
        let commit = ArchiveCommit::decode(&pending.bytes).map_err(RpcError::Protocol)?;
        let projection = match &changes.archive_projection {
            Some(projection) => projection.clone(),
            None => {
                let tx = self
                    .database
                    .begin_read()
                    .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?;
                let table = tx
                    .open_table(STATE_TABLE)
                    .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?;
                let value = table
                    .get(ARCHIVE_PROJECTION_KEY)
                    .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?
                    .ok_or_else(|| {
                        storage_error(
                            ErrorSubject::Apply(log_id),
                            ErrorVerb::Read,
                            "pending archive projection missing",
                        )
                    })?;
                bincode::deserialize(value.value())
                    .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?
            }
        };
        if journal::summary_digest(&projection.watermarks) != commit.stream_summary_digest {
            return Err(
                RpcError::Protocol("pending archive projection digest mismatch".into()).into(),
            );
        }
        let mut heads = Vec::new();
        for (stream, (lsn, digest)) in &projection.watermarks {
            let mut head = self.current_head_for_apply(changes, stream, log_id)?;
            if *lsn < head.archived_lsn
                || *lsn > head.commit_lsn
                || head.base_lsn != 0
                || head.frozen_generation.is_some()
            {
                return Err(RpcError::Rejected(
                    "archive watermark conflicts with stream state".into(),
                )
                .into());
            }
            match projection.extents.get(stream) {
                Some(extent)
                    if extent.first_lsn == head.archived_lsn + 1 && extent.last_lsn == *lsn => {}
                None if *lsn == head.archived_lsn => {}
                _ => {
                    return Err(RpcError::Protocol(
                        "archive directory does not extend the stream cursor".into(),
                    )
                    .into())
                }
            }
            head.archived_lsn = *lsn;
            head.archived_commit_digest = *digest;
            head.validate().map_err(RpcError::Protocol)?;
            heads.push((stream.clone(), head));
        }
        let unarchived_bytes = region
            .journal
            .unarchived_bytes
            .checked_sub(pending.event_bytes)
            .ok_or_else(|| {
                RpcError::Protocol("archive event bytes exceed unarchived journal backlog".into())
            })?;
        for (stream, head) in heads {
            changes
                .gc_records_through
                .insert(stream.clone(), head.retained_floor_lsn());
            changes.heads.insert(stream, head);
        }
        changes.archive_extents.extend(projection.extents);
        region.journal.unarchived_bytes = unarchived_bytes;
        changes.gc_journal_through = Some(commit.last_seq);
        region.journal.archived_seq = commit.last_seq;
        region.journal.archived_event_digest = commit.last_event_digest;
        region.journal.archive_revision = commit.revision;
        region.journal.archive_commit_digest = decision_digest;
        region.journal.segment_digest = commit.segment.digest;
        region.journal.pending = None;
        changes.archive_projection = None;
        changes.clear_archive_projection = true;
        Ok(decision_digest)
    }

    pub async fn region_view(&self, identity: &WalIdentityV1) -> Result<RegionView, RpcError> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no Region state".to_string(),
            ));
        };
        let stream = Self::validate_region_identity(region, identity)?;
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        let catalog = match self.load_catalog(&stream)? {
            Some(catalog) => catalog,
            None if head.base_manifest_digest == [0; 32] && head.commit_lsn == 0 => {
                // A newly created Region may contain only its creation-time
                // routing seed. It is not a database stream until EmptyBase
                // and its revision-1 catalog decision are applied together.
                return Err(RpcError::StreamNotFound);
            }
            None => {
                return Err(RpcError::Protocol(
                    "initialized database head has no catalog state".into(),
                ));
            }
        };
        validate_catalog_state(&head, &catalog).map_err(RpcError::Protocol)?;
        Ok(RegionView {
            identity: head.identity,
            catalog,
            base_lsn: head.base_lsn,
            base_manifest_digest: head.base_manifest_digest,
            archived_lsn: head.archived_lsn,
            commit_lsn: head.commit_lsn,
            writer_epoch: head.writer_epoch,
            wal_generation: head.wal_generation,
            generation_start_lsn: head.generation_start_lsn,
            generation_start_page_count: head.generation_start_page_count,
            wal_session_command_bytes: head.wal_session_command_bytes,
            generation_command_bytes: head.generation_command_bytes,
            frozen_generation: head.frozen_generation.clone(),
            page_size: head.page_size,
            logical_page_count: head.logical_page_count,
            commit_digest: head.commit_digest,
            last_applied_index: state
                .last_applied_log
                .map(|log_id| log_id.index)
                .unwrap_or(0),
        })
    }

    pub async fn records_page(
        &self,
        identity: &WalIdentityV1,
        after_lsn: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<RegionRecordsPage, RpcError> {
        if max_records == 0 || max_bytes == 0 {
            return Err(RpcError::Protocol(
                "Region record page limits must be positive".to_string(),
            ));
        }
        let state_guard = self.state.read().await;
        let GroupState::Region(region) = &state_guard.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no Region records".to_string(),
            ));
        };
        let stream = Self::validate_region_identity(region, identity)?;
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        let compacted_lsn = head.retained_floor_lsn();
        let commit_lsn = head.commit_lsn;
        if after_lsn < compacted_lsn {
            return Err(RpcError::HistoryCompacted { compacted_lsn });
        }
        if after_lsn > commit_lsn {
            return Err(RpcError::Protocol(format!(
                "Region fetch starts after head LSN {commit_lsn}"
            )));
        }
        if after_lsn == commit_lsn {
            return Ok(RegionRecordsPage {
                commands: Vec::new(),
                next_lsn: after_lsn,
                has_more: false,
                compacted_lsn,
            });
        }
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin Region record read: {error}")))?;
        let table = transaction
            .open_table(REGION_RECORD_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open Region record table: {error}")))?;
        let mut commands = Vec::new();
        let mut total_bytes = 0_usize;
        let mut next_lsn = after_lsn;
        let mut has_more = false;
        let (first, last) = stream_key_range(&stream, after_lsn.saturating_add(1), commit_lsn)
            .map_err(RpcError::Protocol)?;
        let records = table
            .range(first.as_slice()..=last.as_slice())
            .map_err(|error| RpcError::Protocol(format!("scan Region records: {error}")))?;
        for record in records {
            let (lsn, command) = record
                .map_err(|error| RpcError::Protocol(format!("read Region record: {error}")))?;
            let lsn = record_key_lsn(&stream, lsn.value()).map_err(RpcError::Protocol)?;
            let command = command.value();
            if commands.len() == max_records
                || (!commands.is_empty() && total_bytes.saturating_add(command.len()) > max_bytes)
            {
                has_more = true;
                break;
            }
            // max_bytes is a pagination target, not a per-record admission
            // limit. The first record may be larger, but remains bounded by
            // the protocol-wide command/RPC limits. Otherwise lowering the
            // client target could make committed history impossible to fetch.
            total_bytes += command.len();
            commands.push(command.to_vec());
            next_lsn = lsn;
        }
        if next_lsn < commit_lsn && !has_more {
            return Err(RpcError::Protocol(format!(
                "Region record table stops at LSN {next_lsn}, head is {commit_lsn}"
            )));
        }
        let result = RegionRecordsPage {
            commands,
            next_lsn,
            has_more,
            compacted_lsn,
        };
        drop(state_guard);
        Ok(result)
    }

    #[cfg(test)]
    pub async fn read_page(
        &self,
        identity: &WalIdentityV1,
        page_no: u32,
        base_lsn: u64,
        at_lsn: u64,
    ) -> Result<RegionPageLookup, RpcError> {
        self.read_pages(identity, &[page_no], base_lsn, at_lsn)
            .await
            .map(|mut pages| pages.remove(0))
    }

    async fn read_plan(
        &self,
        identity: &WalIdentityV1,
        page_nos: &[u32],
        base_lsn: u64,
        at_lsn: u64,
        use_archive: bool,
    ) -> Result<crate::archive_reader::PageReadPlan, RpcError> {
        if page_nos.is_empty() {
            return Err(RpcError::Protocol(
                "Region page batch must not be empty".to_string(),
            ));
        }
        if page_nos.len() > MAX_REGION_READ_PAGES {
            return Err(RpcError::Protocol(format!(
                "Region page batch exceeds {MAX_REGION_READ_PAGES} pages"
            )));
        }
        let mut unresolved = BTreeMap::new();
        for (index, page_no) in page_nos.iter().copied().enumerate() {
            if page_no == 0 {
                return Err(RpcError::Protocol(
                    "SQLite page numbers start at one".to_string(),
                ));
            }
            if unresolved.insert(page_no, index).is_some() {
                return Err(RpcError::Protocol(
                    "Region page batch contains a duplicate page number".to_string(),
                ));
            }
        }
        let state_guard = self.state.read().await;
        let GroupState::Region(region) = &state_guard.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no Region pages".to_string(),
            ));
        };
        let stream = Self::validate_region_identity(region, identity)?;
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        let compacted_lsn = head.base_lsn;
        let commit_lsn = head.commit_lsn;
        if base_lsn < compacted_lsn {
            return Err(RpcError::HistoryCompacted { compacted_lsn });
        }
        if base_lsn > at_lsn || at_lsn > commit_lsn {
            return Err(RpcError::Protocol(format!(
                "page read range {base_lsn}..={at_lsn} is outside Region head {commit_lsn}"
            )));
        }
        if base_lsn == at_lsn {
            return Ok(crate::archive_reader::PageReadPlan {
                identity: identity.clone(),
                base_lsn,
                at_lsn,
                page_nos: page_nos.to_vec(),
                local: vec![None; page_nos.len()],
                extents: Vec::new(),
                archive_cursor: None,
            });
        }
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin Region page read: {error}")))?;
        let records = transaction
            .open_table(REGION_RECORD_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open Region record table: {error}")))?;
        let archive_cut = if use_archive {
            head.archived_lsn.min(at_lsn).max(base_lsn)
        } else {
            base_lsn
        };
        let (first, last) = stream_key_range(
            &stream,
            archive_cut.saturating_add(1),
            at_lsn.max(archive_cut.saturating_add(1)),
        )
        .map_err(RpcError::Protocol)?;
        let range = records
            .range(first.as_slice()..=last.as_slice())
            .map_err(|error| RpcError::Protocol(format!("scan Region page history: {error}")))?;
        let mut results = vec![None; page_nos.len()];
        for record in range.rev() {
            let (lsn, command) = record
                .map_err(|error| RpcError::Protocol(format!("read Region page record: {error}")))?;
            let source_lsn = record_key_lsn(&stream, lsn.value()).map_err(RpcError::Protocol)?;
            if source_lsn > at_lsn || source_lsn <= archive_cut {
                continue;
            }
            let command = RaftCommandV1::decode(command.value()).map_err(RpcError::Protocol)?;
            let RaftCommandV1::CommitWal(record) = command;
            let mut frames = BTreeMap::new();
            for frame in record.frames.iter().rev() {
                if unresolved.contains_key(&frame.page_no) {
                    frames.entry(frame.page_no).or_insert(frame);
                }
            }
            let pending = unresolved.keys().copied().collect::<Vec<_>>();
            for page_no in pending {
                let result = if record.db_size_after_commit < page_no {
                    Some(RegionPageLookup::PageAbsent)
                } else {
                    frames.get(&page_no).map(|frame| RegionPageLookup::Found {
                        page: frame.page_bytes.clone(),
                        source_lsn,
                    })
                };
                if let Some(result) = result {
                    let index = unresolved.remove(&page_no).expect("pending page exists");
                    results[index] = Some(result);
                }
            }
            if unresolved.is_empty() {
                break;
            }
        }
        drop(records);
        let archive_cursor = if use_archive && !unresolved.is_empty() && archive_cut > base_lsn {
            Some(ArchiveExtentCursor {
                transaction,
                stream,
                before_lsn: archive_cut,
                expected_cut: archive_cut,
                base_lsn,
                initial: true,
                finished: false,
            })
        } else {
            None
        };
        drop(state_guard);
        Ok(crate::archive_reader::PageReadPlan {
            identity: identity.clone(),
            base_lsn,
            at_lsn,
            page_nos: page_nos.to_vec(),
            local: results,
            extents: Vec::new(),
            archive_cursor,
        })
    }

    pub async fn page_read_plan(
        &self,
        identity: &WalIdentityV1,
        page_nos: &[u32],
        base_lsn: u64,
        at_lsn: u64,
    ) -> Result<crate::archive_reader::PageReadPlan, RpcError> {
        self.read_plan(identity, page_nos, base_lsn, at_lsn, true)
            .await
    }

    #[cfg(test)]
    pub async fn read_pages(
        &self,
        identity: &WalIdentityV1,
        page_nos: &[u32],
        base_lsn: u64,
        at_lsn: u64,
    ) -> Result<Vec<RegionPageLookup>, RpcError> {
        Ok(self
            .read_plan(identity, page_nos, base_lsn, at_lsn, false)
            .await?
            .local
            .into_iter()
            .map(|page| page.unwrap_or(RegionPageLookup::NotInTail))
            .collect())
    }

    pub async fn storage_stats(
        &self,
        identity: &WalIdentityV1,
    ) -> Result<RegionStorageStats, RpcError> {
        let state_guard = self.state.read().await;
        let GroupState::Region(region) = &state_guard.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no Region storage stats".to_string(),
            ));
        };
        let stream = Self::validate_region_identity(region, identity)?;
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        let compacted_lsn = head.base_lsn;
        let commit_lsn = head.commit_lsn;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin Region stats read: {error}")))?;
        let records = transaction
            .open_table(REGION_RECORD_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open Region record table: {error}")))?;
        let mut retained_records = 0_u64;
        let mut retained_bytes = 0_u64;
        let mut oldest_lsn = None;
        if compacted_lsn == commit_lsn {
            return Ok(RegionStorageStats {
                compacted_lsn,
                retained_records,
                retained_bytes,
                oldest_lsn,
            });
        }
        let (first, last) = stream_key_range(&stream, compacted_lsn.saturating_add(1), commit_lsn)
            .map_err(RpcError::Protocol)?;
        for record in records
            .range(first.as_slice()..=last.as_slice())
            .map_err(|error| RpcError::Protocol(format!("scan Region records: {error}")))?
        {
            let (lsn, command) = record
                .map_err(|error| RpcError::Protocol(format!("read Region record: {error}")))?;
            oldest_lsn
                .get_or_insert(record_key_lsn(&stream, lsn.value()).map_err(RpcError::Protocol)?);
            retained_records = retained_records.saturating_add(1);
            retained_bytes = retained_bytes.saturating_add(command.value().len() as u64);
        }
        let result = RegionStorageStats {
            compacted_lsn,
            retained_records,
            retained_bytes,
            oldest_lsn,
        };
        drop(state_guard);
        Ok(result)
    }

    pub async fn commit_status(
        &self,
        request: &AppendCommitRequest,
        term: u64,
    ) -> Result<CommitStatus, RpcError> {
        request.validate().map_err(RpcError::Protocol)?;
        request.validate_command().map_err(RpcError::Protocol)?;
        let command = RaftCommandV1::decode(&request.command).map_err(RpcError::Protocol)?;
        let RaftCommandV1::CommitWal(record) = command;
        let state_guard = self.state.read().await;
        let GroupState::Region(region) = &state_guard.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no commit status".to_string(),
            ));
        };
        let stream = Self::validate_region_identity(region, &record.identity)?;
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, &record.identity)?;
        let stream_key = encode_stream_key(&stream).map_err(RpcError::Protocol)?;
        let request_key =
            stream_request_key(&stream, request.request_id).map_err(RpcError::Protocol)?;
        // Floor, request index and receipt must come from one redb snapshot:
        // otherwise GC could expose an old floor with an already-deleted
        // receipt and incorrectly report Absent for a committed request.
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin commit-status read: {error}")))?;
        let floors = transaction
            .open_table(DB_RECEIPT_FLOOR_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open receipt floor table: {error}")))?;
        let floor = floors
            .get(stream_key.as_slice())
            .map_err(|error| RpcError::Protocol(format!("read receipt floor: {error}")))?
            .map_or(0, |value| value.value());
        let requests = transaction
            .open_table(REGION_REQUEST_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open request table: {error}")))?;
        let commit_lsn = requests
            .get(request_key.as_slice())
            .map_err(|error| RpcError::Protocol(format!("read request index: {error}")))?
            .map(|value| value.value());
        if commit_lsn.is_some_and(|commit_lsn| commit_lsn <= floor) {
            return Ok(CommitStatus::Expired {
                receipt_floor_lsn: floor,
            });
        }
        let receipt = if let Some(commit_lsn) = commit_lsn {
            let receipts = transaction
                .open_table(REGION_RECEIPT_TABLE)
                .map_err(|error| RpcError::Protocol(format!("open receipt table: {error}")))?;
            let receipt_key = stream_record_key(&stream, commit_lsn).map_err(RpcError::Protocol)?;
            let bytes = receipts
                .get(receipt_key.as_slice())
                .map_err(|error| RpcError::Protocol(format!("read receipt: {error}")))?
                .ok_or_else(|| {
                    RpcError::Protocol(format!(
                        "request index references missing receipt LSN {commit_lsn}"
                    ))
                })?;
            let receipt: CommitReceipt = bincode::deserialize(bytes.value())
                .map_err(|error| RpcError::Protocol(format!("decode receipt: {error}")))?;
            if receipt.request_id != request.request_id || receipt.commit_lsn != commit_lsn {
                return Err(RpcError::Protocol(
                    "request index disagrees with receipt".into(),
                ));
            }
            Some(receipt)
        } else {
            None
        };
        drop(state_guard);
        match receipt {
            Some(receipt) if receipt.request_digest == request.request_digest => {
                Ok(CommitStatus::Committed(receipt))
            }
            Some(_) => Err(RpcError::RequestConflict),
            None if request.commit_lsn <= floor => Ok(CommitStatus::Expired {
                receipt_floor_lsn: floor,
            }),
            None => Ok(CommitStatus::Absent {
                leader_id: self.node_id,
                term: term.max(1),
            }),
        }
    }

    pub async fn last_applied_index(&self) -> u64 {
        self.state
            .read()
            .await
            .last_applied_log
            .map(|log_id| log_id.index)
            .unwrap_or(0)
    }

    fn persist_state_and_changes(
        &self,
        state: &PersistentState,
        changes: &StateChanges,
    ) -> Result<(), StorageError<NodeId>> {
        let subject = ErrorSubject::StateMachine;
        macro_rules! w {
            ($expression:expr) => {
                $expression
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?
            };
        }
        let state_bytes = w!(bincode::serialize(state));
        let mut transaction = w!(self.database.begin_write());
        w!(transaction.set_durability(Durability::Immediate));
        {
            let mut journal = w!(transaction.open_table(JOURNAL_TABLE));
            for (seq, event) in &changes.events {
                let key = seq.to_be_bytes();
                w!(journal.insert(key.as_slice(), event.as_slice()));
            }
        }
        {
            let mut table = w!(transaction.open_table(ARCHIVE_EXTENT_TABLE));
            for (stream, extent) in &changes.archive_extents {
                let key = w!(stream_record_key(stream, extent.first_lsn));
                let bytes = w!(bincode::serialize(extent));
                if w!(table.get(key.as_slice()))
                    .is_some_and(|existing| existing.value() != bytes.as_slice())
                {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "archive extent key reused with different contents",
                    ));
                }
                w!(table.insert(key.as_slice(), bytes.as_slice()));
            }
        }
        {
            let mut heads = w!(transaction.open_table(DB_HEAD_TABLE));
            for (stream, head) in &changes.heads {
                let key = w!(encode_stream_key(stream));
                let value = w!(bincode::serialize(head));
                w!(heads.insert(key.as_slice(), value.as_slice()));
            }
        }
        {
            let mut catalog = w!(transaction.open_table(DB_CATALOG_TABLE));
            for (stream, catalog_state) in &changes.catalogs {
                let key = w!(encode_stream_key(stream));
                let value = w!(bincode::serialize(catalog_state));
                w!(catalog.insert(key.as_slice(), value.as_slice()));
            }
        }
        {
            let mut floors = w!(transaction.open_table(DB_RECEIPT_FLOOR_TABLE));
            for (stream, floor) in &changes.receipt_floors {
                let key = w!(encode_stream_key(stream));
                w!(floors.insert(key.as_slice(), *floor));
            }
        }
        {
            let mut records = w!(transaction.open_table(REGION_RECORD_TABLE));
            for ((stream, request_id), effect) in &changes.commits {
                if request_id != &effect.receipt.request_id {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "Region commit effect key mismatch",
                    ));
                }
                let key = w!(stream_record_key(stream, effect.receipt.commit_lsn));
                w!(records.insert(key.as_slice(), effect.command.as_slice()));
            }
        }
        {
            let mut receipts = w!(transaction.open_table(REGION_RECEIPT_TABLE));
            for ((stream, _), effect) in &changes.commits {
                let key = w!(stream_record_key(stream, effect.receipt.commit_lsn));
                let value = w!(bincode::serialize(&effect.receipt));
                w!(receipts.insert(key.as_slice(), value.as_slice()));
            }
        }
        {
            let mut requests = w!(transaction.open_table(REGION_REQUEST_TABLE));
            for ((stream, request_id), effect) in &changes.commits {
                let key = w!(stream_request_key(stream, *request_id));
                w!(requests.insert(key.as_slice(), effect.receipt.commit_lsn));
            }
        }
        // Sealing and receipt-window advancement only publish logical GC
        // watermarks in the Raft transaction. Physical deletion is performed
        // later in bounded batches, so apply latency is independent of tail
        // length and one stream cannot stall the entire Region group.
        {
            let mut gc = w!(transaction.open_table(DB_RECORD_GC_TABLE));
            for (stream, through) in &changes.gc_records_through {
                let key = w!(encode_stream_key(stream));
                let current = w!(gc.get(key.as_slice())).map_or(0, |value| value.value());
                if *through > current {
                    w!(gc.insert(key.as_slice(), *through));
                }
            }
        }
        {
            let mut gc = w!(transaction.open_table(DB_RECEIPT_GC_TABLE));
            for (stream, through) in &changes.gc_receipts_through {
                let key = w!(encode_stream_key(stream));
                let current = w!(gc.get(key.as_slice())).map_or(0, |value| value.value());
                if *through > current {
                    w!(gc.insert(key.as_slice(), *through));
                }
            }
        }
        {
            let mut table = w!(transaction.open_table(STATE_TABLE));
            if !changes.events.is_empty() {
                let current = {
                    let value = w!(table.get(JOURNAL_LOCAL_BYTES_KEY)).ok_or_else(|| {
                        storage_error(
                            subject.clone(),
                            ErrorVerb::Write,
                            "journal local accounting missing",
                        )
                    })?;
                    w!(decode_journal_counter(value.value()))
                };
                let added = changes.events.values().try_fold(0u64, |total, event| {
                    total.checked_add(event.len() as u64).ok_or_else(|| {
                        storage_error(
                            subject.clone(),
                            ErrorVerb::Write,
                            "journal local byte count overflow",
                        )
                    })
                })?;
                let total = current.checked_add(added).ok_or_else(|| {
                    storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "journal local byte count overflow",
                    )
                })?;
                w!(table.insert(JOURNAL_LOCAL_BYTES_KEY, total.to_be_bytes().as_slice()));
            }
            if let Some(through) = changes.gc_journal_through {
                let previous = w!(table.get(JOURNAL_GC_KEY))
                    .map(|value| decode_journal_counter(value.value()))
                    .transpose()
                    .map_err(|e| storage_error(subject.clone(), ErrorVerb::Write, e))?
                    .unwrap_or(0);
                w!(table.insert(
                    JOURNAL_GC_KEY,
                    through.max(previous).to_be_bytes().as_slice()
                ));
            }
            if changes.clear_archive_projection {
                w!(table.remove(ARCHIVE_PROJECTION_KEY));
            }
            if let Some(projection) = &changes.archive_projection {
                let bytes = w!(bincode::serialize(projection));
                w!(table.insert(ARCHIVE_PROJECTION_KEY, bytes.as_slice()));
            }
            w!(table.insert(STATE_KEY, state_bytes.as_slice()));
        }
        w!(transaction.commit());
        Ok(())
    }

    pub fn resume_journal_pruning(&self) -> Result<(), String> {
        if Self::journal_gc_pending_on(&self.database).map_err(|error| error.to_string())? {
            self.schedule_gc();
        }
        Ok(())
    }

    pub fn journal_local_bytes(&self) -> Result<u64, String> {
        let tx = self
            .database
            .begin_read()
            .map_err(|error| error.to_string())?;
        let table = tx
            .open_table(STATE_TABLE)
            .map_err(|error| error.to_string())?;
        let value = table
            .get(JOURNAL_LOCAL_BYTES_KEY)
            .map_err(|error| error.to_string())?
            .ok_or("journal local accounting is missing")?;
        decode_journal_counter(value.value())
    }

    fn journal_gc_pending_on(database: &Database) -> Result<bool, StorageError<NodeId>> {
        let subject = ErrorSubject::StateMachine;
        let tx = database
            .begin_read()
            .map_err(|e| storage_error(subject.clone(), ErrorVerb::Read, e))?;
        let table = tx
            .open_table(STATE_TABLE)
            .map_err(|e| storage_error(subject.clone(), ErrorVerb::Read, e))?;
        let pending = table
            .get(JOURNAL_GC_KEY)
            .map_err(|e| storage_error(subject, ErrorVerb::Read, e))?
            .is_some();
        Ok(pending)
    }

    /// Deletes only the Journal copy adopted by a confirmed ArchiveCommit. Page-read WAL,
    /// request receipts and the Raft log have independent retention and are untouched.
    fn prune_journal_batch_on(
        database: &Database,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<bool, StorageError<NodeId>> {
        let subject = ErrorSubject::StateMachine;
        macro_rules! w {
            ($expr:expr) => {
                $expr.map_err(|e| storage_error(subject.clone(), ErrorVerb::Write, e))?
            };
        }
        let mut tx = w!(database.begin_write());
        w!(tx.set_durability(Durability::None));
        // Re-read intent under the write transaction: snapshot installation may have
        // replaced the Region since the worker's read-only pending check.
        let (through, local_bytes) = {
            let table = w!(tx.open_table(STATE_TABLE));
            let Some(value) = w!(table.get(JOURNAL_GC_KEY)) else {
                return Ok(true);
            };
            let through = w!(decode_journal_counter(value.value()));
            let local_bytes = w!(table.get(JOURNAL_LOCAL_BYTES_KEY)).ok_or_else(|| {
                storage_error(
                    subject.clone(),
                    ErrorVerb::Write,
                    "journal local accounting missing",
                )
            })?;
            let local_bytes = w!(decode_journal_counter(local_bytes.value()));
            let state = w!(table.get(STATE_KEY)).ok_or_else(|| {
                storage_error(subject.clone(), ErrorVerb::Write, "Raft state missing")
            })?;
            let state = w!(decode_persistent_state(state.value()));
            let GroupState::Region(region) = state.group else {
                return Err(storage_error(
                    subject.clone(),
                    ErrorVerb::Write,
                    "Meta group has a journal prune intent",
                ));
            };
            if through == 0 || through > region.journal.archived_seq {
                return Err(storage_error(
                    subject.clone(),
                    ErrorVerb::Write,
                    "journal prune intent exceeds confirmed archive cursor",
                ));
            }
            (through, local_bytes)
        };
        let (keys, deleted_bytes, exhausted) = {
            let table = w!(tx.open_table(JOURNAL_TABLE));
            let last = through.to_be_bytes();
            let mut keys = Vec::new();
            let mut bytes = 0u64;
            let mut exhausted = true;
            for row in w!(table.range(..=last.as_slice())) {
                let (key, value) = w!(row);
                if !keys.is_empty()
                    && (keys.len() >= max_rows
                        || bytes.saturating_add(value.value().len() as u64) > max_bytes as u64)
                {
                    exhausted = false;
                    break;
                }
                bytes = bytes
                    .checked_add(value.value().len() as u64)
                    .ok_or_else(|| {
                        storage_error(
                            subject.clone(),
                            ErrorVerb::Write,
                            "journal prune byte count overflow",
                        )
                    })?;
                keys.push(key.value().to_vec());
            }
            (keys, bytes, exhausted)
        };
        let remaining = local_bytes.checked_sub(deleted_bytes).ok_or_else(|| {
            storage_error(
                subject.clone(),
                ErrorVerb::Write,
                "journal local byte accounting underflow",
            )
        })?;
        {
            let mut table = w!(tx.open_table(JOURNAL_TABLE));
            for key in &keys {
                w!(table.remove(key.as_slice()));
            }
        }
        {
            let mut table = w!(tx.open_table(STATE_TABLE));
            w!(table.insert(JOURNAL_LOCAL_BYTES_KEY, remaining.to_be_bytes().as_slice()));
            if exhausted {
                w!(table.remove(JOURNAL_GC_KEY));
            }
        }
        w!(tx.commit());
        crate::failpoint::crash("journal-after-local-prune-batch");
        Ok(true)
    }

    fn next_gc_marker(
        &self,
        definition: TableDefinition<&[u8], u64>,
    ) -> Result<Option<GcMarker>, StorageError<NodeId>> {
        Self::next_gc_marker_on(&self.database, definition)
    }

    fn next_gc_marker_on(
        database: &Database,
        definition: TableDefinition<&[u8], u64>,
    ) -> Result<Option<GcMarker>, StorageError<NodeId>> {
        let subject = ErrorSubject::StateMachine;
        let transaction = database
            .begin_read()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(definition)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let Some(row) = table
            .iter()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
            .next()
        else {
            return Ok(None);
        };
        let (key, through) =
            row.map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let key = key.value().to_vec();
        let stream = decode_stream_key(&key)
            .map_err(|error| storage_error(subject, ErrorVerb::Read, error))?;
        Ok(Some((stream, key, through.value())))
    }

    /// Delete at most one bounded batch. Logical visibility is governed by
    /// the per-stream head/floor; these deletes are only space reclamation.
    fn gc_marker_is_current(
        transaction: &redb::WriteTransaction,
        definition: TableDefinition<&[u8], u64>,
        key: &[u8],
        through: u64,
    ) -> Result<bool, StorageError<NodeId>> {
        let table = transaction
            .open_table(definition)
            .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
        let current = table
            .get(key)
            .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
        Ok(current.is_some_and(|value| value.value() == through))
    }

    fn gc_record_batch_on(
        database: &Database,
        marker: GcMarker,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<bool, StorageError<NodeId>> {
        let (stream, marker_key, through) = marker;
        let subject = ErrorSubject::StateMachine;
        let (first, last) = stream_key_range(&stream, 0, through)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let mut transaction = database
            .begin_write()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        transaction
            .set_durability(Durability::None)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        if !Self::gc_marker_is_current(&transaction, DB_RECORD_GC_TABLE, &marker_key, through)? {
            return Ok(true);
        }
        let (keys, exhausted) = {
            let records = transaction
                .open_table(REGION_RECORD_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            let iterator = records
                .range(first.as_slice()..=last.as_slice())
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            let mut keys = Vec::new();
            let mut bytes = 0usize;
            let mut exhausted = true;
            for row in iterator {
                let (key, value) =
                    row.map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                let next_bytes = bytes.saturating_add(value.value().len());
                if !keys.is_empty() && (keys.len() >= max_records || next_bytes > max_bytes) {
                    exhausted = false;
                    break;
                }
                bytes = next_bytes;
                keys.push(key.value().to_vec());
            }
            (keys, exhausted)
        };
        {
            let mut records = transaction
                .open_table(REGION_RECORD_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            for key in &keys {
                records
                    .remove(key.as_slice())
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            }
        }
        if exhausted {
            transaction
                .open_table(DB_RECORD_GC_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?
                .remove(marker_key.as_slice())
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        }
        transaction
            .commit()
            .map_err(|error| storage_error(subject, ErrorVerb::Write, error))?;
        Ok(true)
    }

    fn gc_one_batch_on(
        database: &Database,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<bool, StorageError<NodeId>> {
        if max_records == 0 || max_bytes == 0 {
            return Err(storage_error(
                ErrorSubject::StateMachine,
                ErrorVerb::Write,
                "GC batch limits must be positive",
            ));
        }
        if Self::journal_gc_pending_on(database)?
            && Self::prune_journal_batch_on(database, max_records, max_bytes)?
        {
            return Ok(true);
        }
        if let Some(marker) = Self::next_gc_marker_on(database, DB_RECORD_GC_TABLE)? {
            return Self::gc_record_batch_on(database, marker, max_records, max_bytes);
        }
        if let Some((stream, marker_key, through)) =
            Self::next_gc_marker_on(database, DB_RECEIPT_GC_TABLE)?
        {
            let subject = ErrorSubject::StateMachine;
            let (first, last) = stream_key_range(&stream, 0, through)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            let mut transaction = database
                .begin_write()
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            transaction
                .set_durability(Durability::None)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            if !Self::gc_marker_is_current(&transaction, DB_RECEIPT_GC_TABLE, &marker_key, through)?
            {
                return Ok(true);
            }
            let (rows, exhausted) = {
                let receipts = transaction
                    .open_table(REGION_RECEIPT_TABLE)
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                let iterator = receipts
                    .range(first.as_slice()..=last.as_slice())
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                let mut rows = Vec::new();
                let mut bytes = 0usize;
                let mut exhausted = true;
                for row in iterator {
                    let (key, value) = row
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                    let next_bytes = bytes.saturating_add(value.value().len());
                    if !rows.is_empty() && (rows.len() >= max_records || next_bytes > max_bytes) {
                        exhausted = false;
                        break;
                    }
                    let receipt: CommitReceipt = bincode::deserialize(value.value())
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                    bytes = next_bytes;
                    rows.push((key.value().to_vec(), receipt.request_id));
                }
                (rows, exhausted)
            };
            {
                let mut receipts = transaction
                    .open_table(REGION_RECEIPT_TABLE)
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                for (key, _) in &rows {
                    receipts
                        .remove(key.as_slice())
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                }
            }
            {
                let mut requests = transaction
                    .open_table(REGION_REQUEST_TABLE)
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                for (_, request_id) in &rows {
                    let key = stream_request_key(&stream, *request_id)
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                    requests
                        .remove(key.as_slice())
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                }
            }
            if exhausted {
                transaction
                    .open_table(DB_RECEIPT_GC_TABLE)
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?
                    .remove(marker_key.as_slice())
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            }
            transaction
                .commit()
                .map_err(|error| storage_error(subject, ErrorVerb::Write, error))?;
            return Ok(true);
        }
        Ok(false)
    }

    fn schedule_gc(&self) {
        let mut worker_slot = self
            .gc
            .worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.gc.signals.requested.store(true, Ordering::Release);
        if self.gc.signals.running.load(Ordering::Acquire) {
            return;
        }
        if let Some(previous) = worker_slot.take() {
            let _ = previous.join();
        }
        if self.gc.signals.cancelled.load(Ordering::Acquire) {
            return;
        }
        self.gc.signals.running.store(true, Ordering::Release);

        let database = self.database.clone();
        let signals = self.gc.signals.clone();
        let worker = std::thread::spawn(move || {
            let _running = GcRunGuard {
                signals: signals.clone(),
            };
            'drain: loop {
                signals.requested.store(false, Ordering::Release);
                for _ in 0..8 {
                    if signals.cancelled.load(Ordering::Acquire) {
                        return;
                    }
                    match Self::gc_one_batch_on(&database, 256, 4 * 1024 * 1024) {
                        Ok(true) => std::thread::yield_now(),
                        Ok(false) => {
                            // Publish idle before checking requests so an enqueue racing
                            // with the final empty scan either keeps this worker alive
                            // or joins it and starts its successor.
                            signals.running.store(false, Ordering::Release);
                            if signals.requested.swap(false, Ordering::AcqRel) {
                                signals.running.store(true, Ordering::Release);
                                continue 'drain;
                            }
                            return;
                        }
                        // A local I/O/corruption error stops this run instead
                        // of turning a durable marker into a hot retry loop.
                        Err(_) => return,
                    }
                }
                // Bound redb single-writer pressure while keeping one owned,
                // joinable worker for the whole durable marker backlog.
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        });
        *worker_slot = Some(worker);
    }

    fn persist_snapshot(&self, snapshot: &StoredSnapshot) -> Result<(), StorageError<NodeId>> {
        let subject = ErrorSubject::Snapshot(Some(snapshot.meta.signature()));
        validate_snapshot_data_for_meta(&snapshot.data, &snapshot.meta)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let measured = bincode::serialized_size(snapshot)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let measured = usize::try_from(measured)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        ensure_snapshot_budget(measured)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let bytes = bincode::serialize(snapshot).map_err(|error| {
            storage_error(
                ErrorSubject::Snapshot(Some(snapshot.meta.signature())),
                ErrorVerb::Write,
                error,
            )
        })?;
        ensure_snapshot_budget(bytes.len()).map_err(|error| {
            storage_error(
                ErrorSubject::Snapshot(Some(snapshot.meta.signature())),
                ErrorVerb::Write,
                error,
            )
        })?;
        self.write_value(
            SNAPSHOT_KEY,
            &bytes,
            ErrorSubject::Snapshot(Some(snapshot.meta.signature())),
        )
    }

    fn snapshot_payload(
        &self,
        state: &PersistentState,
    ) -> Result<StateMachineSnapshot, StorageError<NodeId>> {
        let subject = ErrorSubject::StateMachine;
        macro_rules! r {
            ($expression:expr) => {
                $expression
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
            };
        }
        let transaction = r!(self.database.begin_read());
        macro_rules! bytes_rows {
            ($definition:expr) => {{
                let table = r!(transaction.open_table($definition));
                r!(table.iter())
                    .map(|row| {
                        let (key, value) = row.map_err(|error| {
                            storage_error(subject.clone(), ErrorVerb::Read, error)
                        })?;
                        Ok((key.value().to_vec(), value.value().to_vec()))
                    })
                    .collect::<Result<Vec<_>, StorageError<NodeId>>>()?
            }};
        }
        let archive_projection = {
            let table = r!(transaction.open_table(STATE_TABLE));
            r!(table.get(ARCHIVE_PROJECTION_KEY))
                .map(|value| bincode::deserialize(value.value()))
                .transpose()
                .map_err(|e| storage_error(subject.clone(), ErrorVerb::Read, e))?
        };
        let journal = match &state.group {
            GroupState::Region(region) => {
                let table = r!(transaction.open_table(JOURNAL_TABLE));
                let first = region.journal.archived_seq.to_be_bytes();
                r!(table.range::<&[u8]>((
                    std::ops::Bound::Excluded(first.as_slice()),
                    std::ops::Bound::Unbounded
                )))
                .map(|row| {
                    let (key, value) =
                        row.map_err(|e| storage_error(subject.clone(), ErrorVerb::Read, e))?;
                    Ok((key.value().to_vec(), value.value().to_vec()))
                })
                .collect::<Result<Vec<_>, StorageError<NodeId>>>()?
            }
            GroupState::Meta { .. } => bytes_rows!(JOURNAL_TABLE),
        };
        let heads = bytes_rows!(DB_HEAD_TABLE);
        let catalogs = bytes_rows!(DB_CATALOG_TABLE);
        let archive_extents = bytes_rows!(ARCHIVE_EXTENT_TABLE);
        let mut base_by_stream = BTreeMap::new();
        for (key, bytes) in &heads {
            let head: ShardStateV1 = r!(bincode::deserialize(bytes));
            base_by_stream.insert(key.clone(), head.retained_floor_lsn());
        }
        let receipt_floors = {
            let table = r!(transaction.open_table(DB_RECEIPT_FLOOR_TABLE));
            r!(table.iter())
                .map(|row| {
                    let (key, value) = row
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
                    Ok((key.value().to_vec(), value.value()))
                })
                .collect::<Result<Vec<_>, StorageError<NodeId>>>()?
        };
        let floor_by_stream = receipt_floors.iter().cloned().collect::<BTreeMap<_, _>>();
        let records = {
            let table = r!(transaction.open_table(REGION_RECORD_TABLE));
            let mut rows = Vec::new();
            let mut byte_count = 0usize;
            for row in r!(table.iter()) {
                let (key, value) =
                    row.map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
                let key = key.value();
                if key.len() < 8 {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "invalid record key",
                    ));
                }
                let prefix = &key[..key.len() - 8];
                let lsn = u64::from_be_bytes(key[key.len() - 8..].try_into().unwrap());
                let base_lsn = base_by_stream.get(prefix).ok_or_else(|| {
                    storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "record has no database head",
                    )
                })?;
                if lsn <= *base_lsn {
                    continue;
                }
                byte_count = byte_count
                    .checked_add(key.len().saturating_add(value.value().len()))
                    .ok_or_else(|| {
                        storage_error(subject.clone(), ErrorVerb::Read, "snapshot size overflow")
                    })?;
                if rows.len() >= MAX_SNAPSHOT_ROWS || byte_count > MAX_SNAPSHOT_BYTES {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "Raft snapshot exceeds the in-memory safety limit",
                    ));
                }
                rows.push((key.to_vec(), value.value().to_vec()));
            }
            rows
        };
        let receipts = {
            let table = r!(transaction.open_table(REGION_RECEIPT_TABLE));
            let mut rows = Vec::new();
            let mut byte_count = 0usize;
            for row in r!(table.iter()) {
                let (key, value) =
                    row.map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
                let key = key.value();
                if key.len() < 8 {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "invalid receipt key",
                    ));
                }
                let prefix = &key[..key.len() - 8];
                let lsn = u64::from_be_bytes(key[key.len() - 8..].try_into().unwrap());
                if lsn <= floor_by_stream.get(prefix).copied().unwrap_or(0) {
                    continue;
                }
                byte_count = byte_count
                    .checked_add(key.len().saturating_add(value.value().len()))
                    .ok_or_else(|| {
                        storage_error(subject.clone(), ErrorVerb::Read, "snapshot size overflow")
                    })?;
                if rows.len() >= MAX_SNAPSHOT_ROWS || byte_count > MAX_SNAPSHOT_BYTES {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "Raft snapshot exceeds the in-memory safety limit",
                    ));
                }
                rows.push((key.to_vec(), value.value().to_vec()));
            }
            rows
        };
        let payload = StateMachineSnapshot {
            magic: STATE_MACHINE_SNAPSHOT_MAGIC,
            format_version: STATE_MACHINE_SNAPSHOT_VERSION,
            state: state.clone(),
            heads,
            catalogs,
            receipt_floors,
            records,
            receipts,
            journal,
            archive_projection,
            archive_extents,
        };
        validate_snapshot_payload(&payload)
            .map_err(|error| storage_error(subject, ErrorVerb::Read, error))?;
        Ok(payload)
    }

    fn install_snapshot_payload(
        &self,
        payload: &StateMachineSnapshot,
        stored: &StoredSnapshot,
    ) -> Result<(), StorageError<NodeId>> {
        let subject = ErrorSubject::Snapshot(Some(stored.meta.signature()));
        validate_snapshot_payload(payload)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        validate_snapshot_data_for_meta(&stored.data, &stored.meta)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        macro_rules! w {
            ($expression:expr) => {
                $expression
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?
            };
        }
        let state_bytes = w!(bincode::serialize(&payload.state));
        let snapshot_size = w!(bincode::serialized_size(stored));
        let snapshot_size = usize::try_from(snapshot_size)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        ensure_snapshot_budget(snapshot_size)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let snapshot_bytes = w!(bincode::serialize(stored));
        ensure_snapshot_budget(snapshot_bytes.len())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let mut transaction = w!(self.database.begin_write());
        w!(transaction.set_durability(Durability::Immediate));
        macro_rules! replace_bytes {
            ($definition:expr, $rows:expr) => {{
                let keys = {
                    let table = w!(transaction.open_table($definition));
                    w!(table.iter())
                        .map(|row| {
                            row.map(|(key, _)| key.value().to_vec()).map_err(|error| {
                                storage_error(subject.clone(), ErrorVerb::Write, error)
                            })
                        })
                        .collect::<Result<Vec<_>, _>>()?
                };
                let mut table = w!(transaction.open_table($definition));
                for key in keys {
                    w!(table.remove(key.as_slice()));
                }
                for (key, value) in $rows {
                    w!(table.insert(key.as_slice(), value.as_slice()));
                }
            }};
        }
        replace_bytes!(JOURNAL_TABLE, &payload.journal);
        replace_bytes!(ARCHIVE_EXTENT_TABLE, &payload.archive_extents);
        replace_bytes!(DB_HEAD_TABLE, &payload.heads);
        replace_bytes!(DB_CATALOG_TABLE, &payload.catalogs);
        replace_bytes!(REGION_RECORD_TABLE, &payload.records);
        replace_bytes!(REGION_RECEIPT_TABLE, &payload.receipts);
        for definition in [DB_RECORD_GC_TABLE, DB_RECEIPT_GC_TABLE] {
            let keys = {
                let table = w!(transaction.open_table(definition));
                w!(table.iter())
                    .map(|row| {
                        row.map(|(key, _)| key.value().to_vec()).map_err(|error| {
                            storage_error(subject.clone(), ErrorVerb::Write, error)
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut table = w!(transaction.open_table(definition));
            for key in keys {
                w!(table.remove(key.as_slice()));
            }
        }
        {
            let keys = {
                let table = w!(transaction.open_table(DB_RECEIPT_FLOOR_TABLE));
                w!(table.iter())
                    .map(|row| {
                        row.map(|(key, _)| key.value().to_vec()).map_err(|error| {
                            storage_error(subject.clone(), ErrorVerb::Write, error)
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut table = w!(transaction.open_table(DB_RECEIPT_FLOOR_TABLE));
            for key in keys {
                w!(table.remove(key.as_slice()));
            }
            for (key, floor) in &payload.receipt_floors {
                w!(table.insert(key.as_slice(), *floor));
            }
        }
        {
            let keys = {
                let table = w!(transaction.open_table(REGION_REQUEST_TABLE));
                w!(table.iter())
                    .map(|row| {
                        row.map(|(key, _)| key.value().to_vec()).map_err(|error| {
                            storage_error(subject.clone(), ErrorVerb::Write, error)
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut table = w!(transaction.open_table(REGION_REQUEST_TABLE));
            for key in keys {
                w!(table.remove(key.as_slice()));
            }
            for (receipt_key, bytes) in &payload.receipts {
                let receipt: CommitReceipt = w!(bincode::deserialize(bytes));
                if receipt_key.len() < 8 {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "invalid snapshot receipt key",
                    ));
                }
                let mut request_key = receipt_key[..receipt_key.len() - 8].to_vec();
                request_key.extend_from_slice(&receipt.request_id);
                w!(table.insert(request_key.as_slice(), receipt.commit_lsn));
            }
        }
        {
            let mut table = w!(transaction.open_table(STATE_TABLE));
            w!(table.insert(STATE_KEY, state_bytes.as_slice()));
            w!(table.insert(SNAPSHOT_KEY, snapshot_bytes.as_slice()));
            w!(table.remove(JOURNAL_GC_KEY));
            let local_bytes = payload.journal.iter().try_fold(0u64, |total, (_, bytes)| {
                total.checked_add(bytes.len() as u64).ok_or_else(|| {
                    storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "snapshot journal byte count overflow",
                    )
                })
            })?;
            w!(table.insert(
                JOURNAL_LOCAL_BYTES_KEY,
                local_bytes.to_be_bytes().as_slice()
            ));
            w!(table.remove(ARCHIVE_PROJECTION_KEY));
            if let Some(projection) = &payload.archive_projection {
                let bytes = w!(bincode::serialize(projection));
                w!(table.insert(ARCHIVE_PROJECTION_KEY, bytes.as_slice()));
            }
        }
        w!(transaction.commit());
        Ok(())
    }

    fn write_value(
        &self,
        key: &str,
        bytes: &[u8],
        subject: ErrorSubject<NodeId>,
    ) -> Result<(), StorageError<NodeId>> {
        let mut transaction = self
            .database
            .begin_write()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        {
            let mut table = transaction
                .open_table(STATE_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            table
                .insert(key, bytes)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        }
        transaction
            .commit()
            .map_err(|error| storage_error(subject, ErrorVerb::Write, error))
    }

    fn load_head_for_apply(
        &self,
        stream: &StreamKeyV1,
        log_id: LogId<NodeId>,
    ) -> Result<Option<ShardStateV1>, StorageError<NodeId>> {
        let subject = ErrorSubject::Apply(log_id);
        let key = encode_stream_key(stream)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(DB_HEAD_TABLE)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let value = table
            .get(key.as_slice())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let Some(value) = value else {
            return Ok(None);
        };
        let head: ShardStateV1 = bincode::deserialize(value.value())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        head.validate()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        if StreamKeyV1::from(&head.identity) != *stream {
            return Err(storage_error(
                subject,
                ErrorVerb::Read,
                "database head key disagrees with encoded identity",
            ));
        }
        Ok(Some(head))
    }

    fn load_catalog_for_apply(
        &self,
        stream: &StreamKeyV1,
        head: &ShardStateV1,
        log_id: LogId<NodeId>,
    ) -> Result<Option<CatalogStateV1>, StorageError<NodeId>> {
        let subject = ErrorSubject::Apply(log_id);
        let key = encode_stream_key(stream)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(DB_CATALOG_TABLE)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let value = table
            .get(key.as_slice())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let Some(value) = value else {
            return Ok(None);
        };
        let catalog: CatalogStateV1 = bincode::deserialize(value.value())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        validate_catalog_state(head, &catalog)
            .map_err(|error| storage_error(subject, ErrorVerb::Read, error))?;
        Ok(Some(catalog))
    }

    fn load_receipt_floor_for_apply(
        &self,
        stream: &StreamKeyV1,
        log_id: LogId<NodeId>,
    ) -> Result<u64, StorageError<NodeId>> {
        let subject = ErrorSubject::Apply(log_id);
        let key = encode_stream_key(stream)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(DB_RECEIPT_FLOOR_TABLE)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        Ok(table
            .get(key.as_slice())
            .map_err(|error| storage_error(subject, ErrorVerb::Read, error))?
            .map_or(0, |value| value.value()))
    }

    fn lookup_receipt_for_apply(
        &self,
        stream: &StreamKeyV1,
        request_id: RequestId,
        log_id: LogId<NodeId>,
    ) -> Result<Option<CommitReceipt>, StorageError<NodeId>> {
        let subject = ErrorSubject::Apply(log_id);
        let request_key = stream_request_key(stream, request_id)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let requests = transaction
            .open_table(REGION_REQUEST_TABLE)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let Some(commit_lsn) = requests
            .get(request_key.as_slice())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
            .map(|value| value.value())
        else {
            return Ok(None);
        };
        let receipts = transaction
            .open_table(REGION_RECEIPT_TABLE)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let receipt_key = stream_record_key(stream, commit_lsn)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let bytes = receipts
            .get(receipt_key.as_slice())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
            .ok_or_else(|| {
                storage_error(
                    subject.clone(),
                    ErrorVerb::Read,
                    format!("request index references missing receipt LSN {commit_lsn}"),
                )
            })?;
        let receipt: CommitReceipt = bincode::deserialize(bytes.value())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        if receipt.request_id != request_id || receipt.commit_lsn != commit_lsn {
            return Err(storage_error(
                subject,
                ErrorVerb::Read,
                "request index disagrees with receipt",
            ));
        }
        Ok(Some(receipt))
    }

    fn current_head_for_apply(
        &self,
        changes: &StateChanges,
        stream: &StreamKeyV1,
        log_id: LogId<NodeId>,
    ) -> ApplyResult<ShardStateV1> {
        changes
            .heads
            .get(stream)
            .cloned()
            .map_or_else(
                || self.load_head_for_apply(stream, log_id),
                |head| Ok(Some(head)),
            )?
            .ok_or(ApplyFailure::Business(RpcError::StreamNotFound))
    }

    fn current_catalog_for_apply(
        &self,
        changes: &StateChanges,
        stream: &StreamKeyV1,
        head: &ShardStateV1,
        log_id: LogId<NodeId>,
    ) -> ApplyResult<Option<CatalogStateV1>> {
        match changes.catalogs.get(stream) {
            Some(catalog_state) => Ok(Some(catalog_state.clone())),
            None => Ok(self.load_catalog_for_apply(stream, head, log_id)?),
        }
    }

    fn apply_region_commit(
        &self,
        region: &mut RegionState,
        request: AppendCommitRequest,
        log_id: LogId<NodeId>,
        changes: &mut StateChanges,
    ) -> ApplyResult<CommitReceipt> {
        request.validate().map_err(RpcError::Protocol)?;
        request.validate_command().map_err(RpcError::Protocol)?;
        let command = RaftCommandV1::decode(&request.command).map_err(RpcError::Protocol)?;
        let RaftCommandV1::CommitWal(record) = &command;
        let stream = Self::validate_region_identity(region, &record.identity)?;
        let mut head = self.current_head_for_apply(changes, &stream, log_id)?;
        validate_stream_placement(&head, &record.identity)?;
        if let Some(effect) = changes.commits.get(&(stream.clone(), request.request_id)) {
            return if effect.receipt.request_digest == request.request_digest {
                Ok(effect.receipt.clone())
            } else {
                Err(RpcError::RequestConflict.into())
            };
        }
        if let Some(receipt) = self.lookup_receipt_for_apply(&stream, request.request_id, log_id)? {
            return if receipt.request_digest == request.request_digest {
                Ok(receipt)
            } else {
                Err(RpcError::RequestConflict.into())
            };
        }
        if head.base_manifest_digest != [0; 32] {
            let catalog = self
                .current_catalog_for_apply(changes, &stream, &head, log_id)?
                .ok_or_else(|| {
                    ApplyFailure::Storage(storage_error(
                        ErrorSubject::Apply(log_id),
                        ErrorVerb::Read,
                        "initialized database head has no catalog state",
                    ))
                })?;
            if catalog.pending_decision.is_some() && head.frozen_generation.is_none() {
                return Err(RpcError::Rejected(
                    "checkpoint publication decision is still pending".into(),
                )
                .into());
            }
        }
        if request.writer_epoch != head.writer_epoch {
            return Err(RpcError::Fenced {
                current_writer_epoch: head.writer_epoch,
            }
            .into());
        }
        head.apply_encoded_commit(record, request.command.len())
            .map_err(RpcError::Rejected)?;
        let receipt = CommitReceipt {
            region_id: request.region_id,
            commit_lsn: request.commit_lsn,
            request_id: request.request_id,
            request_digest: request.request_digest,
            leader_id: self.node_id,
            term: log_id.leader_id.term.max(1),
        };
        let old_floor = match changes.receipt_floors.get(&stream) {
            Some(floor) => *floor,
            None => self.load_receipt_floor_for_apply(&stream, log_id)?,
        };
        let new_floor = request.commit_lsn.saturating_sub(RECEIPT_RETENTION_LSNS);
        append_journal_event(
            region,
            changes,
            EventPayload::CommitWal {
                command: record.encode().map_err(RpcError::Protocol)?,
            },
        )?;
        changes.heads.insert(stream.clone(), head);
        changes.commits.insert(
            (stream.clone(), request.request_id),
            CommitEffect {
                command: request.command,
                receipt: receipt.clone(),
            },
        );
        if new_floor > old_floor {
            changes.receipt_floors.insert(stream.clone(), new_floor);
            changes.gc_receipts_through.insert(stream, new_floor);
        }
        Ok(receipt)
    }

    fn apply_request(
        &self,
        state: &mut PersistentState,
        request: RaftAppRequest,
        log_id: LogId<NodeId>,
        changes: &mut StateChanges,
    ) -> Result<RaftAppResponse, StorageError<NodeId>> {
        Ok(match (&mut state.group, request) {
            (GroupState::Region(region), RaftAppRequest::DecideArchive { commit_bytes }) => {
                let result = self.decide_archive_for_apply(region, changes, log_id, commit_bytes);
                RaftAppResponse::ArchiveDecision(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::ConfirmArchiveCommit { decision_digest },
            ) => {
                let result =
                    self.confirm_archive_for_apply(region, changes, log_id, decision_digest);
                RaftAppResponse::ArchiveConfirmed(finish_apply_result(result)?)
            }
            (
                GroupState::Meta {
                    cluster_map,
                    regions,
                },
                RaftAppRequest::RegisterRegion { identity, map },
            ) => {
                let result = (|| -> Result<u64, String> {
                    identity.validate()?;
                    map.validate()?;
                    if regions.get(&identity.storage_shard_id) == Some(&identity)
                        && cluster_map.as_ref() == Some(&map)
                    {
                        return Ok(map.meta_revision);
                    }
                    if let Some(current) = cluster_map.as_ref() {
                        if map.cluster_id != current.cluster_id
                            || map.meta_revision
                                != current
                                    .meta_revision
                                    .checked_add(1)
                                    .ok_or("Meta revision overflow")?
                        {
                            return Err(
                                "Region registration conflicts with Meta revision or cluster"
                                    .into(),
                            );
                        }
                    } else if map.meta_revision != 1 {
                        return Err("first Region registration must use Meta revision 1".into());
                    }
                    if regions
                        .get(&identity.storage_shard_id)
                        .is_some_and(|seed| seed != &identity)
                    {
                        return Err(
                            "Region registration identity conflicts with existing Region".into(),
                        );
                    }
                    if !regions.contains_key(&identity.storage_shard_id)
                        && regions.len() >= crate::keeper::MAX_HOSTED_REGIONS
                    {
                        return Err("Region registry exceeds hosted Region limit".into());
                    }
                    let mut expected: std::collections::BTreeSet<_> =
                        regions.keys().copied().collect();
                    expected.insert(identity.storage_shard_id);
                    let actual: std::collections::BTreeSet<_> =
                        map.regions.iter().map(|route| route.region_id).collect();
                    if actual != expected {
                        return Err(
                            "Region registration must preserve all registered routes".into()
                        );
                    }
                    let revision = map.meta_revision;
                    regions.insert(identity.storage_shard_id, identity);
                    *cluster_map = Some(map);
                    Ok(revision)
                })();
                RaftAppResponse::MetaRevision(result.map_err(RpcError::Rejected))
            }
            (
                GroupState::Meta {
                    cluster_map,
                    regions,
                },
                RaftAppRequest::SetClusterMap { map },
            ) => {
                let result = map
                    .validate()
                    .and_then(|_| validate_region_registry(Some(&map), regions))
                    .and_then(|_| match cluster_map {
                        Some(current) if map.cluster_id != current.cluster_id => {
                            Err("ClusterMap belongs to another cluster".into())
                        }
                        Some(current) if map.meta_revision < current.meta_revision => {
                            Err("ClusterMap revision moved backwards".to_string())
                        }
                        Some(current)
                            if map.meta_revision == current.meta_revision && &map != current =>
                        {
                            Err("ClusterMap revision was reused with different content".to_string())
                        }
                        _ => {
                            let revision = map.meta_revision;
                            *cluster_map = Some(map);
                            Ok(revision)
                        }
                    });
                RaftAppResponse::MetaRevision(result.map_err(RpcError::Rejected))
            }
            (GroupState::Region(region), RaftAppRequest::Commit { request }) => {
                RaftAppResponse::Commit(finish_apply_result(
                    self.apply_region_commit(region, request, log_id, changes),
                )?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::FreezeGeneration {
                    identity,
                    expected_head_lsn,
                    expected_head_commit_digest,
                    new_generation,
                },
            ) => {
                let result = (|| -> ApplyResult<FrozenGenerationV1> {
                    if expected_head_lsn == 0 || expected_head_commit_digest == [0; 32] {
                        return Err(
                            RpcError::Protocol("frozen generation head is empty".into()).into()
                        );
                    }
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let mut head = self.current_head_for_apply(changes, &stream, log_id)?;
                    validate_stream_placement(&head, &identity)?;
                    let idempotent = head.frozen_generation.as_ref().is_some_and(|frozen| {
                        frozen.end_lsn == expected_head_lsn
                            && frozen.end_commit_digest == expected_head_commit_digest
                            && head.wal_generation == new_generation
                    });
                    if !idempotent {
                        let catalog = self
                            .current_catalog_for_apply(changes, &stream, &head, log_id)?
                            .ok_or_else(|| {
                                ApplyFailure::Business(RpcError::Rejected(
                                    "database has no catalog state".into(),
                                ))
                            })?;
                        if catalog.pending_decision.is_some() {
                            return Err(RpcError::Rejected(
                                "checkpoint publication must finish before freezing again".into(),
                            )
                            .into());
                        }
                    }
                    if region.journal.archive_revision != 0 || region.journal.pending.is_some() {
                        return Err(RpcError::Rejected("Region journal archiving is independent of frozen checkpoints; use the compaction interface".into()).into());
                    }
                    let frozen = head
                        .freeze_generation(
                            expected_head_lsn,
                            expected_head_commit_digest,
                            new_generation,
                        )
                        .map_err(RpcError::Rejected)?;
                    region.journal.checkpoint_used = true;
                    changes.heads.insert(stream, head);
                    Ok(frozen)
                })();
                RaftAppResponse::GenerationFrozen(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::RotateWalSession {
                    identity,
                    expected_head_lsn,
                    expected_head_commit_digest,
                },
            ) => {
                let result = (|| -> ApplyResult<u64> {
                    if expected_head_lsn == 0 || expected_head_commit_digest == [0; 32] {
                        return Err(RpcError::Protocol("WAL session head is empty".into()).into());
                    }
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let mut head = self.current_head_for_apply(changes, &stream, log_id)?;
                    validate_stream_placement(&head, &identity)?;
                    let changes_session = head.generation_start_lsn != expected_head_lsn;
                    let generation = head
                        .rotate_wal_session(expected_head_lsn, expected_head_commit_digest)
                        .map_err(RpcError::Rejected)?;
                    if changes_session {
                        append_journal_event(
                            region,
                            changes,
                            EventPayload::WalSessionRotated {
                                identity: identity.clone(),
                                head_lsn: expected_head_lsn,
                                head_digest: expected_head_commit_digest,
                            },
                        )?;
                    }
                    changes
                        .gc_records_through
                        .insert(stream.clone(), head.retained_floor_lsn());
                    changes.heads.insert(stream, head);
                    Ok(generation)
                })();
                RaftAppResponse::WalSessionRotated(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::InitializeBase {
                    identity,
                    decision_id,
                    catalog_commit_bytes,
                    manifest_digest,
                    page_size,
                    logical_page_count,
                },
            ) => {
                let result = (|| -> ApplyResult<[u8; 32]> {
                    if decision_id == [0; 32] {
                        return Err(RpcError::Protocol(
                            "EmptyBase catalog decision id is empty".into(),
                        )
                        .into());
                    }
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let mut head = match changes.heads.get(&stream).cloned() {
                        Some(head) => head,
                        None => self.load_head_for_apply(&stream, log_id)?.unwrap_or(
                            ShardStateV1::new(identity.clone()).map_err(RpcError::Protocol)?,
                        ),
                    };
                    validate_stream_placement(&head, &identity)?;
                    head.initialize_base(manifest_digest, page_size, logical_page_count)
                        .map_err(RpcError::Rejected)?;
                    let initialized_digest = head.base_manifest_digest;
                    let sealed = CheckpointDecisionV1 {
                        decision_id,
                        catalog_commit_bytes,
                        revision: 1,
                        previous_catalog_commit_sha: [0; 32],
                        base_lsn: 0,
                        base_manifest_digest: manifest_digest,
                        head_lsn: 0,
                        head_commit_digest: [0; 32],
                        writer_epoch: head.writer_epoch,
                        wal_generation: 0,
                        page_size,
                        logical_page_count,
                        manifest_digest,
                    };
                    sealed.validate().map_err(RpcError::Protocol)?;
                    sealed
                        .validate_catalog_bytes(&identity)
                        .map_err(RpcError::Protocol)?;
                    let catalog_state = CatalogStateV1 {
                        sealed,
                        pending_decision: None,
                    };
                    match self.current_catalog_for_apply(changes, &stream, &head, log_id)? {
                        Some(current) if current != catalog_state => {
                            return Err(RpcError::Rejected(
                                "EmptyBase catalog state conflict".into(),
                            )
                            .into())
                        }
                        Some(_) => {}
                        None => {
                            append_journal_event(
                                region,
                                changes,
                                EventPayload::StreamCreated {
                                    identity: identity.clone(),
                                    manifest_digest,
                                },
                            )?;
                            changes.catalogs.insert(stream.clone(), catalog_state);
                        }
                    }
                    changes.heads.insert(stream, head);
                    Ok(initialized_digest)
                })();
                RaftAppResponse::Base(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::DecideCheckpoint {
                    identity,
                    decision_id,
                    catalog_commit_bytes,
                    revision,
                    head_lsn,
                    head_commit_digest,
                    manifest_digest,
                },
            ) => {
                let result = (|| -> ApplyResult<[u8; 32]> {
                    if decision_id == [0; 32]
                        || revision == 0
                        || head_lsn == 0
                        || head_commit_digest == [0; 32]
                        || manifest_digest == [0; 32]
                    {
                        return Err(RpcError::Protocol(
                            "checkpoint decision metadata is empty".into(),
                        )
                        .into());
                    }
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let head = self.current_head_for_apply(changes, &stream, log_id)?;
                    validate_stream_placement(&head, &identity)?;
                    let mut catalog = self
                        .current_catalog_for_apply(changes, &stream, &head, log_id)?
                        .ok_or_else(|| {
                            ApplyFailure::Business(RpcError::Rejected(
                                "database has no catalog state".into(),
                            ))
                        })?;
                    let matches_request = |decision: &CheckpointDecisionV1| {
                        decision.decision_id == decision_id
                            && decision.catalog_commit_bytes == catalog_commit_bytes
                            && decision.revision == revision
                            && decision.head_lsn == head_lsn
                            && decision.head_commit_digest == head_commit_digest
                            && decision.manifest_digest == manifest_digest
                    };
                    if let Some(existing) = &catalog.pending_decision {
                        return if matches_request(existing) {
                            Ok(decision_id)
                        } else {
                            Err(RpcError::Rejected(
                                "another checkpoint decision is awaiting publication".into(),
                            )
                            .into())
                        };
                    }
                    if matches_request(&catalog.sealed) {
                        return Ok(decision_id);
                    }
                    let (
                        checkpoint_generation,
                        checkpoint_writer_epoch,
                        checkpoint_page_size,
                        checkpoint_page_count,
                    ) = match &head.frozen_generation {
                        Some(frozen)
                            if frozen.end_lsn == head_lsn
                                && frozen.end_commit_digest == head_commit_digest =>
                        {
                            (
                                frozen.wal_generation,
                                frozen.writer_epoch,
                                frozen.page_size,
                                frozen.logical_page_count,
                            )
                        }
                        _ => {
                            return Err(RpcError::Rejected(
                                "checkpoint decision does not bind the frozen generation head"
                                    .into(),
                            )
                            .into())
                        }
                    };
                    if head_lsn <= head.archived_lsn {
                        return Err(RpcError::Rejected(
                            "checkpoint decision does not advance the archived head".into(),
                        )
                        .into());
                    }
                    if revision != catalog.sealed.revision.saturating_add(1) {
                        return Err(RpcError::Rejected(
                            "checkpoint catalog revision is not contiguous".into(),
                        )
                        .into());
                    }
                    let decision = CheckpointDecisionV1 {
                        decision_id,
                        catalog_commit_bytes,
                        revision,
                        previous_catalog_commit_sha: catalog.sealed.decision_id,
                        base_lsn: head.base_lsn,
                        base_manifest_digest: head.base_manifest_digest,
                        head_lsn,
                        head_commit_digest,
                        writer_epoch: checkpoint_writer_epoch,
                        wal_generation: checkpoint_generation,
                        page_size: checkpoint_page_size,
                        logical_page_count: checkpoint_page_count,
                        manifest_digest,
                    };
                    decision.validate().map_err(RpcError::Protocol)?;
                    decision
                        .validate_catalog_bytes(&identity)
                        .map_err(RpcError::Protocol)?;
                    catalog.pending_decision = Some(decision);
                    changes.catalogs.insert(stream, catalog);
                    Ok(decision_id)
                })();
                RaftAppResponse::Decision(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::ConfirmPublished {
                    identity,
                    decision_id,
                },
            ) => {
                let result = (|| -> ApplyResult<[u8; 32]> {
                    if decision_id == [0; 32] {
                        return Err(
                            RpcError::Protocol("checkpoint decision id is empty".into()).into()
                        );
                    }
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let head_for_catalog = self.current_head_for_apply(changes, &stream, log_id)?;
                    validate_stream_placement(&head_for_catalog, &identity)?;
                    let mut catalog = self
                        .current_catalog_for_apply(changes, &stream, &head_for_catalog, log_id)?
                        .ok_or_else(|| {
                            ApplyFailure::Business(RpcError::Rejected(
                                "database has no catalog state".into(),
                            ))
                        })?;
                    if catalog.sealed.decision_id == decision_id {
                        return Ok(decision_id);
                    }
                    let decision = catalog.pending_decision.clone().ok_or_else(|| {
                        RpcError::Rejected("checkpoint decision does not exist".into())
                    })?;
                    if decision.decision_id != decision_id {
                        return Err(RpcError::Rejected(
                            "checkpoint decision id does not match pending publication".into(),
                        )
                        .into());
                    }
                    let mut head = head_for_catalog;
                    let confirms_frozen = head.frozen_generation.as_ref().is_some_and(|frozen| {
                        frozen.wal_generation == decision.wal_generation
                            && frozen.start_lsn == decision.base_lsn
                            && frozen.end_lsn == decision.head_lsn
                            && frozen.end_commit_digest == decision.head_commit_digest
                            && frozen.writer_epoch == decision.writer_epoch
                            && frozen.page_size == decision.page_size
                            && frozen.logical_page_count == decision.logical_page_count
                    });
                    if !confirms_frozen {
                        return Err(RpcError::Rejected(
                            "checkpoint decision does not match the frozen generation".into(),
                        )
                        .into());
                    }
                    let frozen = head
                        .install_frozen_checkpoint(decision.manifest_digest)
                        .map_err(RpcError::Rejected)?;
                    catalog.sealed = decision;
                    catalog.pending_decision = None;
                    changes
                        .gc_records_through
                        .insert(stream.clone(), frozen.end_lsn);
                    validate_catalog_state(&head, &catalog).map_err(RpcError::Protocol)?;
                    changes.heads.insert(stream.clone(), head);
                    changes.catalogs.insert(stream, catalog);
                    Ok(decision_id)
                })();
                RaftAppResponse::Published(finish_apply_result(result)?)
            }
            _ => RaftAppResponse::Commit(Err(RpcError::Protocol(
                "Raft command was sent to the wrong group".to_string(),
            ))),
        })
    }
}

impl RaftSnapshotBuilder<RaftTypeConfig> for PersistentStateMachine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<RaftTypeConfig>, StorageError<NodeId>> {
        let state_guard = self.state.read().await;
        let payload = self.snapshot_payload(&state_guard)?;
        let state = payload.state.clone();
        let index = self.snapshot_index.fetch_add(1, Ordering::Relaxed) + 1;
        let snapshot_id = match state.last_applied_log {
            Some(log_id) => format!("{}-{}-{index}", log_id.leader_id, log_id.index),
            None => format!("--{index}"),
        };
        let meta = SnapshotMeta {
            last_log_id: state.last_applied_log,
            last_membership: state.last_membership,
            snapshot_id,
        };
        let data = encode_snapshot_data(&meta, &payload)
            .map_err(|error| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, error))?;
        drop(state_guard);
        let stored = StoredSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        };
        self.persist_snapshot(&stored)?;
        *self.current_snapshot.write().await = Some(stored);
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

impl RaftStateMachine<RaftTypeConfig> for PersistentStateMachine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, BasicNode>), StorageError<NodeId>>
    {
        let state = self.state.read().await;
        Ok((state.last_applied_log, state.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Vec<u8>>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<RaftTypeConfig>> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        let mut current = self.state.write().await;
        let mut state = current.clone();
        let mut changes = StateChanges::default();
        let mut responses = Vec::new();
        for entry in entries {
            state.last_applied_log = Some(entry.log_id);
            let response = match entry.payload {
                EntryPayload::Blank => RaftAppResponse::Empty,
                EntryPayload::Membership(membership) => {
                    state.last_membership = StoredMembership::new(Some(entry.log_id), membership);
                    RaftAppResponse::Empty
                }
                EntryPayload::Normal(bytes) => match bincode::deserialize(&bytes) {
                    Ok(request) => {
                        self.apply_request(&mut state, request, entry.log_id, &mut changes)?
                    }
                    Err(error) => RaftAppResponse::Commit(Err(RpcError::Protocol(format!(
                        "decode Raft application request: {error}"
                    )))),
                },
            };
            responses.push(encode_response(&response).map_err(|error| {
                storage_error(ErrorSubject::Apply(entry.log_id), ErrorVerb::Write, error)
            })?);
        }
        let gc_needed = changes.gc_journal_through.is_some()
            || !changes.gc_records_through.is_empty()
            || !changes.gc_receipts_through.is_empty();
        self.persist_state_and_changes(&state, &changes)?;
        *current = state;
        if changes.gc_journal_through.is_some() {
            crate::failpoint::crash("journal-confirm-before-local-prune");
        }
        if gc_needed {
            self.schedule_gc();
        }
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<NodeId>> {
        // Block all Region reads before touching redb and keep the guard until
        // both persistent tables and in-memory metadata name the same snapshot.
        let mut current = self.state.write().await;
        let subject = ErrorSubject::Snapshot(Some(meta.signature()));
        let data = (*snapshot).into_inner();
        validate_snapshot_data_for_meta(&data, meta)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let payload = decode_snapshot_payload(&data)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        if payload.state.last_applied_log != meta.last_log_id
            || payload.state.last_membership != meta.last_membership
        {
            return Err(storage_error(
                subject,
                ErrorVerb::Read,
                "Raft snapshot payload metadata disagrees with its authenticated header",
            ));
        }
        let stored = StoredSnapshot {
            meta: meta.clone(),
            data,
        };
        self.install_snapshot_payload(&payload, &stored)?;
        *current = payload.state;
        *self.current_snapshot.write().await = Some(stored);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<RaftTypeConfig>>, StorageError<NodeId>> {
        Ok(self
            .current_snapshot
            .read()
            .await
            .as_ref()
            .map(|snapshot| Snapshot {
                meta: snapshot.meta.clone(),
                snapshot: Box::new(Cursor::new(snapshot.data.clone())),
            }))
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
mod tests {
    use super::*;
    use crate::keeper::AppendCommitRequest;
    use crate::protocol::tests::record;
    use openraft::{CommittedLeaderId, EntryPayload};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_TEST_DB: AtomicU64 = AtomicU64::new(1);

    fn test_path(label: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "granatum-region-state-{label}-{}-{}.redb",
            std::process::id(),
            NEXT_TEST_DB.fetch_add(1, Ordering::Relaxed)
        ))
    }

    async fn wait_for_gc(machine: &PersistentStateMachine) {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            assert!(
                std::time::Instant::now() < until,
                "local GC did not drain its durable markers"
            );
            let markers_remain = PersistentStateMachine::journal_gc_pending_on(&machine.database)
                .unwrap()
                || machine
                    .next_gc_marker(DB_RECORD_GC_TABLE)
                    .unwrap()
                    .is_some()
                || machine
                    .next_gc_marker(DB_RECEIPT_GC_TABLE)
                    .unwrap()
                    .is_some();
            if !machine.gc.signals.running.load(Ordering::Acquire) && !markers_remain {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    fn request(mut record: crate::protocol::WalTxnRecordV1) -> AppendCommitRequest {
        record.assign_request_identity().unwrap();
        let command = RaftCommandV1::CommitWal(Box::new(record.clone()))
            .encode()
            .unwrap();
        AppendCommitRequest::new(
            record.identity.storage_shard_id,
            record.identity.placement_epoch,
            record.writer_epoch,
            record.previous_lsn,
            record.commit_lsn,
            record.request_id,
            record.request_digest,
            command,
        )
        .unwrap()
    }

    fn entry(index: u64, request: RaftAppRequest) -> Entry<RaftTypeConfig> {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(encode_request(&request).unwrap()),
        }
    }

    fn catalog_commit_bytes(
        identity: &WalIdentityV1,
        revision: u64,
        previous_decision_id: Option<[u8; 32]>,
        head_lsn: u64,
        head_commit_digest: [u8; 32],
        manifest_digest: [u8; 32],
    ) -> ([u8; 32], Vec<u8>) {
        let commit = CatalogCommitV1 {
            format_version: CATALOG_FORMAT_VERSION,
            revision,
            previous_revision: previous_decision_id.map(|_| revision - 1),
            previous_commit_key: previous_decision_id
                .map(|_| catalog_commit_object_key(identity, revision - 1)),
            previous_commit_sha256: previous_decision_id.map(hex::encode),
            manifest_key: manifest_object_key(identity, manifest_digest),
            manifest_sha256: hex::encode(manifest_digest),
            archived_lsn: head_lsn,
            archived_commit_digest: hex::encode(head_commit_digest),
        };
        let bytes = serde_json::to_vec(&commit).unwrap();
        (Sha256::digest(&bytes).into(), bytes)
    }

    fn initialize_base_request(
        identity: WalIdentityV1,
        manifest_digest: [u8; 32],
        page_size: u32,
        logical_page_count: u32,
    ) -> RaftAppRequest {
        let (decision_id, catalog_commit_bytes) =
            catalog_commit_bytes(&identity, 1, None, 0, [0; 32], manifest_digest);
        RaftAppRequest::InitializeBase {
            identity,
            decision_id,
            catalog_commit_bytes,
            manifest_digest,
            page_size,
            logical_page_count,
        }
    }

    fn decide_checkpoint_request(
        identity: WalIdentityV1,
        previous_decision_id: [u8; 32],
        revision: u64,
        head_lsn: u64,
        head_commit_digest: [u8; 32],
        manifest_digest: [u8; 32],
    ) -> ([u8; 32], RaftAppRequest) {
        let (decision_id, catalog_commit_bytes) = catalog_commit_bytes(
            &identity,
            revision,
            Some(previous_decision_id),
            head_lsn,
            head_commit_digest,
            manifest_digest,
        );
        (
            decision_id,
            RaftAppRequest::DecideCheckpoint {
                identity,
                decision_id,
                catalog_commit_bytes,
                revision,
                head_lsn,
                head_commit_digest,
                manifest_digest,
            },
        )
    }

    fn apply_response(
        runtime: &tokio::runtime::Runtime,
        state: &mut PersistentStateMachine,
        index: u64,
        request: RaftAppRequest,
    ) -> RaftAppResponse {
        let encoded = runtime
            .block_on(state.apply(vec![entry(index, request)]))
            .unwrap();
        decode_response(&encoded[0]).unwrap()
    }

    fn corrupt_table_value(
        machine: &PersistentStateMachine,
        definition: TableDefinition<&[u8], &[u8]>,
        key: &[u8],
    ) {
        let transaction = machine.database.begin_write().unwrap();
        {
            let mut table = transaction.open_table(definition).unwrap();
            table.insert(key, b"corrupt".as_slice()).unwrap();
        }
        transaction.commit().unwrap();
    }

    fn checksum_update(bytes: &[u8], state: &mut [u32; 2]) {
        for chunk in bytes.as_chunks::<8>().0 {
            let first = u32::from_le_bytes(chunk[0..4].try_into().unwrap());
            let second = u32::from_le_bytes(chunk[4..8].try_into().unwrap());
            state[0] = state[0].wrapping_add(first).wrapping_add(state[1]);
            state[1] = state[1].wrapping_add(second).wrapping_add(state[0]);
        }
    }

    fn rewrite_record(
        mut record: crate::protocol::WalTxnRecordV1,
        checksum_start: [u32; 2],
        page_no: u32,
        db_pages: u32,
        fill: u8,
    ) -> crate::protocol::WalTxnRecordV1 {
        record.checksum_start = checksum_start;
        record.db_size_after_commit = db_pages;
        let frame = &mut record.frames[0];
        frame.page_no = page_no;
        frame.frame_header[0..4].copy_from_slice(&page_no.to_be_bytes());
        frame.frame_header[4..8].copy_from_slice(&db_pages.to_be_bytes());
        frame.page_bytes.fill(fill);
        let mut checksum = checksum_start;
        checksum_update(&frame.frame_header[..8], &mut checksum);
        checksum_update(&frame.page_bytes, &mut checksum);
        frame.frame_header[16..20].copy_from_slice(&checksum[0].to_be_bytes());
        frame.frame_header[20..24].copy_from_slice(&checksum[1].to_be_bytes());
        record.checksum_end = checksum;
        record.request_id = [0; 16];
        record.request_digest = [0; 32];
        record.validate().unwrap();
        record
    }

    #[test]
    fn meta_registration_is_atomic_additive_idempotent_and_preserved_in_snapshots() {
        let path = test_path("region-registry");
        let target_path = test_path("region-registry-snapshot");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut state = PersistentStateMachine::create(
            Arc::new(Database::create(&path).unwrap()),
            1,
            GroupState::meta(),
        )
        .unwrap();
        let mut first = record(0, 1, 1).identity;
        first.storage_shard_id = 41;
        let mut second = first.clone();
        second.storage_shard_id = 42;
        second.db_id = "second".into();
        let map = ClusterMap::single_node("registry-test".into(), 1, "127.0.0.1:1".into(), 41, 1)
            .unwrap();
        let command = RaftAppRequest::RegisterRegion {
            identity: first.clone(),
            map: map.clone(),
        };
        for index in [1, 2] {
            let responses = runtime
                .block_on(state.apply(vec![entry(index, command.clone())]))
                .unwrap();
            assert!(matches!(
                decode_response(&responses[0]).unwrap(),
                RaftAppResponse::MetaRevision(Ok(1))
            ));
        }
        let mut both = map.clone();
        both.meta_revision = 2;
        let mut route = both.regions[0].clone();
        route.region_id = 42;
        both.regions.push(route);
        let responses = runtime
            .block_on(state.apply(vec![entry(
                3,
                RaftAppRequest::RegisterRegion {
                    identity: second.clone(),
                    map: both.clone(),
                },
            )]))
            .unwrap();
        assert!(matches!(
            decode_response(&responses[0]).unwrap(),
            RaftAppResponse::MetaRevision(Ok(2))
        ));
        let mut invalid = both.clone();
        invalid.meta_revision = 3;
        invalid.regions.remove(0);
        let responses = runtime
            .block_on(state.apply(vec![
                entry(
                    4,
                    RaftAppRequest::RegisterRegion {
                        identity: second.clone(),
                        map: invalid.clone(),
                    },
                ),
                entry(5, RaftAppRequest::SetClusterMap { map: invalid }),
            ]))
            .unwrap();
        for response in responses {
            assert!(matches!(
                decode_response(&response).unwrap(),
                RaftAppResponse::MetaRevision(Err(_))
            ));
        }
        assert_eq!(runtime.block_on(state.cluster_map()).unwrap(), Some(both));
        let expected = BTreeMap::from([(41, first), (42, second)]);
        assert_eq!(
            runtime.block_on(state.registered_regions()).unwrap(),
            expected
        );
        let snapshot = runtime.block_on(state.build_snapshot()).unwrap();
        let mut target = PersistentStateMachine::create(
            Arc::new(Database::create(&target_path).unwrap()),
            1,
            GroupState::meta(),
        )
        .unwrap();
        runtime
            .block_on(target.install_snapshot(&snapshot.meta, snapshot.snapshot))
            .unwrap();
        assert_eq!(
            runtime.block_on(target.registered_regions()).unwrap(),
            expected
        );
        drop(target);
        drop(state);
        let state =
            PersistentStateMachine::open_existing(Arc::new(Database::create(&path).unwrap()), 1)
                .unwrap();
        assert_eq!(
            runtime.block_on(state.registered_regions()).unwrap(),
            expected
        );
        drop(state);
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(target_path);
    }

    #[test]
    fn region_bootstrap_rejects_inline_commands() {
        let mut first = record(0, 1, 1);
        first.assign_request_identity().unwrap();
        let identity = first.identity.clone();
        let bytes = RaftCommandV1::CommitWal(Box::new(first.clone()))
            .encode()
            .unwrap();
        assert!(RegionState::bootstrap(identity, std::slice::from_ref(&bytes)).is_err());
    }

    #[test]
    fn records_are_paged_persisted_and_compacted_after_frozen_checkpoint() {
        let path = test_path("paging-gc");
        let first = request(record(0, 1, 1));
        let second = request(record(1, 1, 2));
        let RaftCommandV1::CommitWal(first_record) = RaftCommandV1::decode(&first.command).unwrap();
        let identity = first_record.identity;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        {
            let database = Arc::new(Database::create(&path).unwrap());
            let mut state = PersistentStateMachine::create(
                database,
                1,
                GroupState::region(identity.clone(), &[]).unwrap(),
            )
            .unwrap();
            runtime
                .block_on(state.apply(vec![
                    entry(
                        1,
                        initialize_base_request(identity.clone(), [8; 32], 512, 1),
                    ),
                    entry(
                        2,
                        RaftAppRequest::Commit {
                            request: first.clone(),
                        },
                    ),
                    entry(
                        3,
                        RaftAppRequest::Commit {
                            request: second.clone(),
                        },
                    ),
                ]))
                .unwrap();

            let page = runtime
                .block_on(state.records_page(&identity, 0, 1, 1024 * 1024))
                .unwrap();
            assert_eq!(page.commands, vec![first.command.clone()]);
            assert_eq!(page.next_lsn, 1);
            assert!(page.has_more);
            let soft_byte_target = runtime
                .block_on(state.records_page(&identity, 0, 1, 1))
                .unwrap();
            assert_eq!(soft_byte_target.commands, vec![first.command.clone()]);
            assert!(soft_byte_target.has_more);
            let page = runtime
                .block_on(state.records_page(&identity, page.next_lsn, 1, 1024 * 1024))
                .unwrap();
            assert_eq!(page.commands, vec![second.command.clone()]);
            assert!(!page.has_more);
            assert_eq!(
                runtime
                    .block_on(state.storage_stats(&identity))
                    .unwrap()
                    .retained_records,
                2
            );
            assert!(matches!(
                runtime.block_on(state.read_page(&identity, 1, 0, 2)).unwrap(),
                RegionPageLookup::Found { ref page, source_lsn: 2 }
                    if page == &vec![2; 512]
            ));
        }

        {
            let database = Arc::new(Database::create(&path).unwrap());
            let mut state = PersistentStateMachine::open_existing(database, 1).unwrap();
            assert!(matches!(
                runtime.block_on(state.commit_status(&first, 1)).unwrap(),
                CommitStatus::Committed(receipt) if receipt.request_id == first.request_id
            ));
            assert_eq!(
                runtime
                    .block_on(state.storage_stats(&identity))
                    .unwrap()
                    .retained_records,
                2
            );
            let view = runtime.block_on(state.region_view(&identity)).unwrap();
            let commit_digest = view.commit_digest;
            runtime
                .block_on(state.apply(vec![entry(
                    4,
                    RaftAppRequest::FreezeGeneration {
                        identity: identity.clone(),
                        expected_head_lsn: 2,
                        expected_head_commit_digest: commit_digest,
                        new_generation: 2,
                    },
                )]))
                .unwrap();
            let (decision_id, decide) = decide_checkpoint_request(
                identity.clone(),
                view.catalog.sealed.decision_id,
                2,
                2,
                commit_digest,
                [9; 32],
            );

            runtime
                .block_on(state.apply(vec![
                    entry(5, decide),
                    entry(
                        6,
                        RaftAppRequest::ConfirmPublished {
                            identity: identity.clone(),
                            decision_id,
                        },
                    ),
                ]))
                .unwrap();
            runtime.block_on(wait_for_gc(&state));
            let stats = runtime.block_on(state.storage_stats(&identity)).unwrap();
            assert_eq!(stats.retained_records, 0);
            assert_eq!(stats.compacted_lsn, 2);
            assert!(matches!(
                runtime.block_on(state.records_page(&identity, 0, 1, 1024)),
                Err(RpcError::HistoryCompacted { compacted_lsn: 2 })
            ));
            assert!(matches!(
                runtime.block_on(state.commit_status(&first, 1)).unwrap(),
                CommitStatus::Committed(_)
            ));
        }

        {
            let database = Arc::new(Database::create(&path).unwrap());
            let state = PersistentStateMachine::open_existing(database, 1).unwrap();
            let view = runtime.block_on(state.region_view(&identity)).unwrap();
            assert_eq!(view.base_lsn, 2);
            assert_eq!(view.page_size, 512);
            assert_eq!(
                runtime
                    .block_on(state.storage_stats(&identity))
                    .unwrap()
                    .retained_records,
                0
            );
        }
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn page_lookup_does_not_resurrect_a_page_after_shrink_and_grow() {
        let path = test_path("page-tombstone");
        let first_template = record(0, 1, 1);
        let first = rewrite_record(
            first_template.clone(),
            first_template.checksum_start,
            2,
            2,
            11,
        );
        let second = rewrite_record(record(1, 1, 2), first.checksum_end, 1, 1, 22);
        // This deliberately grows the logical file without a frame for page 2.
        // The shrink at LSN 2 is a tombstone; reading older page-2 bytes would
        // silently resurrect deleted SQLite content.
        let third = rewrite_record(record(2, 1, 3), second.checksum_end, 1, 2, 33);
        let identity = first.identity.clone();
        let first = request(first);
        let second = request(second);
        let third = request(third);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let database = Arc::new(Database::create(&path).unwrap());
        let mut state = PersistentStateMachine::create(
            database,
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(state.apply(vec![
                entry(
                    1,
                    initialize_base_request(identity.clone(), [8; 32], 512, 1),
                ),
                entry(2, RaftAppRequest::Commit { request: first }),
                entry(3, RaftAppRequest::Commit { request: second }),
                entry(4, RaftAppRequest::Commit { request: third }),
            ]))
            .unwrap();
        assert!(matches!(
            runtime
                .block_on(state.read_page(&identity, 2, 0, 1))
                .unwrap(),
            RegionPageLookup::Found { ref page, source_lsn: 1 } if page == &vec![11; 512]
        ));
        assert_eq!(
            runtime
                .block_on(state.read_page(&identity, 2, 0, 2))
                .unwrap(),
            RegionPageLookup::PageAbsent
        );
        assert_eq!(
            runtime
                .block_on(state.read_page(&identity, 2, 0, 3))
                .unwrap(),
            RegionPageLookup::PageAbsent
        );
        assert!(matches!(
            runtime
                .block_on(state.read_page(&identity, 1, 0, 3))
                .unwrap(),
            RegionPageLookup::Found { ref page, source_lsn: 3 } if page == &vec![33; 512]
        ));
        let pages = runtime
            .block_on(state.read_pages(&identity, &[1, 2], 0, 3))
            .unwrap();
        assert!(matches!(
            &pages[0],
            RegionPageLookup::Found { page, source_lsn: 3 } if page == &vec![33; 512]
        ));
        assert_eq!(pages[1], RegionPageLookup::PageAbsent);
        let pages = runtime
            .block_on(state.read_pages(&identity, &[1, 2], 0, 1))
            .unwrap();
        assert_eq!(pages[0], RegionPageLookup::NotInTail);
        assert!(matches!(
            &pages[1],
            RegionPageLookup::Found { page, source_lsn: 1 } if page == &vec![11; 512]
        ));
        assert!(matches!(
            runtime.block_on(state.read_pages(&identity, &[1, 1], 0, 3)),
            Err(RpcError::Protocol(_))
        ));
        drop(state);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn snapshot_round_trip_preserves_retained_tail_and_idempotency() {
        let source_path = test_path("snapshot-source");
        let destination_path = test_path("snapshot-destination");
        let first = request(record(0, 1, 1));
        let RaftCommandV1::CommitWal(first_record) = RaftCommandV1::decode(&first.command).unwrap();
        let identity = first_record.identity;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut source = PersistentStateMachine::create(
            Arc::new(Database::create(&source_path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(source.apply(vec![
                entry(
                    1,
                    initialize_base_request(identity.clone(), [8; 32], 512, 1),
                ),
                entry(
                    2,
                    RaftAppRequest::Commit {
                        request: first.clone(),
                    },
                ),
            ]))
            .unwrap();
        let snapshot = runtime.block_on(source.build_snapshot()).unwrap();
        validate_snapshot_data_for_meta(snapshot.snapshot.get_ref(), &snapshot.meta).unwrap();
        let mut corrupted_data = snapshot.snapshot.get_ref().clone();
        *corrupted_data.last_mut().unwrap() ^= 1;
        assert!(
            validate_snapshot_data_for_meta(&corrupted_data, &snapshot.meta)
                .unwrap_err()
                .contains("payload digest")
        );
        let mut wrong_meta = snapshot.meta.clone();
        wrong_meta.snapshot_id.push_str("-wrong");
        assert!(
            validate_snapshot_data_for_meta(snapshot.snapshot.get_ref(), &wrong_meta)
                .unwrap_err()
                .contains("meta digest")
        );
        let stored_size = bincode::serialized_size(&StoredSnapshot {
            meta: snapshot.meta.clone(),
            data: snapshot.snapshot.get_ref().clone(),
        })
        .unwrap() as usize;
        ensure_snapshot_budget_with_limit(stored_size, stored_size).unwrap();
        assert!(ensure_snapshot_budget_with_limit(stored_size, stored_size - 1).is_err());
        let mut malformed = decode_snapshot_payload(snapshot.snapshot.get_ref()).unwrap();
        malformed.receipts[0].0 = vec![0; 7];
        assert!(validate_snapshot_payload(&malformed)
            .unwrap_err()
            .contains("shorter than its LSN suffix"));

        let second = request(record(1, 1, 2));
        runtime
            .block_on(source.apply(vec![entry(
                3,
                RaftAppRequest::Commit {
                    request: second.clone(),
                },
            )]))
            .unwrap();
        let current_state = runtime.block_on(source.state.read()).clone();
        let valid_payload = decode_snapshot_payload(snapshot.snapshot.get_ref()).unwrap();
        let mut ahead_meta = snapshot.meta.clone();
        ahead_meta.last_log_id = Some(LogId::new(CommittedLeaderId::new(1, 1), 4));
        let ahead = StoredSnapshot {
            data: encode_snapshot_data(&ahead_meta, &valid_payload).unwrap(),
            meta: ahead_meta,
        };
        assert!(
            validate_stored_snapshot_against_state(&ahead, &current_state)
                .unwrap_err()
                .contains("ahead")
        );
        drop(source);
        let mut reopened = PersistentStateMachine::open_existing(
            Arc::new(Database::create(&source_path).unwrap()),
            1,
        )
        .unwrap();
        assert_eq!(
            runtime
                .block_on(reopened.region_view(&identity))
                .unwrap()
                .commit_lsn,
            2
        );
        assert_eq!(
            runtime
                .block_on(reopened.get_current_snapshot())
                .unwrap()
                .unwrap()
                .meta
                .last_log_id
                .unwrap()
                .index,
            2
        );
        drop(reopened);

        let mut destination = PersistentStateMachine::create(
            Arc::new(Database::create(&destination_path).unwrap()),
            2,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        let meta = snapshot.meta.clone();
        runtime
            .block_on(destination.install_snapshot(&meta, snapshot.snapshot))
            .unwrap();
        assert_eq!(
            runtime
                .block_on(destination.records_page(&identity, 0, 10, 1024 * 1024))
                .unwrap()
                .commands,
            vec![first.command.clone()]
        );
        assert!(matches!(
            runtime
                .block_on(destination.commit_status(&first, 1))
                .unwrap(),
            CommitStatus::Committed(receipt) if receipt.request_id == first.request_id
        ));
        drop(destination);
        let _ = std::fs::remove_file(source_path);
        let _ = std::fs::remove_file(destination_path);
    }

    #[test]
    fn restart_and_raft_snapshot_preserve_frozen_and_active_generations() {
        let source_path = test_path("frozen-snapshot-source");
        let destination_path = test_path("frozen-snapshot-destination");
        let first = request(record(0, 1, 1));
        let second = request(record(1, 2, 1));
        let RaftCommandV1::CommitWal(first_record) = RaftCommandV1::decode(&first.command).unwrap();
        let first_record = *first_record;
        let identity = first_record.identity.clone();
        let first_digest = first_record.digest().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut source = PersistentStateMachine::create(
            Arc::new(Database::create(&source_path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(source.apply(vec![
                entry(
                    1,
                    initialize_base_request(identity.clone(), [8; 32], 512, 1),
                ),
                entry(
                    2,
                    RaftAppRequest::Commit {
                        request: first.clone(),
                    },
                ),
                entry(
                    3,
                    RaftAppRequest::FreezeGeneration {
                        identity: identity.clone(),
                        expected_head_lsn: 1,
                        expected_head_commit_digest: first_digest,
                        new_generation: 2,
                    },
                ),
                entry(
                    4,
                    RaftAppRequest::Commit {
                        request: second.clone(),
                    },
                ),
            ]))
            .unwrap();
        let expected = runtime.block_on(source.region_view(&identity)).unwrap();
        assert!(expected.frozen_generation.is_some());
        let snapshot = runtime.block_on(source.build_snapshot()).unwrap();
        drop(source);

        let reopened = PersistentStateMachine::open_existing(
            Arc::new(Database::create(&source_path).unwrap()),
            1,
        )
        .unwrap();
        assert_eq!(
            runtime.block_on(reopened.region_view(&identity)).unwrap(),
            expected
        );
        drop(reopened);

        let mut destination = PersistentStateMachine::create(
            Arc::new(Database::create(&destination_path).unwrap()),
            2,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        let meta = snapshot.meta.clone();
        runtime
            .block_on(destination.install_snapshot(&meta, snapshot.snapshot))
            .unwrap();
        assert_eq!(
            runtime
                .block_on(destination.region_view(&identity))
                .unwrap(),
            expected
        );
        assert_eq!(
            runtime
                .block_on(destination.records_page(&identity, 0, 10, 1024 * 1024))
                .unwrap()
                .commands,
            vec![first.command, second.command]
        );
        drop(destination);
        let _ = std::fs::remove_file(source_path);
        let _ = std::fs::remove_file(destination_path);
    }

    #[test]
    fn receipt_window_expires_independently_from_wal_payload() {
        let path = test_path("receipt-window");
        let requests = (0_u64..5)
            .map(|previous_lsn| {
                request(record(
                    previous_lsn,
                    1,
                    u32::try_from(previous_lsn + 1).unwrap(),
                ))
            })
            .collect::<Vec<_>>();
        let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&requests[0].command).unwrap();
        let identity = record.identity;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        {
            let mut state = PersistentStateMachine::create(
                Arc::new(Database::create(&path).unwrap()),
                1,
                GroupState::region(identity.clone(), &[]).unwrap(),
            )
            .unwrap();
            let mut entries = vec![entry(
                1,
                initialize_base_request(identity.clone(), [8; 32], 512, 1),
            )];
            entries.extend(requests.iter().enumerate().map(|(index, request)| {
                entry(
                    index as u64 + 2,
                    RaftAppRequest::Commit {
                        request: request.clone(),
                    },
                )
            }));
            runtime.block_on(state.apply(entries)).unwrap();
            assert!(matches!(
                runtime
                    .block_on(state.commit_status(&requests[0], 1))
                    .unwrap(),
                CommitStatus::Expired {
                    receipt_floor_lsn: 2
                }
            ));
            assert!(matches!(
                runtime
                    .block_on(state.commit_status(&requests[2], 1))
                    .unwrap(),
                CommitStatus::Committed(_)
            ));
            assert_eq!(
                runtime
                    .block_on(state.storage_stats(&identity))
                    .unwrap()
                    .retained_records,
                5
            );
            runtime.block_on(wait_for_gc(&state));
        }
        {
            let state = PersistentStateMachine::open_existing(
                Arc::new(Database::create(&path).unwrap()),
                1,
            )
            .unwrap();
            assert!(matches!(
                runtime
                    .block_on(state.commit_status(&requests[1], 1))
                    .unwrap(),
                CommitStatus::Expired {
                    receipt_floor_lsn: 2
                }
            ));
            assert!(matches!(
                runtime
                    .block_on(state.commit_status(&requests[4], 1))
                    .unwrap(),
                CommitStatus::Committed(_)
            ));
        }
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn one_region_isolates_two_streams_across_restart_and_gc() {
        let path = test_path("two-stream-isolation");
        let mut record_a = record(0, 1, 1);
        record_a.identity.db_id = "database-a".to_string();
        record_a.identity.timeline_id = "main-a".to_string();
        let identity_a = record_a.identity.clone();
        let request_a = request(record_a);

        let mut record_b = record(0, 1, 1);
        record_b.identity.db_id = "database-b".to_string();
        record_b.identity.timeline_id = "main-b".to_string();
        let identity_b = record_b.identity.clone();
        let request_b = request(record_b);
        assert_eq!(identity_a.storage_shard_id, identity_b.storage_shard_id);
        assert_ne!(
            StreamKeyV1::from(&identity_a),
            StreamKeyV1::from(&identity_b)
        );

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        {
            let mut state = PersistentStateMachine::create(
                Arc::new(Database::create(&path).unwrap()),
                1,
                GroupState::region(identity_a.clone(), &[]).unwrap(),
            )
            .unwrap();
            assert!(matches!(
                runtime.block_on(state.region_view(&identity_b)),
                Err(RpcError::StreamNotFound)
            ));
            runtime
                .block_on(state.apply(vec![
                    entry(
                        1,
                        initialize_base_request(identity_a.clone(), [0xa1; 32], 512, 1),
                    ),
                    entry(
                        2,
                        initialize_base_request(identity_b.clone(), [0xb1; 32], 512, 1),
                    ),
                    entry(
                        3,
                        RaftAppRequest::Commit {
                            request: request_a.clone(),
                        },
                    ),
                    entry(
                        4,
                        RaftAppRequest::Commit {
                            request: request_b.clone(),
                        },
                    ),
                ]))
                .unwrap();
            assert_eq!(
                runtime
                    .block_on(state.region_view(&identity_a))
                    .unwrap()
                    .commit_lsn,
                1
            );
            assert_eq!(
                runtime
                    .block_on(state.region_view(&identity_b))
                    .unwrap()
                    .commit_lsn,
                1
            );
        }

        {
            let mut state = PersistentStateMachine::open_existing(
                Arc::new(Database::create(&path).unwrap()),
                1,
            )
            .unwrap();
            assert_eq!(
                runtime
                    .block_on(state.records_page(&identity_a, 0, 10, 1024 * 1024))
                    .unwrap()
                    .commands,
                vec![request_a.command.clone()]
            );
            assert_eq!(
                runtime
                    .block_on(state.records_page(&identity_b, 0, 10, 1024 * 1024))
                    .unwrap()
                    .commands,
                vec![request_b.command.clone()]
            );
            let view_a = runtime.block_on(state.region_view(&identity_a)).unwrap();
            let digest_a = view_a.commit_digest;
            runtime
                .block_on(state.apply(vec![entry(
                    5,
                    RaftAppRequest::FreezeGeneration {
                        identity: identity_a.clone(),
                        expected_head_lsn: 1,
                        expected_head_commit_digest: digest_a,
                        new_generation: 2,
                    },
                )]))
                .unwrap();
            let (decision_a, decide_a) = decide_checkpoint_request(
                identity_a.clone(),
                view_a.catalog.sealed.decision_id,
                2,
                1,
                digest_a,
                [0xa2; 32],
            );
            runtime
                .block_on(state.apply(vec![
                    entry(6, decide_a),
                    entry(
                        7,
                        RaftAppRequest::ConfirmPublished {
                            identity: identity_a.clone(),
                            decision_id: decision_a,
                        },
                    ),
                ]))
                .unwrap();
            runtime.block_on(wait_for_gc(&state));
            assert_eq!(
                runtime
                    .block_on(state.storage_stats(&identity_a))
                    .unwrap()
                    .retained_records,
                0
            );
            assert_eq!(
                runtime
                    .block_on(state.storage_stats(&identity_b))
                    .unwrap()
                    .retained_records,
                1
            );
            assert!(matches!(
                runtime
                    .block_on(state.commit_status(&request_a, 1))
                    .unwrap(),
                CommitStatus::Committed(_)
            ));
            assert!(matches!(
                runtime
                    .block_on(state.commit_status(&request_b, 1))
                    .unwrap(),
                CommitStatus::Committed(_)
            ));
        }

        {
            let state = PersistentStateMachine::open_existing(
                Arc::new(Database::create(&path).unwrap()),
                1,
            )
            .unwrap();
            assert_eq!(
                runtime
                    .block_on(state.region_view(&identity_a))
                    .unwrap()
                    .base_lsn,
                1
            );
            assert_eq!(
                runtime
                    .block_on(state.region_view(&identity_b))
                    .unwrap()
                    .base_lsn,
                0
            );
            assert_eq!(
                runtime
                    .block_on(state.storage_stats(&identity_b))
                    .unwrap()
                    .retained_records,
                1
            );
        }
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn checkpoint_three_stage_protocol_is_exactly_idempotent_and_rejects_conflicts() {
        let path = test_path("checkpoint-state-machine");
        let request = request(record(0, 1, 1));
        let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&request.command).unwrap();
        let identity = record.identity;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut state = PersistentStateMachine::create(
            Arc::new(Database::create(&path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        assert_eq!(
            apply_response(
                &runtime,
                &mut state,
                1,
                initialize_base_request(identity.clone(), [2; 32], 512, 1),
            ),
            RaftAppResponse::Base(Ok([2; 32]))
        );
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                2,
                RaftAppRequest::Commit {
                    request: request.clone(),
                },
            ),
            RaftAppResponse::Commit(Ok(_))
        ));
        let head = runtime.block_on(state.region_view(&identity)).unwrap();
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                3,
                RaftAppRequest::FreezeGeneration {
                    identity: identity.clone(),
                    expected_head_lsn: 1,
                    expected_head_commit_digest: head.commit_digest,
                    new_generation: 2,
                },
            ),
            RaftAppResponse::GenerationFrozen(Ok(_))
        ));
        let (decision_id, decide) = decide_checkpoint_request(
            identity.clone(),
            head.catalog.sealed.decision_id,
            2,
            1,
            head.commit_digest,
            [4; 32],
        );
        let (_conflicting_id, conflicting_decide) = decide_checkpoint_request(
            identity.clone(),
            head.catalog.sealed.decision_id,
            2,
            1,
            head.commit_digest,
            [5; 32],
        );
        let mut same_id_different_bytes = conflicting_decide.clone();
        let RaftAppRequest::DecideCheckpoint {
            decision_id: conflicting_request_id,
            ..
        } = &mut same_id_different_bytes
        else {
            unreachable!()
        };
        *conflicting_request_id = decision_id;

        assert_eq!(
            apply_response(&runtime, &mut state, 4, decide.clone()),
            RaftAppResponse::Decision(Ok(decision_id))
        );
        assert_eq!(
            apply_response(&runtime, &mut state, 5, decide),
            RaftAppResponse::Decision(Ok(decision_id))
        );
        assert!(matches!(
            apply_response(&runtime, &mut state, 6, same_id_different_bytes),
            RaftAppResponse::Decision(Err(RpcError::Rejected(_)))
        ));
        assert!(matches!(
            apply_response(&runtime, &mut state, 7, conflicting_decide),
            RaftAppResponse::Decision(Err(RpcError::Rejected(_)))
        ));
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                8,
                RaftAppRequest::ConfirmPublished {
                    identity: identity.clone(),
                    decision_id: [7; 32],
                },
            ),
            RaftAppResponse::Published(Err(RpcError::Rejected(_)))
        ));
        for index in [9, 10] {
            assert_eq!(
                apply_response(
                    &runtime,
                    &mut state,
                    index,
                    RaftAppRequest::ConfirmPublished {
                        identity: identity.clone(),
                        decision_id,
                    },
                ),
                RaftAppResponse::Published(Ok(decision_id))
            );
        }
        assert_eq!(
            apply_response(
                &runtime,
                &mut state,
                11,
                RaftAppRequest::ConfirmPublished {
                    identity: identity.clone(),
                    decision_id,
                },
            ),
            RaftAppResponse::Published(Ok(decision_id))
        );
        runtime.block_on(wait_for_gc(&state));
        drop(state);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn frozen_checkpoint_allows_active_commits_and_confirms_without_moving_head() {
        let path = test_path("frozen-checkpoint-pipeline");
        let first = request(record(0, 1, 1));
        let second = request(record(1, 2, 1));
        let third = request(record(2, 2, 2));
        let RaftCommandV1::CommitWal(first_record) = RaftCommandV1::decode(&first.command).unwrap();
        let first_record = *first_record;
        let identity = first_record.identity.clone();
        let first_digest = first_record.digest().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut state = PersistentStateMachine::create(
            Arc::new(Database::create(&path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                1,
                initialize_base_request(identity.clone(), [8; 32], 512, 1),
            ),
            RaftAppResponse::Base(Ok(_))
        ));
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                2,
                RaftAppRequest::Commit {
                    request: first.clone(),
                },
            ),
            RaftAppResponse::Commit(Ok(_))
        ));
        let frozen = match apply_response(
            &runtime,
            &mut state,
            3,
            RaftAppRequest::FreezeGeneration {
                identity: identity.clone(),
                expected_head_lsn: 1,
                expected_head_commit_digest: first_digest,
                new_generation: 2,
            },
        ) {
            RaftAppResponse::GenerationFrozen(Ok(frozen)) => frozen,
            response => panic!("unexpected freeze response: {response:?}"),
        };
        assert_eq!((frozen.start_lsn, frozen.end_lsn), (0, 1));
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                4,
                RaftAppRequest::Commit {
                    request: second.clone(),
                },
            ),
            RaftAppResponse::Commit(Ok(_))
        ));

        let view = runtime.block_on(state.region_view(&identity)).unwrap();
        let (decision_id, decide) = decide_checkpoint_request(
            identity.clone(),
            view.catalog.sealed.decision_id,
            2,
            frozen.end_lsn,
            frozen.end_commit_digest,
            [9; 32],
        );
        assert!(matches!(
            apply_response(&runtime, &mut state, 5, decide),
            RaftAppResponse::Decision(Ok(id)) if id == decision_id
        ));
        // A pending decision binds the immutable frozen generation, not the
        // active writer head, so new commits must remain available.
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                6,
                RaftAppRequest::Commit {
                    request: third.clone(),
                },
            ),
            RaftAppResponse::Commit(Ok(_))
        ));
        let before_confirm = runtime.block_on(state.region_view(&identity)).unwrap();
        assert_eq!(before_confirm.commit_lsn, 3);
        assert_eq!(before_confirm.generation_start_lsn, 1);
        assert_eq!(before_confirm.frozen_generation, Some(frozen.clone()));

        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                7,
                RaftAppRequest::ConfirmPublished {
                    identity: identity.clone(),
                    decision_id,
                },
            ),
            RaftAppResponse::Published(Ok(id)) if id == decision_id
        ));
        let after_confirm = runtime.block_on(state.region_view(&identity)).unwrap();
        assert_eq!((after_confirm.base_lsn, after_confirm.archived_lsn), (1, 1));
        assert_eq!(after_confirm.commit_lsn, 3);
        assert_eq!(after_confirm.wal_generation, 2);
        assert_eq!(after_confirm.generation_start_lsn, 1);
        assert!(after_confirm.frozen_generation.is_none());
        assert_eq!(after_confirm.catalog.sealed.decision_id, decision_id);
        assert!(after_confirm.catalog.pending_decision.is_none());
        runtime.block_on(wait_for_gc(&state));
        let tail = runtime
            .block_on(state.records_page(&identity, 1, 10, 1024 * 1024))
            .unwrap();
        assert_eq!(tail.commands, vec![second.command, third.command]);
        drop(state);
        let reopened =
            PersistentStateMachine::open_existing(Arc::new(Database::create(&path).unwrap()), 1)
                .unwrap();
        let reopened_view = runtime.block_on(reopened.region_view(&identity)).unwrap();
        assert_eq!(reopened_view, after_confirm);
        drop(reopened);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn active_commit_continues_while_frozen_checkpoint_is_pending() {
        let path = test_path("checkpoint-pending-allows-active-commit");
        let first = request(record(0, 1, 1));
        let second = request(record(1, 2, 1));
        let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&first.command).unwrap();
        let identity = record.identity;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut state = PersistentStateMachine::create(
            Arc::new(Database::create(&path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                1,
                initialize_base_request(identity.clone(), [2; 32], 512, 1),
            ),
            RaftAppResponse::Base(Ok(_))
        ));
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                2,
                RaftAppRequest::Commit {
                    request: first.clone(),
                },
            ),
            RaftAppResponse::Commit(Ok(_))
        ));
        let view = runtime.block_on(state.region_view(&identity)).unwrap();
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                3,
                RaftAppRequest::FreezeGeneration {
                    identity: identity.clone(),
                    expected_head_lsn: view.commit_lsn,
                    expected_head_commit_digest: view.commit_digest,
                    new_generation: 2,
                },
            ),
            RaftAppResponse::GenerationFrozen(Ok(_))
        ));
        let (decision_id, decide) = decide_checkpoint_request(
            identity.clone(),
            view.catalog.sealed.decision_id,
            2,
            view.commit_lsn,
            view.commit_digest,
            [4; 32],
        );
        assert_eq!(
            apply_response(&runtime, &mut state, 4, decide),
            RaftAppResponse::Decision(Ok(decision_id))
        );
        assert!(matches!(
            apply_response(
                &runtime,
                &mut state,
                5,
                RaftAppRequest::Commit {
                    request: second.clone(),
                },
            ),
            RaftAppResponse::Commit(Ok(_))
        ));
        assert_eq!(
            runtime
                .block_on(state.region_view(&identity))
                .unwrap()
                .commit_lsn,
            2
        );
        assert_eq!(
            apply_response(
                &runtime,
                &mut state,
                6,
                RaftAppRequest::ConfirmPublished {
                    identity: identity.clone(),
                    decision_id,
                },
            ),
            RaftAppResponse::Published(Ok(decision_id))
        );
        assert_eq!(
            runtime
                .block_on(state.region_view(&identity))
                .unwrap()
                .commit_lsn,
            2
        );
        drop(state);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn snapshot_and_restart_preserve_independent_pending_and_sealed_catalogs() {
        let source_path = test_path("catalog-transitions-source");
        let destination_path = test_path("catalog-transitions-destination");
        let mut record_a = record(0, 1, 1);
        record_a.identity.db_id = "pending-db".to_string();
        let identity_a = record_a.identity.clone();
        let request_a = request(record_a);
        let mut record_b = record(0, 1, 1);
        record_b.identity.db_id = "published-db".to_string();
        record_b.identity.timeline_id = "published".to_string();
        record_b.identity.placement_epoch = identity_a.placement_epoch.saturating_add(5);
        let identity_b = record_b.identity.clone();
        let request_b = request(record_b);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut source = PersistentStateMachine::create(
            Arc::new(Database::create(&source_path).unwrap()),
            1,
            GroupState::region(identity_a.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(source.apply(vec![
                entry(
                    1,
                    initialize_base_request(identity_a.clone(), [0xa1; 32], 512, 1),
                ),
                entry(
                    2,
                    initialize_base_request(identity_b.clone(), [0xb1; 32], 512, 1),
                ),
                entry(3, RaftAppRequest::Commit { request: request_a }),
                entry(4, RaftAppRequest::Commit { request: request_b }),
            ]))
            .unwrap();
        let mut stale_identity_a = identity_a.clone();
        stale_identity_a.placement_epoch = identity_a.placement_epoch.saturating_add(1);
        assert_eq!(
            runtime.block_on(source.region_view(&stale_identity_a)),
            Err(RpcError::StalePlacement {
                current_epoch: identity_a.placement_epoch,
            })
        );
        let mut stale_record_a = record(1, 2, 2);
        stale_record_a.identity = stale_identity_a;
        assert_eq!(
            apply_response(
                &runtime,
                &mut source,
                5,
                RaftAppRequest::Commit {
                    request: request(stale_record_a),
                },
            ),
            RaftAppResponse::Commit(Err(RpcError::StalePlacement {
                current_epoch: identity_a.placement_epoch,
            }))
        );
        assert_eq!(
            runtime
                .block_on(source.region_view(&identity_b))
                .unwrap()
                .commit_lsn,
            1
        );
        let view_a = runtime.block_on(source.region_view(&identity_a)).unwrap();
        let view_b = runtime.block_on(source.region_view(&identity_b)).unwrap();
        let digest_a = view_a.commit_digest;
        let digest_b = view_b.commit_digest;
        let (decision_a, decide_a) = decide_checkpoint_request(
            identity_a.clone(),
            view_a.catalog.sealed.decision_id,
            2,
            1,
            digest_a,
            [0xa3; 32],
        );
        let (decision_b, decide_b) = decide_checkpoint_request(
            identity_b.clone(),
            view_b.catalog.sealed.decision_id,
            2,
            1,
            digest_b,
            [0xb3; 32],
        );
        runtime
            .block_on(source.apply(vec![
                entry(
                    6,
                    RaftAppRequest::FreezeGeneration {
                        identity: identity_a.clone(),
                        expected_head_lsn: 1,
                        expected_head_commit_digest: digest_a,
                        new_generation: 2,
                    },
                ),
                entry(
                    7,
                    RaftAppRequest::FreezeGeneration {
                        identity: identity_b.clone(),
                        expected_head_lsn: 1,
                        expected_head_commit_digest: digest_b,
                        new_generation: 2,
                    },
                ),
                entry(8, decide_a),
                entry(9, decide_b),
                entry(
                    10,
                    RaftAppRequest::ConfirmPublished {
                        identity: identity_b.clone(),
                        decision_id: decision_b,
                    },
                ),
            ]))
            .unwrap();

        let assert_transitions = |state: &PersistentStateMachine| {
            let view_a = runtime.block_on(state.region_view(&identity_a)).unwrap();
            let view_b = runtime.block_on(state.region_view(&identity_b)).unwrap();
            assert_eq!(
                view_a
                    .catalog
                    .pending_decision
                    .as_ref()
                    .map(|decision| decision.decision_id),
                Some(decision_a)
            );
            assert!(view_b.catalog.pending_decision.is_none());
            assert_eq!(view_b.catalog.sealed.decision_id, decision_b);
        };
        assert_transitions(&source);
        let snapshot = runtime.block_on(source.build_snapshot()).unwrap();
        drop(source);

        let reopened = PersistentStateMachine::open_existing(
            Arc::new(Database::create(&source_path).unwrap()),
            1,
        )
        .unwrap();
        assert_transitions(&reopened);
        drop(reopened);

        let mut destination = PersistentStateMachine::create(
            Arc::new(Database::create(&destination_path).unwrap()),
            2,
            GroupState::region(identity_a.clone(), &[]).unwrap(),
        )
        .unwrap();
        let meta = snapshot.meta.clone();
        runtime
            .block_on(destination.install_snapshot(&meta, snapshot.snapshot))
            .unwrap();
        assert_transitions(&destination);
        drop(destination);
        let _ = std::fs::remove_file(source_path);
        let _ = std::fs::remove_file(destination_path);
    }

    #[test]
    fn corrupt_head_receipt_or_catalog_stops_apply_without_advancing_or_partial_writes() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        for corruption in ["head", "receipt", "catalog"] {
            let path = test_path(corruption);
            let request_a = request(record(0, 1, 1));
            let RaftCommandV1::CommitWal(record) =
                RaftCommandV1::decode(&request_a.command).unwrap();
            let identity_a = record.identity;
            let mut identity_b = identity_a.clone();
            identity_b.db_id = format!("uncommitted-{corruption}");
            identity_b.timeline_id = "other".to_string();
            let mut state = PersistentStateMachine::create(
                Arc::new(Database::create(&path).unwrap()),
                1,
                GroupState::region(identity_a.clone(), &[]).unwrap(),
            )
            .unwrap();
            runtime
                .block_on(state.apply(vec![entry(
                    1,
                    initialize_base_request(identity_a.clone(), [2; 32], 512, 1),
                )]))
                .unwrap();
            if corruption != "head" {
                runtime
                    .block_on(state.apply(vec![entry(
                        2,
                        RaftAppRequest::Commit {
                            request: request_a.clone(),
                        },
                    )]))
                    .unwrap();
            }
            let before = runtime.block_on(state.last_applied_index());
            let catalog_decide = if corruption == "catalog" {
                let view = runtime.block_on(state.region_view(&identity_a)).unwrap();
                Some(
                    decide_checkpoint_request(
                        identity_a.clone(),
                        view.catalog.sealed.decision_id,
                        2,
                        1,
                        view.commit_digest,
                        [4; 32],
                    )
                    .1,
                )
            } else {
                None
            };
            let stream = StreamKeyV1::from(&identity_a);
            match corruption {
                "head" => {
                    corrupt_table_value(&state, DB_HEAD_TABLE, &encode_stream_key(&stream).unwrap())
                }
                "receipt" => corrupt_table_value(
                    &state,
                    REGION_RECEIPT_TABLE,
                    &stream_record_key(&stream, 1).unwrap(),
                ),
                "catalog" => corrupt_table_value(
                    &state,
                    DB_CATALOG_TABLE,
                    &encode_stream_key(&stream).unwrap(),
                ),
                _ => unreachable!(),
            }
            let failing_request = match corruption {
                "head" => RaftAppRequest::Commit {
                    request: request_a.clone(),
                },
                "receipt" => RaftAppRequest::Commit {
                    request: request_a.clone(),
                },
                "catalog" => catalog_decide.unwrap(),
                _ => unreachable!(),
            };
            let result = runtime.block_on(state.apply(vec![
                entry(
                    before + 1,
                    initialize_base_request(identity_b.clone(), [6; 32], 512, 1),
                ),
                entry(before + 2, failing_request),
            ]));
            assert!(result.is_err(), "{corruption} corruption must stop apply");
            assert_eq!(runtime.block_on(state.last_applied_index()), before);
            assert!(matches!(
                runtime.block_on(state.region_view(&identity_b)),
                Err(RpcError::StreamNotFound)
            ));
            drop(state);
            let _ = std::fs::remove_file(path);
        }
    }

    #[test]
    fn reopen_resumes_durable_gc_markers_without_building_a_full_snapshot() {
        let path = test_path("gc-restart-resume");
        let identity = record(0, 1, 1).identity;
        let stream_key = encode_stream_key(&StreamKeyV1::from(&identity)).unwrap();
        {
            let database = Arc::new(Database::create(&path).unwrap());
            let state = PersistentStateMachine::create(
                database,
                1,
                GroupState::region(identity.clone(), &[]).unwrap(),
            )
            .unwrap();
            drop(state);
        }
        {
            let database = Database::create(&path).unwrap();
            let mut transaction = database.begin_write().unwrap();
            transaction.set_durability(Durability::Immediate).unwrap();
            transaction
                .open_table(DB_RECORD_GC_TABLE)
                .unwrap()
                .insert(stream_key.as_slice(), 1)
                .unwrap();
            // Startup validation must not scan retained WAL. Snapshot build or
            // install will still reject this deliberately malformed row.
            transaction
                .open_table(REGION_RECORD_TABLE)
                .unwrap()
                .insert([0xff].as_slice(), [0xee].as_slice())
                .unwrap();
            transaction.commit().unwrap();
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let state =
            PersistentStateMachine::open_existing(Arc::new(Database::create(&path).unwrap()), 1)
                .unwrap();
        assert_eq!(state.snapshot_index.load(Ordering::Relaxed), 0);
        assert!(runtime.block_on(state.current_snapshot.read()).is_none());
        runtime.block_on(wait_for_gc(&state));
        assert!(state.next_gc_marker(DB_RECORD_GC_TABLE).unwrap().is_none());
        drop(state);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn dropping_last_state_machine_joins_gc_before_immediate_reopen() {
        let path = test_path("gc-lifecycle");
        let identity = record(0, 1, 1).identity;
        let stream = StreamKeyV1::from(&identity);
        let stream_key = encode_stream_key(&stream).unwrap();
        let state = PersistentStateMachine::create(
            Arc::new(Database::create(&path).unwrap()),
            1,
            GroupState::region(identity, &[]).unwrap(),
        )
        .unwrap();
        {
            let mut transaction = state.database.begin_write().unwrap();
            transaction.set_durability(Durability::None).unwrap();
            {
                let mut records = transaction.open_table(REGION_RECORD_TABLE).unwrap();
                for lsn in 1..=4096_u64 {
                    let key = stream_record_key(&stream, lsn).unwrap();
                    records
                        .insert(key.as_slice(), [0x5a; 64].as_slice())
                        .unwrap();
                }
            }
            transaction
                .open_table(DB_RECORD_GC_TABLE)
                .unwrap()
                .insert(stream_key.as_slice(), 4096)
                .unwrap();
            transaction.commit().unwrap();
        }
        state.schedule_gc();
        drop(state);

        // Drop must synchronously cancel/join the worker and release its Arc
        // to redb. Reopen is immediate: no sleeps or retry loop are allowed.
        let state =
            PersistentStateMachine::open_existing(Arc::new(Database::create(&path).unwrap()), 1)
                .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(wait_for_gc(&state));
        drop(state);
        let reopened =
            PersistentStateMachine::open_existing(Arc::new(Database::create(&path).unwrap()), 1)
                .unwrap();
        drop(reopened);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn old_state_tables_are_rejected_even_when_v11_tables_exist() {
        const LEGACY_STATE: TableDefinition<&str, &[u8]> =
            TableDefinition::new("raft_state_machine_v5");
        let path = test_path("mixed-schema-rejected");
        let identity = record(0, 1, 1).identity;
        {
            let state = PersistentStateMachine::create(
                Arc::new(Database::create(&path).unwrap()),
                1,
                GroupState::region(identity, &[]).unwrap(),
            )
            .unwrap();
            drop(state);
        }
        {
            let database = Database::create(&path).unwrap();
            let transaction = database.begin_write().unwrap();
            transaction
                .open_table(LEGACY_STATE)
                .unwrap()
                .insert("state", [1].as_slice())
                .unwrap();
            transaction.commit().unwrap();
        }
        let error =
            PersistentStateMachine::open_existing(Arc::new(Database::create(&path).unwrap()), 1)
                .unwrap_err();
        assert!(error.contains("incompatible pre-release"));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn maximum_stream_keys_round_trip_and_keep_record_ranges_isolated() {
        let stream = StreamKeyV1 {
            tenant_id: "t".repeat(255),
            db_id: "d".repeat(255),
            timeline_id: "l".repeat(255),
        };
        let encoded = encode_stream_key(&stream).unwrap();
        assert!(encoded.len() <= 1024);
        assert_eq!(decode_stream_key(&encoded).unwrap(), stream);
        let (first, last) = stream_key_range(&stream, 1, u64::MAX).unwrap();
        assert_eq!(record_key_lsn(&stream, &first).unwrap(), 1);
        assert_eq!(record_key_lsn(&stream, &last).unwrap(), u64::MAX);

        let mut other = stream.clone();
        other.timeline_id.replace_range(..1, "x");
        let other_key = stream_record_key(&other, 1).unwrap();
        assert!(other_key < first || other_key > last);
        assert!(decode_stream_key(&encoded[..encoded.len() - 1]).is_err());
    }
    #[test]
    fn archive_pending_survives_raft_snapshot_and_confirm_keeps_base_behind_head() {
        use crate::journal;
        let path = test_path("journal-snapshot");
        let target_path = test_path("journal-snapshot-target");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let first = request(record(0, 1, 1));
        let identity = request_identity_for_test(&first);
        let mut state = PersistentStateMachine::create(
            Arc::new(Database::create(&path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(state.apply(vec![
                entry(
                    1,
                    initialize_base_request(identity.clone(), [1; 32], 512, 1),
                ),
                entry(
                    2,
                    RaftAppRequest::Commit {
                        request: first.clone(),
                    },
                ),
                entry(3, RaftAppRequest::Commit { request: first }),
            ]))
            .unwrap();
        let batch = runtime.block_on(state.journal_batch()).unwrap();
        assert_eq!(batch.events.len(), 2); // Duplicate Raft application does not duplicate the logical event.
        let namespace = journal::Namespace {
            cluster_id: "test".into(),
            region_id: identity.storage_shard_id,
            incarnation: identity.shard_incarnation,
        };
        let segment = journal::build_segment(&namespace, [0; 32], &batch.events).unwrap();
        let (range, last, watermarks) = journal::summarize(&batch.events, 1, [0; 32]).unwrap();
        let hash = journal::digest(&segment);
        let commit = journal::ArchiveCommit {
            namespace: namespace.clone(),
            revision: 1,
            previous_commit_digest: [0; 32],
            previous_segment_digest: [0; 32],
            first_seq: 1,
            last_seq: 2,
            first_previous_event_digest: [0; 32],
            last_event_digest: last,
            event_range_digest: range,
            stream_summary_digest: journal::summary_digest(&watermarks),
            segment: journal::ObjectRef {
                key: namespace.segment_key(1, 2, hash).unwrap(),
                size: segment.len() as u64,
                digest: hash,
            },
        };
        let bytes = commit.encode().unwrap();
        let response = runtime
            .block_on(state.apply(vec![entry(
                4,
                RaftAppRequest::DecideArchive {
                    commit_bytes: bytes.clone(),
                },
            )]))
            .unwrap();
        assert!(matches!(
            decode_response(&response[0]).unwrap(),
            RaftAppResponse::ArchiveDecision(Ok(_))
        ));
        let mut competing = commit.clone();
        competing.stream_summary_digest = [9; 32];
        let response = runtime
            .block_on(state.apply(vec![entry(
                5,
                RaftAppRequest::DecideArchive {
                    commit_bytes: competing.encode().unwrap(),
                },
            )]))
            .unwrap();
        assert!(matches!(
            decode_response(&response[0]).unwrap(),
            RaftAppResponse::ArchiveDecision(Err(_))
        ));
        let second = request(record(1, 1, 1));
        runtime
            .block_on(state.apply(vec![
                    entry(
                        6,
                        RaftAppRequest::RotateWalSession {
                            identity: identity.clone(),
                            expected_head_lsn: 1,
                            expected_head_commit_digest: journal::RegionEvent::decode(
                                &batch.events[1],
                            )
                            .unwrap()
                            .payload
                            .position()
                            .unwrap()
                            .1,
                        },
                    ),
                    entry(7, RaftAppRequest::Commit { request: second }),
                ]))
            .unwrap();
        let snapshot = runtime.block_on(state.build_snapshot()).unwrap();
        let meta = snapshot.meta.clone();
        let mut target = PersistentStateMachine::create(
            Arc::new(Database::create(&target_path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(target.install_snapshot(&meta, snapshot.snapshot))
            .unwrap();
        assert_eq!(
            runtime
                .block_on(target.journal_batch())
                .unwrap()
                .state
                .pending
                .unwrap()
                .bytes,
            bytes
        );
        let decision = journal::digest(&bytes);
        let response = runtime
            .block_on(target.apply(vec![entry(
                8,
                RaftAppRequest::ConfirmArchiveCommit {
                    decision_digest: [9; 32],
                },
            )]))
            .unwrap();
        assert!(matches!(
            decode_response(&response[0]).unwrap(),
            RaftAppResponse::ArchiveConfirmed(Err(_))
        ));
        runtime
            .block_on(target.apply(vec![
                entry(
                    9,
                    RaftAppRequest::ConfirmArchiveCommit {
                        decision_digest: decision,
                    },
                ),
                entry(
                    10,
                    RaftAppRequest::ConfirmArchiveCommit {
                        decision_digest: decision,
                    },
                ),
            ]))
            .unwrap();
        let view = runtime.block_on(target.region_view(&identity)).unwrap();
        assert_eq!(
            (view.base_lsn, view.archived_lsn, view.commit_lsn),
            (0, 1, 2)
        );
        assert_eq!(
            runtime
                .block_on(target.journal_batch())
                .unwrap()
                .events
                .len(),
            2
        );
        let response = runtime
            .block_on(target.apply(vec![entry(
                11,
                RaftAppRequest::FreezeGeneration {
                    identity: identity.clone(),
                    expected_head_lsn: view.commit_lsn,
                    expected_head_commit_digest: view.commit_digest,
                    new_generation: 2,
                },
            )]))
            .unwrap();
        assert!(matches!(
            decode_response(&response[0]).unwrap(),
            RaftAppResponse::GenerationFrozen(Err(_))
        ));
        drop(target);
        drop(state);
        let target = PersistentStateMachine::open_existing(
            Arc::new(Database::create(&target_path).unwrap()),
            1,
        )
        .unwrap();
        let batch = runtime.block_on(target.journal_batch()).unwrap();
        assert_eq!(batch.state.archive_revision, 1);
        assert!(batch.state.pending.is_none());
        let mut target = target;
        let snapshot = runtime.block_on(target.build_snapshot()).unwrap();
        let restored_path = test_path("archive-summary-snapshot-restored");
        let mut restored = PersistentStateMachine::create(
            Arc::new(Database::create(&restored_path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(restored.install_snapshot(&snapshot.meta, snapshot.snapshot))
            .unwrap();
        let plan = runtime
            .block_on(restored.page_read_plan(&identity, &[1], 0, 1))
            .unwrap();
        let mut cursor = plan.archive_cursor.unwrap();
        let expected = journal::segment_extents(
            &commit,
            &journal::decode_segment(&segment, &commit).unwrap(),
        );
        assert_eq!(
            cursor.next_batch().unwrap(),
            expected.unwrap().into_values().collect::<Vec<_>>()
        );
        drop(cursor);
        drop(restored);
        drop(target);
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(target_path);
        let _ = std::fs::remove_file(restored_path);
    }

    fn request_identity_for_test(request: &AppendCommitRequest) -> WalIdentityV1 {
        let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&request.command).unwrap();
        record.identity.clone()
    }
    fn journal_archive_command(batch: &JournalBatch) -> Vec<u8> {
        let event = RegionEvent::decode(&batch.events[0]).unwrap();
        let id = event.payload.identity().unwrap();
        let ns = journal::Namespace {
            cluster_id: "prune-tests".into(),
            region_id: id.storage_shard_id,
            incarnation: id.shard_incarnation,
        };
        let segment =
            journal::build_segment(&ns, batch.state.segment_digest, &batch.events).unwrap();
        let hash = journal::digest(&segment);
        let first = batch.state.archived_seq + 1;
        let last = first + batch.events.len() as u64 - 1;
        let (range, last_event, watermarks) =
            journal::summarize(&batch.events, first, batch.state.archived_event_digest).unwrap();
        ArchiveCommit {
            namespace: ns.clone(),
            revision: batch.state.archive_revision + 1,
            previous_commit_digest: batch.state.archive_commit_digest,
            previous_segment_digest: batch.state.segment_digest,
            first_seq: first,
            last_seq: last,
            first_previous_event_digest: batch.state.archived_event_digest,
            last_event_digest: last_event,
            event_range_digest: range,
            stream_summary_digest: journal::summary_digest(&watermarks),
            segment: journal::ObjectRef {
                key: ns.segment_key(first, last, hash).unwrap(),
                size: segment.len() as u64,
                digest: hash,
            },
        }
        .encode()
        .unwrap()
    }

    #[test]
    fn confirmed_journal_pruning_preserves_live_tail_and_replays_an_older_snapshot() {
        let path = test_path("journal-prune-source");
        let target_path = test_path("journal-prune-old-snapshot");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let first = request(record(0, 1, 1));
        let identity = request_identity_for_test(&first);
        let mut state = PersistentStateMachine::create(
            Arc::new(Database::create(&path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        state.gc.signals.cancelled.store(true, Ordering::Release);
        runtime
            .block_on(state.apply(vec![
                entry(
                    1,
                    initialize_base_request(identity.clone(), [1; 32], 512, 1),
                ),
                entry(
                    2,
                    RaftAppRequest::Commit {
                        request: first.clone(),
                    },
                ),
            ]))
            .unwrap();
        let old_snapshot = runtime.block_on(state.build_snapshot()).unwrap();
        let old_meta = old_snapshot.meta.clone();
        let batch = runtime.block_on(state.journal_batch()).unwrap();
        let bytes = journal_archive_command(&batch);
        let decision = journal::digest(&bytes);
        let second = request(record(1, 1, 2));
        let replay = vec![
            entry(
                3,
                RaftAppRequest::DecideArchive {
                    commit_bytes: bytes.clone(),
                },
            ),
            entry(
                4,
                RaftAppRequest::Commit {
                    request: second.clone(),
                },
            ),
            entry(
                5,
                RaftAppRequest::ConfirmArchiveCommit {
                    decision_digest: decision,
                },
            ),
        ];
        let responses = runtime.block_on(state.apply(replay.clone())).unwrap();
        assert!(matches!(
            decode_response(&responses[2]).unwrap(),
            RaftAppResponse::ArchiveConfirmed(Ok(_))
        ));
        let pending = runtime.block_on(state.journal_batch()).unwrap();
        assert_eq!(pending.events.len(), 1);
        assert_eq!(pending.state.archived_seq, 2);
        assert_eq!(
            pending.state.unarchived_bytes,
            pending.events[0].len() as u64
        );
        let before = state.journal_local_bytes().unwrap();
        assert!(before > pending.state.unarchived_bytes);
        assert!(PersistentStateMachine::prune_journal_batch_on(&state.database, 1, 1).unwrap());
        let partial = state.journal_local_bytes().unwrap();
        assert!(partial < before && partial > pending.state.unarchived_bytes);
        // Snapshot omits the adopted prefix even while its physical deletion is incomplete.
        let compact = runtime.block_on(state.build_snapshot()).unwrap();
        let payload = decode_snapshot_payload(compact.snapshot.get_ref()).unwrap();
        assert_eq!(payload.journal.len(), 1);
        assert_eq!(
            RegionEvent::decode(&payload.journal[0].1)
                .unwrap()
                .region_seq,
            3
        );
        drop(state);
        let state =
            PersistentStateMachine::open_existing(Arc::new(Database::create(&path).unwrap()), 1)
                .unwrap();
        runtime.block_on(wait_for_gc(&state));
        assert_eq!(
            state.journal_local_bytes().unwrap(),
            pending.state.unarchived_bytes
        );
        assert_eq!(
            runtime.block_on(state.journal_batch()).unwrap().events,
            pending.events
        );
        assert!(
            matches!(runtime.block_on(state.read_page(&identity,1,0,2)).unwrap(),RegionPageLookup::Found { page,source_lsn:2 } if page==vec![2;512])
        );
        assert!(matches!(
            runtime.block_on(state.commit_status(&first, 1)).unwrap(),
            CommitStatus::Committed(_)
        ));
        // Ordinary Raft recovery may start from an older snapshot and replay Decide/Confirm.
        let mut target = PersistentStateMachine::create(
            Arc::new(Database::create(&target_path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(target.install_snapshot(&old_meta, old_snapshot.snapshot))
            .unwrap();
        runtime.block_on(target.apply(replay)).unwrap();
        runtime.block_on(wait_for_gc(&target));
        assert_eq!(
            runtime.block_on(target.journal_batch()).unwrap().events,
            pending.events
        );
        assert_eq!(
            target.journal_local_bytes().unwrap(),
            pending.state.unarchived_bytes
        );
        let next = journal_archive_command(&pending);
        let hash = journal::digest(&next);
        runtime
            .block_on(target.apply(vec![
                entry(6, RaftAppRequest::DecideArchive { commit_bytes: next }),
                entry(
                    7,
                    RaftAppRequest::ConfirmArchiveCommit {
                        decision_digest: hash,
                    },
                ),
            ]))
            .unwrap();
        runtime.block_on(wait_for_gc(&target));
        assert_eq!(target.journal_local_bytes().unwrap(), 0);
        let status = runtime.block_on(target.journal_state()).unwrap();
        assert_eq!(status.unarchived_bytes, 0);
        assert_eq!(status.archive_revision, 2);
        let snapshot = runtime.block_on(target.build_snapshot()).unwrap();
        let meta = snapshot.meta.clone();
        // Installing an empty suffix must reset node-local byte accounting as well.
        runtime
            .block_on(target.install_snapshot(&meta, snapshot.snapshot))
            .unwrap();
        assert_eq!(target.journal_local_bytes().unwrap(), 0);
        assert!(runtime
            .block_on(target.journal_batch())
            .unwrap()
            .events
            .is_empty());
        drop(target);
        drop(state);
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(target_path);
    }

    #[test]
    fn record_gc_does_not_apply_a_marker_captured_before_snapshot_installation() {
        let path = test_path("stale-record-gc");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let first = request(record(0, 1, 1));
        let identity = request_identity_for_test(&first);
        let mut state = PersistentStateMachine::create(
            Arc::new(Database::create(&path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        state.gc.signals.cancelled.store(true, Ordering::Release);
        runtime
            .block_on(state.apply(vec![
                entry(
                    1,
                    initialize_base_request(identity.clone(), [1; 32], 512, 1),
                ),
                entry(
                    2,
                    RaftAppRequest::Commit {
                        request: first.clone(),
                    },
                ),
            ]))
            .unwrap();
        let old = runtime.block_on(state.build_snapshot()).unwrap();
        let second = request(record(1, 1, 2));
        let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&second.command).unwrap();
        runtime
            .block_on(state.apply(vec![
                entry(3, RaftAppRequest::Commit { request: second }),
                entry(
                    4,
                    RaftAppRequest::RotateWalSession {
                        identity: identity.clone(),
                        expected_head_lsn: 2,
                        expected_head_commit_digest: record.digest().unwrap(),
                    },
                ),
            ]))
            .unwrap();
        let batch = runtime.block_on(state.journal_batch()).unwrap();
        let bytes = journal_archive_command(&batch);
        let hash = journal::digest(&bytes);
        runtime
            .block_on(state.apply(vec![
                entry(
                    5,
                    RaftAppRequest::DecideArchive {
                        commit_bytes: bytes,
                    },
                ),
                entry(
                    6,
                    RaftAppRequest::ConfirmArchiveCommit {
                        decision_digest: hash,
                    },
                ),
            ]))
            .unwrap();
        let stale = PersistentStateMachine::next_gc_marker_on(&state.database, DB_RECORD_GC_TABLE)
            .unwrap()
            .unwrap();
        assert_eq!(stale.2, 2);
        runtime
            .block_on(state.install_snapshot(&old.meta, old.snapshot))
            .unwrap();
        assert!(PersistentStateMachine::gc_record_batch_on(
            &state.database,
            stale,
            256,
            4 * 1024 * 1024
        )
        .unwrap());
        assert_eq!(
            runtime
                .block_on(state.storage_stats(&identity))
                .unwrap()
                .retained_records,
            1
        );
        assert!(matches!(
            runtime
                .block_on(state.read_page(&identity, 1, 0, 1))
                .unwrap(),
            RegionPageLookup::Found { source_lsn: 1, .. }
        ));
        assert!(matches!(
            runtime.block_on(state.commit_status(&first, 1)).unwrap(),
            CommitStatus::Committed(_)
        ));
        drop(state);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn journal_backlog_rejection_does_not_publish_any_part_of_a_commit() {
        let path = test_path("journal-backlog-admission");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let first = request(record(0, 1, 1));
        let identity = request_identity_for_test(&first);
        let mut state = PersistentStateMachine::create(
            Arc::new(Database::create(&path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(state.apply(vec![
                entry(
                    1,
                    initialize_base_request(identity.clone(), [1; 32], 512, 1),
                ),
                entry(2, RaftAppRequest::Commit { request: first }),
            ]))
            .unwrap();
        let before = runtime.block_on(state.region_view(&identity)).unwrap();
        let journal_before = runtime.block_on(state.journal_state()).unwrap();
        // Inject admission pressure without allocating 128 MiB of irrelevant test payload.
        runtime.block_on(async {
            let mut guard = state.state.write().await;
            let GroupState::Region(region) = &mut guard.group else {
                unreachable!()
            };
            region.journal.unarchived_bytes = journal::MAX_UNARCHIVED_JOURNAL_BYTES;
        });
        let rejected = request(record(1, 1, 2));
        let response = runtime
            .block_on(state.apply(vec![entry(
                3,
                RaftAppRequest::Commit {
                    request: rejected.clone(),
                },
            )]))
            .unwrap();
        assert!(
            matches!(decode_response(&response[0]).unwrap(),RaftAppResponse::Commit(Err(RpcError::Rejected(message))) if message.contains("unarchived"))
        );
        let after = runtime.block_on(state.region_view(&identity)).unwrap();
        assert_eq!(after.commit_lsn, before.commit_lsn);
        assert_eq!(after.commit_digest, before.commit_digest);
        let journal_after = runtime.block_on(state.journal_state()).unwrap();
        assert_eq!(journal_after.region_seq, journal_before.region_seq);
        assert_eq!(journal_after.event_digest, journal_before.event_digest);
        assert!(matches!(
            runtime.block_on(state.commit_status(&rejected, 1)).unwrap(),
            CommitStatus::Absent { .. }
        ));
        drop(state);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    #[ignore = "cumulative WAL workload over 128 MiB; run explicitly"]
    fn journal_cumulative_archived_bytes_can_exceed_backlog_budget() {
        let path = test_path("journal-cumulative-bytes");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let template = crate::protocol::tests::record_with_page_size(0, 1, 1, 65536);
        let identity = template.identity.clone();
        let mut state = PersistentStateMachine::create(
            Arc::new(Database::create(&path).unwrap()),
            1,
            GroupState::region(identity.clone(), &[]).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(state.apply(vec![entry(
                1,
                initialize_base_request(identity.clone(), [1; 32], 65536, 1),
            )]))
            .unwrap();
        let mut index = 2u64;
        let mut lsn = 0;
        let mut head = [0; 32];
        let mut total = 0u64;
        for round in 0..33 {
            let mut entries = Vec::new();
            for _ in 0..64 {
                if lsn > 0 {
                    entries.push(entry(
                        index,
                        RaftAppRequest::RotateWalSession {
                            identity: identity.clone(),
                            expected_head_lsn: lsn,
                            expected_head_commit_digest: head,
                        },
                    ));
                    index += 1;
                }
                let mut record = template.clone();
                record.previous_lsn = lsn;
                record.commit_lsn = lsn + 1;
                record.assign_request_identity().unwrap();
                head = record.digest().unwrap();
                let commit = request(record);
                total += commit.command.len() as u64;
                entries.push(entry(index, RaftAppRequest::Commit { request: commit }));
                index += 1;
                lsn += 1;
            }
            let responses = runtime.block_on(state.apply(entries)).unwrap();
            for response in responses {
                let response = decode_response(&response).unwrap();
                assert!(
                    matches!(
                        response,
                        RaftAppResponse::Commit(Ok(_)) | RaftAppResponse::WalSessionRotated(Ok(_))
                    ),
                    "unexpected commit/rotation response: {response:?}"
                );
            }
            let batch = runtime.block_on(state.journal_batch()).unwrap();
            let bytes = journal_archive_command(&batch);
            let decision = journal::digest(&bytes);
            runtime
                .block_on(state.apply(vec![
                    entry(
                        index,
                        RaftAppRequest::DecideArchive {
                            commit_bytes: bytes,
                        },
                    ),
                    entry(
                        index + 1,
                        RaftAppRequest::ConfirmArchiveCommit {
                            decision_digest: decision,
                        },
                    ),
                ]))
                .unwrap();
            index += 2;
            runtime.block_on(wait_for_gc(&state));
            assert_eq!(
                runtime
                    .block_on(state.journal_state())
                    .unwrap()
                    .unarchived_bytes,
                0
            );
            assert_eq!(state.journal_local_bytes().unwrap(), 0);
            eprintln!(
                "journal round {}: cumulative WAL {} bytes, local Journal 0",
                round + 1,
                total
            );
        }
        assert!(total > journal::MAX_UNARCHIVED_JOURNAL_BYTES);
        let snapshot = runtime.block_on(state.build_snapshot()).unwrap();
        assert!(decode_snapshot_payload(snapshot.snapshot.get_ref())
            .unwrap()
            .journal
            .is_empty());
        drop(state);
        let state =
            PersistentStateMachine::open_existing(Arc::new(Database::create(&path).unwrap()), 1)
                .unwrap();
        assert_eq!(
            runtime
                .block_on(state.journal_state())
                .unwrap()
                .unarchived_bytes,
            0
        );
        assert_eq!(state.journal_local_bytes().unwrap(), 0);
        assert_eq!(
            runtime
                .block_on(state.region_view(&identity))
                .unwrap()
                .commit_lsn,
            lsn
        );
        drop(state);
        let _ = std::fs::remove_file(path);
    }
}
