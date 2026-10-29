#![allow(clippy::result_large_err)]

use crate::keeper::{
    AppendCommitRequest, ClusterMap, CommitReceipt, CommitStatus, RequestId, RpcError,
};
use crate::protocol::{RaftCommandV1, ShardStateV1, WalIdentityV1};
use crate::raft_store::{NodeId, RaftTypeConfig};
use openraft::storage::{RaftStateMachine, Snapshot};
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, RaftSnapshotBuilder,
    SnapshotMeta, StorageError, StoredMembership,
};
use redb::{Database, Durability, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, Cursor};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;

const STATE_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_state_machine_v1");
const STATE_KEY: &str = "state";
const SNAPSHOT_KEY: &str = "snapshot";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RaftAppRequest {
    SetClusterMap {
        map: ClusterMap,
    },
    Commit {
        request: AppendCommitRequest,
    },
    ConfirmArchive {
        region_id: u64,
        placement_epoch: u64,
        archived_lsn: u64,
        archived_commit_digest: [u8; 32],
    },
    SealGeneration {
        region_id: u64,
        placement_epoch: u64,
        new_generation: u64,
        base_lsn: u64,
        base_manifest_digest: [u8; 32],
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RaftAppResponse {
    Empty,
    MetaRevision(Result<u64, RpcError>),
    Commit(Result<CommitReceipt, RpcError>),
    Archive(Result<u64, RpcError>),
    Generation(Result<u64, RpcError>),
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
    pub shard: ShardStateV1,
    receipts: BTreeMap<RequestId, CommitReceipt>,
    records: BTreeMap<u64, Vec<u8>>,
}

impl RegionState {
    fn new(identity: WalIdentityV1) -> Result<Self, String> {
        Ok(Self {
            shard: ShardStateV1::new(identity)?,
            receipts: BTreeMap::new(),
            records: BTreeMap::new(),
        })
    }

    fn bootstrap(identity: WalIdentityV1, commands: &[Vec<u8>]) -> Result<Self, String> {
        let mut state = Self::new(identity)?;
        for encoded in commands {
            let command = RaftCommandV1::decode(encoded)?;
            let RaftCommandV1::CommitWal(record) = &command else {
                continue;
            };
            while state.shard.wal_generation < record.wal_generation {
                if state.shard.commit_lsn != state.shard.archived_lsn {
                    state.shard.apply(&RaftCommandV1::ConfirmArchive {
                        archived_lsn: state.shard.commit_lsn,
                        archived_commit_digest: state.shard.commit_digest,
                    })?;
                }
                let mut hasher = Sha256::new();
                hasher.update(b"granatum-bootstrap-generation-v1\0");
                hasher.update(state.shard.commit_lsn.to_be_bytes());
                hasher.update((state.shard.wal_generation + 1).to_be_bytes());
                state.shard.apply(&RaftCommandV1::SealAndOpenGeneration {
                    new_generation: state.shard.wal_generation + 1,
                    base_lsn: state.shard.commit_lsn,
                    base_manifest_digest: hasher.finalize().into(),
                })?;
            }
            state.shard.apply(&command)?;
            state.records.insert(record.commit_lsn, encoded.clone());
            if record.request_id != [0; 16] {
                state.receipts.insert(
                    record.request_id,
                    CommitReceipt {
                        region_id: record.identity.storage_shard_id,
                        commit_lsn: record.commit_lsn,
                        request_id: record.request_id,
                        request_digest: record.request_digest,
                        leader_id: 1,
                        term: 1,
                    },
                );
            }
        }
        Ok(state)
    }

    fn apply_commit(
        &mut self,
        request: AppendCommitRequest,
        leader_id: NodeId,
        term: u64,
    ) -> Result<CommitReceipt, RpcError> {
        request.validate().map_err(RpcError::Protocol)?;
        request.validate_command().map_err(RpcError::Protocol)?;
        if let Some(receipt) = self.receipts.get(&request.request_id) {
            if receipt.request_digest != request.request_digest {
                return Err(RpcError::RequestConflict);
            }
            return Ok(receipt.clone());
        }
        if request.region_id != self.shard.identity.storage_shard_id {
            return Err(RpcError::Rejected(
                "request belongs to another Region".to_string(),
            ));
        }
        if request.placement_epoch != self.shard.identity.placement_epoch {
            return Err(RpcError::StalePlacement {
                current_epoch: self.shard.identity.placement_epoch,
            });
        }
        if request.writer_epoch != self.shard.writer_epoch {
            return Err(RpcError::Fenced {
                current_writer_epoch: self.shard.writer_epoch,
            });
        }
        let command = RaftCommandV1::decode(&request.command).map_err(RpcError::Protocol)?;
        self.shard.apply(&command).map_err(RpcError::Rejected)?;
        self.records
            .insert(request.commit_lsn, request.command.clone());
        let receipt = CommitReceipt {
            region_id: request.region_id,
            commit_lsn: request.commit_lsn,
            request_id: request.request_id,
            request_digest: request.request_digest,
            leader_id,
            term: term.max(1),
        };
        self.receipts.insert(request.request_id, receipt.clone());
        Ok(receipt)
    }

    fn confirm_archive(
        &mut self,
        region_id: u64,
        placement_epoch: u64,
        archived_lsn: u64,
        archived_commit_digest: [u8; 32],
    ) -> Result<u64, RpcError> {
        self.validate_route(region_id, placement_epoch)?;
        self.shard
            .apply(&RaftCommandV1::ConfirmArchive {
                archived_lsn,
                archived_commit_digest,
            })
            .map_err(RpcError::Rejected)?;
        Ok(self.shard.archived_lsn)
    }

    fn seal_generation(
        &mut self,
        region_id: u64,
        placement_epoch: u64,
        new_generation: u64,
        base_lsn: u64,
        base_manifest_digest: [u8; 32],
    ) -> Result<u64, RpcError> {
        self.validate_route(region_id, placement_epoch)?;
        if self.shard.wal_generation == new_generation
            && self.shard.base_lsn == base_lsn
            && self.shard.base_manifest_digest == base_manifest_digest
        {
            return Ok(new_generation);
        }
        self.shard
            .apply(&RaftCommandV1::SealAndOpenGeneration {
                new_generation,
                base_lsn,
                base_manifest_digest,
            })
            .map_err(RpcError::Rejected)?;
        Ok(self.shard.wal_generation)
    }

    fn validate_route(&self, region_id: u64, placement_epoch: u64) -> Result<(), RpcError> {
        if region_id != self.shard.identity.storage_shard_id {
            return Err(RpcError::Rejected(
                "request belongs to another Region".to_string(),
            ));
        }
        if placement_epoch != self.shard.identity.placement_epoch {
            return Err(RpcError::StalePlacement {
                current_epoch: self.shard.identity.placement_epoch,
            });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GroupState {
    Meta { cluster_map: Option<ClusterMap> },
    Region(Box<RegionState>),
}

impl GroupState {
    pub fn meta() -> Self {
        Self::Meta { cluster_map: None }
    }

    pub fn region(identity: WalIdentityV1, commands: &[Vec<u8>]) -> Result<Self, String> {
        Ok(Self::Region(Box::new(RegionState::bootstrap(
            identity, commands,
        )?)))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistentState {
    last_applied_log: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
    group: GroupState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredSnapshot {
    meta: SnapshotMeta<NodeId, BasicNode>,
    data: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegionView {
    pub identity: WalIdentityV1,
    pub base_lsn: u64,
    pub base_manifest_digest: [u8; 32],
    pub archived_lsn: u64,
    pub commit_lsn: u64,
    pub writer_epoch: u64,
    pub wal_generation: u64,
    pub commit_digest: [u8; 32],
    pub last_applied_index: u64,
}

#[derive(Debug)]
pub struct PersistentStateMachine {
    database: Arc<Database>,
    state: Arc<RwLock<PersistentState>>,
    current_snapshot: Arc<RwLock<Option<StoredSnapshot>>>,
    snapshot_index: Arc<AtomicU64>,
    node_id: NodeId,
}

impl Clone for PersistentStateMachine {
    fn clone(&self) -> Self {
        Self {
            database: self.database.clone(),
            state: self.state.clone(),
            current_snapshot: self.current_snapshot.clone(),
            snapshot_index: self.snapshot_index.clone(),
            node_id: self.node_id,
        }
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
        let mut transaction = database
            .begin_write()
            .map_err(|error| format!("begin Raft state initialization: {error}"))?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|error| format!("set Raft state durability: {error}"))?;
        let (state, snapshot) = {
            let mut table = transaction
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
                (Some(value), None) => bincode::deserialize(&value)
                    .map_err(|error| format!("decode Raft state: {error}"))?,
                (None, Some(group)) => {
                    let state = PersistentState {
                        last_applied_log: None,
                        last_membership: StoredMembership::default(),
                        group,
                    };
                    let encoded = bincode::serialize(&state)
                        .map_err(|error| format!("encode initial Raft state: {error}"))?;
                    table
                        .insert(STATE_KEY, encoded.as_slice())
                        .map_err(|error| format!("write initial Raft state: {error}"))?;
                    state
                }
                (None, None) => {
                    return Err("required Raft state machine is missing".to_string());
                }
            };
            let snapshot = table
                .get(SNAPSHOT_KEY)
                .map_err(|error| format!("read Raft snapshot: {error}"))?
                .map(|value| {
                    bincode::deserialize(value.value())
                        .map_err(|error| format!("decode Raft snapshot: {error}"))
                })
                .transpose()?;
            (state, snapshot)
        };
        transaction
            .commit()
            .map_err(|error| format!("commit Raft state initialization: {error}"))?;
        Ok(Self {
            database,
            state: Arc::new(RwLock::new(state)),
            current_snapshot: Arc::new(RwLock::new(snapshot)),
            snapshot_index: Arc::new(AtomicU64::new(0)),
            node_id,
        })
    }

    pub async fn cluster_map(&self) -> Result<Option<ClusterMap>, String> {
        let state = self.state.read().await;
        match &state.group {
            GroupState::Meta { cluster_map } => Ok(cluster_map.clone()),
            GroupState::Region(_) => Err("Region state machine has no ClusterMap".to_string()),
        }
    }

    pub async fn region_view(&self) -> Result<RegionView, String> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err("Meta state machine has no Region state".to_string());
        };
        Ok(RegionView {
            identity: region.shard.identity.clone(),
            base_lsn: region.shard.base_lsn,
            base_manifest_digest: region.shard.base_manifest_digest,
            archived_lsn: region.shard.archived_lsn,
            commit_lsn: region.shard.commit_lsn,
            writer_epoch: region.shard.writer_epoch,
            wal_generation: region.shard.wal_generation,
            commit_digest: region.shard.commit_digest,
            last_applied_index: state
                .last_applied_log
                .map(|log_id| log_id.index)
                .unwrap_or(0),
        })
    }

    pub async fn records_after(&self, lsn: u64) -> Result<Vec<Vec<u8>>, String> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err("Meta state machine has no Region records".to_string());
        };
        Ok(region
            .records
            .range((lsn.saturating_add(1))..)
            .map(|(_, record)| record.clone())
            .collect())
    }

    pub async fn commit_status(
        &self,
        request: &AppendCommitRequest,
        term: u64,
    ) -> Result<CommitStatus, RpcError> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no commit status".to_string(),
            ));
        };
        match region.receipts.get(&request.request_id) {
            Some(receipt) if receipt.request_digest == request.request_digest => {
                Ok(CommitStatus::Committed(receipt.clone()))
            }
            Some(_) => Err(RpcError::RequestConflict),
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

    fn persist_state(&self, state: &PersistentState) -> Result<(), StorageError<NodeId>> {
        let bytes = bincode::serialize(state)
            .map_err(|error| storage_error(ErrorSubject::StateMachine, ErrorVerb::Write, error))?;
        self.write_value(STATE_KEY, &bytes, ErrorSubject::StateMachine)
    }

    fn persist_snapshot(&self, snapshot: &StoredSnapshot) -> Result<(), StorageError<NodeId>> {
        let bytes = bincode::serialize(snapshot).map_err(|error| {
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

    fn apply_request(
        &self,
        state: &mut PersistentState,
        request: RaftAppRequest,
        log_id: LogId<NodeId>,
    ) -> RaftAppResponse {
        match (&mut state.group, request) {
            (GroupState::Meta { cluster_map }, RaftAppRequest::SetClusterMap { map }) => {
                let result = map.validate().and_then(|_| match cluster_map {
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
                RaftAppResponse::Commit(region.apply_commit(
                    request,
                    self.node_id,
                    log_id.leader_id.term,
                ))
            }
            (
                GroupState::Region(region),
                RaftAppRequest::ConfirmArchive {
                    region_id,
                    placement_epoch,
                    archived_lsn,
                    archived_commit_digest,
                },
            ) => RaftAppResponse::Archive(region.confirm_archive(
                region_id,
                placement_epoch,
                archived_lsn,
                archived_commit_digest,
            )),
            (
                GroupState::Region(region),
                RaftAppRequest::SealGeneration {
                    region_id,
                    placement_epoch,
                    new_generation,
                    base_lsn,
                    base_manifest_digest,
                },
            ) => RaftAppResponse::Generation(region.seal_generation(
                region_id,
                placement_epoch,
                new_generation,
                base_lsn,
                base_manifest_digest,
            )),
            _ => RaftAppResponse::Commit(Err(RpcError::Protocol(
                "Raft command was sent to the wrong group".to_string(),
            ))),
        }
    }
}

impl RaftSnapshotBuilder<RaftTypeConfig> for PersistentStateMachine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<RaftTypeConfig>, StorageError<NodeId>> {
        let state = self.state.read().await.clone();
        let data = bincode::serialize(&state)
            .map_err(|error| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, error))?;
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
                    Ok(request) => self.apply_request(&mut state, request, entry.log_id),
                    Err(error) => RaftAppResponse::Commit(Err(RpcError::Protocol(format!(
                        "decode Raft application request: {error}"
                    )))),
                },
            };
            responses.push(encode_response(&response).map_err(|error| {
                storage_error(ErrorSubject::Apply(entry.log_id), ErrorVerb::Write, error)
            })?);
        }
        self.persist_state(&state)?;
        *current = state;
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
        let mut state: PersistentState =
            bincode::deserialize(snapshot.get_ref()).map_err(|error| {
                storage_error(
                    ErrorSubject::Snapshot(Some(meta.signature())),
                    ErrorVerb::Read,
                    error,
                )
            })?;
        state.last_applied_log = meta.last_log_id;
        state.last_membership = meta.last_membership.clone();
        self.persist_state(&state)?;
        let stored = StoredSnapshot {
            meta: meta.clone(),
            data: snapshot.into_inner(),
        };
        self.persist_snapshot(&stored)?;
        *self.state.write().await = state;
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
    use crate::protocol::tests::record;

    #[test]
    fn region_bootstrap_preserves_commands_and_receipts() {
        let mut first = record(0, 1, 1);
        first.assign_request_identity().unwrap();
        let identity = first.identity.clone();
        let bytes = RaftCommandV1::CommitWal(Box::new(first.clone()))
            .encode()
            .unwrap();
        let state = RegionState::bootstrap(identity, std::slice::from_ref(&bytes)).unwrap();
        assert_eq!(state.shard.commit_lsn, 1);
        assert_eq!(state.records.get(&1), Some(&bytes));
        assert!(state.receipts.contains_key(&first.request_id));
    }
}
