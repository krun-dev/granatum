use crate::keeper::{ClusterMap, KeeperNode, RegionRoute, RpcError, MAX_REGION_READ_PAGES};
use crate::keeper_rpc::{
    request_identity, CommittedRegionRecord, KeeperMetrics, ReadPageEntry, ReadPageResult,
    RegionRecordsPage as RpcRegionRecordsPage, RegionView, RpcHandler, RpcRequest, RpcResponse,
    RpcServer, MAX_REGION_FETCH_BYTES, MAX_REGION_FETCH_RECORDS,
};
use crate::path_safety::reject_symlink_components;
use crate::protocol::{RaftCommandV1, WalIdentityV1};
use crate::raft_state::{
    decode_response, encode_request, GroupState, PersistentStateMachine, RaftAppRequest,
    RaftAppResponse, RegionCheckpoint, RegionPageLookup,
};
use crate::raft_store::{NodeId, RaftTypeConfig, RedbLogStore};
use openraft::error::{RPCError as RaftRpcError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::storage::RaftLogStorage;
use openraft::{BasicNode, Config, Raft, SnapshotPolicy};
use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::runtime::{Builder, Handle, Runtime};

const NODE_ID: NodeId = 1;
const LEADER_WAIT: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub enum KeeperInitialization {
    New,
    Existing,
    RestoredCheckpoint { checkpoint: Box<RegionCheckpoint> },
}

/// The peer transport is deliberately present even for the one-member deployment. OpenRaft
/// never calls it while the membership contains only node 1. Returning `Unreachable` instead of
/// pretending that a peer acknowledged a message keeps an accidental multi-member configuration
/// from violating quorum durability.
#[derive(Debug, Clone, Default)]
struct SingleNodeNetworkFactory;

#[derive(Debug, Clone)]
struct SingleNodeNetwork {
    target: NodeId,
}

impl RaftNetworkFactory<RaftTypeConfig> for SingleNodeNetworkFactory {
    type Network = SingleNodeNetwork;

    async fn new_client(&mut self, target: NodeId, _node: &BasicNode) -> Self::Network {
        SingleNodeNetwork { target }
    }
}

impl SingleNodeNetwork {
    fn unreachable<E>(&self) -> RaftRpcError<NodeId, BasicNode, RaftError<NodeId, E>>
    where
        E: std::error::Error,
    {
        let error = io::Error::new(
            io::ErrorKind::NotConnected,
            format!(
                "single-node Keeper has no peer transport for node {}",
                self.target
            ),
        );
        Unreachable::new(&error).into()
    }
}

impl RaftNetwork<RaftTypeConfig> for SingleNodeNetwork {
    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<RaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RaftRpcError<NodeId, BasicNode, RaftError<NodeId>>>
    {
        Err(self.unreachable())
    }

    async fn install_snapshot(
        &mut self,
        _rpc: InstallSnapshotRequest<RaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RaftRpcError<NodeId, BasicNode, RaftError<NodeId, openraft::error::InstallSnapshotError>>,
    > {
        Err(self.unreachable())
    }

    async fn vote(
        &mut self,
        _rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RaftRpcError<NodeId, BasicNode, RaftError<NodeId>>> {
        Err(self.unreachable())
    }
}

type AppRaft = Raft<RaftTypeConfig>;

struct KeeperService {
    handle: Handle,
    cluster_id: String,
    region_id: u64,
    meta_raft: AppRaft,
    region_raft: AppRaft,
    meta_state: PersistentStateMachine,
    region_state: PersistentStateMachine,
    region_log: RedbLogStore,
    client_writes: AtomicU64,
    rpc_requests: AtomicU64,
    fetch_rpc_requests: AtomicU64,
    page_read_requests: AtomicU64,
}

impl fmt::Debug for KeeperService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeeperService")
            .field("cluster_id", &self.cluster_id)
            .field("region_id", &self.region_id)
            .finish_non_exhaustive()
    }
}

impl KeeperService {
    fn check_region(&self, region_id: u64) -> Result<(), RpcError> {
        if region_id != self.region_id {
            return Err(RpcError::Rejected(format!(
                "unknown Region {region_id}; this Keeper hosts {}",
                self.region_id
            )));
        }
        Ok(())
    }

    async fn linearizable_meta(&self) -> Result<(), RpcError> {
        self.meta_raft
            .ensure_linearizable()
            .await
            .map(|_| ())
            .map_err(map_read_error)
    }

    async fn linearizable_region(&self) -> Result<(), RpcError> {
        self.region_raft
            .ensure_linearizable()
            .await
            .map(|_| ())
            .map_err(map_read_error)
    }

    async fn write_region(&self, request: RaftAppRequest) -> Result<RaftAppResponse, RpcError> {
        let bytes = encode_request(&request).map_err(RpcError::Protocol)?;
        let response = self
            .region_raft
            .client_write(bytes)
            .await
            .map_err(map_write_error)?;
        self.client_writes.fetch_add(1, Ordering::Relaxed);
        decode_response(&response.data).map_err(RpcError::Protocol)
    }

    async fn dispatch(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        match request {
            RpcRequest::GetClusterMap { cluster_id } => {
                if cluster_id != self.cluster_id {
                    return Err(RpcError::Protocol(format!(
                        "cluster id mismatch: expected {}, got {cluster_id}",
                        self.cluster_id
                    )));
                }
                self.linearizable_meta().await?;
                let map = self
                    .meta_state
                    .cluster_map()
                    .await
                    .map_err(RpcError::Protocol)?
                    .ok_or_else(|| RpcError::Unavailable("ClusterMap is not initialized".into()))?;
                Ok(RpcResponse::ClusterMap(map))
            }
            RpcRequest::AppendCommit { identity, request } => {
                self.check_region(request.region_id)?;
                if request_identity(&request)? != identity {
                    return Err(RpcError::Protocol(
                        "AppendCommit stream identity disagrees with its command".to_string(),
                    ));
                }
                match self
                    .write_region(RaftAppRequest::Commit { request })
                    .await?
                {
                    RaftAppResponse::Commit(result) => result.map(RpcResponse::CommitReceipt),
                    response => Err(unexpected_raft_response("Commit", response)),
                }
            }
            RpcRequest::GetCommitStatus { identity, request } => {
                self.check_region(request.region_id)?;
                if request_identity(&request)? != identity {
                    return Err(RpcError::Protocol(
                        "GetCommitStatus stream identity disagrees with its command".to_string(),
                    ));
                }
                self.linearizable_region().await?;
                let term = self.region_raft.metrics().borrow().current_term;
                let status = self.region_state.commit_status(&request, term).await?;
                Ok(RpcResponse::CommitStatus(status))
            }
            RpcRequest::FetchRegionRecords {
                identity,
                after_lsn,
                max_records,
                max_bytes,
            } => {
                self.check_region(identity.storage_shard_id)?;
                if max_records == 0
                    || max_records > MAX_REGION_FETCH_RECORDS
                    || max_bytes == 0
                    || max_bytes > MAX_REGION_FETCH_BYTES
                {
                    return Err(RpcError::Protocol(format!(
                        "Region fetch limits exceed server bounds ({MAX_REGION_FETCH_RECORDS} records, {MAX_REGION_FETCH_BYTES} bytes)"
                    )));
                }
                self.linearizable_region().await?;
                self.fetch_rpc_requests.fetch_add(1, Ordering::Relaxed);
                let page = self
                    .region_state
                    .records_page(
                        &identity,
                        after_lsn,
                        max_records as usize,
                        max_bytes as usize,
                    )
                    .await?;
                let mut records = Vec::with_capacity(page.commands.len());
                for command in page.commands {
                    let decoded = RaftCommandV1::decode(&command).map_err(RpcError::Protocol)?;
                    let RaftCommandV1::CommitWal(record) = decoded;
                    records.push(CommittedRegionRecord {
                        identity: record.identity.clone(),
                        commit_lsn: record.commit_lsn,
                        request_id: record.request_id,
                        request_digest: record.request_digest,
                        command,
                    });
                }
                Ok(RpcResponse::RegionRecords(RpcRegionRecordsPage {
                    records,
                    next_lsn: page.next_lsn,
                    has_more: page.has_more,
                    compacted_lsn: page.compacted_lsn,
                }))
            }
            RpcRequest::ReadPage {
                identity,
                page_no,
                base_lsn,
                at_lsn,
            } => {
                self.check_region(identity.storage_shard_id)?;
                self.linearizable_region().await?;
                self.page_read_requests.fetch_add(1, Ordering::Relaxed);
                let result = self
                    .region_state
                    .read_page(&identity, page_no, base_lsn, at_lsn)
                    .await?;
                Ok(RpcResponse::Page(match result {
                    RegionPageLookup::Found { page, source_lsn } => {
                        ReadPageResult::Found { page, source_lsn }
                    }
                    RegionPageLookup::PageAbsent => ReadPageResult::PageAbsent,
                    RegionPageLookup::NotInTail => ReadPageResult::NotInTail,
                }))
            }
            RpcRequest::ReadPages {
                identity,
                page_nos,
                base_lsn,
                at_lsn,
            } => {
                self.check_region(identity.storage_shard_id)?;
                if page_nos.is_empty() || page_nos.len() > MAX_REGION_READ_PAGES {
                    return Err(RpcError::Protocol(format!(
                        "ReadPages requires 1 to {MAX_REGION_READ_PAGES} pages"
                    )));
                }
                self.linearizable_region().await?;
                self.page_read_requests.fetch_add(1, Ordering::Relaxed);
                let results = self
                    .region_state
                    .read_pages(&identity, &page_nos, base_lsn, at_lsn)
                    .await?;
                Ok(RpcResponse::Pages(
                    page_nos
                        .into_iter()
                        .zip(results)
                        .map(|(page_no, result)| ReadPageEntry {
                            page_no,
                            result: match result {
                                RegionPageLookup::Found { page, source_lsn } => {
                                    ReadPageResult::Found { page, source_lsn }
                                }
                                RegionPageLookup::PageAbsent => ReadPageResult::PageAbsent,
                                RegionPageLookup::NotInTail => ReadPageResult::NotInTail,
                            },
                        })
                        .collect(),
                ))
            }
            RpcRequest::RegionView { identity } => {
                self.check_region(identity.storage_shard_id)?;
                self.linearizable_region().await?;
                let state = self.region_state.region_view(&identity).await?;
                let metrics = self.region_raft.metrics().borrow().clone();
                Ok(RpcResponse::RegionView(Box::new(RegionView {
                    identity: state.identity.clone(),
                    leader_id: metrics.current_leader.unwrap_or(NODE_ID),
                    term: metrics.current_term.max(1),
                    base_lsn: state.base_lsn,
                    base_manifest_digest: state.base_manifest_digest,
                    archived_lsn: state.archived_lsn,
                    commit_lsn: state.commit_lsn,
                    writer_epoch: state.writer_epoch,
                    wal_generation: state.wal_generation,
                    generation_start_lsn: state.generation_start_lsn,
                    wal_session_command_bytes: state.wal_session_command_bytes,
                    generation_command_bytes: state.generation_command_bytes,
                    frozen_generation: state.frozen_generation,
                    page_size: state.page_size,
                    logical_page_count: state.logical_page_count,
                    commit_digest: state.commit_digest,
                    catalog: state.catalog,
                })))
            }
            RpcRequest::FreezeGeneration {
                identity,
                expected_head_lsn,
                expected_head_commit_digest,
                new_generation,
            } => {
                self.check_region(identity.storage_shard_id)?;
                match self
                    .write_region(RaftAppRequest::FreezeGeneration {
                        identity: identity.clone(),
                        expected_head_lsn,
                        expected_head_commit_digest,
                        new_generation,
                    })
                    .await?
                {
                    RaftAppResponse::GenerationFrozen(result) => {
                        result.map(|frozen| RpcResponse::GenerationFrozen {
                            identity: identity.clone(),
                            frozen,
                        })
                    }
                    response => Err(unexpected_raft_response("FreezeGeneration", response)),
                }
            }
            RpcRequest::RotateWalSession {
                identity,
                expected_head_lsn,
                expected_head_commit_digest,
            } => {
                self.check_region(identity.storage_shard_id)?;
                match self
                    .write_region(RaftAppRequest::RotateWalSession {
                        identity: identity.clone(),
                        expected_head_lsn,
                        expected_head_commit_digest,
                    })
                    .await?
                {
                    RaftAppResponse::WalSessionRotated(result) => {
                        result.map(|session_start_lsn| RpcResponse::WalSessionRotated {
                            identity: identity.clone(),
                            session_start_lsn,
                        })
                    }
                    response => Err(unexpected_raft_response("RotateWalSession", response)),
                }
            }
            RpcRequest::DecideCheckpoint {
                identity,
                decision_id,
                catalog_commit_bytes,
                revision,
                head_lsn,
                head_commit_digest,
                manifest_digest,
            } => {
                self.check_region(identity.storage_shard_id)?;
                match self
                    .write_region(RaftAppRequest::DecideCheckpoint {
                        identity: identity.clone(),
                        decision_id,
                        catalog_commit_bytes,
                        revision,
                        head_lsn,
                        head_commit_digest,
                        manifest_digest,
                    })
                    .await?
                {
                    RaftAppResponse::Decision(result) => {
                        result.map(|decided_id| RpcResponse::CheckpointDecided {
                            identity: identity.clone(),
                            decision_id: decided_id,
                        })
                    }
                    response => Err(unexpected_raft_response("DecideCheckpoint", response)),
                }
            }
            RpcRequest::ConfirmPublished {
                identity,
                decision_id,
            } => {
                self.check_region(identity.storage_shard_id)?;
                match self
                    .write_region(RaftAppRequest::ConfirmPublished {
                        identity: identity.clone(),
                        decision_id,
                    })
                    .await?
                {
                    RaftAppResponse::Published(result) => {
                        result.map(|confirmed_id| RpcResponse::CheckpointConfirmed {
                            identity: identity.clone(),
                            decision_id: confirmed_id,
                        })
                    }
                    response => Err(unexpected_raft_response("ConfirmPublished", response)),
                }
            }
            RpcRequest::InitializeBase {
                identity,
                decision_id,
                catalog_commit_bytes,
                manifest_digest,
                page_size,
                logical_page_count,
            } => {
                self.check_region(identity.storage_shard_id)?;
                if page_size != 4096
                    || logical_page_count != 1
                    || decision_id == [0; 32]
                    || manifest_digest == [0; 32]
                {
                    return Err(RpcError::Protocol(
                        "canonical EmptyBase must be one 4096-byte SQLite page".to_string(),
                    ));
                }
                match self
                    .write_region(RaftAppRequest::InitializeBase {
                        identity: identity.clone(),
                        decision_id,
                        catalog_commit_bytes,
                        manifest_digest,
                        page_size,
                        logical_page_count,
                    })
                    .await?
                {
                    RaftAppResponse::Base(result) => {
                        result.map(|manifest_digest| RpcResponse::BaseInitialized {
                            identity: identity.clone(),
                            decision_id,
                            manifest_digest,
                        })
                    }
                    response => Err(unexpected_raft_response("InitializeBase", response)),
                }
            }
            RpcRequest::Metrics { identity } => {
                self.check_region(identity.storage_shard_id)?;
                let region = self.region_raft.metrics().borrow().clone();
                let meta_applied = self.meta_state.last_applied_index().await;
                let mut log = self.region_log.clone();
                let committed = log
                    .read_committed()
                    .await
                    .map_err(|error| RpcError::Unavailable(format!("read Raft commit: {error}")))?;
                let storage = self.region_state.storage_stats(&identity).await?;
                Ok(RpcResponse::Metrics(KeeperMetrics {
                    identity,
                    node_id: NODE_ID,
                    current_leader: region.current_leader,
                    term: region.current_term,
                    last_log_index: region.last_log_index,
                    committed_index: committed.map(|log_id| log_id.index),
                    applied_index: region.last_applied.map(|log_id| log_id.index),
                    meta_applied_index: (meta_applied != 0).then_some(meta_applied),
                    client_writes: self.client_writes.load(Ordering::Relaxed),
                    rpc_requests: self.rpc_requests.load(Ordering::Relaxed),
                    fetch_rpc_requests: self.fetch_rpc_requests.load(Ordering::Relaxed),
                    page_read_requests: self.page_read_requests.load(Ordering::Relaxed),
                    compacted_lsn: storage.compacted_lsn,
                    retained_records: storage.retained_records,
                    retained_bytes: storage.retained_bytes,
                    oldest_retained_lsn: storage.oldest_lsn,
                    embedded_transport: false,
                }))
            }
        }
    }
}

impl RpcHandler for KeeperService {
    fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        self.rpc_requests.fetch_add(1, Ordering::Relaxed);
        self.handle.block_on(self.dispatch(request))
    }
}

fn unexpected_raft_response(expected: &str, response: RaftAppResponse) -> RpcError {
    RpcError::Protocol(format!(
        "expected {expected} Raft state-machine response, got {response:?}"
    ))
}

fn map_read_error<E>(error: openraft::error::RaftError<NodeId, E>) -> RpcError
where
    E: fmt::Debug + openraft::TryAsRef<openraft::error::ForwardToLeader<NodeId, BasicNode>>,
{
    if let Some(forward) = error.forward_to_leader() {
        return RpcError::NotLeader {
            leader_hint: forward.leader_id,
            term: 0,
        };
    }
    RpcError::Unavailable(format!("Raft linearizable read failed: {error:?}"))
}

fn map_write_error<E>(error: openraft::error::RaftError<NodeId, E>) -> RpcError
where
    E: fmt::Debug + openraft::TryAsRef<openraft::error::ForwardToLeader<NodeId, BasicNode>>,
{
    if let Some(forward) = error.forward_to_leader() {
        return RpcError::NotLeader {
            leader_hint: forward.leader_id,
            term: 0,
        };
    }
    // Once client_write has been submitted, a fatal/channel error cannot prove that it did not
    // commit. The caller must resolve the request id before retrying.
    RpcError::OutcomeUnknown(format!("Region Raft client_write failed: {error:?}"))
}

pub struct KeeperHost {
    endpoint: String,
    server: Option<RpcServer>,
    service: Arc<KeeperService>,
    runtime: Option<Runtime>,
}

impl fmt::Debug for KeeperHost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeeperHost")
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

fn ensure_keeper_directory(path: &Path, label: &str) -> Result<(), String> {
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(format!("create {label} directory: {error}")),
    }
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| format!("inspect {label} directory {}: {error}", path.display()))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(format!("{label} path must be a real directory"));
    }
    Ok(())
}

fn inspect_keeper_store_file(path: &Path, label: &str) -> Result<bool, String> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                return Err(format!(
                    "{label} path {} must be absent or a regular file",
                    path.display()
                ));
            }
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("inspect {label} path {}: {error}", path.display())),
    }
}

fn prepare_keeper_paths(root: &Path, region_id: u64) -> Result<(PathBuf, PathBuf), String> {
    reject_symlink_components(root, "Keeper root", true)?;
    ensure_keeper_directory(root, "Keeper root")?;
    reject_symlink_components(root, "Keeper root", false)?;
    let keeper = root.join("keeper");
    ensure_keeper_directory(&keeper, "Keeper")?;
    let meta = keeper.join("meta");
    ensure_keeper_directory(&meta, "Keeper Meta")?;
    let regions = keeper.join("regions");
    ensure_keeper_directory(&regions, "Keeper Regions")?;
    let region = regions.join(region_id.to_string());
    ensure_keeper_directory(&region, "Keeper Region")?;
    Ok((meta.join("raft.redb"), region.join("raft.redb")))
}

impl KeeperHost {
    pub(crate) fn journal_local_bytes(&self) -> Result<u64, String> {
        self.service.region_state.journal_local_bytes()
    }
    pub(crate) fn journal_state(&self) -> Result<crate::journal::JournalState, String> {
        self.runtime
            .as_ref()
            .ok_or("Keeper is stopping")?
            .block_on(async {
                self.service
                    .linearizable_region()
                    .await
                    .map_err(|error| error.to_string())?;
                self.service.region_state.journal_state().await
            })
    }
    /// Test recovery into an isolated, fresh Raft group; production cutover needs Controller fencing.
    #[cfg(test)]
    pub(crate) fn replay_journal_event(
        &self,
        event: crate::journal::RegionEvent,
    ) -> Result<(), String> {
        use crate::journal::EventPayload;
        let request = match event.payload {
            EventPayload::StreamCreated {
                identity,
                manifest_digest,
            } => {
                let base = crate::snapshot::canonical_empty_base_metadata(
                    &identity,
                    &crate::store::empty_sqlite_page(),
                )?;
                if base.manifest_digest != manifest_digest {
                    return Err("replayed EmptyBase does not match canonical stream base".into());
                }
                RaftAppRequest::InitializeBase {
                    identity,
                    decision_id: base.decision_id,
                    catalog_commit_bytes: base.catalog_commit_bytes,
                    manifest_digest,
                    page_size: 4096,
                    logical_page_count: 1,
                }
            }
            EventPayload::CommitWal { command } => {
                let record = crate::protocol::WalTxnRecordV1::decode(&command)?;
                let bytes = RaftCommandV1::CommitWal(Box::new(record.clone())).encode()?;
                let request = crate::keeper::AppendCommitRequest::new(
                    record.identity.storage_shard_id,
                    record.identity.placement_epoch,
                    record.writer_epoch,
                    record.previous_lsn,
                    record.commit_lsn,
                    record.request_id,
                    record.request_digest,
                    bytes,
                )?;
                RaftAppRequest::Commit { request }
            }
            EventPayload::WalSessionRotated {
                identity,
                head_lsn,
                head_digest,
            } => RaftAppRequest::RotateWalSession {
                identity,
                expected_head_lsn: head_lsn,
                expected_head_commit_digest: head_digest,
            },
        };
        let result = self
            .runtime
            .as_ref()
            .ok_or("Keeper is stopping")?
            .block_on(self.service.write_region(request))
            .map_err(|error| error.to_string())?;
        match result {
            RaftAppResponse::Base(Ok(_))
            | RaftAppResponse::Commit(Ok(_))
            | RaftAppResponse::WalSessionRotated(Ok(_)) => Ok(()),
            response => Err(format!("journal recovery apply failed: {response:?}")),
        }
    }

    /// One bounded leader archive batch. SQL commits do not call or wait on this method.
    pub(crate) fn archive_journal(
        &self,
        namespace: crate::journal::Namespace,
        store: &dyn crate::journal::JournalObjectStore,
    ) -> Result<Option<crate::journal::ArchiveResult>, String> {
        use crate::journal::{self, ArchiveCommit, ArchiveResult};
        if namespace.cluster_id != self.service.cluster_id
            || namespace.region_id != self.service.region_id
        {
            return Err("archive namespace does not belong to this Keeper".into());
        }
        self.service.region_state.resume_journal_pruning()?;
        let runtime = self.runtime.as_ref().ok_or("Keeper is stopping")?;
        let batch = runtime
            .block_on(async {
                self.service.linearizable_region().await?;
                self.service.region_state.journal_batch().await
            })
            .map_err(|error| error.to_string())?;
        let commit_bytes = if let Some(pending) = batch.state.pending {
            let commit = ArchiveCommit::decode(&pending.bytes)?;
            if commit.namespace != namespace {
                return Err("pending archive namespace mismatch".into());
            }
            let segment = store
                .read_optional(&commit.segment.key, journal::MAX_SEGMENT_BYTES)?
                .ok_or("pending archive Segment is missing")?;
            journal::decode_segment(&segment, &commit)?;
            pending.bytes
        } else {
            if batch.events.is_empty() {
                return Ok(None);
            }
            let first_seq = batch
                .state
                .archived_seq
                .checked_add(1)
                .ok_or("archive sequence overflow")?;
            let last_seq = first_seq
                .checked_add(batch.events.len() as u64 - 1)
                .ok_or("archive sequence overflow")?;
            let (event_range_digest, last_event_digest, watermarks) =
                journal::summarize(&batch.events, first_seq, batch.state.archived_event_digest)?;
            let segment =
                journal::build_segment(&namespace, batch.state.segment_digest, &batch.events)?;
            let segment_digest = journal::digest(&segment);
            let commit = ArchiveCommit {
                namespace: namespace.clone(),
                revision: batch
                    .state
                    .archive_revision
                    .checked_add(1)
                    .ok_or("archive revision overflow")?,
                previous_commit_digest: batch.state.archive_commit_digest,
                previous_segment_digest: batch.state.segment_digest,
                first_seq,
                last_seq,
                first_previous_event_digest: batch.state.archived_event_digest,
                last_event_digest,
                event_range_digest,
                stream_summary_digest: journal::summary_digest(&watermarks),
                segment: journal::ObjectRef {
                    key: namespace.segment_key(first_seq, last_seq, segment_digest)?,
                    size: segment.len() as u64,
                    digest: segment_digest,
                },
            };
            let bytes = commit.encode()?;
            journal::decode_segment(&segment, &commit)?;
            store.put_immutable(&commit.segment.key, &segment)?;
            crate::failpoint::crash("journal-after-segment");
            let response = runtime
                .block_on(self.service.write_region(RaftAppRequest::DecideArchive {
                    commit_bytes: bytes.clone(),
                }))
                .map_err(|error| error.to_string())?;
            match response {
                RaftAppResponse::ArchiveDecision(Ok(hash)) if hash == journal::digest(&bytes) => {}
                RaftAppResponse::ArchiveDecision(Err(error)) => return Err(error.to_string()),
                _ => return Err("unexpected Region archive decision response".into()),
            }
            crate::failpoint::crash("journal-after-decide");
            bytes
        };
        let commit = ArchiveCommit::decode(&commit_bytes)?;
        let key = namespace.commit_key(commit.revision)?;
        store.put_immutable(&key, &commit_bytes)?;
        if store
            .read_optional(&key, journal::MAX_COMMIT_BYTES)?
            .as_deref()
            != Some(commit_bytes.as_slice())
        {
            return Err("published ArchiveCommit bytes disagree with Raft decision".into());
        }
        crate::failpoint::crash("journal-after-commit");
        let hash = journal::digest(&commit_bytes);
        let response = runtime
            .block_on(
                self.service
                    .write_region(RaftAppRequest::ConfirmArchiveCommit {
                        decision_digest: hash,
                    }),
            )
            .map_err(|error| error.to_string())?;
        match response {
            RaftAppResponse::ArchiveConfirmed(Ok(confirmed)) if confirmed == hash => {}
            RaftAppResponse::ArchiveConfirmed(Err(error)) => return Err(error.to_string()),
            _ => return Err("unexpected Region archive confirmation response".into()),
        }
        if crate::failpoint::active("journal-after-local-prune-batch") {
            // Keep the test process alive until the owned asynchronous worker reaches the crash boundary.
            let until = Instant::now() + Duration::from_secs(10);
            while Instant::now() < until {
                std::thread::sleep(Duration::from_millis(1));
            }
            return Err("local journal prune crash boundary was not reached".into());
        }
        crate::failpoint::crash("journal-after-confirm");
        Ok(Some(ArchiveResult {
            revision: commit.revision,
            archived_region_seq: commit.last_seq,
            commit_digest: hash,
            segment: commit.segment,
        }))
    }

    pub fn start(
        root: &Path,
        cluster_id: String,
        identity: WalIdentityV1,
        initialization: KeeperInitialization,
    ) -> Result<Self, String> {
        identity.validate()?;
        let region_id = identity.storage_shard_id;
        let (meta_path, region_path) = prepare_keeper_paths(root, region_id)?;
        let meta_exists = inspect_keeper_store_file(&meta_path, "Meta Raft store")?;
        let region_exists = inspect_keeper_store_file(&region_path, "Region Raft store")?;
        match &initialization {
            KeeperInitialization::New | KeeperInitialization::RestoredCheckpoint { .. }
                if meta_exists || region_exists =>
            {
                return Err(
                    "new or restored Keeper initialization requires absent Raft stores".to_string(),
                );
            }
            KeeperInitialization::Existing if !meta_exists || !region_exists => {
                return Err(format!(
                    "existing Keeper initialization requires both Meta and Region Raft stores (meta={meta_exists}, region={region_exists})"
                ));
            }
            _ => {}
        }
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("granatum-raft")
            .enable_all()
            .build()
            .map_err(|error| format!("create Keeper Tokio runtime: {error}"))?;

        let meta_log = RedbLogStore::open(&meta_path)?;
        let region_log = RedbLogStore::open(&region_path)?;
        let (meta_state, region_state) = match initialization {
            KeeperInitialization::New => (
                PersistentStateMachine::create(meta_log.database(), NODE_ID, GroupState::meta())?,
                PersistentStateMachine::create(
                    region_log.database(),
                    NODE_ID,
                    GroupState::region(identity.clone(), &[])?,
                )?,
            ),
            KeeperInitialization::Existing => (
                PersistentStateMachine::open_existing(meta_log.database(), NODE_ID)?,
                PersistentStateMachine::open_existing(region_log.database(), NODE_ID)?,
            ),
            KeeperInitialization::RestoredCheckpoint { checkpoint } => {
                if checkpoint.identity != identity {
                    return Err("restored Region checkpoint identity mismatch".to_string());
                }
                (
                    PersistentStateMachine::create(
                        meta_log.database(),
                        NODE_ID,
                        GroupState::meta(),
                    )?,
                    PersistentStateMachine::create(
                        region_log.database(),
                        NODE_ID,
                        GroupState::region_from_checkpoint(*checkpoint)?,
                    )?,
                )
            }
        };

        let (meta_raft, region_raft) = runtime.block_on(async {
            let meta = start_group("granatum-meta", meta_log.clone(), meta_state.clone()).await?;
            let region = start_group(
                &format!("granatum-region-{region_id}"),
                region_log.clone(),
                region_state.clone(),
            )
            .await?;
            Ok::<_, String>((meta, region))
        })?;

        let service = Arc::new(KeeperService {
            handle: runtime.handle().clone(),
            cluster_id: cluster_id.clone(),
            region_id,
            meta_raft,
            region_raft,
            meta_state,
            region_state,
            region_log,
            client_writes: AtomicU64::new(0),
            rpc_requests: AtomicU64::new(0),
            fetch_rpc_requests: AtomicU64::new(0),
            page_read_requests: AtomicU64::new(0),
        });
        let server = RpcServer::start(service.clone())?;
        let endpoint = server.endpoint().to_string();

        runtime.block_on(async {
            install_cluster_map(
                &service.meta_raft,
                &service.meta_state,
                cluster_id,
                endpoint.clone(),
                region_id,
            )
            .await
        })?;

        Ok(Self {
            endpoint,
            server: Some(server),
            service,
            runtime: Some(runtime),
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

impl Drop for KeeperHost {
    fn drop(&mut self) {
        // Stop accepting synchronous RPCs before shutting down the async Raft workers.
        self.server.take();
        if let Some(runtime) = self.runtime.take() {
            let meta = self.service.meta_raft.clone();
            let region = self.service.region_raft.clone();
            runtime.block_on(async {
                let _ = region.shutdown().await;
                let _ = meta.shutdown().await;
            });
            runtime.shutdown_timeout(Duration::from_secs(2));
        }
    }
}

async fn start_group(
    cluster_name: &str,
    log: RedbLogStore,
    state: PersistentStateMachine,
) -> Result<AppRaft, String> {
    let snapshot_logs = std::env::var("GRANATUM_RAFT_SNAPSHOT_LOGS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(1024);
    let config = Config {
        cluster_name: cluster_name.to_string(),
        snapshot_policy: SnapshotPolicy::LogsSinceLast(snapshot_logs),
        max_in_snapshot_log_to_keep: 64,
        ..Config::default()
    };
    let config = Arc::new(
        config
            .validate()
            .map_err(|error| format!("validate {cluster_name} Raft config: {error}"))?,
    );
    let raft = Raft::new(NODE_ID, config, SingleNodeNetworkFactory, log, state)
        .await
        .map_err(|error| format!("start {cluster_name} Raft: {error}"))?;
    if !raft
        .is_initialized()
        .await
        .map_err(|error| format!("inspect {cluster_name} Raft: {error}"))?
    {
        raft.initialize(BTreeMap::from([(NODE_ID, BasicNode::new("single-node"))]))
            .await
            .map_err(|error| format!("initialize {cluster_name} Raft: {error}"))?;
    }
    wait_for_leader(&raft, cluster_name).await?;
    Ok(raft)
}

async fn wait_for_leader(raft: &AppRaft, cluster_name: &str) -> Result<(), String> {
    let deadline = Instant::now() + LEADER_WAIT;
    loop {
        let metrics = raft.metrics().borrow().clone();
        if metrics.current_leader == Some(NODE_ID) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "{cluster_name} did not elect the single node within {LEADER_WAIT:?}: {metrics}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn install_cluster_map(
    raft: &AppRaft,
    state: &PersistentStateMachine,
    cluster_id: String,
    endpoint: String,
    region_id: u64,
) -> Result<(), String> {
    raft.ensure_linearizable()
        .await
        .map_err(|error| format!("read Meta Group before ClusterMap update: {error}"))?;
    let current = state.cluster_map().await?;
    let same = current.as_ref().is_some_and(|map| {
        map.cluster_id == cluster_id
            && map.keepers
                == vec![KeeperNode {
                    node_id: NODE_ID,
                    endpoint: endpoint.clone(),
                }]
            && map.regions.len() == 1
            && map.regions[0].region_id == region_id
            && map.regions[0].members == vec![NODE_ID]
            && map.regions[0].leader_hint == Some(NODE_ID)
    });
    if same {
        return Ok(());
    }
    let route_epoch = current
        .as_ref()
        .and_then(|map| {
            map.regions
                .iter()
                .find(|route| route.region_id == region_id)
        })
        .map(|route| {
            route
                .route_epoch
                .checked_add(1)
                .ok_or_else(|| "Region route epoch overflow".to_string())
        })
        .transpose()?
        .unwrap_or(1);
    let map = ClusterMap {
        format_version: 1,
        cluster_id,
        meta_revision: current
            .as_ref()
            .map(|map| map.meta_revision.saturating_add(1))
            .unwrap_or(1),
        keepers: vec![KeeperNode {
            node_id: NODE_ID,
            endpoint,
        }],
        regions: vec![RegionRoute {
            region_id,
            members: vec![NODE_ID],
            leader_hint: Some(NODE_ID),
            route_epoch,
        }],
    };
    map.validate()?;
    let response = raft
        .client_write(encode_request(&RaftAppRequest::SetClusterMap { map })?)
        .await
        .map_err(|error| format!("write ClusterMap through Meta Raft: {error}"))?;
    match decode_response(&response.data)? {
        RaftAppResponse::MetaRevision(Ok(_)) => Ok(()),
        RaftAppResponse::MetaRevision(Err(error)) => Err(error.to_string()),
        response => Err(format!(
            "unexpected Meta Raft state-machine response: {response:?}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keeper::{AppendCommitRequest, CommitStatus, KeeperTransport};
    use crate::keeper_rpc::{InitializeBaseParams, RpcClient, TcpKeeperTransport};
    use crate::protocol::{
        catalog_commit_object_key, manifest_object_key, CatalogCommitV1, CATALOG_FORMAT_VERSION,
    };
    use sha2::{Digest, Sha256};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_PATH: AtomicU64 = AtomicU64::new(1);

    fn test_root() -> std::path::PathBuf {
        let sequence = NEXT_PATH.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "granatum-keeper-node-{}-{sequence}",
            std::process::id()
        ))
    }

    fn identity() -> WalIdentityV1 {
        WalIdentityV1 {
            tenant_id: "tenant-raft".into(),
            db_id: "db-raft".into(),
            timeline_id: "main".into(),
            storage_shard_id: 41,
            shard_incarnation: 1,
            placement_epoch: 3,
        }
    }

    fn catalog_commit(
        identity: &WalIdentityV1,
        revision: u64,
        previous: Option<[u8; 32]>,
        manifest: [u8; 32],
        lsn: u64,
        digest: [u8; 32],
    ) -> ([u8; 32], Vec<u8>) {
        let value = CatalogCommitV1 {
            format_version: CATALOG_FORMAT_VERSION,
            revision,
            previous_revision: previous.map(|_| revision - 1),
            previous_commit_key: previous
                .map(|_| catalog_commit_object_key(identity, revision - 1)),
            previous_commit_sha256: previous.map(hex::encode),
            manifest_key: manifest_object_key(identity, manifest),
            manifest_sha256: hex::encode(manifest),
            archived_lsn: lsn,
            archived_commit_digest: hex::encode(digest),
        };
        let bytes = serde_json::to_vec(&value).unwrap();
        (Sha256::digest(&bytes).into(), bytes)
    }

    fn commit_request(
        identity: &WalIdentityV1,
        previous_lsn: u64,
        generation: u64,
        start_frame: u32,
    ) -> AppendCommitRequest {
        let mut record = crate::protocol::tests::record_with_page_size(
            previous_lsn,
            generation,
            start_frame,
            4096,
        );
        record.identity = identity.clone();
        record.assign_request_identity().unwrap();
        let command = RaftCommandV1::CommitWal(Box::new(record.clone()))
            .encode()
            .unwrap();
        AppendCommitRequest::new(
            identity.storage_shard_id,
            identity.placement_epoch,
            record.writer_epoch,
            record.previous_lsn,
            record.commit_lsn,
            record.request_id,
            record.request_digest,
            command,
        )
        .unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn keeper_paths_reject_nested_directory_and_store_symlinks() {
        use std::os::unix::fs::symlink;

        let root = test_root();
        let external = test_root();
        fs::create_dir(&root).unwrap();
        fs::create_dir(&external).unwrap();
        fs::write(external.join("sentinel"), b"keep").unwrap();

        symlink(&external, root.join("keeper")).unwrap();
        assert!(prepare_keeper_paths(&root, 41).is_err());
        assert_eq!(fs::read(external.join("sentinel")).unwrap(), b"keep");
        fs::remove_file(root.join("keeper")).unwrap();

        let (meta_path, region_path) = prepare_keeper_paths(&root, 41).unwrap();
        symlink(external.join("sentinel"), &meta_path).unwrap();
        assert!(inspect_keeper_store_file(&meta_path, "Meta Raft store").is_err());
        assert!(!inspect_keeper_store_file(&region_path, "Region Raft store").unwrap());
        fs::remove_file(meta_path).unwrap();

        fs::remove_dir(root.join("keeper/regions/41")).unwrap();
        symlink(&external, root.join("keeper/regions/41")).unwrap();
        assert!(prepare_keeper_paths(&root, 41).is_err());
        assert_eq!(fs::read(external.join("sentinel")).unwrap(), b"keep");

        let ancestor_link = test_root();
        symlink(&external, &ancestor_link).unwrap();
        assert!(prepare_keeper_paths(&ancestor_link.join("node"), 41).is_err());
        assert!(!external.join("node").exists());
        fs::remove_file(ancestor_link).unwrap();

        fs::remove_dir_all(root).unwrap();
        fs::remove_dir_all(external).unwrap();
    }

    #[test]
    fn tcp_request_traverses_meta_and_region_raft_and_survives_restart() {
        let root = test_root();
        let identity = identity();
        let request = commit_request(&identity, 0, 1, 1);
        let active_request = commit_request(&identity, 1, 2, 1);
        let active_request_after_decision = commit_request(&identity, 2, 2, 2);
        let mut second_identity = identity.clone();
        second_identity.db_id = "db-raft-second".into();
        second_identity.timeline_id = "branch-second".into();
        let second_request = commit_request(&second_identity, 0, 1, 1);

        {
            let host = KeeperHost::start(
                &root,
                "keeper-node-test".into(),
                identity.clone(),
                KeeperInitialization::New,
            )
            .unwrap();
            let transport = TcpKeeperTransport::default();
            let map = transport
                .get_cluster_map(host.endpoint(), "keeper-node-test")
                .unwrap();
            assert_eq!(map.regions[0].region_id, identity.storage_shard_id);
            let client = RpcClient::default();
            let (base_decision, base_bytes) =
                catalog_commit(&identity, 1, None, [8; 32], 0, [0; 32]);
            client
                .initialize_base(
                    host.endpoint(),
                    &identity,
                    InitializeBaseParams {
                        decision_id: base_decision,
                        catalog_commit_bytes: base_bytes,
                        manifest_digest: [8; 32],
                        page_size: 4096,
                        logical_page_count: 1,
                    },
                )
                .unwrap();
            assert!(matches!(
                client.region_view(host.endpoint(), &second_identity),
                Err(RpcError::StreamNotFound)
            ));
            let (second_base_decision, second_base_bytes) =
                catalog_commit(&second_identity, 1, None, [0xb; 32], 0, [0; 32]);
            client
                .initialize_base(
                    host.endpoint(),
                    &second_identity,
                    InitializeBaseParams {
                        decision_id: second_base_decision,
                        catalog_commit_bytes: second_base_bytes,
                        manifest_digest: [0xb; 32],
                        page_size: 4096,
                        logical_page_count: 1,
                    },
                )
                .unwrap();
            let second_receipt = transport
                .append_commit(host.endpoint(), &second_request)
                .unwrap();
            assert_eq!(second_receipt.commit_lsn, 1);
            let receipt = transport.append_commit(host.endpoint(), &request).unwrap();
            assert_eq!(receipt.commit_lsn, 1);

            let view = client.region_view(host.endpoint(), &identity).unwrap();
            assert_eq!(view.commit_lsn, 1);
            assert_eq!(view.page_size, 4096);
            let records = client
                .fetch_region_records_page(host.endpoint(), &identity, 0)
                .unwrap()
                .records;
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].command, request.command);
            assert!(matches!(
                client
                    .read_page(host.endpoint(), &identity, 1, 0, 1)
                    .unwrap(),
                ReadPageResult::Found { source_lsn: 1, .. }
            ));
            let frozen = client
                .freeze_generation(
                    host.endpoint(),
                    &identity,
                    view.commit_lsn,
                    view.commit_digest,
                    2,
                )
                .unwrap();
            assert_eq!(frozen.wal_generation, 1);
            assert_eq!((frozen.start_lsn, frozen.end_lsn), (0, 1));
            assert_eq!(frozen.page_size, 4096);
            assert_eq!(frozen.logical_page_count, 1);

            let active_receipt = transport
                .append_commit(host.endpoint(), &active_request)
                .unwrap();
            assert_eq!(active_receipt.commit_lsn, 2);
            let frozen_view = client.region_view(host.endpoint(), &identity).unwrap();
            assert_eq!(frozen_view.commit_lsn, 2);
            assert_eq!(frozen_view.wal_generation, 2);
            assert_eq!(frozen_view.generation_start_lsn, 1);
            assert_eq!(frozen_view.frozen_generation, Some(frozen.clone()));
            let (decision_id, catalog_bytes) = catalog_commit(
                &identity,
                2,
                Some(base_decision),
                [9; 32],
                frozen.end_lsn,
                frozen.end_commit_digest,
            );
            client
                .decide_checkpoint(
                    host.endpoint(),
                    &identity,
                    decision_id,
                    catalog_bytes,
                    2,
                    frozen.end_lsn,
                    frozen.end_commit_digest,
                    [9; 32],
                )
                .unwrap();
            let active_receipt_after_decision = transport
                .append_commit(host.endpoint(), &active_request_after_decision)
                .unwrap();
            assert_eq!(active_receipt_after_decision.commit_lsn, 3);
            client
                .confirm_published(host.endpoint(), &identity, decision_id)
                .unwrap();
            let confirmed = client.region_view(host.endpoint(), &identity).unwrap();
            assert_eq!((confirmed.base_lsn, confirmed.archived_lsn), (1, 1));
            assert_eq!(confirmed.commit_lsn, 3);
            assert_eq!(confirmed.wal_generation, 2);
            assert_eq!(confirmed.generation_start_lsn, 1);
            assert!(confirmed.frozen_generation.is_none());
            assert_eq!(confirmed.catalog.sealed.decision_id, decision_id);
            assert!(confirmed.catalog.pending_decision.is_none());

            let active_records = client
                .fetch_region_records_page(host.endpoint(), &identity, 1)
                .unwrap()
                .records;
            assert_eq!(active_records.len(), 2);
            assert_eq!(active_records[0].command, active_request.command);
            assert_eq!(
                active_records[1].command,
                active_request_after_decision.command
            );

            let metrics = client.metrics(host.endpoint(), &identity).unwrap();
            assert_eq!(metrics.current_leader, Some(NODE_ID));
            assert!(!metrics.embedded_transport);
            assert!(metrics.meta_applied_index.is_some_and(|index| index > 0));
            assert!(metrics.applied_index.is_some_and(|index| index > 0));
            assert_eq!(metrics.committed_index, metrics.applied_index);
            assert_eq!(metrics.client_writes, 9);
            assert_eq!(metrics.fetch_rpc_requests, 2);
            assert_eq!(metrics.page_read_requests, 1);
            assert_eq!(metrics.retained_records, 2);
            assert!(metrics.rpc_requests >= 6);
            let second_metrics = client.metrics(host.endpoint(), &second_identity).unwrap();
            assert_eq!(second_metrics.retained_records, 1);
            assert_eq!(
                client
                    .region_view(host.endpoint(), &second_identity)
                    .unwrap()
                    .commit_lsn,
                1
            );
        }

        {
            let host = KeeperHost::start(
                &root,
                "keeper-node-test".into(),
                identity.clone(),
                KeeperInitialization::Existing,
            )
            .unwrap();
            let transport = TcpKeeperTransport::default();
            assert!(matches!(
                transport
                    .get_commit_status(host.endpoint(), &request)
                    .unwrap(),
                CommitStatus::Committed(receipt)
                    if receipt.request_id == request.request_id
            ));
            assert!(matches!(
                transport
                    .get_commit_status(host.endpoint(), &second_request)
                    .unwrap(),
                CommitStatus::Committed(receipt)
                    if receipt.request_id == second_request.request_id
            ));
            assert!(matches!(
                transport
                    .get_commit_status(host.endpoint(), &active_request_after_decision)
                    .unwrap(),
                CommitStatus::Committed(receipt)
                    if receipt.request_id == active_request_after_decision.request_id
            ));
            assert!(matches!(
                RpcClient::default().fetch_region_records_page(host.endpoint(), &identity, 0),
                Err(RpcError::HistoryCompacted { compacted_lsn: 1 })
            ));
            let view = RpcClient::default()
                .region_view(host.endpoint(), &identity)
                .unwrap();
            assert_eq!((view.base_lsn, view.archived_lsn), (1, 1));
            assert_eq!(view.commit_lsn, 3);
            assert_eq!(view.wal_generation, 2);
            assert_eq!(view.generation_start_lsn, 1);
            assert!(view.frozen_generation.is_none());
        }

        let _ = std::fs::remove_dir_all(root);
    }
}
