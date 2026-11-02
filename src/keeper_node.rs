use crate::keeper::{ClusterMap, KeeperNode, RegionRoute, RpcError, MAX_HOSTED_REGIONS};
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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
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
    meta_raft: AppRaft,
    meta_state: PersistentStateMachine,
    regions: RwLock<BTreeMap<u64, Arc<RegionService>>>,
    archive_reader: RwLock<Option<Arc<crate::archive_reader::ArchiveReader>>>,
}

impl fmt::Debug for KeeperService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeeperService")
            .field("cluster_id", &self.cluster_id)
            .finish_non_exhaustive()
    }
}

struct RegionService {
    ready: AtomicBool,
    archive_lock: Mutex<()>,
    archive_status: Mutex<ArchiveStatus>,
    region_id: u64,
    incarnation: u64,
    region_raft: AppRaft,
    meta_state: PersistentStateMachine,
    region_state: PersistentStateMachine,
    region_log: RedbLogStore,
    client_writes: AtomicU64,
    rpc_requests: AtomicU64,
    fetch_rpc_requests: AtomicU64,
    page_read_requests: AtomicU64,
}

impl KeeperService {
    fn region(&self, region_id: u64) -> Result<Arc<RegionService>, RpcError> {
        self.regions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&region_id)
            .filter(|region| region.ready.load(Ordering::Acquire))
            .cloned()
            .ok_or_else(|| RpcError::Rejected(format!("unknown Region {region_id}")))
    }

    async fn dispatch(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        if let RpcRequest::GetClusterMap { cluster_id } = &request {
            if cluster_id != &self.cluster_id {
                return Err(RpcError::Protocol("cluster id mismatch".into()));
            }
            self.meta_raft
                .ensure_linearizable()
                .await
                .map_err(map_read_error)?;
            let map = self
                .meta_state
                .cluster_map()
                .await
                .map_err(RpcError::Protocol)?
                .ok_or_else(|| RpcError::Unavailable("ClusterMap is not initialized".into()))?;
            return Ok(RpcResponse::ClusterMap(map));
        }
        let region_id = match &request {
            RpcRequest::GetClusterMap { .. } => unreachable!(),
            RpcRequest::AppendCommit { request, .. }
            | RpcRequest::GetCommitStatus { request, .. } => request.region_id,
            RpcRequest::FetchRegionRecords { identity, .. }
            | RpcRequest::ReadPage { identity, .. }
            | RpcRequest::ReadPages { identity, .. }
            | RpcRequest::RegionView { identity }
            | RpcRequest::FreezeGeneration { identity, .. }
            | RpcRequest::RotateWalSession { identity, .. }
            | RpcRequest::DecideCheckpoint { identity, .. }
            | RpcRequest::ConfirmPublished { identity, .. }
            | RpcRequest::InitializeBase { identity, .. }
            | RpcRequest::Metrics { identity } => identity.storage_shard_id,
        };
        let region = self.region(region_id)?;
        region.rpc_requests.fetch_add(1, Ordering::Relaxed);
        region.dispatch(request).await
    }
}

impl RegionService {
    fn check_region(&self, region_id: u64) -> Result<(), RpcError> {
        if region_id != self.region_id {
            return Err(RpcError::Rejected(format!(
                "unknown Region {region_id}; this Keeper hosts {}",
                self.region_id
            )));
        }
        Ok(())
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
            RpcRequest::GetClusterMap { .. } => Err(RpcError::Protocol(
                "metadata request routed to a Region".into(),
            )),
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
            RpcRequest::ReadPage { .. } | RpcRequest::ReadPages { .. } => Err(RpcError::Protocol(
                "page reads must use the synchronous resolver".into(),
            )),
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
                    generation_start_page_count: state.generation_start_page_count,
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
        let (identity, page_nos, base_lsn, at_lsn, single) = match request {
            RpcRequest::ReadPage {
                identity,
                page_no,
                base_lsn,
                at_lsn,
            } => (identity, vec![page_no], base_lsn, at_lsn, true),
            RpcRequest::ReadPages {
                identity,
                page_nos,
                base_lsn,
                at_lsn,
            } => (identity, page_nos, base_lsn, at_lsn, false),
            request => return self.handle.block_on(self.dispatch(request)),
        };
        let region = self.region(identity.storage_shard_id)?;
        region.rpc_requests.fetch_add(1, Ordering::Relaxed);
        region.page_read_requests.fetch_add(1, Ordering::Relaxed);
        let plan = self.handle.block_on(async {
            region.linearizable_region().await?;
            region
                .region_state
                .page_read_plan(&identity, &page_nos, base_lsn, at_lsn)
                .await
        })?;
        let reader = self
            .archive_reader
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let results = if plan.extents.is_empty() && plan.archive_cursor.is_none() {
            plan.local
                .into_iter()
                .map(|page| page.unwrap_or(RegionPageLookup::NotInTail))
                .collect::<Vec<_>>()
        } else {
            reader
                .ok_or_else(|| {
                    RpcError::Unavailable("archived page reader is not configured".into())
                })?
                .resolve(plan)
                .map_err(RpcError::Unavailable)?
        };
        let convert = |result| match result {
            RegionPageLookup::Found { page, source_lsn } => {
                ReadPageResult::Found { page, source_lsn }
            }
            RegionPageLookup::PageAbsent => ReadPageResult::PageAbsent,
            RegionPageLookup::NotInTail => ReadPageResult::NotInTail,
        };
        if single {
            Ok(RpcResponse::Page(convert(
                results.into_iter().next().expect("single page"),
            )))
        } else {
            Ok(RpcResponse::Pages(
                page_nos
                    .into_iter()
                    .zip(results)
                    .map(|(page_no, result)| ReadPageEntry {
                        page_no,
                        result: convert(result),
                    })
                    .collect(),
            ))
        }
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

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ArchiveStatus {
    pub enabled: bool,
    pub attempts: u64,
    pub completed_batches: u64,
    pub failures: u64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveConfig {
    pub interval: Duration,
    pub target_bytes: u64,
}
impl Default for ArchiveConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(10),
            target_bytes: crate::journal::TARGET_SEGMENT_BYTES as u64,
        }
    }
}
impl ArchiveConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.interval > Duration::from_secs(3600)
            || self.target_bytes == 0
            || self.target_bytes > crate::journal::TARGET_SEGMENT_BYTES as u64
        {
            return Err("invalid background archive interval/target".into());
        }
        Ok(())
    }
    pub fn from_env() -> Result<Self, String> {
        let parse = |name: &str, default: u64| -> Result<u64, String> {
            match std::env::var(name) {
                Ok(value) => value.parse().map_err(|_| format!("invalid {name}")),
                Err(std::env::VarError::NotPresent) => Ok(default),
                Err(_) => Err(format!("invalid {name}")),
            }
        };
        let millis = parse("GRANATUM_ARCHIVE_INTERVAL_MS", 10_000)?;
        let target = parse(
            "GRANATUM_ARCHIVE_TARGET_BYTES",
            crate::journal::TARGET_SEGMENT_BYTES as u64,
        )?;
        if millis > 3_600_000 || target == 0 || target > crate::journal::TARGET_SEGMENT_BYTES as u64
        {
            return Err("invalid background archive interval/target".into());
        }
        Ok(Self {
            interval: Duration::from_millis(millis),
            target_bytes: target,
        })
    }
}

struct ArchiveWorker {
    stop: Arc<(Mutex<bool>, Condvar)>,
    worker: Option<std::thread::JoinHandle<()>>,
}
impl Drop for ArchiveWorker {
    fn drop(&mut self) {
        let (lock, changed) = &*self.stop;
        *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
        changed.notify_all();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub struct KeeperHost {
    root: PathBuf,
    management: Mutex<()>,
    endpoint: String,
    server: Option<RpcServer>,
    service: Arc<KeeperService>,
    runtime: Option<Runtime>,
    archiver: Option<ArchiveWorker>,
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
    pub(crate) fn journal_local_bytes(&self, region_id: u64) -> Result<u64, String> {
        self.service
            .region(region_id)
            .map_err(|e| e.to_string())?
            .region_state
            .journal_local_bytes()
    }
    pub(crate) fn journal_state(
        &self,
        region_id: u64,
    ) -> Result<crate::journal::JournalState, String> {
        let region = self.service.region(region_id).map_err(|e| e.to_string())?;
        self.runtime
            .as_ref()
            .ok_or("Keeper is stopping")?
            .block_on(async {
                region
                    .linearizable_region()
                    .await
                    .map_err(|error| error.to_string())?;
                region.region_state.journal_state().await
            })
    }
    /// Test recovery into an isolated, fresh Raft group; production cutover needs Controller fencing.
    #[cfg(test)]
    pub(crate) fn replay_journal_event(
        &self,
        event: crate::journal::RegionEvent,
    ) -> Result<(), String> {
        use crate::journal::EventPayload;
        let identity = event.payload.identity()?;
        let region = self
            .service
            .region(identity.storage_shard_id)
            .map_err(|e| e.to_string())?;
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
            .block_on(region.write_region(request))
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
        archive_region(
            &self.service,
            self.runtime.as_ref().ok_or("Keeper is stopping")?.handle(),
            namespace,
            store,
        )
    }

    pub(crate) fn bind_archive_store(&self, store: Arc<dyn crate::journal::JournalObjectStore>) {
        *self
            .service
            .archive_reader
            .write()
            .unwrap_or_else(|e| e.into_inner()) =
            Some(Arc::new(crate::archive_reader::ArchiveReader::new(store)));
    }

    pub(crate) fn enable_archive(
        &mut self,
        store: Arc<dyn crate::journal::JournalObjectStore>,
        config: ArchiveConfig,
    ) {
        self.bind_archive_store(store.clone());
        if config.interval.is_zero() {
            return;
        }
        let service = self.service.clone();
        let handle = service.handle.clone();
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let signal = stop.clone();
        let worker = std::thread::spawn(move || {
            let mut pending: BTreeMap<u64, (Instant, Instant, u32)> = BTreeMap::new();
            let poll = config
                .interval
                .min(Duration::from_millis(250))
                .max(Duration::from_millis(10));
            loop {
                let regions = service
                    .regions
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .values()
                    .cloned()
                    .collect::<Vec<_>>();
                for region in regions {
                    if *signal.0.lock().unwrap_or_else(|e| e.into_inner()) {
                        return;
                    }
                    if !region.ready.load(Ordering::Acquire) {
                        continue;
                    }
                    region
                        .archive_status
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .enabled = true;
                    let state = match handle.block_on(region.region_state.journal_state()) {
                        Ok(state) if !state.checkpoint_used => state,
                        _ => continue,
                    };
                    if state.unarchived_bytes == 0 && state.pending.is_none() {
                        pending.remove(&region.region_id);
                        continue;
                    }
                    let now = Instant::now();
                    let entry = pending.entry(region.region_id).or_insert((now, now, 0));
                    if now < entry.1
                        || (state.pending.is_none()
                            && state.unarchived_bytes < config.target_bytes
                            && now.duration_since(entry.0) < config.interval)
                    {
                        continue;
                    }
                    let namespace = crate::journal::Namespace {
                        cluster_id: service.cluster_id.clone(),
                        region_id: region.region_id,
                        incarnation: region.incarnation,
                    };
                    region
                        .archive_status
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .attempts += 1;
                    match archive_region(&service, &handle, namespace, store.as_ref()) {
                        Ok(result) => {
                            // Only a prefix of an already observed backlog should
                            // drain immediately; newly arrived tail gets a fresh interval.
                            if result
                                .as_ref()
                                .is_some_and(|done| done.archived_region_seq >= state.region_seq)
                            {
                                entry.0 = Instant::now();
                            }
                            entry.2 = 0;
                            entry.1 = Instant::now();
                            let mut stats = region
                                .archive_status
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            stats.completed_batches += u64::from(result.is_some());
                            stats.last_error = None;
                        }
                        Err(error) => {
                            entry.2 = entry.2.saturating_add(1);
                            entry.1 = Instant::now()
                                + Duration::from_millis(
                                    250u64.saturating_mul(1u64 << entry.2.min(7)),
                                );
                            let mut stats = region
                                .archive_status
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            stats.failures += 1;
                            stats.last_error = Some(error);
                        }
                    }
                }
                let lock = signal.0.lock().unwrap_or_else(|e| e.into_inner());
                if *lock {
                    return;
                }
                let _ = signal
                    .1
                    .wait_timeout(lock, poll)
                    .unwrap_or_else(|e| e.into_inner());
            }
        });
        self.archiver = Some(ArchiveWorker {
            stop,
            worker: Some(worker),
        });
    }

    pub(crate) fn archive_status(&self, region_id: u64) -> Result<ArchiveStatus, String> {
        let region = self.service.region(region_id).map_err(|e| e.to_string())?;
        let mut status = region
            .archive_status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        status.enabled = self.archiver.is_some();
        Ok(status)
    }
    pub(crate) fn archive_read_stats(&self) -> crate::archive_reader::ReadStats {
        self.service
            .archive_reader
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map_or_else(Default::default, |reader| reader.stats())
    }

    /// All Region groups share this runtime, RPC endpoint and Meta group.
    pub fn start(
        root: &Path,
        cluster_id: String,
        identity: WalIdentityV1,
        initialization: KeeperInitialization,
    ) -> Result<Self, String> {
        identity.validate()?;
        let (meta_path, region_path) = prepare_keeper_paths(root, identity.storage_shard_id)?;
        let meta_exists = inspect_keeper_store_file(&meta_path, "Meta Raft store")?;
        let region_exists = inspect_keeper_store_file(&region_path, "Region Raft store")?;
        match &initialization {
            KeeperInitialization::New | KeeperInitialization::RestoredCheckpoint { .. }
                if meta_exists || region_exists =>
            {
                return Err(
                    "new or restored Keeper initialization requires absent Raft stores".into(),
                )
            }
            KeeperInitialization::Existing if !meta_exists => {
                return Err("existing Keeper requires its Meta Raft store".into())
            }
            _ => {}
        }
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("granatum-raft")
            .enable_all()
            .build()
            .map_err(|e| format!("create Keeper Tokio runtime: {e}"))?;
        let meta_log = RedbLogStore::open(&meta_path)?;
        let meta_state = if meta_exists {
            PersistentStateMachine::open_existing(meta_log.database(), NODE_ID)?
        } else {
            PersistentStateMachine::create(meta_log.database(), NODE_ID, GroupState::meta())?
        };
        let meta_raft =
            runtime.block_on(start_group("granatum-meta", meta_log, meta_state.clone()))?;
        runtime
            .block_on(meta_raft.ensure_linearizable())
            .map_err(|e| format!("recover Meta registry: {e}"))?;
        let registered = runtime.block_on(meta_state.registered_regions())?;
        if registered.len() > MAX_HOSTED_REGIONS {
            return Err("persisted Region registry exceeds the hosted Region limit".into());
        }
        if let Some(map) = runtime.block_on(meta_state.cluster_map())? {
            if map.cluster_id != cluster_id {
                return Err("Keeper root belongs to another cluster".into());
            }
        }
        if !registered.is_empty() && !registered.contains_key(&identity.storage_shard_id) {
            return Err("bootstrap Region is not registered in this Keeper".into());
        }
        let checkpoint = match initialization {
            KeeperInitialization::RestoredCheckpoint { checkpoint } => {
                if checkpoint.identity != identity {
                    return Err("restored Region checkpoint identity mismatch".into());
                }
                Some(checkpoint)
            }
            _ => None,
        };

        let mut regions = BTreeMap::new();
        if registered.is_empty() {
            let region = runtime.block_on(open_region(
                root,
                &identity,
                false,
                checkpoint,
                meta_state.clone(),
            ))?;
            regions.insert(identity.storage_shard_id, region);
        } else {
            for seed in registered.values() {
                let region =
                    runtime.block_on(open_region(root, seed, true, None, meta_state.clone()))?;
                regions.insert(seed.storage_shard_id, region);
            }
        }
        if regions[&identity.storage_shard_id].incarnation != identity.shard_incarnation {
            return Err("bootstrap Region has a stale shard incarnation".into());
        }
        let service = Arc::new(KeeperService {
            handle: runtime.handle().clone(),
            cluster_id: cluster_id.clone(),
            meta_raft,
            meta_state,
            regions: RwLock::new(regions),
            archive_reader: RwLock::new(None),
        });
        let server = RpcServer::start(service.clone())?;
        let endpoint = server.endpoint().to_string();
        runtime.block_on(install_cluster_map(
            &service.meta_raft,
            &service.meta_state,
            cluster_id,
            endpoint.clone(),
            if registered.is_empty() {
                Some(identity)
            } else {
                None
            },
        ))?;
        for region in service
            .regions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
        {
            region.ready.store(true, Ordering::Release);
        }
        Ok(Self {
            root: root.to_path_buf(),
            management: Mutex::new(()),
            endpoint,
            server: Some(server),
            service,
            runtime: Some(runtime),
            archiver: None,
        })
    }

    pub fn hosted_regions(&self) -> Vec<u64> {
        self.service
            .regions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(_, region)| region.ready.load(Ordering::Acquire))
            .map(|(&id, _)| id)
            .collect()
    }

    pub(crate) fn region_incarnation(&self, region_id: u64) -> Result<u64, String> {
        Ok(self
            .service
            .region(region_id)
            .map_err(|e| e.to_string())?
            .incarnation)
    }

    pub(crate) fn validate_region(&self, identity: &WalIdentityV1) -> Result<(), String> {
        let region = self
            .service
            .region(identity.storage_shard_id)
            .map_err(|e| e.to_string())?;
        if region.incarnation != identity.shard_incarnation {
            return Err("Runtime has a stale shard incarnation".into());
        }
        Ok(())
    }

    /// Creates local storage before publishing the additive Meta registration.
    /// An interrupted, unpublished creation can be reopened by the same request;
    /// a registered Region's missing durable store is always an error.
    pub fn register_region(&self, identity: WalIdentityV1) -> Result<(), String> {
        identity.validate()?;
        let _management = self.management.lock().unwrap_or_else(|e| e.into_inner());
        let existing = self
            .service
            .regions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&identity.storage_shard_id)
            .cloned();
        if let Some(region) = &existing {
            if region.incarnation != identity.shard_incarnation {
                return Err("Region registration has a stale shard incarnation".into());
            }
            if region.ready.load(Ordering::Acquire) {
                return Ok(());
            }
        } else if self
            .service
            .regions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
            >= MAX_HOSTED_REGIONS
        {
            return Err(format!(
                "Keeper hosted Region limit {MAX_HOSTED_REGIONS} reached"
            ));
        }
        let runtime = self.runtime.as_ref().ok_or("Keeper is stopping")?;
        let registered = runtime.block_on(self.service.meta_state.registered_regions())?;
        let seed = registered
            .get(&identity.storage_shard_id)
            .unwrap_or(&identity);
        if seed.shard_incarnation != identity.shard_incarnation {
            return Err("Region registration has a stale shard incarnation".into());
        }
        let region = match existing {
            Some(region) => region,
            None => runtime.block_on(open_region(
                &self.root,
                seed,
                registered.contains_key(&identity.storage_shard_id),
                None,
                self.service.meta_state.clone(),
            ))?,
        };
        // Retain unpublished groups across a failed/unknown Meta response. Retry
        // reuses the same Raft/storage handles; RPC routing cannot see them yet.
        self.service
            .regions
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(identity.storage_shard_id, region.clone());
        let result = runtime.block_on(install_cluster_map(
            &self.service.meta_raft,
            &self.service.meta_state,
            self.service.cluster_id.clone(),
            self.endpoint.clone(),
            if registered.contains_key(&identity.storage_shard_id) {
                None
            } else {
                Some(identity.clone())
            },
        ));
        result?;
        region.ready.store(true, Ordering::Release);
        Ok(())
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

impl Drop for KeeperHost {
    fn drop(&mut self) {
        // Join the archive worker while RPC/Raft/storage are still alive.
        self.archiver.take();
        self.server.take();
        if let Some(runtime) = self.runtime.take() {
            let meta = self.service.meta_raft.clone();
            let regions = self
                .service
                .regions
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .cloned()
                .collect::<Vec<_>>();
            runtime.block_on(async {
                for region in regions {
                    let _ = region.region_raft.shutdown().await;
                }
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

fn archive_region(
    service: &KeeperService,
    handle: &Handle,
    namespace: crate::journal::Namespace,
    store: &dyn crate::journal::JournalObjectStore,
) -> Result<Option<crate::journal::ArchiveResult>, String> {
    use crate::journal::{self, ArchiveCommit, ArchiveResult};
    let region = service
        .region(namespace.region_id)
        .map_err(|e| e.to_string())?;
    if namespace.cluster_id != service.cluster_id || namespace.incarnation != region.incarnation {
        return Err("archive namespace does not belong to this Keeper".into());
    }
    region.region_state.resume_journal_pruning()?;
    let runtime = handle;
    let _archive = region
        .archive_lock
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let batch = runtime
        .block_on(async {
            region.linearizable_region().await?;
            region.region_state.journal_batch().await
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
            .block_on(region.write_region(RaftAppRequest::DecideArchive {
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
        .block_on(region.write_region(RaftAppRequest::ConfirmArchiveCommit {
            decision_digest: hash,
        }))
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

async fn open_region(
    root: &Path,
    seed: &WalIdentityV1,
    require_existing: bool,
    checkpoint: Option<Box<RegionCheckpoint>>,
    meta_state: PersistentStateMachine,
) -> Result<Arc<RegionService>, String> {
    let (_, path) = prepare_keeper_paths(root, seed.storage_shard_id)?;
    let exists = inspect_keeper_store_file(&path, "Region Raft store")?;
    if require_existing && !exists {
        return Err(format!(
            "registered Region {} is missing its durable Raft store",
            seed.storage_shard_id
        ));
    }
    let log = RedbLogStore::open(&path)?;
    let state = if exists {
        PersistentStateMachine::open_existing(log.database(), NODE_ID)?
    } else {
        let group = match checkpoint {
            Some(checkpoint) => GroupState::region_from_checkpoint(*checkpoint)?,
            None => GroupState::region(seed.clone(), &[])?,
        };
        PersistentStateMachine::create(log.database(), NODE_ID, group)?
    };
    if state.region_identity().await? != (seed.storage_shard_id, seed.shard_incarnation) {
        return Err("Region store identity disagrees with its Meta registration".into());
    }
    if exists && !require_existing {
        state.validate_unpublished_region(seed).await?;
    }
    let raft = start_group(
        &format!("granatum-region-{}", seed.storage_shard_id),
        log.clone(),
        state.clone(),
    )
    .await?;
    Ok(Arc::new(RegionService {
        ready: AtomicBool::new(false),
        archive_lock: Mutex::new(()),
        archive_status: Mutex::new(ArchiveStatus::default()),
        region_id: seed.storage_shard_id,
        incarnation: seed.shard_incarnation,
        region_raft: raft,
        meta_state,
        region_state: state,
        region_log: log,
        client_writes: AtomicU64::new(0),
        rpc_requests: AtomicU64::new(0),
        fetch_rpc_requests: AtomicU64::new(0),
        page_read_requests: AtomicU64::new(0),
    }))
}

async fn install_cluster_map(
    raft: &AppRaft,
    state: &PersistentStateMachine,
    cluster_id: String,
    endpoint: String,
    registration: Option<WalIdentityV1>,
) -> Result<(), String> {
    raft.ensure_linearizable()
        .await
        .map_err(|e| format!("read Meta before route update: {e}"))?;
    let current = state.cluster_map().await?;
    let mut registered = state.registered_regions().await?;
    if let Some(seed) = &registration {
        registered.insert(seed.storage_shard_id, seed.clone());
    }
    let keeper = KeeperNode {
        node_id: NODE_ID,
        endpoint,
    };
    if registration.is_none()
        && current
            .as_ref()
            .is_some_and(|map| map.cluster_id == cluster_id && map.keepers == vec![keeper.clone()])
    {
        return Ok(());
    }
    let routes = registered
        .keys()
        .map(|&region_id| {
            let epoch = current
                .as_ref()
                .and_then(|map| {
                    map.regions
                        .iter()
                        .find(|route| route.region_id == region_id)
                })
                .map(|route| {
                    if current
                        .as_ref()
                        .is_some_and(|map| map.keepers == vec![keeper.clone()])
                    {
                        Ok(route.route_epoch)
                    } else {
                        route
                            .route_epoch
                            .checked_add(1)
                            .ok_or("Region route epoch overflow")
                    }
                })
                .transpose()?
                .unwrap_or(1);
            Ok(RegionRoute {
                region_id,
                members: vec![NODE_ID],
                leader_hint: Some(NODE_ID),
                route_epoch: epoch,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let revision = current
        .as_ref()
        .map(|map| {
            map.meta_revision
                .checked_add(1)
                .ok_or("Meta revision overflow")
        })
        .transpose()?
        .unwrap_or(1);
    let map = ClusterMap {
        format_version: 1,
        cluster_id,
        meta_revision: revision,
        keepers: vec![keeper],
        regions: routes,
    };
    map.validate()?;
    let command = match registration {
        Some(identity) => RaftAppRequest::RegisterRegion { identity, map },
        None => RaftAppRequest::SetClusterMap { map },
    };
    let response = raft
        .client_write(encode_request(&command)?)
        .await
        .map_err(|e| format!("publish Region routes through Meta: {e}"))?;
    match decode_response(&response.data)? {
        RaftAppResponse::MetaRevision(Ok(_)) => Ok(()),
        RaftAppResponse::MetaRevision(Err(error)) => Err(error.to_string()),
        response => Err(format!("unexpected Meta response: {response:?}")),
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

    fn initialize_indexed_stream(host: &KeeperHost, id: &WalIdentityV1) {
        let (decision, bytes) = catalog_commit(id, 1, None, [8; 32], 0, [0; 32]);
        RpcClient::default()
            .initialize_base(
                host.endpoint(),
                id,
                InitializeBaseParams {
                    decision_id: decision,
                    catalog_commit_bytes: bytes,
                    manifest_digest: [8; 32],
                    page_size: 4096,
                    logical_page_count: 1,
                },
            )
            .unwrap();
    }
    fn append_indexed(
        host: &KeeperHost,
        id: &WalIdentityV1,
        previous: u64,
        page: u32,
        size: u32,
        value: u8,
    ) {
        if previous > 0 {
            let client = RpcClient::default();
            let head = client.region_view(host.endpoint(), id).unwrap();
            client
                .rotate_wal_session(host.endpoint(), id, head.commit_lsn, head.commit_digest)
                .unwrap();
        }
        let generation = RpcClient::default()
            .region_view(host.endpoint(), id)
            .unwrap()
            .wal_generation;
        let record = crate::protocol::tests::page_record(
            id.clone(),
            previous,
            generation,
            page,
            size,
            value,
        );
        let bytes = RaftCommandV1::CommitWal(Box::new(record.clone()))
            .encode()
            .unwrap();
        let request = AppendCommitRequest::new(
            id.storage_shard_id,
            id.placement_epoch,
            record.writer_epoch,
            previous,
            previous + 1,
            record.request_id,
            record.request_digest,
            bytes,
        )
        .unwrap();
        TcpKeeperTransport::default()
            .append_commit(host.endpoint(), &request)
            .unwrap();
    }
    fn indexed_namespace(id: &WalIdentityV1) -> crate::journal::Namespace {
        crate::journal::Namespace {
            cluster_id: "keeper-node-test".into(),
            region_id: id.storage_shard_id,
            incarnation: id.shard_incarnation,
        }
    }
    fn wait_archive(host: &KeeperHost, id: u64, revision: u64) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while host.journal_state(id).unwrap().archive_revision < revision {
            assert!(
                Instant::now() < deadline,
                "background archive stalled: {:?}",
                host.archive_status(id)
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    fn wait_empty_records(host: &KeeperHost, id: &WalIdentityV1) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while RpcClient::default()
            .metrics(host.endpoint(), id)
            .unwrap()
            .retained_records
            != 0
        {
            assert!(
                Instant::now() < deadline,
                "archived records were not pruned"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn three_layer_rpc_reads_survive_local_record_pruning_truncate_and_restart() {
        use openraft::storage::RaftSnapshotBuilder;
        let root = test_root();
        let id = identity();
        let store = Arc::new(crate::journal::TestStore::default());
        {
            let host = KeeperHost::start(
                &root,
                "keeper-node-test".into(),
                id.clone(),
                KeeperInitialization::New,
            )
            .unwrap();
            host.bind_archive_store(store.clone());
            initialize_indexed_stream(&host, &id);
            append_indexed(&host, &id, 0, 2, 2, 7);
            host.archive_journal(indexed_namespace(&id), store.as_ref())
                .unwrap();
            append_indexed(&host, &id, 1, 1, 1, 8); // unarchived live tail shrinks the database.
            let client = RpcClient::default();
            assert!(matches!(
                client.read_page(host.endpoint(), &id, 2, 0, 2).unwrap(),
                ReadPageResult::PageAbsent
            ));
            host.archive_journal(indexed_namespace(&id), store.as_ref())
                .unwrap();
            append_indexed(&host, &id, 2, 1, 2, 9); // re-grow without writing page 2 again.
            assert!(matches!(
                client.read_page(host.endpoint(), &id, 2, 0, 3).unwrap(),
                ReadPageResult::PageAbsent
            ));
            assert!(
                matches!(client.read_page(host.endpoint(),&id,2,0,1).unwrap(),ReadPageResult::Found {page,source_lsn:1} if page==vec![7;4096])
            );
            host.archive_journal(indexed_namespace(&id), store.as_ref())
                .unwrap();
            let head = client.region_view(host.endpoint(), &id).unwrap();
            client
                .rotate_wal_session(host.endpoint(), &id, head.commit_lsn, head.commit_digest)
                .unwrap();
            wait_empty_records(&host, &id);
            assert!(
                matches!(client.read_page(host.endpoint(),&id,1,0,3).unwrap(),ReadPageResult::Found {page,source_lsn:3} if page==vec![9;4096])
            );
            let mut state = host
                .service
                .region(id.storage_shard_id)
                .unwrap()
                .region_state
                .clone();
            host.runtime
                .as_ref()
                .unwrap()
                .block_on(state.build_snapshot())
                .unwrap();
        }
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::Existing,
        )
        .unwrap();
        host.bind_archive_store(store);
        wait_empty_records(&host, &id);
        let client = RpcClient::default();
        assert!(
            matches!(client.read_page(host.endpoint(),&id,2,0,1).unwrap(),ReadPageResult::Found {page,source_lsn:1} if page==vec![7;4096])
        );
        assert!(matches!(
            client.read_page(host.endpoint(), &id, 2, 0, 3).unwrap(),
            ReadPageResult::PageAbsent
        ));
        assert!(host.archive_read_stats().range_requests > 0);
        drop(host);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn slow_s3_read_does_not_hold_the_region_write_lock_or_drift_its_snapshot() {
        use crate::journal::{JournalObjectStore, TestStore};
        use std::sync::mpsc;
        struct BlockRange {
            store: TestStore,
            entered: mpsc::SyncSender<()>,
            release: Arc<(Mutex<bool>, Condvar)>,
            block: AtomicBool,
        }
        impl JournalObjectStore for BlockRange {
            fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
                self.store.put_immutable(key, bytes)
            }
            fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
                self.store.read_optional(key, limit)
            }
            fn read_range(
                &self,
                key: &str,
                size: u64,
                offset: u64,
                len: u64,
            ) -> Result<Vec<u8>, String> {
                if self.block.swap(false, Ordering::SeqCst) {
                    self.entered.send(()).unwrap();
                    let guard = self.release.0.lock().unwrap();
                    let _guard = self.release.1.wait_while(guard, |ready| !*ready).unwrap();
                }
                self.store.read_range(key, size, offset, len)
            }
        }
        let root = test_root();
        let id = identity();
        let (entered, waiting) = mpsc::sync_channel(1);
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let store = Arc::new(BlockRange {
            store: TestStore::default(),
            entered,
            release: release.clone(),
            block: AtomicBool::new(true),
        });
        let host = Arc::new(
            KeeperHost::start(
                &root,
                "keeper-node-test".into(),
                id.clone(),
                KeeperInitialization::New,
            )
            .unwrap(),
        );
        host.bind_archive_store(store.clone());
        initialize_indexed_stream(&host, &id);
        append_indexed(&host, &id, 0, 1, 1, 7);
        host.archive_journal(indexed_namespace(&id), store.as_ref())
            .unwrap();
        let endpoint = host.endpoint().to_owned();
        let old = id.clone();
        let reader =
            std::thread::spawn(move || RpcClient::default().read_page(&endpoint, &old, 1, 0, 1));
        waiting.recv_timeout(Duration::from_secs(3)).unwrap();
        let writer_host = host.clone();
        let writer_store = store.clone();
        let writer_id = id.clone();
        let (done, completed) = mpsc::sync_channel(1);
        let writer = std::thread::spawn(move || {
            append_indexed(&writer_host, &writer_id, 1, 1, 1, 9);
            writer_host
                .archive_journal(indexed_namespace(&writer_id), writer_store.as_ref())
                .unwrap();
            done.send(()).unwrap();
        });
        let progress = completed.recv_timeout(Duration::from_secs(3));
        *release.0.lock().unwrap() = true;
        release.1.notify_all();
        writer.join().unwrap();
        let result = reader.join().unwrap().unwrap();
        assert!(progress.is_ok(), "S3 I/O blocked Region apply");
        assert!(matches!(result,ReadPageResult::Found {page,source_lsn:1} if page==vec![7;4096]));
        assert!(
            matches!(RpcClient::default().read_page(host.endpoint(),&id,1,0,2).unwrap(),ReadPageResult::Found {page,source_lsn:2} if page==vec![9;4096])
        );
        drop(host);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cold_page_in_300_segments_needs_only_one_index_and_one_page_range() {
        let root = test_root();
        let id = identity();
        let store = Arc::new(crate::journal::TestStore::default());
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::New,
        )
        .unwrap();
        host.bind_archive_store(store.clone());
        initialize_indexed_stream(&host, &id);
        for previous in 0..300 {
            let (page, value) = if previous == 0 { (2, 7) } else { (1, 9) };
            append_indexed(&host, &id, previous, page, 2, value);
            host.archive_journal(indexed_namespace(&id), store.as_ref())
                .unwrap();
        }
        let before = host.archive_read_stats();
        assert!(
            matches!(RpcClient::default().read_page(host.endpoint(),&id,2,0,300).unwrap(),
            ReadPageResult::Found {page,source_lsn:1} if page==vec![7;4096])
        );
        let after = host.archive_read_stats();
        assert_eq!(after.range_requests - before.range_requests, 2);
        assert_eq!(after.summary_skips - before.summary_skips, 299);
        assert!(
            matches!(RpcClient::default().read_page(host.endpoint(),&id,1,0,300).unwrap(),
            ReadPageResult::Found {page,source_lsn:300} if page==vec![9;4096])
        );
        drop(host);
        // A fresh reader has no index cache. The negative filters must survive
        // restart with the authoritative extent directory.
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::Existing,
        )
        .unwrap();
        host.bind_archive_store(store);
        assert!(
            matches!(RpcClient::default().read_page(host.endpoint(),&id,2,0,300).unwrap(),
            ReadPageResult::Found {page,source_lsn:1} if page==vec![7;4096])
        );
        assert_eq!(host.archive_read_stats().range_requests, 2);
        assert_eq!(host.archive_read_stats().summary_skips, 299);
        drop(host);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn new_tail_waits_a_fresh_interval_after_the_previous_batch_is_published() {
        use crate::journal::{JournalObjectStore, TestStore};
        use std::sync::mpsc;
        struct PauseFirstSegment {
            store: TestStore,
            pause: AtomicBool,
            entered: mpsc::SyncSender<()>,
            release: Arc<(Mutex<bool>, Condvar)>,
        }
        impl JournalObjectStore for PauseFirstSegment {
            fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
                self.store.put_immutable(key, bytes)?;
                if key.contains("/segments/") && self.pause.swap(false, Ordering::SeqCst) {
                    self.entered.send(()).unwrap();
                    let guard = self.release.0.lock().unwrap();
                    let _ = self
                        .release
                        .1
                        .wait_timeout_while(guard, Duration::from_secs(5), |ready| !*ready)
                        .unwrap();
                }
                Ok(())
            }
            fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
                self.store.read_optional(key, limit)
            }
            fn read_range(
                &self,
                key: &str,
                size: u64,
                offset: u64,
                length: u64,
            ) -> Result<Vec<u8>, String> {
                self.store.read_range(key, size, offset, length)
            }
        }
        let root = test_root();
        let id = identity();
        let (entered, waiting) = mpsc::sync_channel(1);
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let store = Arc::new(PauseFirstSegment {
            store: TestStore::default(),
            pause: AtomicBool::new(true),
            entered,
            release: release.clone(),
        });
        let mut host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::New,
        )
        .unwrap();
        initialize_indexed_stream(&host, &id);
        append_indexed(&host, &id, 0, 1, 1, 7);
        host.enable_archive(
            store,
            ArchiveConfig {
                interval: Duration::from_secs(1),
                target_bytes: crate::journal::TARGET_SEGMENT_BYTES as u64,
            },
        );
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();
        append_indexed(&host, &id, 1, 1, 1, 9);
        *release.0.lock().unwrap() = true;
        release.1.notify_all();
        wait_archive(&host, 41, 1);
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(host.journal_state(41).unwrap().archive_revision, 1);
        wait_archive(&host, 41, 2);
        assert_eq!(
            RpcClient::default()
                .region_view(host.endpoint(), &id)
                .unwrap()
                .archived_lsn,
            2
        );
        drop(host);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn background_archiver_uses_age_retries_pending_and_does_not_block_other_regions() {
        use crate::journal::{JournalObjectStore, TestStore};
        struct LostResponse {
            store: TestStore,
            lose: AtomicBool,
        }
        impl JournalObjectStore for LostResponse {
            fn read_range(
                &self,
                key: &str,
                size: u64,
                offset: u64,
                len: u64,
            ) -> Result<Vec<u8>, String> {
                self.store.read_range(key, size, offset, len)
            }
            fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
                self.store.read_optional(key, limit)
            }
            fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
                self.store.put_immutable(key, bytes)?;
                if key.contains("/regions/41/")
                    && key.contains("archive-commits")
                    && self.lose.swap(false, Ordering::SeqCst)
                {
                    return Err("injected lost response".into());
                }
                Ok(())
            }
        }
        let root = test_root();
        let first = identity();
        let mut second = first.clone();
        second.storage_shard_id = 42;
        second.db_id = "second-background".into();
        let mut host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            first.clone(),
            KeeperInitialization::New,
        )
        .unwrap();
        host.register_region(second.clone()).unwrap();
        let store = Arc::new(LostResponse {
            store: TestStore::default(),
            lose: AtomicBool::new(true),
        });
        host.enable_archive(
            store,
            ArchiveConfig {
                interval: Duration::from_millis(50),
                target_bytes: crate::journal::TARGET_SEGMENT_BYTES as u64,
            },
        );
        for id in [&first, &second] {
            initialize_indexed_stream(&host, id);
            append_indexed(&host, id, 0, 1, 1, 7);
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while host.archive_status(41).unwrap().failures == 0 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(host.journal_state(41).unwrap().pending.is_some());
        append_indexed(&host, &first, 1, 1, 1, 9); // SQL durability remains available during a pending archive.
        wait_archive(&host, 42, 1);
        wait_archive(&host, 41, 2);
        assert!(host.archive_status(41).unwrap().failures >= 1);
        assert!(host.archive_status(41).unwrap().last_error.is_none());
        assert_eq!(host.journal_state(42).unwrap().archive_revision, 1);
        drop(host);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn background_size_trigger_and_restart_pending_do_not_wait_for_age_limit() {
        use crate::journal::{JournalObjectStore, TestStore};
        struct LostResponse {
            store: TestStore,
            lose: AtomicBool,
        }
        impl JournalObjectStore for LostResponse {
            fn read_range(
                &self,
                key: &str,
                size: u64,
                offset: u64,
                len: u64,
            ) -> Result<Vec<u8>, String> {
                self.store.read_range(key, size, offset, len)
            }
            fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
                self.store.read_optional(key, limit)
            }
            fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
                self.store.put_immutable(key, bytes)?;
                if key.contains("archive-commits") && self.lose.swap(false, Ordering::SeqCst) {
                    return Err("injected lost response".into());
                }
                Ok(())
            }
        }
        let root = test_root();
        let id = identity();
        let store = Arc::new(LostResponse {
            store: TestStore::default(),
            lose: AtomicBool::new(true),
        });
        {
            let host = KeeperHost::start(
                &root,
                "keeper-node-test".into(),
                id.clone(),
                KeeperInitialization::New,
            )
            .unwrap();
            initialize_indexed_stream(&host, &id);
            append_indexed(&host, &id, 0, 1, 1, 7);
            assert!(host
                .archive_journal(indexed_namespace(&id), store.as_ref())
                .is_err());
        }
        let mut host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::Existing,
        )
        .unwrap();
        host.enable_archive(
            store.clone(),
            ArchiveConfig {
                interval: Duration::from_secs(60),
                target_bytes: crate::journal::TARGET_SEGMENT_BYTES as u64,
            },
        );
        wait_archive(&host, 41, 1); // pending decisions resume even below both thresholds.
        drop(host);
        let mut host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            id.clone(),
            KeeperInitialization::Existing,
        )
        .unwrap();
        host.enable_archive(
            store,
            ArchiveConfig {
                interval: Duration::from_secs(60),
                target_bytes: 1,
            },
        );
        append_indexed(&host, &id, 1, 1, 1, 8);
        wait_archive(&host, 41, 2); // size threshold triggers within five seconds, not sixty.
        drop(host);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn one_regions_write_transaction_does_not_lock_another_regions_store() {
        use std::sync::mpsc;
        let root = test_root();
        let first = identity();
        let mut second = first.clone();
        second.storage_shard_id = 42;
        second.db_id = "independent".into();
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            first.clone(),
            KeeperInitialization::New,
        )
        .unwrap();
        host.register_region(second.clone()).unwrap();
        let client = RpcClient::default();
        for id in [&first, &second] {
            let (decision, bytes) = catalog_commit(id, 1, None, [8; 32], 0, [0; 32]);
            client
                .initialize_base(
                    host.endpoint(),
                    id,
                    InitializeBaseParams {
                        decision_id: decision,
                        catalog_commit_bytes: bytes,
                        manifest_digest: [8; 32],
                        page_size: 4096,
                        logical_page_count: 1,
                    },
                )
                .unwrap();
        }
        let database = host
            .service
            .region(first.storage_shard_id)
            .unwrap()
            .region_log
            .database();
        let held = database.begin_write().unwrap();
        let (sender, receiver) = mpsc::channel();
        let endpoint = host.endpoint().to_string();
        let request = commit_request(&first, 0, 1, 1);
        let blocked = std::thread::spawn(move || {
            sender
                .send(TcpKeeperTransport::default().append_commit(&endpoint, &request))
                .unwrap();
        });
        let (other_sender, other_receiver) = mpsc::channel();
        let endpoint = host.endpoint().to_string();
        let request = commit_request(&second, 0, 1, 1);
        let independent = std::thread::spawn(move || {
            other_sender
                .send(TcpKeeperTransport::default().append_commit(&endpoint, &request))
                .unwrap();
        });
        assert!(other_receiver
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .is_ok());
        assert!(matches!(
            receiver.recv_timeout(Duration::from_millis(50)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        drop(held);
        assert!(receiver
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .is_ok());
        blocked.join().unwrap();
        independent.join().unwrap();
        drop(host);
        drop(database);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn region_archives_and_pending_decisions_are_independent() {
        use crate::journal::{self, JournalObjectStore};
        struct LostResponse {
            store: journal::TestStore,
            lose: AtomicBool,
        }
        impl JournalObjectStore for LostResponse {
            fn read_range(
                &self,
                key: &str,
                size: u64,
                offset: u64,
                length: u64,
            ) -> Result<Vec<u8>, String> {
                self.store.read_range(key, size, offset, length)
            }
            fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
                self.store.put_immutable(key, bytes)?;
                if key.contains("/regions/41/")
                    && key.contains("/archive-commits/")
                    && self.lose.swap(false, Ordering::SeqCst)
                {
                    return Err("injected lost archive response".into());
                }
                Ok(())
            }
            fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
                self.store.read_optional(key, limit)
            }
        }
        let root = test_root();
        let first = identity();
        let mut second = first.clone();
        second.storage_shard_id = 42;
        second.shard_incarnation = 2;
        second.db_id = "archive-second".into();
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            first.clone(),
            KeeperInitialization::New,
        )
        .unwrap();
        host.register_region(second.clone()).unwrap();
        let client = RpcClient::default();
        for id in [&first, &second] {
            let (decision, bytes) = catalog_commit(id, 1, None, [8; 32], 0, [0; 32]);
            client
                .initialize_base(
                    host.endpoint(),
                    id,
                    InitializeBaseParams {
                        decision_id: decision,
                        catalog_commit_bytes: bytes,
                        manifest_digest: [8; 32],
                        page_size: 4096,
                        logical_page_count: 1,
                    },
                )
                .unwrap();
            TcpKeeperTransport::default()
                .append_commit(host.endpoint(), &commit_request(id, 0, 1, 1))
                .unwrap();
        }
        let namespace = |id: &WalIdentityV1| journal::Namespace {
            cluster_id: "keeper-node-test".into(),
            region_id: id.storage_shard_id,
            incarnation: id.shard_incarnation,
        };
        let store = LostResponse {
            store: journal::TestStore::default(),
            lose: AtomicBool::new(true),
        };
        assert!(host
            .archive_journal(namespace(&first), &store)
            .unwrap_err()
            .contains("lost archive response"));
        assert!(host.journal_state(41).unwrap().pending.is_some());
        assert_eq!(host.journal_state(42).unwrap().archive_revision, 0);
        assert_eq!(
            host.archive_journal(namespace(&second), &store)
                .unwrap()
                .unwrap()
                .revision,
            1
        );
        assert!(host.journal_state(41).unwrap().pending.is_some());
        assert_eq!(
            host.archive_journal(namespace(&first), &store)
                .unwrap()
                .unwrap()
                .revision,
            1
        );
        for id in [&first, &second] {
            let state = host.journal_state(id.storage_shard_id).unwrap();
            assert_eq!(state.archive_revision, 1);
            assert_eq!(state.archived_seq, state.region_seq);
            assert_eq!(state.unarchived_bytes, 0);
            assert!(state.pending.is_none());
            let mut identities = Vec::new();
            let (revision, seq) = journal::replay_archive(&store, &namespace(id), |event| {
                identities.push(event.payload.identity()?);
                Ok(())
            })
            .unwrap();
            assert_eq!((revision, seq), (1, 2));
            assert!(identities.iter().all(|actual| actual == id));
        }
        assert_eq!(
            client
                .region_view(host.endpoint(), &first)
                .unwrap()
                .base_lsn,
            0
        );
        assert_eq!(
            client
                .region_view(host.endpoint(), &second)
                .unwrap()
                .base_lsn,
            0
        );
        drop(host);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn failed_registration_stays_unroutable_and_retries_without_reopening_storage() {
        let root = test_root();
        let first = identity();
        let mut second = first.clone();
        second.storage_shard_id = 42;
        second.db_id = "unpublished".into();
        {
            let host = KeeperHost::start(
                &root,
                "keeper-node-test".into(),
                first.clone(),
                KeeperInitialization::New,
            )
            .unwrap();
            host.runtime
                .as_ref()
                .unwrap()
                .block_on(host.service.meta_raft.shutdown())
                .unwrap();
            for _ in 0..2 {
                let error = host.register_region(second.clone()).unwrap_err();
                assert!(!error.contains("already open"), "{error}");
                assert_eq!(host.hosted_regions(), vec![41]);
                assert!(host.service.region(42).is_err());
            }
            assert_eq!(host.service.regions.read().unwrap().len(), 2);
        }
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            first,
            KeeperInitialization::Existing,
        )
        .unwrap();
        assert_eq!(host.hosted_regions(), vec![41]);
        host.register_region(second).unwrap();
        assert_eq!(host.hosted_regions(), vec![41, 42]);
        drop(host);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn interrupted_region_registration_and_meta_snapshot_recover_all_groups() {
        use openraft::storage::RaftSnapshotBuilder;
        let root = test_root();
        let first = identity();
        let mut second = first.clone();
        second.storage_shard_id = 42;
        second.db_id = "second".into();
        let mut third = first.clone();
        third.storage_shard_id = 43;
        third.db_id = "third".into();
        {
            let host = KeeperHost::start(
                &root,
                "keeper-node-test".into(),
                first.clone(),
                KeeperInitialization::New,
            )
            .unwrap();
            let runtime = host.runtime.as_ref().unwrap();
            // Crash after local initialization, before publishing Meta registration.
            let (_, path) = prepare_keeper_paths(&root, second.storage_shard_id).unwrap();
            let log = RedbLogStore::open(&path).unwrap();
            let state = PersistentStateMachine::create(
                log.database(),
                NODE_ID,
                GroupState::region(second.clone(), &[]).unwrap(),
            )
            .unwrap();
            drop(state);
            drop(log);
            host.register_region(second.clone()).unwrap();
            // Crash after durable Meta publication, before inserting the live service.
            let pending = runtime
                .block_on(open_region(
                    &root,
                    &third,
                    false,
                    None,
                    host.service.meta_state.clone(),
                ))
                .unwrap();
            runtime
                .block_on(install_cluster_map(
                    &host.service.meta_raft,
                    &host.service.meta_state,
                    "keeper-node-test".into(),
                    host.endpoint().into(),
                    Some(third.clone()),
                ))
                .unwrap();
            runtime.block_on(pending.region_raft.shutdown()).unwrap();
            drop(pending);
            assert_eq!(host.hosted_regions(), vec![41, 42]);
            let mut state = host.service.meta_state.clone();
            runtime.block_on(state.build_snapshot()).unwrap();
        }
        let host = KeeperHost::start(
            &root,
            "keeper-node-test".into(),
            second,
            KeeperInitialization::Existing,
        )
        .unwrap();
        assert_eq!(host.hosted_regions(), vec![41, 42, 43]);
        let map = TcpKeeperTransport::default()
            .get_cluster_map(host.endpoint(), "keeper-node-test")
            .unwrap();
        assert_eq!(map.keepers.len(), 1);
        assert_eq!(
            map.regions.iter().map(|r| r.region_id).collect::<Vec<_>>(),
            vec![41, 42, 43]
        );
        for id in [&first, &third] {
            host.validate_region(id).unwrap();
            assert_eq!(
                host.journal_state(id.storage_shard_id).unwrap().region_seq,
                0
            );
        }
        drop(host);
        fs::remove_dir_all(root).unwrap();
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
