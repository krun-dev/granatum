use crate::keeper::{ClusterMap, KeeperNode, RegionRoute, RpcError};
use crate::keeper_rpc::{
    CommittedRegionRecord, KeeperMetrics, RegionView, RpcHandler, RpcRequest, RpcResponse,
    RpcServer,
};
use crate::protocol::{RaftCommandV1, WalIdentityV1};
use crate::raft_state::{
    decode_response, encode_request, GroupState, PersistentStateMachine, RaftAppRequest,
    RaftAppResponse,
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
use std::io;
use std::path::Path;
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
    Restored { commands: Vec<Vec<u8>> },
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
            RpcRequest::AppendCommit(request) => {
                self.check_region(request.region_id)?;
                match self
                    .write_region(RaftAppRequest::Commit { request })
                    .await?
                {
                    RaftAppResponse::Commit(result) => result.map(RpcResponse::CommitReceipt),
                    response => Err(unexpected_raft_response("Commit", response)),
                }
            }
            RpcRequest::GetCommitStatus(request) => {
                self.check_region(request.region_id)?;
                self.linearizable_region().await?;
                let term = self.region_raft.metrics().borrow().current_term;
                let status = self.region_state.commit_status(&request, term).await?;
                Ok(RpcResponse::CommitStatus(status))
            }
            RpcRequest::FetchRegionRecords {
                region_id,
                after_lsn,
            } => {
                self.check_region(region_id)?;
                self.linearizable_region().await?;
                let commands = self
                    .region_state
                    .records_after(after_lsn)
                    .await
                    .map_err(RpcError::Protocol)?;
                let mut records = Vec::with_capacity(commands.len());
                for command in commands {
                    let decoded = RaftCommandV1::decode(&command).map_err(RpcError::Protocol)?;
                    let RaftCommandV1::CommitWal(record) = decoded else {
                        return Err(RpcError::Protocol(
                            "Region record index contains a non-CommitWal command".into(),
                        ));
                    };
                    records.push(CommittedRegionRecord {
                        region_id,
                        commit_lsn: record.commit_lsn,
                        request_id: record.request_id,
                        request_digest: record.request_digest,
                        command,
                    });
                }
                Ok(RpcResponse::RegionRecords(records))
            }
            RpcRequest::RegionView { region_id } => {
                self.check_region(region_id)?;
                self.linearizable_region().await?;
                let state = self
                    .region_state
                    .region_view()
                    .await
                    .map_err(RpcError::Protocol)?;
                let metrics = self.region_raft.metrics().borrow().clone();
                Ok(RpcResponse::RegionView(RegionView {
                    region_id,
                    placement_epoch: state.identity.placement_epoch,
                    leader_id: metrics.current_leader.unwrap_or(NODE_ID),
                    term: metrics.current_term.max(1),
                    base_lsn: state.base_lsn,
                    base_manifest_digest: state.base_manifest_digest,
                    archived_lsn: state.archived_lsn,
                    commit_lsn: state.commit_lsn,
                    writer_epoch: state.writer_epoch,
                    wal_generation: state.wal_generation,
                    commit_digest: state.commit_digest,
                }))
            }
            RpcRequest::ConfirmArchive {
                region_id,
                placement_epoch,
                lsn,
                digest,
            } => {
                self.check_region(region_id)?;
                match self
                    .write_region(RaftAppRequest::ConfirmArchive {
                        region_id,
                        placement_epoch,
                        archived_lsn: lsn,
                        archived_commit_digest: digest,
                    })
                    .await?
                {
                    RaftAppResponse::Archive(result) => {
                        result.map(|archived_lsn| RpcResponse::ArchiveConfirmed {
                            region_id,
                            archived_lsn,
                        })
                    }
                    response => Err(unexpected_raft_response("ConfirmArchive", response)),
                }
            }
            RpcRequest::SealGeneration {
                region_id,
                placement_epoch,
                new_generation,
                base_lsn,
                base_manifest_digest,
            } => {
                self.check_region(region_id)?;
                match self
                    .write_region(RaftAppRequest::SealGeneration {
                        region_id,
                        placement_epoch,
                        new_generation,
                        base_lsn,
                        base_manifest_digest,
                    })
                    .await?
                {
                    RaftAppResponse::Generation(result) => {
                        result.map(|generation| RpcResponse::GenerationSealed {
                            region_id,
                            generation,
                        })
                    }
                    response => Err(unexpected_raft_response("SealGeneration", response)),
                }
            }
            RpcRequest::Metrics { region_id } => {
                self.check_region(region_id)?;
                let region = self.region_raft.metrics().borrow().clone();
                let meta_applied = self.meta_state.last_applied_index().await;
                let mut log = self.region_log.clone();
                let committed = log
                    .read_committed()
                    .await
                    .map_err(|error| RpcError::Unavailable(format!("read Raft commit: {error}")))?;
                Ok(RpcResponse::Metrics(KeeperMetrics {
                    node_id: NODE_ID,
                    current_leader: region.current_leader,
                    term: region.current_term,
                    last_log_index: region.last_log_index,
                    committed_index: committed.map(|log_id| log_id.index),
                    applied_index: region.last_applied.map(|log_id| log_id.index),
                    meta_applied_index: (meta_applied != 0).then_some(meta_applied),
                    client_writes: self.client_writes.load(Ordering::Relaxed),
                    rpc_requests: self.rpc_requests.load(Ordering::Relaxed),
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

impl KeeperHost {
    pub fn start(
        root: &Path,
        cluster_id: String,
        identity: WalIdentityV1,
        initialization: KeeperInitialization,
    ) -> Result<Self, String> {
        identity.validate()?;
        let region_id = identity.storage_shard_id;
        let meta_path = root.join("keeper/meta/raft.redb");
        let region_path = root.join(format!("keeper/regions/{region_id}/raft.redb"));
        let meta_exists = meta_path.exists();
        let region_exists = region_path.exists();
        match &initialization {
            KeeperInitialization::New | KeeperInitialization::Restored { .. }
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
            KeeperInitialization::Restored { commands } => (
                PersistentStateMachine::create(meta_log.database(), NODE_ID, GroupState::meta())?,
                PersistentStateMachine::create(
                    region_log.database(),
                    NODE_ID,
                    GroupState::region(identity.clone(), &commands)?,
                )?,
            ),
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
                identity.placement_epoch,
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
    let config = Config {
        cluster_name: cluster_name.to_string(),
        snapshot_policy: SnapshotPolicy::Never,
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
    placement_epoch: u64,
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
            && map.regions
                == vec![RegionRoute {
                    region_id,
                    members: vec![NODE_ID],
                    leader_hint: Some(NODE_ID),
                    placement_epoch,
                }]
    });
    if same {
        return Ok(());
    }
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
            placement_epoch,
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
    use crate::keeper_rpc::{RpcClient, TcpKeeperTransport};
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

    fn commit_request(identity: &WalIdentityV1) -> AppendCommitRequest {
        let mut record = crate::protocol::tests::record(0, 1, 1);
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

    #[test]
    fn tcp_request_traverses_meta_and_region_raft_and_survives_restart() {
        let root = test_root();
        let identity = identity();
        let request = commit_request(&identity);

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
            let receipt = transport.append_commit(host.endpoint(), &request).unwrap();
            assert_eq!(receipt.commit_lsn, 1);

            let client = RpcClient::default();
            let view = client
                .region_view(host.endpoint(), identity.storage_shard_id)
                .unwrap();
            assert_eq!(view.commit_lsn, 1);
            client
                .confirm_archive(
                    host.endpoint(),
                    identity.storage_shard_id,
                    identity.placement_epoch,
                    view.commit_lsn,
                    view.commit_digest,
                )
                .unwrap();
            client
                .seal_generation(
                    host.endpoint(),
                    identity.storage_shard_id,
                    identity.placement_epoch,
                    2,
                    view.commit_lsn,
                    [9; 32],
                )
                .unwrap();

            let metrics = client
                .metrics(host.endpoint(), identity.storage_shard_id)
                .unwrap();
            assert_eq!(metrics.current_leader, Some(NODE_ID));
            assert!(!metrics.embedded_transport);
            assert!(metrics.meta_applied_index.is_some_and(|index| index > 0));
            assert!(metrics.applied_index.is_some_and(|index| index > 0));
            assert_eq!(metrics.committed_index, metrics.applied_index);
            assert_eq!(metrics.client_writes, 3);
            assert!(metrics.rpc_requests >= 6);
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
                transport.get_commit_status(host.endpoint(), &request).unwrap(),
                CommitStatus::Committed(receipt) if receipt.request_id == request.request_id
            ));
            let records = RpcClient::default()
                .fetch_region_records(host.endpoint(), identity.storage_shard_id, 0)
                .unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].command, request.command);
            assert_eq!(
                RpcClient::default()
                    .region_view(host.endpoint(), identity.storage_shard_id)
                    .unwrap()
                    .wal_generation,
                2
            );
        }

        let _ = std::fs::remove_dir_all(root);
    }
}
