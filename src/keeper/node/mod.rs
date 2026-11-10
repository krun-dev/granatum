mod archive;
#[cfg(feature = "benchmarks")]
mod benchmark;
mod cluster;
mod compaction;
mod config;
mod gateway;
mod history_gc;
mod network;
mod recovery;
mod service;
mod session;
mod workers;
use crate::keeper::client::{ClusterMap, KeeperNode, RegionRoute, RpcError, MAX_HOSTED_REGIONS};
use crate::keeper::log::{FileLogStore, NodeId, RaftTypeConfig};
use crate::keeper::rpc::{
    CommittedRegionRecord, KeeperMetrics, ReadPageEntry, ReadPageResult,
    RegionRecordsPage as RpcRegionRecordsPage, RegionView, RpcHandler, RpcRequest, RpcResponse,
    RpcServer, MAX_REGION_FETCH_BYTES, MAX_REGION_FETCH_RECORDS,
};
use crate::keeper::state::{
    decode_response, encode_request, GroupState, PersistentStateMachine, RaftAppRequest,
    RaftAppResponse, RegionCheckpoint,
};
use crate::model::protocol::{RaftCommandV1, WalIdentityV1};
use crate::storage::reader::PageLookup;
use crate::support::path_safety::reject_symlink_components;
use archive::archive_region;
pub use cluster::{KeeperNodeConfig, RaftAdminAction, RaftGroup, RaftGroupStatus};
use compaction::compact_database;
pub use config::{ArchiveConfig, ArchiveStatus, CompactionResult, CompactionStatus};
use network::PeerNetworkFactory;
use openraft::error::{RPCError as RaftRpcError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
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
use workers::{BackgroundWorker, WorkerSignal};

const NODE_ID: NodeId = 1;
const LEADER_WAIT: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub enum KeeperInitialization {
    New,
    Existing,
    RestoredCheckpoint {
        checkpoint: Box<RegionCheckpoint>,
    },
    Recovered {
        state: Box<crate::formats::recovery::RecoveryState>,
        root: Box<crate::formats::recovery::RecoveryRoot>,
    },
}

type AppRaft = Raft<RaftTypeConfig>;

struct KeeperService {
    node_id: NodeId,
    distributed: bool,
    cluster: Option<Arc<cluster::ClusterRuntime>>,
    handle: Handle,
    cluster_id: String,
    meta_raft: AppRaft,
    meta_state: PersistentStateMachine,
    regions: RwLock<BTreeMap<u64, Arc<RegionService>>>,
    archive_reader: RwLock<Option<Arc<crate::storage::reader::ArchiveReader>>>,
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
    writer_leases: tokio::sync::Mutex<session::LeaseAuthority>,
    node_id: NodeId,
    journal_maintenance: config::JournalMaintenanceConfig,
    ready: AtomicBool,
    archive_lock: Mutex<()>,
    recovery_cache: Mutex<Option<crate::formats::recovery::RecoveryState>>,
    recovery_lock: Mutex<()>,
    recovery_queue: Mutex<recovery::RecoveryQueue>,
    compaction_lock: Mutex<()>,
    archive_status: Mutex<ArchiveStatus>,
    compaction_status: Mutex<CompactionStatus>,
    region_id: u64,
    incarnation: u64,
    region_raft: AppRaft,
    meta_state: PersistentStateMachine,
    region_state: PersistentStateMachine,
    #[cfg(test)]
    region_log: FileLogStore,
    client_writes: AtomicU64,
    rpc_requests: AtomicU64,
    fetch_rpc_requests: AtomicU64,
    page_read_requests: AtomicU64,
    /// Group-commit gateway: concurrent Commit RPCs share one Raft
    /// append/fsync/replication. Bounded wait, no protocol changes beyond the
    /// CommitBatch Raft command.
    commit_gateway: std::sync::Arc<crate::keeper::node::gateway::CommitGateway>,
}

pub struct KeeperHost {
    root: PathBuf,
    management: Mutex<()>,
    endpoint: String,
    server: Option<RpcServer>,
    service: Arc<KeeperService>,
    runtime: Option<Runtime>,
    archiver: Option<BackgroundWorker>,
    recovery_worker: Option<BackgroundWorker>,
    compactor: Option<BackgroundWorker>,
    control: Option<BackgroundWorker>,
    _cluster_lock: Option<std::fs::File>,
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
    Ok((
        meta.join("state.checkpoint"),
        region.join("state.checkpoint"),
    ))
}

impl KeeperHost {
    pub fn collect_history(
        &self,
        namespace: &crate::formats::journal::Namespace,
        store: &dyn crate::storage::objects::ObjectStore,
        now: i64,
        retention_secs: u64,
    ) -> Result<(usize, bool), String> {
        history_gc::collect_history(
            &self.service,
            self.runtime.as_ref().ok_or("Keeper is stopping")?.handle(),
            namespace,
            store,
            now,
            retention_secs,
        )
    }
    pub fn recovery_checkpoint(
        &self,
        namespace: crate::formats::journal::Namespace,
        store: &dyn crate::storage::objects::ObjectStore,
    ) -> Result<Option<crate::formats::recovery::RecoveryRoot>, String> {
        let region = self
            .service
            .region(namespace.region_id)
            .map_err(|e| e.to_string())?;
        if namespace.cluster_id != self.service.cluster_id
            || namespace.incarnation != region.incarnation
        {
            return Err("recovery namespace mismatch".into());
        }
        recovery::update_recovery_root(
            &region,
            self.runtime.as_ref().ok_or("Keeper is stopping")?.handle(),
            store,
            &namespace,
            true,
        )
    }
    pub(crate) fn compact(
        &self,
        identity: &WalIdentityV1,
    ) -> Result<Option<CompactionResult>, String> {
        let reader = self
            .service
            .archive_reader
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or("compaction storage is not configured")?;
        compact_database(
            &self.service,
            self.runtime.as_ref().ok_or("Keeper is stopping")?.handle(),
            identity,
            reader.object_store(),
            None,
        )
    }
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
    ) -> Result<crate::formats::journal::JournalState, String> {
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
        event: crate::formats::journal::RegionEvent,
    ) -> Result<(), String> {
        use crate::formats::journal::EventPayload;
        let identity = event.payload.identity()?;
        let region = self
            .service
            .region(identity.storage_shard_id)
            .map_err(|e| e.to_string())?;
        let request = match event.payload {
            EventPayload::RequestCompleted { .. } | EventPayload::ReceiptExpiryAdvanced { .. } => {
                return Ok(())
            }
            EventPayload::StreamCreated {
                created_at_micros: _,
                identity,
                manifest_digest,
            } => {
                let base = crate::storage::checkpoint::canonical_empty_base_metadata(
                    &identity,
                    &crate::model::sqlite_image::empty_sqlite_page(),
                )?;
                if base.manifest_digest != manifest_digest {
                    return Err("replayed EmptyBase does not match canonical stream base".into());
                }
                RaftAppRequest::InitializeBase {
                    created_at_micros: 0,
                    identity,
                    decision_id: base.decision_id,
                    catalog_commit_bytes: base.catalog_commit_bytes,
                    manifest_digest,
                    page_size: 4096,
                    logical_page_count: 1,
                }
            }
            EventPayload::BaseInstalled {
                reference,
                manifest_bytes,
                ..
            } => {
                // The diagnostic SQL replayer retains the complete WAL chain;
                // materialized bases are derived state, not new SQL changes.
                crate::formats::page_base::InstalledBase {
                    reference,
                    bytes: manifest_bytes,
                }
                .manifest()?;
                return Ok(());
            }
            EventPayload::CommitWal { command } => {
                let record = crate::model::protocol::WalTxnRecordV1::decode(&command)?;
                let bytes = RaftCommandV1::CommitWal(Box::new(record.clone())).encode()?;
                let request = crate::keeper::client::AppendCommitRequest::new(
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
            EventPayload::GcAdvanced {
                identity, floor, ..
            } => RaftAppRequest::AdvanceGc { identity, floor },
            EventPayload::ReadViewChanged {
                identity,
                token,
                owner,
                floor,
                ..
            } => RaftAppRequest::RetainView {
                identity,
                token,
                owner,
                floor,
            },
            EventPayload::WriterChanged {
                identity,
                expected_epoch,
                owner,
                ..
            } => RaftAppRequest::ChangeWriter {
                identity,
                expected_epoch,
                owner,
            },
            EventPayload::WalSessionRotated {
                identity,
                head_lsn,
                head_digest,
            } => RaftAppRequest::RotateWalSession {
                expected_writer_epoch: crate::keeper::rpc::RpcClient::default()
                    .region_view(self.endpoint(), &identity)
                    .map_err(|e| e.to_string())?
                    .writer_epoch,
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
            RaftAppResponse::ReadView(Ok(_))
            | RaftAppResponse::WriterChanged(Ok(_))
            | RaftAppResponse::Base(Ok(_))
            | RaftAppResponse::Commit(Ok(_))
            | RaftAppResponse::WalSessionRotated(Ok(_)) => Ok(()),
            response => Err(format!("journal recovery apply failed: {response:?}")),
        }
    }

    /// One bounded leader archive batch. SQL commits do not call or wait on this method.
    pub(crate) fn archive_journal(
        &self,
        namespace: crate::formats::journal::Namespace,
        store: &dyn crate::storage::objects::ObjectStore,
    ) -> Result<Option<crate::formats::journal::ArchiveResult>, String> {
        archive_region(
            &self.service,
            self.runtime.as_ref().ok_or("Keeper is stopping")?.handle(),
            namespace,
            store,
        )
    }

    pub(crate) fn bind_archive_store(
        &self,
        store: Arc<dyn crate::storage::objects::ObjectStore>,
    ) -> Result<(), String> {
        let capacity = match std::env::var("GRANATUM_BASE_DISK_CACHE_BYTES") {
            Ok(value) => value
                .parse::<u64>()
                .map_err(|_| "invalid GRANATUM_BASE_DISK_CACHE_BYTES")?,
            Err(std::env::VarError::NotPresent) => 0,
            Err(_) => return Err("invalid GRANATUM_BASE_DISK_CACHE_BYTES".into()),
        };
        let window = std::env::var("GRANATUM_BASE_FAST_WINDOW_BYTES")
            .unwrap_or_else(|_| "0".into())
            .parse::<u64>()
            .map_err(|_| "invalid GRANATUM_BASE_FAST_WINDOW_BYTES")?;
        let gets = std::env::var("GRANATUM_BASE_FAST_GETS_PER_SECOND")
            .unwrap_or_else(|_| "32".into())
            .parse::<u32>()
            .map_err(|_| "invalid GRANATUM_BASE_FAST_GETS_PER_SECOND")?;
        if window > 0 && capacity == 0 {
            return Err("fast cache requires a disk cache budget".into());
        }
        let reader = if window > 0 {
            let namespace = store
                .cache_namespace()
                .ok_or("object store has no persistent cache namespace")?;
            crate::storage::reader::ArchiveReader::with_fast_cache(
                store,
                &self.root.join("base-fast-cache-v1"),
                namespace,
                capacity,
                window,
                gets,
            )?
        } else if capacity > 0 {
            let namespace = store
                .cache_namespace()
                .ok_or("object store has no persistent cache namespace")?;
            crate::storage::reader::ArchiveReader::with_disk_cache(
                store,
                &self.root.join("object-cache-v1"),
                namespace,
                capacity,
            )?
        } else {
            crate::storage::reader::ArchiveReader::new(store)
        };
        *self
            .service
            .archive_reader
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(reader));
        Ok(())
    }

    pub(crate) fn enable_archive(
        &mut self,
        store: Arc<dyn crate::storage::objects::ObjectStore>,
        config: ArchiveConfig,
    ) -> Result<(), String> {
        self.bind_archive_store(store.clone())?;
        if self.compactor.is_none() && !config.compaction_interval.is_zero() {
            self.compactor = Some(workers::start_compactor(
                self.service.clone(),
                self.service.handle.clone(),
                store.clone(),
                config.compaction_interval,
            ));
        }
        if !config.interval.is_zero() {
            self.archiver = Some(workers::start_archiver(
                self.service.clone(),
                self.service.handle.clone(),
                store.clone(),
                config,
            ));
            if self.recovery_worker.is_none() {
                self.recovery_worker = Some(workers::start_recovery(
                    self.service.clone(),
                    self.service.handle.clone(),
                    store,
                ));
            }
        }
        Ok(())
    }
    pub(crate) fn compaction_status(&self, region_id: u64) -> Result<CompactionStatus, String> {
        let region = self.service.region(region_id).map_err(|e| e.to_string())?;
        let mut status = region
            .compaction_status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        status.enabled = self.compactor.is_some();
        Ok(status)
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
    pub(crate) fn archive_read_stats(&self) -> crate::storage::reader::ReadStats {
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
        if root.join("keeper/node.json").exists() {
            return Err("distributed Keeper roots must be opened with start_node".into());
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
        let endpoint = format!(
            "tcp://{}",
            listener.local_addr().map_err(|e| e.to_string())?
        );
        let node = EmbeddedNode {
            root,
            cluster_id: &cluster_id,
            endpoint: &endpoint,
        };
        let (meta_path, region_path) = prepare_keeper_paths(root, identity.storage_shard_id)?;
        let meta_exists = inspect_keeper_store_file(&meta_path, "Meta Raft store")?;
        let region_exists = inspect_keeper_store_file(&region_path, "Region Raft store")?;
        match &initialization {
            KeeperInitialization::New
            | KeeperInitialization::RestoredCheckpoint { .. }
            | KeeperInitialization::Recovered { .. }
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
        let meta_log = FileLogStore::open(&meta_path)?;
        let meta_state = if meta_exists {
            PersistentStateMachine::open_existing(meta_log.database(), NODE_ID)?
        } else {
            PersistentStateMachine::create(meta_log.database(), NODE_ID, GroupState::meta())?
        };
        let meta_raft = runtime.block_on(start_group(
            "granatum-meta",
            node,
            RaftGroup::Meta,
            meta_log,
            meta_state.clone(),
        ))?;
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
        let (checkpoint, recovered) = match initialization {
            KeeperInitialization::RestoredCheckpoint { checkpoint } => {
                if checkpoint.identity != identity {
                    return Err("restored Region checkpoint identity mismatch".into());
                }
                (Some(checkpoint), None)
            }
            KeeperInitialization::Recovered { state, root } => {
                if state.namespace.cluster_id != cluster_id
                    || !state
                        .streams
                        .contains_key(&crate::model::protocol::StreamKeyV1::from(&identity))
                {
                    return Err("recovered Region namespace/seed mismatch".into());
                }
                (None, Some((state, root)))
            }
            _ => (None, None),
        };

        let mut regions = BTreeMap::new();
        if registered.is_empty() {
            let region = runtime.block_on(open_region(
                node,
                &identity,
                false,
                checkpoint,
                recovered,
                meta_state.clone(),
            ))?;
            regions.insert(identity.storage_shard_id, region);
        } else {
            for seed in registered.values() {
                let region = runtime.block_on(open_region(
                    node,
                    seed,
                    true,
                    None,
                    None,
                    meta_state.clone(),
                ))?;
                regions.insert(seed.storage_shard_id, region);
            }
        }
        if regions[&identity.storage_shard_id].incarnation != identity.shard_incarnation {
            return Err("bootstrap Region has a stale shard incarnation".into());
        }
        let service = Arc::new(KeeperService {
            node_id: NODE_ID,
            distributed: false,
            cluster: None,
            handle: runtime.handle().clone(),
            cluster_id: cluster_id.clone(),
            meta_raft,
            meta_state,
            regions: RwLock::new(regions),
            archive_reader: RwLock::new(None),
        });
        let server = RpcServer::from_listener(listener, service.clone())?;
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
            recovery_worker: None,
            compactor: None,
            control: None,
            _cluster_lock: None,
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
        if self.service.distributed {
            return self
                .runtime
                .as_ref()
                .ok_or("Keeper is stopping")?
                .block_on(self.service.register_cluster_region(identity));
        }
        self.register_region_inner(identity, None)
    }
    pub fn register_recovered_region(
        &self,
        state: crate::formats::recovery::RecoveryState,
        root: crate::formats::recovery::RecoveryRoot,
    ) -> Result<(), String> {
        if state.namespace.cluster_id != self.service.cluster_id
            || state.namespace != root.namespace
        {
            return Err("recovered Region target cluster mismatch".into());
        }
        let identity = state
            .streams
            .values()
            .next()
            .ok_or("empty recovered Region")?
            .head
            .identity
            .clone();
        if self.hosted_regions().contains(&identity.storage_shard_id) {
            return Err("cannot import over an existing Region".into());
        }
        self.register_region_inner(identity, Some((Box::new(state), Box::new(root))))
    }
    fn register_region_inner(
        &self,
        identity: WalIdentityV1,
        recovered: Option<(
            Box<crate::formats::recovery::RecoveryState>,
            Box<crate::formats::recovery::RecoveryRoot>,
        )>,
    ) -> Result<(), String> {
        if self.service.distributed {
            return Err("offline recovery import requires an isolated embedded target; distributed bootstrap from recovery is not implemented".into());
        }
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
                EmbeddedNode {
                    root: &self.root,
                    cluster_id: &self.service.cluster_id,
                    endpoint: &self.endpoint,
                },
                seed,
                registered.contains_key(&identity.storage_shard_id),
                None,
                recovered,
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
        self.control.take();
        // Join the archive worker while RPC/Raft/storage are still alive.
        self.compactor.take();
        self.archiver.take();
        self.recovery_worker.take();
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
            self.server.take();
            runtime.shutdown_timeout(Duration::from_secs(2));
        }
    }
}

#[derive(Clone, Copy)]
struct EmbeddedNode<'a> {
    root: &'a Path,
    cluster_id: &'a str,
    endpoint: &'a str,
}

async fn start_group(
    cluster_name: &str,
    node: EmbeddedNode<'_>,
    group: RaftGroup,
    log: FileLogStore,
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
    let raft = Raft::new(
        NODE_ID,
        config,
        PeerNetworkFactory::new(
            node.cluster_id,
            group,
            crate::keeper::rpc::RpcClient::default(),
        ),
        log,
        state,
    )
    .await
    .map_err(|error| format!("start {cluster_name} Raft: {error}"))?;
    if !raft
        .is_initialized()
        .await
        .map_err(|error| format!("inspect {cluster_name} Raft: {error}"))?
    {
        raft.initialize(BTreeMap::from([(NODE_ID, BasicNode::new(node.endpoint))]))
            .await
            .map_err(|error| format!("initialize {cluster_name} Raft: {error}"))?;
    }
    wait_for_leader(&raft, cluster_name).await?;
    raft.ensure_linearizable()
        .await
        .map_err(|e| format!("recover {cluster_name} committed state: {e}"))?;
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

async fn open_region(
    node: EmbeddedNode<'_>,
    seed: &WalIdentityV1,
    require_existing: bool,
    checkpoint: Option<Box<RegionCheckpoint>>,
    recovered: Option<(
        Box<crate::formats::recovery::RecoveryState>,
        Box<crate::formats::recovery::RecoveryRoot>,
    )>,
    meta_state: PersistentStateMachine,
) -> Result<Arc<RegionService>, String> {
    let journal_maintenance = config::JournalMaintenanceConfig::from_env()?;
    let (_, path) = prepare_keeper_paths(node.root, seed.storage_shard_id)?;
    let exists = inspect_keeper_store_file(&path, "Region Raft store")?;
    if require_existing && !exists {
        return Err(format!(
            "registered Region {} is missing its durable Raft store",
            seed.storage_shard_id
        ));
    }
    let log = FileLogStore::open(&path)?;
    let state = if exists {
        PersistentStateMachine::open_existing(log.database(), NODE_ID)?
    } else if let Some((state, root)) = recovered {
        PersistentStateMachine::create_recovered(log.database(), NODE_ID, &state, &root)?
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
        node,
        RaftGroup::Region {
            region_id: seed.storage_shard_id,
            incarnation: seed.shard_incarnation,
        },
        log.clone(),
        state.clone(),
    )
    .await?;
    Ok(Arc::new(RegionService {
        writer_leases: tokio::sync::Mutex::default(),
        node_id: NODE_ID,
        journal_maintenance,
        ready: AtomicBool::new(false),
        archive_lock: Mutex::new(()),
        recovery_cache: Mutex::new(None),
        recovery_lock: Mutex::new(()),
        recovery_queue: Mutex::new(recovery::RecoveryQueue::default()),
        compaction_lock: Mutex::new(()),
        archive_status: Mutex::new(ArchiveStatus::default()),
        compaction_status: Mutex::new(CompactionStatus::default()),
        region_id: seed.storage_shard_id,
        incarnation: seed.shard_incarnation,
        region_raft: raft,
        meta_state,
        region_state: state,
        #[cfg(test)]
        region_log: log,
        client_writes: AtomicU64::new(0),
        rpc_requests: AtomicU64::new(0),
        fetch_rpc_requests: AtomicU64::new(0),
        page_read_requests: AtomicU64::new(0),
        commit_gateway: std::sync::Arc::new(gateway::CommitGateway::new()),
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
mod tests;
