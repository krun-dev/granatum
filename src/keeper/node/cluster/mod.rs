//! Explicit multi-node startup and persistent node identity.
use super::*;
mod admin;
mod routing;
mod types;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::io::Write;
use std::net::TcpListener;
use types::validate_endpoint;
pub use types::{KeeperNodeConfig, RaftAdminAction, RaftGroup, RaftGroupStatus};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeIdentity {
    version: u32,
    cluster_id: String,
    node_id: NodeId,
    endpoint: String,
    regions: BTreeMap<u64, WalIdentityV1>,
}
pub(super) struct ClusterRuntime {
    root: PathBuf,
    config: KeeperNodeConfig,
    identity: Mutex<NodeIdentity>,
    management: tokio::sync::Mutex<()>,
    peer_rpc: crate::keeper::rpc::RpcClient,
    route_probe: AtomicU64,
    shared_wal: Option<Arc<crate::keeper::log::SharedWal>>,
}
impl ClusterRuntime {
    fn save(&self, identity: &NodeIdentity) -> Result<(), String> {
        let parent = self.root.join("keeper");
        let path = parent.join("node.json.next");
        reject_symlink_components(&path, "node identity staging", true)?;
        let mut file = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)
            .map_err(|e| e.to_string())?;
        file.write_all(&serde_json::to_vec(identity).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
        file.sync_all().map_err(|e| e.to_string())?;
        fs::rename(path, parent.join("node.json")).map_err(|e| e.to_string())?;
        fs::File::open(parent)
            .and_then(|f| f.sync_all())
            .map_err(|e| e.to_string())
    }
    async fn open_region(
        &self,
        seed: &WalIdentityV1,
        meta: PersistentStateMachine,
    ) -> Result<Arc<RegionService>, String> {
        let journal_maintenance = config::JournalMaintenanceConfig::from_env()?;
        let (_, path) = prepare_keeper_paths(&self.root, seed.storage_shard_id)?;
        let exists = inspect_keeper_store_file(&path, "Region store")?;
        {
            let node = self.identity.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(old) = node.regions.get(&seed.storage_shard_id) {
                if old != seed || !exists {
                    return Err(
                        "persisted local Region identity changed or its Raft store is missing"
                            .into(),
                    );
                }
            }
        }
        let log = if let Some(wal) = &self.shared_wal {
            FileLogStore::open_shared(&path, wal.clone(), seed.storage_shard_id)?
        } else {
            FileLogStore::open(&path)?
        };
        #[cfg(feature = "benchmarks")]
        log.set_commit_trace_region((seed.storage_shard_id, seed.shard_incarnation));
        let state = if exists {
            PersistentStateMachine::open_existing(log.database(), self.config.node_id)?
        } else {
            PersistentStateMachine::create(
                log.database(),
                self.config.node_id,
                GroupState::region(seed.clone(), &[])?,
            )?
        };
        if state.region_identity().await? != (seed.storage_shard_id, seed.shard_incarnation) {
            return Err("Region identity mismatch".into());
        }
        let raft = self
            .raft(
                RaftGroup::Region {
                    region_id: seed.storage_shard_id,
                    incarnation: seed.shard_incarnation,
                },
                log.clone(),
                state.clone(),
            )
            .await?;
        {
            let mut node = self.identity.lock().unwrap_or_else(|e| e.into_inner());
            node.regions.insert(seed.storage_shard_id, seed.clone());
            self.save(&node)?;
        }
        Ok(Arc::new(RegionService {
            writer_leases: Mutex::default(),
            read_index_barrier: service::ReadIndexBarrier::default(),
            node_id: self.config.node_id,
            journal_maintenance,
            ready: AtomicBool::new(false),
            archive_lock: Mutex::new(()),
            archive_publish_lock: Mutex::new(()),
            recovery_cache: Mutex::new(None),
            recovery_lock: Mutex::new(()),
            recovery_queue: Mutex::new(recovery::RecoveryQueue::default()),
            compaction_lock: Mutex::new(()),
            archive_status: Mutex::new(ArchiveStatus::default()),
            compaction_status: Mutex::new(CompactionStatus::default()),
            region_id: seed.storage_shard_id,
            incarnation: seed.shard_incarnation,
            region_raft: raft,
            meta_state: meta,
            region_state: state,
            #[cfg(test)]
            region_log: log,
            client_writes: AtomicU64::new(0),
            commit_gateway: std::sync::Arc::new(crate::keeper::node::gateway::CommitGateway::new()),
            rpc_requests: AtomicU64::new(0),
            page_read_requests: AtomicU64::new(0),
        }))
    }
    async fn raft(
        &self,
        group: RaftGroup,
        log: FileLogStore,
        state: PersistentStateMachine,
    ) -> Result<AppRaft, String> {
        let snapshot_logs = std::env::var("GRANATUM_RAFT_SNAPSHOT_LOGS")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(65536);
        let config = Config {
            cluster_name: format!(
                "{}:{group:?}",
                self.identity
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .cluster_id
            ),
            heartbeat_interval: 300,
            election_timeout_min: 1500,
            election_timeout_max: 3000,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(snapshot_logs),
            broadcast_submitted_on_append: Some(true),
            max_in_snapshot_log_to_keep: 64,
            max_payload_entries: 256,
            snapshot_max_chunk_size: 1024 * 1024,
            // The final chunk also validates and durably installs the full snapshot.
            install_snapshot_timeout: crate::keeper::rpc::DEFAULT_RPC_TIMEOUT.as_millis() as u64,
            ..Config::default()
        }
        .validate()
        .map_err(|e| e.to_string())?;
        let cluster = self
            .identity
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cluster_id
            .clone();
        Raft::new(
            self.config.node_id,
            Arc::new(config),
            PeerNetworkFactory::new(&cluster, group, self.peer_rpc.clone()),
            log,
            state,
        )
        .await
        .map_err(|e| e.to_string())
    }
}

impl KeeperHost {
    /// Starts without waiting for a leader so peers can be brought up sequentially.
    /// Exactly one fresh node bootstraps the common initial membership.
    pub fn start_node(
        root: &Path,
        cluster_id: String,
        config: KeeperNodeConfig,
    ) -> Result<Self, String> {
        let listener = TcpListener::bind(&config.listen).map_err(|e| e.to_string())?;
        Self::start_node_from_listener(root, cluster_id, config, listener)
    }

    pub(super) fn start_node_from_listener(
        root: &Path,
        cluster_id: String,
        config: KeeperNodeConfig,
        listener: TcpListener,
    ) -> Result<Self, String> {
        config.validate()?;
        if cluster_id.is_empty()
            || cluster_id.len() > 255
            || cluster_id
                .bytes()
                .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        {
            return Err("invalid cluster id".into());
        }
        let seed = &config.regions[0];
        let (meta_path, _) = prepare_keeper_paths(root, seed.storage_shard_id)?;
        let lock_path = root.join("keeper/host.lock");
        reject_symlink_components(&lock_path, "Keeper lock", true)?;
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)
            .map_err(|e| e.to_string())?;
        lock.try_lock()
            .map_err(|e| format!("Keeper root is already open: {e}"))?;
        let marker = root.join("keeper/node.json");
        reject_symlink_components(&marker, "node identity", true)?;
        let exists = inspect_keeper_store_file(&meta_path, "Meta store")?;
        let identity = if marker.exists() {
            let node: NodeIdentity =
                serde_json::from_slice(&fs::read(&marker).map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
            if node.version != 1
                || node.cluster_id != cluster_id
                || node.node_id != config.node_id
                || node.endpoint != config.advertise
                || !exists
            {
                return Err(
                    "Keeper root identity/endpoint mismatch or Meta Raft store missing".into(),
                );
            }
            node
        } else {
            if exists {
                return Err(
                    "explicit node configuration requires a matching persisted node identity"
                        .into(),
                );
            }
            NodeIdentity {
                version: 1,
                cluster_id: cluster_id.clone(),
                node_id: config.node_id,
                endpoint: config.advertise.clone(),
                regions: BTreeMap::new(),
            }
        };
        let shared_wal = if std::env::var("GRANATUM_SHARED_WAL").as_deref() != Ok("0") {
            Some(crate::keeper::log::SharedWal::open(
                root.join("keeper/shared-wal"),
            )?)
        } else {
            None
        };
        let cluster = Arc::new(ClusterRuntime {
            root: root.into(),
            config: config.clone(),
            identity: Mutex::new(identity),
            management: tokio::sync::Mutex::new(()),
            peer_rpc: crate::keeper::rpc::RpcClient::default(),
            route_probe: AtomicU64::new(0),
            shared_wal,
        });
        cluster.save(&cluster.identity.lock().unwrap_or_else(|e| e.into_inner()))?;
        let runtime = Builder::new_multi_thread()
            .worker_threads(keeper_worker_threads())
            .thread_name("granatum-raft")
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let log = FileLogStore::open(&meta_path)?;
        let meta = if exists {
            PersistentStateMachine::open_existing(log.database(), config.node_id)?
        } else {
            PersistentStateMachine::create(log.database(), config.node_id, GroupState::meta())?
        };
        let raft = runtime.block_on(cluster.raft(RaftGroup::Meta, log, meta.clone()))?;
        let mut seeds = runtime.block_on(meta.registered_regions())?;
        for seed in &config.regions {
            if seeds.get(&seed.storage_shard_id).is_some_and(|s| s != seed) {
                return Err("configured Region seed differs from Meta registration".into());
            }
            seeds.insert(seed.storage_shard_id, seed.clone());
        }
        let mut regions = BTreeMap::new();
        for seed in seeds.values() {
            regions.insert(
                seed.storage_shard_id,
                runtime.block_on(cluster.open_region(seed, meta.clone()))?,
            );
        }
        let service = Arc::new(KeeperService {
            node_id: config.node_id,
            distributed: true,
            cluster: Some(cluster),
            handle: runtime.handle().clone(),
            cluster_id: cluster_id.clone(),
            meta_raft: raft,
            meta_state: meta,
            regions: RwLock::new(regions),
            archive_reader: RwLock::new(None),
        });
        let server = RpcServer::from_listener_on_runtime(
            listener,
            service.clone(),
            runtime.handle().clone(),
        )?;
        if config.bootstrap
            && !runtime
                .block_on(service.meta_raft.is_initialized())
                .map_err(|e| e.to_string())?
        {
            let members = config
                .initial_members
                .iter()
                .map(|(&id, e)| (id, BasicNode::new(e)))
                .collect::<BTreeMap<_, _>>();
            let regions = service
                .regions
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .map(|r| r.region_raft.clone())
                .collect::<Vec<_>>();
            runtime.block_on(async {
                for raft in std::iter::once(service.meta_raft.clone()).chain(regions) {
                    if !raft.is_initialized().await.map_err(|e| e.to_string())? {
                        raft.initialize(members.clone())
                            .await
                            .map_err(|e| e.to_string())?;
                    }
                }
                Ok::<_, String>(())
            })?;
        }
        let control = start_control(service.clone(), runtime.handle().clone());
        Ok(Self {
            root: root.into(),
            management: Mutex::new(()),
            endpoint: config.advertise,
            server: Some(server),
            service,
            runtime: Some(runtime),
            archiver: None,
            recovery_worker: None,
            compactor: None,
            control: Some(control),
            _cluster_lock: Some(lock),
        })
    }
    pub fn node_id(&self) -> NodeId {
        self.service.node_id
    }
    pub fn raft_admin(
        &self,
        group: RaftGroup,
        action: RaftAdminAction,
    ) -> Result<RaftGroupStatus, RpcError> {
        let rpc = crate::keeper::rpc::RpcClient::default();
        match rpc.call(
            self.endpoint(),
            RpcRequest::RaftAdmin {
                cluster_id: self.service.cluster_id.clone(),
                group,
                action,
            },
        )? {
            RpcResponse::RaftStatus(status) => Ok(status),
            _ => Err(RpcError::Protocol("unexpected Raft admin response".into())),
        }
    }
}

fn start_control(service: Arc<KeeperService>, handle: Handle) -> BackgroundWorker {
    let stop: WorkerSignal = Arc::new((Mutex::new(false), Condvar::new()));
    let signal = stop.clone();
    let worker = std::thread::spawn(move || loop {
        if *signal.0.lock().unwrap_or_else(|e| e.into_inner()) {
            break;
        }
        let _ = handle.block_on(async {
            tokio::time::timeout(Duration::from_secs(2), service.reconcile_cluster()).await
        });
        let guard = signal.0.lock().unwrap_or_else(|e| e.into_inner());
        if *guard {
            break;
        }
        let _guard = signal
            .1
            .wait_timeout(guard, Duration::from_millis(100))
            .unwrap_or_else(|e| e.into_inner());
    });
    BackgroundWorker {
        stop,
        worker: Some(worker),
    }
}
