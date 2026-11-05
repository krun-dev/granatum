mod base;
mod checkpoint;
mod config;
mod connection;
mod prefetch;
mod recovery;
pub(crate) mod session;
mod virtual_main;
mod wal;
use crate::keeper::client::{AppendCommitRequest, KeeperClient, KeeperClientConfig, RpcError};
use crate::keeper::node::{KeeperHost, KeeperInitialization};
use crate::keeper::rpc::{InitializeBaseParams, ReadPageResult, RpcClient, TcpKeeperTransport};
use crate::model::protocol::{
    FrozenGenerationV1, WalIdentityV1, WalTxnRecordV1, MAX_CHECKPOINT_GENERATION_BYTES,
};
use crate::storage::checkpoint::{
    self as snapshot, CheckpointSource, PublishResult, RemoteSnapshot,
};
use crate::storage::page_cache::{PageCache, PageCacheConfig, PageCachePool, PageKey, ReadOutcome};
use crate::support::failpoint;
use crate::support::path_safety::reject_symlink_components;
pub use base::MainHandle;
use base::*;
pub(crate) use config::RuntimeResourceLimits;
use config::*;
pub use config::{RuntimeConfig, StoragePolicy};
pub(crate) use connection::KeeperConnection;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

const DIRECT_IDENTITY_MARKER_VERSION: u32 = 1;
const DIRECT_IDENTITY_MARKER: &str = ".granatum-runtime-identity.json";
const DIRECT_IDENTITY_MARKER_TMP: &str = ".granatum-runtime-identity.json.tmp";
const SQLITE_PAGE_SIZE: usize = 4096;
const DEFAULT_PAGE_CACHE_BYTES: u64 = 64 * 1024 * 1024;
const DEFAULT_PAGE_CACHE_PAGES: usize = 16 * 1024;
pub(crate) const MAX_PAGE_CACHE_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
pub(crate) const MAX_PAGE_CACHE_PAGES: usize = 1_048_576;
const DEFAULT_MAX_COMPUTE_WAL_BYTES: u64 = 128 * 1024 * 1024;
const MIN_COMPUTE_WAL_BYTES: u64 = 64 * 1024;
pub(crate) const DEFAULT_WAL_SESSION_ROTATION_BYTES: u64 = MAX_CHECKPOINT_GENERATION_BYTES / 2;
// Session capacity is separate from the 64 MiB single-command protocol limit.
// A transaction may cross the rotation threshold before committing.
const MAX_COMPUTE_WAL_BYTES: u64 = 128 * 1024 * 1024;
const DEFAULT_MAX_TEMP_FILE_BYTES: u64 = 256 * 1024 * 1024;
const DEFAULT_MAX_TEMP_BYTES: u64 = 512 * 1024 * 1024;
const MAX_CONFIGURED_TEMP_BYTES: u64 = 1024 * 1024 * 1024 * 1024;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectRuntimeIdentityMarker {
    format_version: u32,
    identity: WalIdentityV1,
}

#[derive(Debug, Default)]
struct TempQuotaState {
    active_bytes: u64,
}

#[derive(Debug)]
struct TempQuota {
    max_file_bytes: u64,
    max_bytes: u64,
    state: Mutex<TempQuotaState>,
}

impl TempQuota {
    fn new(max_file_bytes: u64, max_bytes: u64) -> Result<Self, String> {
        if max_file_bytes == 0 || max_bytes == 0 || max_file_bytes > max_bytes {
            return Err(
                "temporary-file quota must be positive and no larger than the total quota"
                    .to_string(),
            );
        }
        Ok(Self {
            max_file_bytes,
            max_bytes,
            state: Mutex::new(TempQuotaState::default()),
        })
    }

    fn resize(&self, old_bytes: u64, new_bytes: u64) -> Result<(), ()> {
        if new_bytes > self.max_file_bytes {
            return Err(());
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if old_bytes > state.active_bytes {
            return Err(());
        }
        let without_file = state.active_bytes - old_bytes;
        let next = without_file.checked_add(new_bytes).ok_or(())?;
        if next > self.max_bytes {
            return Err(());
        }
        state.active_bytes = next;
        Ok(())
    }

    fn release(&self, bytes: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.active_bytes = state.active_bytes.saturating_sub(bytes);
    }

    fn active_bytes(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active_bytes
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeState {
    pub writer_epoch: u64,
    pub generation: u64,
    pub commit_lsn: u64,
    pub applied_lsn: u64,
    pub last_frame: u32,
    pub checkpointed_frame: u32,
    pub wal_salt: [u8; 8],
    pub checksum_end: [u32; 2],
    pub generation_command_bytes: u64,
    pub bootstrapping: bool,
    pub poisoned: bool,
    pub remote_reads: u64,
    pub remote_read_bytes: u64,
    pub page_cache_hits: u64,
    pub page_cache_misses: u64,
    pub bootstrap_main_writes: u64,
    pub bootstrap_main_write_bytes: u64,
    pub wal_writes: u64,
    pub wal_write_bytes: u64,
    pub wal_syncs: u64,
    pub wal_truncates: u64,
    pub temp_opens: u64,
    pub temp_reads: u64,
    pub temp_read_bytes: u64,
    pub temp_writes: u64,
    pub temp_write_bytes: u64,
    pub durable_log_appends: u64,
    pub committed_frames: u64,
    pub replayed_frames: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppendRecordError {
    CheckpointRequired {
        current_bytes: u64,
        attempted_bytes: u64,
        limit_bytes: u64,
    },
    Fatal(String),
}

impl std::fmt::Display for AppendRecordError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CheckpointRequired {
                current_bytes,
                attempted_bytes,
                limit_bytes,
            } => write!(
                formatter,
                "checkpoint required: WAL generation uses {current_bytes} bytes and the next {attempted_bytes} bytes exceed the {limit_bytes} byte limit"
            ),
            Self::Fatal(message) => formatter.write_str(message),
        }
    }
}

impl From<String> for AppendRecordError {
    fn from(message: String) -> Self {
        Self::Fatal(message)
    }
}

impl From<&str> for AppendRecordError {
    fn from(message: &str) -> Self {
        Self::Fatal(message.to_string())
    }
}

#[derive(Debug)]
pub struct Runtime {
    session: Option<session::WriterSession>,
    pub compute_dir: PathBuf,
    pub anchor_path: PathBuf,
    pub identity: WalIdentityV1,
    storage_policy: StoragePolicy,
    max_compute_wal_bytes: u64,
    wal_session_rotation_bytes: u64,
    wal_idle_rotation_bytes: u64,
    wal_idle_rotation_ms: u64,
    temp_quota: TempQuota,
    page_cache: PageCache,
    page_rpc_calls: Arc<std::sync::atomic::AtomicU64>,
    base: RwLock<BaseImage>,
    main: Arc<RwLock<virtual_main::MainDirectory>>,
    frames: Mutex<virtual_main::FrameDirectory>,
    pub(crate) wal_write_owner: Mutex<Option<std::thread::ThreadId>>,
    main_lifecycle: MainLifecycle,
    state: Mutex<RuntimeState>,
    commit_guard: Mutex<()>,
    pub(crate) request_gate: Mutex<()>,
    pub(crate) request_context:
        Mutex<Option<(std::thread::ThreadId, crate::model::request::RequestToken)>>,
    maintenance_guard: Mutex<()>,
    keeper: Arc<KeeperClient>,
    keeper_rpc: RpcClient,
    keeper_endpoint: String,
    // The connection owns the embedded Keeper host in the single-node
    // deployment. Keeping this Arc in every Runtime makes the exact same
    // Runtime usable with a process-wide shared Keeper connection.
    _keeper_connection: Arc<KeeperConnection>,
}

#[derive(Debug, Clone)]
pub struct Status {
    pub writer_epoch: u64,
    pub generation: u64,
    pub commit_lsn: u64,
    pub applied_lsn: u64,
    pub remote_reads: u64,
    pub remote_read_bytes: u64,
    pub page_cache_hits: u64,
    pub page_cache_misses: u64,
    pub bootstrap_main_writes: u64,
    pub bootstrap_main_write_bytes: u64,
    pub wal_writes: u64,
    pub wal_write_bytes: u64,
    pub wal_syncs: u64,
    pub wal_truncates: u64,
    pub temp_opens: u64,
    pub temp_reads: u64,
    pub temp_read_bytes: u64,
    pub temp_writes: u64,
    pub temp_write_bytes: u64,
    pub durable_log_appends: u64,
    pub committed_frames: u64,
    pub replayed_frames: u64,
    pub logical_db_bytes: u64,
    pub page_cache_pages: u64,
    pub page_cache_bytes: u64,
    pub page_cache_file_bytes: u64,
    pub page_cache_max_pages: u64,
    pub page_cache_max_bytes: u64,
    pub max_compute_wal_bytes: u64,
    pub wal_session_rotation_bytes: u64,
    pub wal_idle_rotation_bytes: u64,
    pub wal_idle_rotation_ms: u64,
    pub temp_active_bytes: u64,
    pub max_temp_file_bytes: u64,
    pub max_temp_bytes: u64,
}

fn sync_dir(path: &Path) -> Result<(), String> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|error| format!("sync directory {}: {error}", path.display()))
}

fn ensure_runtime_directory(path: &Path, label: &str) -> Result<(), String> {
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(format!("create {label} directory: {error}")),
    }
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| format!("inspect {label} directory: {error}"))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(format!("{label} path must be a real directory"));
    }
    Ok(())
}

fn ensure_runtime_file_slot(path: &Path, label: &str) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                return Err(format!("{label} path must be absent or a regular file"));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("inspect {label} path: {error}")),
    }
    Ok(())
}

fn ensure_direct_runtime_identity(root: &Path, identity: &WalIdentityV1) -> Result<(), String> {
    reject_symlink_components(root, "Runtime root", true)?;
    fs::create_dir_all(root).map_err(|error| format!("create Runtime root: {error}"))?;
    let metadata =
        fs::symlink_metadata(root).map_err(|error| format!("inspect Runtime root: {error}"))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err("Runtime root must be a real directory".to_string());
    }

    let expected = serde_json::to_vec(&DirectRuntimeIdentityMarker {
        format_version: DIRECT_IDENTITY_MARKER_VERSION,
        identity: identity.clone(),
    })
    .map_err(|error| format!("encode Runtime identity marker: {error}"))?;
    let marker = root.join(DIRECT_IDENTITY_MARKER);
    let temporary = root.join(DIRECT_IDENTITY_MARKER_TMP);

    match fs::symlink_metadata(&marker) {
        Ok(marker_metadata) => {
            if marker_metadata.file_type().is_symlink()
                || !marker_metadata.is_file()
                || marker_metadata.len() > 4096
            {
                return Err("Runtime identity marker must be a bounded regular file".to_string());
            }
            let actual = fs::read(&marker)
                .map_err(|error| format!("read Runtime identity marker: {error}"))?;
            let decoded: DirectRuntimeIdentityMarker = serde_json::from_slice(&actual)
                .map_err(|error| format!("decode Runtime identity marker: {error}"))?;
            if decoded.format_version != DIRECT_IDENTITY_MARKER_VERSION
                || decoded.identity != *identity
                || actual != expected
            {
                return Err(
                    "Runtime root belongs to another database identity or placement".to_string(),
                );
            }
            ensure_runtime_file_slot(&temporary, "Runtime identity marker temporary")?;
            return Ok(());
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("inspect Runtime identity marker: {error}")),
    }

    match fs::symlink_metadata(&temporary) {
        Ok(temporary_metadata) => {
            if temporary_metadata.file_type().is_symlink()
                || !temporary_metadata.is_file()
                || temporary_metadata.len() > 4096
            {
                return Err(
                    "Runtime identity marker temporary must be a bounded regular file".to_string(),
                );
            }
            let actual = fs::read(&temporary)
                .map_err(|error| format!("read Runtime identity marker temporary: {error}"))?;
            if actual != expected {
                return Err(
                    "Runtime identity marker temporary belongs to another database identity"
                        .to_string(),
                );
            }
            fs::rename(&temporary, &marker)
                .map_err(|error| format!("publish Runtime identity marker: {error}"))?;
            return sync_dir(root);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(format!(
                "inspect Runtime identity marker temporary: {error}"
            ));
        }
    }

    if fs::read_dir(root)
        .map_err(|error| format!("read Runtime root: {error}"))?
        .next()
        .is_some()
    {
        return Err("Runtime root contains state without an identity marker".to_string());
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .map_err(|error| format!("create Runtime identity marker temporary: {error}"))?;
    file.write_all(&expected)
        .and_then(|()| file.sync_all())
        .map_err(|error| format!("persist Runtime identity marker: {error}"))?;
    fs::rename(&temporary, &marker)
        .map_err(|error| format!("publish Runtime identity marker: {error}"))?;
    sync_dir(root)
}

fn prepare_runtime_directories(root: &Path) -> Result<(PathBuf, PathBuf, PathBuf), String> {
    fs::create_dir_all(root).map_err(|error| format!("create Runtime root: {error}"))?;
    let metadata =
        fs::symlink_metadata(root).map_err(|error| format!("inspect Runtime root: {error}"))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err("Runtime root must be a real directory".to_string());
    }
    let compute = root.join("compute");
    let pages = root.join("page-server");
    let wal = root.join("wal-service");
    ensure_runtime_directory(&compute, "compute")?;
    ensure_runtime_directory(&pages, "page-server")?;
    ensure_runtime_directory(&wal, "wal-service")?;
    for (path, label) in [
        (compute.join("main.anchor"), "compute anchor"),
        (compute.join("main.anchor-wal"), "compute WAL"),
        (compute.join("main.anchor-shm"), "compute shared memory"),
        (
            compute.join("main.anchor-wal.rebuild.tmp"),
            "compute WAL rebuild temporary",
        ),
        (wal.join("state"), "Runtime state"),
        (wal.join("state.tmp"), "Runtime state temporary"),
        (wal.join("generation.pending"), "generation intent"),
        (
            wal.join("generation.pending.tmp"),
            "generation intent temporary",
        ),
    ] {
        ensure_runtime_file_slot(&path, label)?;
    }
    Ok((compute, pages, wal))
}

fn file_size(path: &Path) -> u64 {
    fs::metadata(path)
        .map(|metadata| metadata.len())
        .unwrap_or(0)
}

use crate::model::sqlite_image::empty_sqlite_page;

impl Runtime {
    pub fn compaction_status(&self) -> Result<crate::keeper::node::CompactionStatus, String> {
        self._keeper_connection
            .local_host()?
            .compaction_status(self.identity.storage_shard_id)
    }
    pub fn archive_status(&self) -> Result<crate::keeper::node::ArchiveStatus, String> {
        self._keeper_connection
            .local_host()?
            .archive_status(self.identity.storage_shard_id)
    }
    pub fn archive_read_stats(&self) -> crate::storage::reader::ReadStats {
        self._keeper_connection
            ._host
            .as_ref()
            .map_or_else(Default::default, |h| h.archive_read_stats())
    }

    pub fn journal_local_bytes(&self) -> Result<u64, String> {
        self._keeper_connection
            .local_host()?
            .journal_local_bytes(self.identity.storage_shard_id)
    }
    pub fn journal_state(&self) -> Result<crate::formats::journal::JournalState, String> {
        self._keeper_connection
            .local_host()?
            .journal_state(self.identity.storage_shard_id)
    }
    pub fn compact(&self) -> Result<Option<crate::keeper::node::CompactionResult>, String> {
        if self.storage_policy != StoragePolicy::S3Required {
            return Err("compaction requires S3Required storage".into());
        }
        self._keeper_connection
            .local_host()?
            .compact(&self.identity)
    }
    pub fn archive_journal(
        &self,
    ) -> Result<Option<crate::formats::journal::ArchiveResult>, String> {
        if self.storage_policy != StoragePolicy::S3Required {
            return Err("Region journal archive requires S3Required storage".into());
        }
        self._keeper_connection.archive_journal()
    }
    pub fn open(root: impl AsRef<Path>, config: RuntimeConfig) -> Result<Self, String> {
        Self::open_inner(
            root,
            config,
            None,
            runtime_resource_limits_from_env()?,
            None,
            None,
        )
    }

    pub fn open_recovered(
        root: impl AsRef<Path>,
        config: RuntimeConfig,
        state: crate::formats::recovery::RecoveryState,
        recovery_root: crate::formats::recovery::RecoveryRoot,
    ) -> Result<Self, String> {
        let path = root.as_ref();
        if path.join("keeper").exists() {
            return Err("recovery import requires absent Keeper stores".into());
        }
        if config.storage_policy != StoragePolicy::S3Required
            || config.cluster_id != state.namespace.cluster_id
        {
            return Err("recovery requires the target S3 cluster configuration".into());
        }
        ensure_direct_runtime_identity(path, &config.identity)?;
        let connection = KeeperConnection::start_embedded(
            path,
            config.cluster_id.clone(),
            config.identity.clone(),
            KeeperInitialization::Recovered {
                state: Box::new(state),
                root: Box::new(recovery_root),
            },
            config.storage_policy,
            crate::keeper::node::ArchiveConfig::from_env()?,
        )?;
        Self::open_inner(
            path,
            config,
            None,
            runtime_resource_limits_from_env()?,
            Some(connection),
            None,
        )
    }
    pub fn recovery_checkpoint(
        &self,
    ) -> Result<Option<crate::formats::recovery::RecoveryRoot>, String> {
        if self.storage_policy != StoragePolicy::S3Required {
            return Err("RecoveryRoot requires S3 storage".into());
        }
        self._keeper_connection.local_host()?.recovery_checkpoint(
            crate::formats::journal::Namespace {
                cluster_id: self._keeper_connection.cluster_id.clone(),
                region_id: self.identity.storage_shard_id,
                incarnation: self.identity.shard_incarnation,
            },
            &crate::storage::s3::S3Store::from_env()?,
        )
    }
    pub fn open_restored(
        root: impl AsRef<Path>,
        config: RuntimeConfig,
        catalog: snapshot::ResolvedCatalogMetadata,
        snapshot: RemoteSnapshot,
    ) -> Result<Self, String> {
        if catalog.revision == 0 || catalog.decision_id == [0; 32] {
            return Err("restored catalog revision must be non-zero".to_string());
        }
        Self::open_inner(
            root,
            config,
            Some((catalog, snapshot)),
            runtime_resource_limits_from_env()?,
            None,
            None,
        )
    }

    pub(crate) fn open_managed(
        scratch_root: impl AsRef<Path>,
        config: RuntimeConfig,
        connection: Arc<KeeperConnection>,
        limits: RuntimeResourceLimits,
        cache: PageCachePool,
    ) -> Result<Self, String> {
        connection.validate_runtime(&config)?;
        Self::open_inner(
            scratch_root,
            config,
            None,
            limits.validate()?,
            Some(connection),
            Some(cache),
        )
    }

    fn open_inner(
        root: impl AsRef<Path>,
        config: RuntimeConfig,
        restored: Option<(snapshot::ResolvedCatalogMetadata, RemoteSnapshot)>,
        resource_limits: RuntimeResourceLimits,
        shared_connection: Option<Arc<KeeperConnection>>,
        shared_cache: Option<PageCachePool>,
    ) -> Result<Self, String> {
        let root = root.as_ref().to_path_buf();
        let RuntimeConfig {
            identity,
            cluster_id,
            storage_policy,
        } = config;
        validate_storage_policy(storage_policy)?;
        let resource_limits = resource_limits.validate()?;
        let max_compute_wal_bytes = resource_limits.max_compute_wal_bytes;
        let wal_session_rotation_bytes = resource_limits.wal_session_rotation_bytes;
        let temp_quota = TempQuota::new(
            resource_limits.max_temp_file_bytes,
            resource_limits.max_temp_bytes,
        )?;
        if shared_connection.is_none() {
            ensure_direct_runtime_identity(&root, &identity)?;
        }
        let (compute_dir, page_dir, _wal_dir) = prepare_runtime_directories(&root)?;
        let anchor_path = compute_dir.join("main.anchor");
        let ram_bytes = match std::env::var("GRANATUM_PAGE_CACHE_RAM_BYTES") {
            Ok(value) => value
                .parse::<u64>()
                .map_err(|_| "invalid GRANATUM_PAGE_CACHE_RAM_BYTES")?,
            Err(std::env::VarError::NotPresent) => resource_limits.page_cache_bytes,
            Err(error) => return Err(error.to_string()),
        }
        .min(resource_limits.page_cache_bytes);
        let history = crate::model::objects::digest(
            &serde_json::to_vec(&(
                &cluster_id,
                &identity.tenant_id,
                &identity.db_id,
                &identity.timeline_id,
                identity.shard_incarnation,
            ))
            .map_err(|e| e.to_string())?,
        );
        let page_cache = match shared_cache {
            Some(pool) => pool.scoped(history),
            None => PageCache::open_scoped(
                std::env::var_os("GRANATUM_NODE_CACHE_ROOT")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| page_dir.join("pages")),
                resource_limits.page_cache_config(),
                ram_bytes,
                history,
            )?,
        };
        let (connection, initial_base) = if let Some(connection) = shared_connection {
            if restored.is_some() {
                return Err("managed Runtime restore is not implemented".to_string());
            }
            if connection.cluster_id != cluster_id
                || connection.region_id != identity.storage_shard_id
                || connection.shard_incarnation != identity.shard_incarnation
            {
                return Err("managed Runtime does not belong to its Keeper connection".into());
            }
            (connection, BaseImage::Empty)
        } else {
            let meta_raft_path = root.join("keeper/meta/state.checkpoint");
            let region_raft_path = root.join(format!(
                "keeper/regions/{}/state.checkpoint",
                identity.storage_shard_id
            ));
            let meta_raft_exists = meta_raft_path.exists();
            let region_raft_exists = region_raft_path.exists();
            let (keeper_initialization, initial_base) = match restored {
                Some((catalog, snapshot)) => {
                    if meta_raft_exists || region_raft_exists {
                        return Err(
                            "explicit restore requires absent Meta and Region Raft stores"
                                .to_string(),
                        );
                    }
                    if snapshot.manifest().stream != snapshot::StreamIdentity::from(&identity)
                        || snapshot.manifest().head_lsn == 0
                        || snapshot.manifest().page_size as usize != SQLITE_PAGE_SIZE
                    {
                        return Err(
                            "restored snapshot does not match this database stream".to_string()
                        );
                    }
                    let writer_epoch = snapshot
                        .manifest()
                        .writer_epoch
                        .checked_add(1)
                        .ok_or_else(|| "writer epoch overflow during restore".to_string())?;
                    let checkpoint = crate::keeper::state::RegionCheckpoint {
                        identity: identity.clone(),
                        decision_id: catalog.decision_id,
                        catalog_commit_bytes: catalog.catalog_commit_bytes,
                        previous_catalog_commit_digest: catalog.previous_catalog_commit_digest,
                        head_lsn: snapshot.manifest().head_lsn,
                        writer_epoch,
                        wal_generation: snapshot.manifest().restore_generation,
                        page_size: snapshot.manifest().page_size,
                        logical_page_count: snapshot.manifest().logical_page_count,
                        commit_digest: snapshot::parse_digest(
                            &snapshot.manifest().head_commit_digest,
                            "restored commit",
                        )?,
                        manifest_digest: snapshot.manifest_digest(),
                        catalog_revision: catalog.revision,
                    };
                    (
                        KeeperInitialization::RestoredCheckpoint {
                            checkpoint: Box::new(checkpoint),
                        },
                        BaseImage::Remote(snapshot),
                    )
                }
                None if meta_raft_exists && region_raft_exists => {
                    (KeeperInitialization::Existing, BaseImage::Empty)
                }
                None if meta_raft_exists || region_raft_exists => {
                    return Err(format!(
                        "Keeper Raft state is incomplete (meta={meta_raft_exists}, region={region_raft_exists}); restore from S3 explicitly"
                    ));
                }
                None => (KeeperInitialization::New, BaseImage::Empty),
            };
            (
                KeeperConnection::start_embedded(
                    &root,
                    cluster_id,
                    identity.clone(),
                    keeper_initialization,
                    storage_policy,
                    crate::keeper::node::ArchiveConfig::from_env()?,
                )?,
                initial_base,
            )
        };
        let endpoint = connection.endpoint.clone();
        let keeper_rpc = connection.rpc.clone();
        let keeper = connection.client.clone();
        // Local state is rebuilt in memory on every open. Region Raft and the
        // immutable S3 base are the only recovery authorities; legacy local
        // state files are ignored and are never rewritten.
        let mut state = Self::fresh_state();
        state.bootstrapping = false;
        state.poisoned = false;
        let directory = crate::storage::page_directory::PageDirectory::open_shared(
            &compute_dir.join("main.directory"),
            env_quota_u64("GRANATUM_MAIN_METADATA_RAM_BYTES", 8 * 1024 * 1024)?,
            env_quota_u64("GRANATUM_MAIN_METADATA_DISK_BYTES", 1024 * 1024 * 1024)?,
            page_cache.clone(),
        )?;
        let mut runtime = Self {
            session: None,
            compute_dir,
            anchor_path,
            identity,
            storage_policy,
            max_compute_wal_bytes,
            wal_session_rotation_bytes,
            wal_idle_rotation_bytes: resource_limits.wal_idle_rotation_bytes,
            wal_idle_rotation_ms: resource_limits.wal_idle_rotation_ms,
            temp_quota,
            page_cache,
            page_rpc_calls: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            base: RwLock::new(initial_base),
            main: Arc::new(RwLock::new(virtual_main::MainDirectory::new(directory))),
            frames: Mutex::default(),
            wal_write_owner: Mutex::default(),
            main_lifecycle: MainLifecycle::default(),
            state: Mutex::new(state),
            commit_guard: Mutex::new(()),
            request_gate: Mutex::new(()),
            request_context: Mutex::new(None),
            maintenance_guard: Mutex::new(()),
            keeper,
            keeper_rpc,
            keeper_endpoint: endpoint,
            _keeper_connection: connection,
        };
        // Raft store creation and EmptyBase publication are separate durable
        // operations. A process can die between them, so "the redb files
        // already exist" must never be treated as proof that the Region base
        // was initialized. Inspect replicated state and finish the idempotent
        // initialization whenever the Region is still empty.
        let initial_view = match runtime
            .keeper_rpc
            .region_view(&runtime.keeper_endpoint, &runtime.identity)
        {
            Ok(view) => Some(view),
            Err(RpcError::StreamNotFound) => None,
            Err(error) => return Err(format!("read Region state: {error}")),
        };
        let needs_initialization = match &initial_view {
            None => true,
            Some(view) if view.base_manifest_digest == [0; 32] => {
                if view.commit_lsn != 0 || view.archived_lsn != 0 || view.base_lsn != 0 {
                    return Err(
                        "uninitialized database stream contains committed state".to_string()
                    );
                }
                true
            }
            Some(_) => false,
        };
        if needs_initialization {
            failpoint::crash("empty-base-before-publish");
            let (empty_base, base) = match runtime.storage_policy {
                StoragePolicy::S3Required => {
                    let (metadata, snapshot) =
                        snapshot::ensure_empty_base(&runtime.identity, &empty_sqlite_page())?;
                    (metadata, BaseImage::Remote(snapshot))
                }
                StoragePolicy::UnsafeLocal => (
                    snapshot::canonical_empty_base_metadata(
                        &runtime.identity,
                        &empty_sqlite_page(),
                    )?,
                    BaseImage::Empty,
                ),
            };
            failpoint::crash("empty-base-after-publish");
            runtime
                .keeper_rpc
                .initialize_base(
                    &runtime.keeper_endpoint,
                    &runtime.identity,
                    InitializeBaseParams {
                        decision_id: empty_base.decision_id,
                        catalog_commit_bytes: empty_base.catalog_commit_bytes,
                        manifest_digest: empty_base.manifest_digest,
                        page_size: SQLITE_PAGE_SIZE as u32,
                        logical_page_count: 1,
                    },
                )
                .map_err(|error| format!("initialize Region empty base: {error}"))?;
            failpoint::crash("empty-base-after-initialize");
            *runtime
                .base
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = base;
        }
        runtime.session = Some(session::WriterSession::acquire(
            runtime.keeper_rpc.clone(),
            runtime.keeper_endpoint.clone(),
            runtime.identity.clone(),
        )?);
        runtime.synchronize_from_region()?;
        Ok(runtime)
    }

    fn fresh_state() -> RuntimeState {
        RuntimeState {
            writer_epoch: 1,
            generation: 1,
            commit_lsn: 0,
            applied_lsn: 0,
            last_frame: 0,
            checkpointed_frame: 0,
            wal_salt: [0; 8],
            checksum_end: [0; 2],
            generation_command_bytes: 0,
            bootstrapping: false,
            poisoned: false,
            remote_reads: 0,
            remote_read_bytes: 0,
            page_cache_hits: 0,
            page_cache_misses: 0,
            bootstrap_main_writes: 0,
            bootstrap_main_write_bytes: 0,
            wal_writes: 0,
            wal_write_bytes: 0,
            wal_syncs: 0,
            wal_truncates: 0,
            temp_opens: 0,
            temp_reads: 0,
            temp_read_bytes: 0,
            temp_writes: 0,
            temp_write_bytes: 0,
            durable_log_appends: 0,
            committed_frames: 0,
            replayed_frames: 0,
        }
    }

    pub fn lock_state(&self) -> MutexGuard<'_, RuntimeState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn max_compute_wal_bytes(&self) -> u64 {
        self.max_compute_wal_bytes
    }

    pub(crate) fn resize_temp_file(&self, old_bytes: u64, new_bytes: u64) -> Result<(), ()> {
        self.temp_quota.resize(old_bytes, new_bytes)
    }

    pub(crate) fn release_temp_file(&self, bytes: u64) {
        self.temp_quota.release(bytes);
    }

    pub fn status(&self) -> Status {
        let state = self.lock_state();
        let usage = self.page_cache.usage().ok();
        let logical_db_bytes = self
            .region_view()
            .ok()
            .map(|view| u64::from(view.page_size) * u64::from(view.logical_page_count))
            .unwrap_or_else(|| self.main_logical_size());
        Status {
            writer_epoch: state.writer_epoch,
            generation: state.generation,
            commit_lsn: state.commit_lsn,
            applied_lsn: state.applied_lsn,
            remote_reads: state.remote_reads,
            remote_read_bytes: state.remote_read_bytes,
            page_cache_hits: state.page_cache_hits,
            page_cache_misses: state.page_cache_misses,
            bootstrap_main_writes: state.bootstrap_main_writes,
            bootstrap_main_write_bytes: state.bootstrap_main_write_bytes,
            wal_writes: state.wal_writes,
            wal_write_bytes: state.wal_write_bytes,
            wal_syncs: state.wal_syncs,
            wal_truncates: state.wal_truncates,
            temp_opens: state.temp_opens,
            temp_reads: state.temp_reads,
            temp_read_bytes: state.temp_read_bytes,
            temp_writes: state.temp_writes,
            temp_write_bytes: state.temp_write_bytes,
            durable_log_appends: state.durable_log_appends,
            committed_frames: state.committed_frames,
            replayed_frames: state.replayed_frames,
            logical_db_bytes,
            page_cache_pages: usage.map(|value| value.pages as u64).unwrap_or(0),
            page_cache_bytes: usage.map(|value| value.resident_bytes).unwrap_or(0),
            page_cache_file_bytes: usage.map(|value| value.file_bytes).unwrap_or(0),
            page_cache_max_pages: usage.map(|value| value.max_pages as u64).unwrap_or(0),
            page_cache_max_bytes: usage.map(|value| value.max_bytes).unwrap_or(0),
            max_compute_wal_bytes: self.max_compute_wal_bytes,
            wal_session_rotation_bytes: self.wal_session_rotation_bytes,
            wal_idle_rotation_bytes: self.wal_idle_rotation_bytes,
            wal_idle_rotation_ms: self.wal_idle_rotation_ms,
            temp_active_bytes: self.temp_quota.active_bytes(),
            max_temp_file_bytes: self.temp_quota.max_file_bytes,
            max_temp_bytes: self.temp_quota.max_bytes,
        }
    }

    pub fn storage_stat(&self, name: &str) -> Option<u64> {
        let state = self.lock_state();
        Some(match name {
            "main_reads" => state.remote_reads,
            "main_read_bytes" => state.remote_read_bytes,
            "page_cache_hits" => state.page_cache_hits,
            "page_cache_misses" => state.page_cache_misses,
            "bootstrap_main_writes" => state.bootstrap_main_writes,
            "bootstrap_main_write_bytes" => state.bootstrap_main_write_bytes,
            "wal_writes" => state.wal_writes,
            "wal_write_bytes" => state.wal_write_bytes,
            "wal_syncs" => state.wal_syncs,
            "wal_truncates" => state.wal_truncates,
            "temp_opens" => state.temp_opens,
            "temp_reads" => state.temp_reads,
            "temp_read_bytes" => state.temp_read_bytes,
            "temp_writes" => state.temp_writes,
            "temp_write_bytes" => state.temp_write_bytes,
            "durable_log_appends" => state.durable_log_appends,
            "committed_frames" => state.committed_frames,
            "replayed_frames" => state.replayed_frames,
            _ => return None,
        })
    }

    pub fn local_file_sizes(&self) -> (u64, u64, u64, u64) {
        (
            self.page_cache
                .usage()
                .map(|usage| usage.file_bytes)
                .unwrap_or(0),
            file_size(&self.anchor_path),
            file_size(&PathBuf::from(format!(
                "{}-wal",
                self.anchor_path.display()
            ))),
            file_size(&PathBuf::from(format!(
                "{}-shm",
                self.anchor_path.display()
            ))),
        )
    }

    pub(crate) fn client_request_rpc(
        &self,
        token: crate::model::request::RequestToken,
        completion: Option<Option<String>>,
    ) -> Result<Option<crate::model::request::RequestReceipt>, String> {
        use crate::keeper::rpc::{RpcRequest, RpcResponse};
        let request = match completion {
            Some(error) => RpcRequest::CompleteRequest {
                identity: self.identity.clone(),
                token,
                error,
            },
            None => RpcRequest::CheckRequest {
                identity: self.identity.clone(),
                token,
            },
        };
        match self
            .keeper_rpc
            .call(&self.keeper_endpoint, request)
            .map_err(|e| e.to_string())?
        {
            RpcResponse::ClientRequest(r) => Ok(r),
            _ => Err("invalid request response".into()),
        }
    }

    pub fn keeper_metrics(&self) -> Result<crate::keeper::rpc::KeeperMetrics, String> {
        self.keeper_rpc
            .metrics(&self.keeper_endpoint, &self.identity)
            .map_err(|error| format!("read Keeper metrics: {error}"))
    }

    pub fn region_view(&self) -> Result<crate::keeper::rpc::RegionView, String> {
        self.keeper_rpc
            .region_view(&self.keeper_endpoint, &self.identity)
            .map_err(|error| format!("read Region state: {error}"))
    }
}
#[cfg(test)]
mod product_tests;
