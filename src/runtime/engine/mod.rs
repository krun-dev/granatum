mod base;
mod config;
mod connection;
mod prefetch;
mod recovery;
pub(crate) mod session;
mod virtual_main;
mod wal;
use crate::keeper::client::{AppendCommitRequest, KeeperClient, KeeperClientConfig, RpcError};
use crate::keeper::node::{KeeperHost, KeeperInitialization};
use crate::keeper::rpc::{ReadPageResult, RpcClient, TcpKeeperTransport};
use crate::model::protocol::{WalIdentityV1, WalTxnRecordV1, MAX_CHECKPOINT_GENERATION_BYTES};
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
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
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

#[derive(Debug, Default)]
struct MemWal {
    exists: bool,
    data: Vec<u8>,
}

#[derive(Debug)]
pub(crate) struct RequestContext {
    pub owner: std::thread::ThreadId,
    pub token: crate::model::request::RequestToken,
    pub committed: Option<crate::model::request::RequestReceipt>,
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
    page_cache_hits: std::sync::atomic::AtomicU64,
    page_cache_misses: std::sync::atomic::AtomicU64,
    wal_writes: std::sync::atomic::AtomicU64,
    wal_write_bytes: std::sync::atomic::AtomicU64,
    wal_syncs: std::sync::atomic::AtomicU64,
    wal_truncates: std::sync::atomic::AtomicU64,
    active_checkpoints: std::sync::atomic::AtomicUsize,
    mem_wal: Option<RwLock<MemWal>>,
    main: Arc<RwLock<virtual_main::MainDirectory>>,
    frames: Mutex<virtual_main::FrameDirectory>,
    state: Mutex<RuntimeState>,
    commit_guard: Mutex<()>,
    delta_bases: Mutex<crate::model::page_codec::Encoder>,
    checkpoint_owner: Mutex<()>,
    pub(crate) request_gate: Mutex<()>,
    pub(crate) request_context: Mutex<Option<RequestContext>>,
    keeper: Arc<KeeperClient>,
    keeper_rpc: RpcClient,
    keeper_endpoint: String,
    // The connection owns the embedded Keeper host in the single-node
    // deployment. Keeping this Arc in every Runtime makes the exact same
    // Runtime usable with a process-wide shared Keeper connection.
    _keeper_connection: Arc<KeeperConnection>,
}

#[cfg_attr(test, derive(Default))]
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
            limits.validate()?,
            Some(connection),
            Some(cache),
        )
    }

    fn open_inner(
        root: impl AsRef<Path>,
        config: RuntimeConfig,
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
        let connection = if let Some(connection) = shared_connection {
            if connection.cluster_id != cluster_id
                || connection.region_id != identity.storage_shard_id
                || connection.shard_incarnation != identity.shard_incarnation
            {
                return Err("managed Runtime does not belong to its Keeper connection".into());
            }
            connection
        } else {
            let meta_exists = root.join("keeper/meta/state.checkpoint").exists();
            let region_exists = root
                .join(format!(
                    "keeper/regions/{}/state.checkpoint",
                    identity.storage_shard_id
                ))
                .exists();
            let initialization = match (meta_exists, region_exists) {
                (true, true) => KeeperInitialization::Existing,
                (false, false) => KeeperInitialization::New,
                _ => {
                    return Err(
                        "Keeper Raft state is incomplete; restore from S3 explicitly".into(),
                    )
                }
            };
            KeeperConnection::start_embedded(
                &root,
                cluster_id,
                identity.clone(),
                initialization,
                storage_policy,
                crate::keeper::node::ArchiveConfig::from_env()?,
            )?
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
            page_cache_hits: std::sync::atomic::AtomicU64::new(0),
            page_cache_misses: std::sync::atomic::AtomicU64::new(0),
            wal_writes: std::sync::atomic::AtomicU64::new(0),
            wal_write_bytes: std::sync::atomic::AtomicU64::new(0),
            wal_syncs: std::sync::atomic::AtomicU64::new(0),
            wal_truncates: std::sync::atomic::AtomicU64::new(0),
            active_checkpoints: std::sync::atomic::AtomicUsize::new(0),
            mem_wal: if std::env::var("GRANATUM_MEM_WAL").as_deref() != Ok("0") {
                Some(RwLock::new(MemWal::default()))
            } else {
                None
            },
            main: Arc::new(RwLock::new(virtual_main::MainDirectory::new(directory))),
            frames: Mutex::default(),
            state: Mutex::new(state),
            commit_guard: Mutex::new(()),
            delta_bases: Mutex::default(),
            checkpoint_owner: Mutex::new(()),
            request_gate: Mutex::new(()),
            request_context: Mutex::new(None),
            keeper,
            keeper_rpc,
            keeper_endpoint: endpoint,
            _keeper_connection: connection,
        };
        // Raft store creation and replicated stream creation are separate
        // operations. Try acquiring the writer session directly (saving a
        // RegionView RPC on every existing stream) and initialize if absent.
        let session = match session::WriterSession::acquire_if_present(
            &runtime._keeper_connection,
            runtime.identity.clone(),
        )? {
            Some(session) => session,
            None => {
                failpoint::crash("empty-base-before-initialize");
                runtime
                    .keeper_rpc
                    .initialize_base(&runtime.keeper_endpoint, &runtime.identity)
                    .map_err(|error| format!("initialize Region empty base: {error}"))?;
                failpoint::crash("empty-base-after-initialize");
                session::WriterSession::acquire(
                    &runtime._keeper_connection,
                    runtime.identity.clone(),
                )?
            }
        };
        runtime.session = Some(session);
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

    pub(crate) fn record_wal_write(&self, bytes: u64) {
        self.wal_writes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.wal_write_bytes
            .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn record_wal_sync(&self) {
        self.wal_syncs
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn record_wal_truncate(&self) {
        self.wal_truncates
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn has_mem_wal(&self) -> bool {
        self.mem_wal.is_some()
    }

    pub(crate) fn mem_wal_open(&self) {
        if let Some(wal) = &self.mem_wal {
            wal.write().unwrap_or_else(|e| e.into_inner()).exists = true;
        }
    }

    pub(crate) fn mem_wal_exists(&self) -> bool {
        self.mem_wal
            .as_ref()
            .is_some_and(|wal| wal.read().unwrap_or_else(|e| e.into_inner()).exists)
    }

    pub(crate) fn mem_wal_delete(&self) {
        if let Some(wal) = &self.mem_wal {
            let mut guard = wal.write().unwrap_or_else(|e| e.into_inner());
            guard.exists = false;
            guard.data.clear();
            if guard.data.capacity() > 4 * 1024 * 1024 {
                guard.data.shrink_to(256 * 1024);
            }
        }
    }

    pub(crate) fn mem_wal_size(&self) -> u64 {
        self.mem_wal.as_ref().map_or(0, |wal| {
            wal.read().unwrap_or_else(|e| e.into_inner()).data.len() as u64
        })
    }

    pub(crate) fn mem_wal_read(&self, offset: u64, out: &mut [u8]) -> bool {
        let Some(wal) = &self.mem_wal else {
            out.fill(0);
            return true;
        };
        let guard = wal.read().unwrap_or_else(|e| e.into_inner());
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        if start >= guard.data.len() {
            out.fill(0);
            return !out.is_empty();
        }
        let avail = (guard.data.len() - start).min(out.len());
        out[..avail].copy_from_slice(&guard.data[start..start + avail]);
        if avail < out.len() {
            out[avail..].fill(0);
            true
        } else {
            false
        }
    }

    pub(crate) fn mem_wal_write(&self, offset: u64, data: &[u8]) {
        let Some(wal) = &self.mem_wal else {
            return;
        };
        let mut guard = wal.write().unwrap_or_else(|e| e.into_inner());
        guard.exists = true;
        let start = offset as usize;
        let end = start + data.len();
        if end > guard.data.len() {
            guard.data.resize(end, 0);
        }
        guard.data[start..end].copy_from_slice(data);
    }

    pub(crate) fn mem_wal_truncate(&self, size: u64) {
        let Some(wal) = &self.mem_wal else {
            return;
        };
        let mut guard = wal.write().unwrap_or_else(|e| e.into_inner());
        let len = size as usize;
        if len < guard.data.len() {
            guard.data.truncate(len);
        }
        if len == 0 && guard.data.capacity() > 4 * 1024 * 1024 {
            guard.data.shrink_to(256 * 1024);
        }
    }

    pub(crate) fn with_mem_wal<R>(&self, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        let wal = self.mem_wal.as_ref()?;
        let guard = wal.read().unwrap_or_else(|e| e.into_inner());
        Some(f(&guard.data))
    }

    pub fn status(&self) -> Status {
        // Finish filesystem and Keeper reads before taking the SQL state lock.
        let usage = self.page_cache.usage().ok();
        let logical_db_bytes = self
            .region_view()
            .ok()
            .map(|view| u64::from(view.page_size) * u64::from(view.logical_page_count))
            .unwrap_or_else(|| self.main_logical_size());
        let state = self.lock_state();
        Status {
            writer_epoch: state.writer_epoch,
            generation: state.generation,
            commit_lsn: state.commit_lsn,
            applied_lsn: state.applied_lsn,
            remote_reads: state.remote_reads,
            remote_read_bytes: state.remote_read_bytes,
            page_cache_hits: self
                .page_cache_hits
                .load(std::sync::atomic::Ordering::Relaxed),
            page_cache_misses: self
                .page_cache_misses
                .load(std::sync::atomic::Ordering::Relaxed),
            bootstrap_main_writes: state.bootstrap_main_writes,
            bootstrap_main_write_bytes: state.bootstrap_main_write_bytes,
            wal_writes: self.wal_writes.load(std::sync::atomic::Ordering::Relaxed),
            wal_write_bytes: self
                .wal_write_bytes
                .load(std::sync::atomic::Ordering::Relaxed),
            wal_syncs: self.wal_syncs.load(std::sync::atomic::Ordering::Relaxed),
            wal_truncates: self
                .wal_truncates
                .load(std::sync::atomic::Ordering::Relaxed),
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
            "page_cache_hits" => self
                .page_cache_hits
                .load(std::sync::atomic::Ordering::Relaxed),
            "page_cache_misses" => self
                .page_cache_misses
                .load(std::sync::atomic::Ordering::Relaxed),
            "bootstrap_main_writes" => state.bootstrap_main_writes,
            "bootstrap_main_write_bytes" => state.bootstrap_main_write_bytes,
            "wal_writes" => self.wal_writes.load(std::sync::atomic::Ordering::Relaxed),
            "wal_write_bytes" => self
                .wal_write_bytes
                .load(std::sync::atomic::Ordering::Relaxed),
            "wal_syncs" => self.wal_syncs.load(std::sync::atomic::Ordering::Relaxed),
            "wal_truncates" => self
                .wal_truncates
                .load(std::sync::atomic::Ordering::Relaxed),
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
        let wal_size = if self.has_mem_wal() {
            self.mem_wal_size()
        } else {
            file_size(&PathBuf::from(format!(
                "{}-wal",
                self.anchor_path.display()
            )))
        };
        (
            self.page_cache
                .usage()
                .map(|usage| usage.file_bytes)
                .unwrap_or(0),
            file_size(&self.anchor_path),
            wal_size,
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
