use crate::failpoint;
use crate::keeper::{AppendCommitRequest, KeeperClient, KeeperClientConfig, RpcError};
use crate::keeper_node::{KeeperHost, KeeperInitialization};
use crate::keeper_rpc::{InitializeBaseParams, ReadPageResult, RpcClient, TcpKeeperTransport};
use crate::page_cache::{PageCache, PageCacheConfig, PageKey, ReadOutcome};
use crate::path_safety::reject_symlink_components;
use crate::protocol::{
    FrozenGenerationV1, RaftCommandV1, WalIdentityV1, WalTxnRecordV1,
    MAX_CHECKPOINT_GENERATION_BYTES,
};
use crate::snapshot::{self, CheckpointSource, PublishResult, RemoteSnapshot};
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
const DEFAULT_MAX_COMPUTE_WAL_BYTES: u64 = 32 * 1024 * 1024;
const MIN_COMPUTE_WAL_BYTES: u64 = 64 * 1024;
pub(crate) const DEFAULT_WAL_SESSION_ROTATION_BYTES: u64 = MAX_CHECKPOINT_GENERATION_BYTES / 2;
// Leave headroom for the command envelope and Keeper RPC metadata. A single
// WAL transaction must always fit in one protocol record and one RPC frame.
const MAX_COMPUTE_WAL_BYTES: u64 = (crate::protocol::MAX_RECORD_BYTES - 1024 * 1024) as u64;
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
enum BaseImage {
    /// A deterministic one-page empty WAL-mode SQLite image. This lets a new
    /// Region start directly in WAL mode without ever creating a local DB.
    Empty,
    Remote(RemoteSnapshot),
    /// A fixed Region-journal prefix overlays the last installed S3 image.
    /// This is the MAIN view for a fresh local SQLite WAL session; it lets the
    /// local WAL rotate without requiring S3 archive or page compaction.
    RegionOverlay {
        base: Option<RemoteSnapshot>,
        base_lsn: u64,
        head_lsn: u64,
        page_size: u32,
        logical_page_count: u32,
    },
}

#[derive(Debug, Clone)]
pub struct PinnedBase {
    image: BaseImage,
}

#[derive(Debug, Default)]
struct MainLifecycleState {
    active: usize,
    transitioning: bool,
}

#[derive(Debug, Default)]
struct MainLifecycle {
    state: Mutex<MainLifecycleState>,
    changed: Condvar,
}

struct MainTransitionGuard<'a> {
    lifecycle: &'a MainLifecycle,
}

impl Drop for MainTransitionGuard<'_> {
    fn drop(&mut self) {
        let mut state = self
            .lifecycle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.transitioning = false;
        self.lifecycle.changed.notify_all();
    }
}

impl BaseImage {
    fn version(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::Remote(snapshot) => snapshot.manifest().head_lsn,
            Self::RegionOverlay { head_lsn, .. } => *head_lsn,
        }
    }

    fn page_size(&self) -> usize {
        match self {
            Self::Empty => SQLITE_PAGE_SIZE,
            Self::Remote(snapshot) => snapshot.manifest().page_size as usize,
            Self::RegionOverlay { page_size, .. } => *page_size as usize,
        }
    }

    fn logical_size(&self) -> u64 {
        match self {
            Self::Empty => SQLITE_PAGE_SIZE as u64,
            Self::Remote(snapshot) => snapshot.logical_size(),
            Self::RegionOverlay {
                page_size,
                logical_page_count,
                ..
            } => u64::from(*page_size) * u64::from(*logical_page_count),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeState {
    pub writer_epoch: u64,
    pub generation: u64,
    pub commit_lsn: u64,
    pub applied_lsn: u64,
    pub last_frame: u32,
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
    pub compute_dir: PathBuf,
    pub anchor_path: PathBuf,
    pub state_path: PathBuf,
    pub identity: WalIdentityV1,
    storage_policy: StoragePolicy,
    max_compute_wal_bytes: u64,
    wal_session_rotation_bytes: u64,
    temp_quota: TempQuota,
    page_cache: PageCache,
    base: RwLock<BaseImage>,
    main_lifecycle: MainLifecycle,
    state: Mutex<RuntimeState>,
    commit_guard: Mutex<()>,
    maintenance_guard: Mutex<()>,
    keeper: Arc<KeeperClient>,
    keeper_rpc: RpcClient,
    keeper_endpoint: String,
    // The connection owns the embedded Keeper host in the single-node
    // deployment. Keeping this Arc in every Runtime makes the exact same
    // Runtime usable with a process-wide shared Keeper connection.
    _keeper_connection: Arc<KeeperConnection>,
}

#[derive(Debug)]
pub(crate) struct KeeperConnection {
    cluster_id: String,
    region_id: u64,
    shard_incarnation: u64,
    endpoint: String,
    rpc: RpcClient,
    client: Arc<KeeperClient>,
    _host: Arc<KeeperHost>,
}

impl KeeperConnection {
    #[cfg(test)]
    pub(crate) fn archive_journal_to(
        &self,
        store: &dyn crate::journal::JournalObjectStore,
    ) -> Result<Option<crate::journal::ArchiveResult>, String> {
        self._host.archive_journal(
            crate::journal::Namespace {
                cluster_id: self.cluster_id.clone(),
                region_id: self.region_id,
                incarnation: self.shard_incarnation,
            },
            store,
        )
    }
    #[cfg(test)]
    pub(crate) fn replay_journal_event(
        &self,
        event: crate::journal::RegionEvent,
    ) -> Result<(), String> {
        self._host.replay_journal_event(event)
    }
    pub(crate) fn archive_journal(&self) -> Result<Option<crate::journal::ArchiveResult>, String> {
        let store = crate::s3_store::S3Store::from_env()?;
        self._host.archive_journal(
            crate::journal::Namespace {
                cluster_id: self.cluster_id.clone(),
                region_id: self.region_id,
                incarnation: self.shard_incarnation,
            },
            &store,
        )
    }
    pub(crate) fn start_embedded(
        root: &Path,
        cluster_id: String,
        identity: WalIdentityV1,
        initialization: KeeperInitialization,
        policy: StoragePolicy,
        archive_config: crate::keeper_node::ArchiveConfig,
    ) -> Result<Arc<Self>, String> {
        identity.validate()?;
        archive_config.validate()?;
        let mut host =
            KeeperHost::start(root, cluster_id.clone(), identity.clone(), initialization)?;
        if policy == StoragePolicy::S3Required {
            host.enable_archive(
                Arc::new(crate::s3_store::S3Store::from_env()?),
                archive_config,
            );
        }
        let endpoint = host.endpoint().to_string();
        let transport = TcpKeeperTransport::default();
        let rpc = transport.rpc_client().clone();
        let client = Arc::new(KeeperClient::new(
            KeeperClientConfig {
                cluster_id: cluster_id.clone(),
                seed_keepers: vec![endpoint.clone()],
                max_route_refreshes: 3,
            },
            Arc::new(transport),
        )?);
        Ok(Arc::new(Self {
            cluster_id,
            region_id: identity.storage_shard_id,
            shard_incarnation: identity.shard_incarnation,
            endpoint,
            rpc,
            client,
            _host: Arc::new(host),
        }))
    }

    pub(crate) fn hosted_regions(&self) -> Vec<u64> {
        self._host.hosted_regions()
    }

    pub(crate) fn register_region(&self, identity: WalIdentityV1) -> Result<(), String> {
        self._host.register_region(identity)?;
        self.client
            .refresh_cluster_map()
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub(crate) fn for_region(&self, identity: &WalIdentityV1) -> Result<Arc<Self>, String> {
        identity.validate()?;
        self._host.validate_region(identity)?;
        Ok(Arc::new(Self {
            cluster_id: self.cluster_id.clone(),
            region_id: identity.storage_shard_id,
            shard_incarnation: identity.shard_incarnation,
            endpoint: self.endpoint.clone(),
            rpc: self.rpc.clone(),
            client: self.client.clone(),
            _host: self._host.clone(),
        }))
    }

    pub(crate) fn archive_region(
        &self,
        region_id: u64,
    ) -> Result<Option<crate::journal::ArchiveResult>, String> {
        let store = crate::s3_store::S3Store::from_env()?;
        self._host.archive_journal(
            crate::journal::Namespace {
                cluster_id: self.cluster_id.clone(),
                region_id,
                incarnation: self._host.region_incarnation(region_id)?,
            },
            &store,
        )
    }

    fn validate_runtime(&self, config: &RuntimeConfig) -> Result<(), String> {
        config.identity.validate()?;
        if config.cluster_id != self.cluster_id {
            return Err("Runtime cluster id does not match its Keeper connection".to_string());
        }
        if config.identity.storage_shard_id != self.region_id
            || config.identity.shard_incarnation != self.shard_incarnation
        {
            return Err("Runtime routing identity does not belong to this Keeper Region".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RuntimeResourceLimits {
    pub(crate) max_compute_wal_bytes: u64,
    pub(crate) wal_session_rotation_bytes: u64,
    pub(crate) max_temp_file_bytes: u64,
    pub(crate) max_temp_bytes: u64,
    pub(crate) page_cache_bytes: u64,
    pub(crate) page_cache_pages: usize,
}

impl RuntimeResourceLimits {
    pub(crate) fn validate(mut self) -> Result<Self, String> {
        if !(MIN_COMPUTE_WAL_BYTES..=MAX_COMPUTE_WAL_BYTES).contains(&self.max_compute_wal_bytes) {
            return Err(format!(
                "per-database WAL budget must be between {MIN_COMPUTE_WAL_BYTES} and {MAX_COMPUTE_WAL_BYTES} bytes"
            ));
        }
        if !(1..=DEFAULT_WAL_SESSION_ROTATION_BYTES).contains(&self.wal_session_rotation_bytes) {
            return Err(format!(
                "WAL session rotation threshold must be between 1 and {DEFAULT_WAL_SESSION_ROTATION_BYTES} bytes"
            ));
        }
        if self.max_temp_file_bytes == 0
            || self.max_temp_bytes == 0
            || self.max_temp_file_bytes > self.max_temp_bytes
            || self.max_temp_bytes > MAX_CONFIGURED_TEMP_BYTES
        {
            return Err("invalid per-database temporary-file budget".to_string());
        }
        if !(SQLITE_PAGE_SIZE as u64..=MAX_PAGE_CACHE_BYTES).contains(&self.page_cache_bytes)
            || !(1..=MAX_PAGE_CACHE_PAGES).contains(&self.page_cache_pages)
        {
            return Err(format!(
                "per-database page cache must hold at least one page and may not exceed {MAX_PAGE_CACHE_BYTES} bytes or {MAX_PAGE_CACHE_PAGES} pages"
            ));
        }
        self.wal_session_rotation_bytes = self
            .wal_session_rotation_bytes
            .min(self.max_compute_wal_bytes / 2);
        Ok(self)
    }

    fn page_cache_config(self) -> PageCacheConfig {
        PageCacheConfig {
            page_size: SQLITE_PAGE_SIZE,
            max_bytes: self.page_cache_bytes,
            max_pages: self.page_cache_pages,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub identity: WalIdentityV1,
    pub cluster_id: String,
    pub storage_policy: StoragePolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoragePolicy {
    /// Production policy. Starting or serving without a configured S3 bucket
    /// is a configuration error because object storage is authoritative.
    S3Required,
    /// Explicitly unsafe development mode. This mode never publishes a
    /// checkpoint and must not be inferred from missing environment values.
    UnsafeLocal,
}

impl RuntimeConfig {
    pub fn new(identity: WalIdentityV1, cluster_id: String) -> Result<Self, String> {
        Self::new_with_storage_policy(identity, cluster_id, StoragePolicy::S3Required)
    }

    pub fn new_unsafe_local(identity: WalIdentityV1, cluster_id: String) -> Result<Self, String> {
        Self::new_with_storage_policy(identity, cluster_id, StoragePolicy::UnsafeLocal)
    }

    fn new_with_storage_policy(
        identity: WalIdentityV1,
        cluster_id: String,
        storage_policy: StoragePolicy,
    ) -> Result<Self, String> {
        identity.validate()?;
        if cluster_id.is_empty() || cluster_id.len() > u16::MAX as usize {
            return Err("invalid cluster_id".to_string());
        }
        Ok(Self {
            identity,
            cluster_id,
            storage_policy,
        })
    }
}

fn validate_storage_policy(policy: StoragePolicy) -> Result<(), String> {
    validate_storage_policy_configuration(policy, std::env::var_os("S3_BUCKET").is_some())
}

fn validate_storage_policy_configuration(
    policy: StoragePolicy,
    s3_configured: bool,
) -> Result<(), String> {
    match (policy, s3_configured) {
        (StoragePolicy::S3Required, true) | (StoragePolicy::UnsafeLocal, false) => Ok(()),
        (StoragePolicy::S3Required, false) => Err(
            "S3_BUCKET is required by the S3Required storage policy; refusing to start without the authoritative object store"
                .to_string(),
        ),
        (StoragePolicy::UnsafeLocal, true) => Err(
            "UnsafeLocal storage policy cannot be combined with S3_BUCKET; select S3Required"
                .to_string(),
        ),
    }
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
    pub temp_active_bytes: u64,
    pub max_temp_file_bytes: u64,
    pub max_temp_bytes: u64,
}

struct RegionCheckpointReader<'a> {
    runtime: &'a Runtime,
    base_lsn: u64,
    head_lsn: u64,
}

impl crate::snapshot::CheckpointReader for RegionCheckpointReader<'_> {
    fn for_each_record(
        &self,
        visitor: &mut dyn FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut after_lsn = self.base_lsn;
        while after_lsn < self.head_lsn {
            let page = self
                .runtime
                .keeper_rpc
                .fetch_region_records_page(
                    &self.runtime.keeper_endpoint,
                    &self.runtime.identity,
                    after_lsn,
                )
                .map_err(|error| format!("fetch checkpoint WAL page: {error}"))?;
            if page.compacted_lsn > self.base_lsn || page.records.is_empty() {
                return Err("checkpoint WAL pagination crossed compacted history".to_string());
            }
            for record in page.records {
                if record.commit_lsn > self.head_lsn && after_lsn == self.head_lsn {
                    // FetchRegionRecords is intentionally a generic Region
                    // tail API and may return records from the new active
                    // generation in the same page. The frozen descriptor is
                    // the checkpoint fence; never consume bytes past it.
                    return Ok(());
                }
                if record.commit_lsn != after_lsn.saturating_add(1)
                    || record.commit_lsn > self.head_lsn
                {
                    return Err("checkpoint WAL pagination has an LSN gap".to_string());
                }
                visitor(&record.command)?;
                after_lsn = record.commit_lsn;
            }
            if after_lsn == self.head_lsn {
                return Ok(());
            }
            if page.next_lsn != after_lsn || !page.has_more || after_lsn >= self.head_lsn {
                return Err("checkpoint WAL pagination metadata is inconsistent".to_string());
            }
        }
        Ok(())
    }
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

fn env_quota_u64(name: &str, default: u64) -> Result<u64, String> {
    match std::env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .ok()
            .filter(|value| *value > 0)
            .ok_or_else(|| format!("{name} must be a positive integer")),
        Err(_) => Ok(default),
    }
}

fn bounded_quota_u64(
    name: &str,
    configured: Option<&str>,
    default: u64,
    min: u64,
    max: u64,
) -> Result<u64, String> {
    let value = match configured {
        Some(value) => value
            .parse::<u64>()
            .map_err(|_| format!("{name} must be an integer between {min} and {max}"))?,
        None => default,
    };
    if !(min..=max).contains(&value) {
        return Err(format!("{name} must be between {min} and {max} bytes"));
    }
    Ok(value)
}

fn env_bounded_quota_u64(name: &str, default: u64, min: u64, max: u64) -> Result<u64, String> {
    match std::env::var(name) {
        Ok(value) => bounded_quota_u64(name, Some(&value), default, min, max),
        Err(std::env::VarError::NotPresent) => bounded_quota_u64(name, None, default, min, max),
        Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} must contain valid UTF-8")),
    }
}

fn runtime_resource_limits_from_env() -> Result<RuntimeResourceLimits, String> {
    RuntimeResourceLimits {
        max_compute_wal_bytes: env_bounded_quota_u64(
            "GRANATUM_MAX_COMPUTE_WAL_BYTES",
            DEFAULT_MAX_COMPUTE_WAL_BYTES,
            MIN_COMPUTE_WAL_BYTES,
            MAX_COMPUTE_WAL_BYTES,
        )?,
        wal_session_rotation_bytes: env_bounded_quota_u64(
            "GRANATUM_WAL_SESSION_ROTATION_BYTES",
            DEFAULT_WAL_SESSION_ROTATION_BYTES,
            1,
            DEFAULT_WAL_SESSION_ROTATION_BYTES,
        )?,
        max_temp_file_bytes: env_bounded_quota_u64(
            "GRANATUM_MAX_TEMP_FILE_BYTES",
            DEFAULT_MAX_TEMP_FILE_BYTES,
            1,
            MAX_CONFIGURED_TEMP_BYTES,
        )?,
        max_temp_bytes: env_bounded_quota_u64(
            "GRANATUM_MAX_TEMP_BYTES",
            DEFAULT_MAX_TEMP_BYTES,
            1,
            MAX_CONFIGURED_TEMP_BYTES,
        )?,
        page_cache_bytes: env_quota_u64("GRANATUM_PAGE_CACHE_BYTES", DEFAULT_PAGE_CACHE_BYTES)?,
        page_cache_pages: usize::try_from(env_quota_u64(
            "GRANATUM_PAGE_CACHE_PAGES",
            DEFAULT_PAGE_CACHE_PAGES as u64,
        )?)
        .map_err(|_| "GRANATUM_PAGE_CACHE_PAGES does not fit usize".to_string())?,
    }
    .validate()
}

pub(crate) fn empty_sqlite_page() -> Vec<u8> {
    let mut page = vec![0_u8; SQLITE_PAGE_SIZE];
    page[..16].copy_from_slice(b"SQLite format 3\0");
    page[16..18].copy_from_slice(&(SQLITE_PAGE_SIZE as u16).to_be_bytes());
    page[18] = 2; // WAL write version.
    page[19] = 2; // WAL read version.
    page[20] = 0;
    page[21] = 64;
    page[22] = 32;
    page[23] = 32;
    page[24..28].copy_from_slice(&1_u32.to_be_bytes());
    page[28..32].copy_from_slice(&1_u32.to_be_bytes());
    page[56..60].copy_from_slice(&1_u32.to_be_bytes()); // UTF-8.
    page[92..96].copy_from_slice(&1_u32.to_be_bytes());
    page[96..100].copy_from_slice(&3_054_000_u32.to_be_bytes());
    page[100] = 13; // Empty table b-tree leaf.
    page[105..107].copy_from_slice(&(SQLITE_PAGE_SIZE as u16).to_be_bytes());
    page
}

impl Runtime {
    pub fn archive_status(&self) -> Result<crate::keeper_node::ArchiveStatus, String> {
        self._keeper_connection
            ._host
            .archive_status(self.identity.storage_shard_id)
    }
    pub fn archive_read_stats(&self) -> crate::archive_reader::ReadStats {
        self._keeper_connection._host.archive_read_stats()
    }

    pub fn journal_local_bytes(&self) -> Result<u64, String> {
        self._keeper_connection
            ._host
            .journal_local_bytes(self.identity.storage_shard_id)
    }
    pub fn journal_state(&self) -> Result<crate::journal::JournalState, String> {
        self._keeper_connection
            ._host
            .journal_state(self.identity.storage_shard_id)
    }
    pub fn archive_journal(&self) -> Result<Option<crate::journal::ArchiveResult>, String> {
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
        )
    }

    pub(crate) fn open_managed(
        scratch_root: impl AsRef<Path>,
        config: RuntimeConfig,
        connection: Arc<KeeperConnection>,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, String> {
        connection.validate_runtime(&config)?;
        Self::open_inner(
            scratch_root,
            config,
            None,
            limits.validate()?,
            Some(connection),
        )
    }

    fn open_inner(
        root: impl AsRef<Path>,
        config: RuntimeConfig,
        restored: Option<(snapshot::ResolvedCatalogMetadata, RemoteSnapshot)>,
        resource_limits: RuntimeResourceLimits,
        shared_connection: Option<Arc<KeeperConnection>>,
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
        let (compute_dir, page_dir, wal_dir) = prepare_runtime_directories(&root)?;
        let anchor_path = compute_dir.join("main.anchor");
        let state_path = wal_dir.join("state");
        let page_cache =
            PageCache::open(page_dir.join("pages"), resource_limits.page_cache_config())?;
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
            let meta_raft_path = root.join("keeper/meta/raft.redb");
            let region_raft_path = root.join(format!(
                "keeper/regions/{}/raft.redb",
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
                    let checkpoint = crate::raft_state::RegionCheckpoint {
                        identity: identity.clone(),
                        decision_id: catalog.decision_id,
                        catalog_commit_bytes: catalog.catalog_commit_bytes,
                        previous_catalog_commit_sha: catalog.previous_catalog_commit_sha,
                        head_lsn: snapshot.manifest().head_lsn,
                        writer_epoch,
                        wal_generation: snapshot.manifest().restore_generation,
                        page_size: snapshot.manifest().page_size,
                        logical_page_count: snapshot.manifest().logical_page_count,
                        commit_digest: snapshot::parse_sha256(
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
                    crate::keeper_node::ArchiveConfig::from_env()?,
                )?,
                initial_base,
            )
        };
        let endpoint = connection.endpoint.clone();
        let keeper_rpc = connection.rpc.clone();
        let keeper = connection.client.clone();
        // Local state is a disposable diagnostic cache. Region Raft and the
        // immutable S3 base are the only recovery authorities.
        let mut state = Self::fresh_state();
        state.bootstrapping = false;
        state.poisoned = false;
        let runtime = Self {
            compute_dir,
            anchor_path,
            state_path,
            identity,
            storage_policy,
            max_compute_wal_bytes,
            wal_session_rotation_bytes,
            temp_quota,
            page_cache,
            base: RwLock::new(initial_base),
            main_lifecycle: MainLifecycle::default(),
            state: Mutex::new(state),
            commit_guard: Mutex::new(()),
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

    fn save_state_path(path: &Path, state: &RuntimeState) -> Result<(), String> {
        let parent = path.parent().ok_or("state has no parent")?;
        let temporary = parent.join("state.tmp");
        let bytes = format!(
            "version 1\nwriter_epoch {}\ngeneration {}\napplied_lsn {}\n",
            state.writer_epoch, state.generation, state.applied_lsn
        );
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| error.to_string())?;
        file.write_all(bytes.as_bytes())
            .map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())?;
        failpoint::crash("state-after-temp-sync");
        drop(file);
        fs::rename(&temporary, path).map_err(|error| error.to_string())?;
        failpoint::crash("state-after-rename");
        sync_dir(parent)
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

    pub fn main_logical_size(&self) -> u64 {
        self.base
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .logical_size()
    }

    pub fn pin_main_base(&self) -> PinnedBase {
        let mut lifecycle = self
            .main_lifecycle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while lifecycle.transitioning {
            lifecycle = self
                .main_lifecycle
                .changed
                .wait(lifecycle)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        lifecycle.active = lifecycle.active.saturating_add(1);
        drop(lifecycle);
        PinnedBase {
            image: self
                .base
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone(),
        }
    }

    pub fn release_main_base(&self) {
        let mut lifecycle = self
            .main_lifecycle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert!(lifecycle.active > 0, "unbalanced main-base release");
        lifecycle.active -= 1;
        self.main_lifecycle.changed.notify_all();
    }

    fn begin_main_transition(&self) -> MainTransitionGuard<'_> {
        let mut lifecycle = self
            .main_lifecycle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while lifecycle.transitioning {
            lifecycle = self
                .main_lifecycle
                .changed
                .wait(lifecycle)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        lifecycle.transitioning = true;
        while lifecycle.active != 0 {
            lifecycle = self
                .main_lifecycle
                .changed
                .wait(lifecycle)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        drop(lifecycle);
        MainTransitionGuard {
            lifecycle: &self.main_lifecycle,
        }
    }

    fn try_begin_idle_main_transition(&self) -> Option<MainTransitionGuard<'_>> {
        let mut lifecycle = self
            .main_lifecycle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while lifecycle.transitioning {
            lifecycle = self
                .main_lifecycle
                .changed
                .wait(lifecycle)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        if lifecycle.active != 0 {
            return None;
        }
        lifecycle.transitioning = true;
        drop(lifecycle);
        Some(MainTransitionGuard {
            lifecycle: &self.main_lifecycle,
        })
    }

    pub fn pinned_main_logical_size(base: &PinnedBase) -> u64 {
        base.image.logical_size()
    }

    fn read_snapshot_page(
        &self,
        snapshot: &RemoteSnapshot,
        key: PageKey,
    ) -> Result<Vec<u8>, String> {
        let pack_no = (key.page_no - 1) / snapshot::PACK_PAGES;
        let pack = snapshot.pack_ref(pack_no)?;
        let bytes = snapshot.read_pack(&pack)?;
        let page_size = self.page_cache.page_size();
        for index in 0..pack.page_count as usize {
            let page_no = pack.first_page + index as u64;
            let range = index * page_size..(index + 1) * page_size;
            if page_no != key.page_no {
                let _ = self
                    .page_cache
                    .try_put(PageKey::new(key.version, page_no)?, &bytes[range.clone()])?;
            }
        }
        let index = usize::try_from(key.page_no - pack.first_page)
            .map_err(|_| "page pack index overflow".to_string())?;
        let range = index * page_size..(index + 1) * page_size;
        let mut state = self.lock_state();
        state.remote_reads = state.remote_reads.saturating_add(1);
        state.remote_read_bytes = state.remote_read_bytes.saturating_add(bytes.len() as u64);
        Ok(bytes[range].to_vec())
    }

    pub fn read_main_at(
        &self,
        pinned: &PinnedBase,
        offset: u64,
        output: &mut [u8],
    ) -> Result<ReadOutcome, String> {
        let base = pinned.image.clone();
        let version = base.version();
        let logical_size = base.logical_size();
        if base.page_size() != self.page_cache.page_size() {
            return Err("remote base page size disagrees with the local cache".to_string());
        }
        let outcome = self
            .page_cache
            .read_at(version, logical_size, offset, output, |key| match &base {
                BaseImage::Empty => {
                    if key.page_no != 1 {
                        return Err("empty base only contains SQLite page 1".to_string());
                    }
                    Ok(empty_sqlite_page())
                }
                BaseImage::Remote(snapshot) => self.read_snapshot_page(snapshot, key),
                BaseImage::RegionOverlay {
                    base,
                    base_lsn,
                    head_lsn,
                    page_size,
                    ..
                } => {
                    let page_no = u32::try_from(key.page_no)
                        .map_err(|_| "SQLite page number does not fit u32".to_string())?;
                    match self
                        .keeper_rpc
                        .read_page(
                            &self.keeper_endpoint,
                            &self.identity,
                            page_no,
                            *base_lsn,
                            *head_lsn,
                        )
                        .map_err(|error| format!("read Region overlay page: {error}"))?
                    {
                        ReadPageResult::Found { page, .. } => Ok(page),
                        ReadPageResult::PageAbsent => Ok(vec![0; *page_size as usize]),
                        ReadPageResult::NotInTail => match base {
                            Some(snapshot) => self.read_snapshot_page(snapshot, key),
                            None if key.page_no == 1 => Ok(empty_sqlite_page()),
                            None => Err("empty base only contains SQLite page 1".to_string()),
                        },
                    }
                }
            })?;
        let mut state = self.lock_state();
        state.page_cache_hits = state.page_cache_hits.saturating_add(outcome.cache_hits);
        state.page_cache_misses = state.page_cache_misses.saturating_add(outcome.cache_misses);
        Ok(outcome)
    }

    fn base_snapshot(&self) -> Option<RemoteSnapshot> {
        match &*self
            .base
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
        {
            BaseImage::Empty => None,
            BaseImage::Remote(snapshot) => Some(snapshot.clone()),
            BaseImage::RegionOverlay { base, .. } => base.clone(),
        }
    }

    fn install_base(&self, snapshot: RemoteSnapshot) -> Result<(), String> {
        if snapshot.manifest().stream != snapshot::StreamIdentity::from(&self.identity)
            || snapshot.manifest().page_size as usize != self.page_cache.page_size()
        {
            return Err("cannot install a snapshot for another stream or page size".to_string());
        }
        self.page_cache.clear()?;
        *self
            .base
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = BaseImage::Remote(snapshot);
        Ok(())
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

    fn fetch_region_tail(
        &self,
        view: &crate::keeper_rpc::RegionView,
        start_lsn: u64,
    ) -> Result<Vec<Vec<u8>>, String> {
        let mut after_lsn = start_lsn;
        let mut commands = Vec::new();
        while after_lsn < view.commit_lsn {
            let page = self
                .keeper_rpc
                .fetch_region_records_page(&self.keeper_endpoint, &self.identity, after_lsn)
                .map_err(|error| format!("fetch committed Region records: {error}"))?;
            if page.compacted_lsn > start_lsn || page.records.is_empty() {
                return Err(
                    "Region tail is compacted past its base or has a pagination gap".into(),
                );
            }
            for committed in page.records {
                if committed.identity != self.identity
                    || committed.commit_lsn != after_lsn.saturating_add(1)
                    || committed.commit_lsn > view.commit_lsn
                {
                    return Err("Keeper returned a non-contiguous Region record".to_string());
                }
                let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&committed.command)?;
                if record.identity != self.identity
                    || record.writer_epoch != view.writer_epoch
                    || record.wal_generation > view.wal_generation
                    || record.commit_lsn != committed.commit_lsn
                    || record.request_id != committed.request_id
                    || record.request_digest != committed.request_digest
                {
                    return Err(
                        "Keeper Region record metadata disagrees with its WAL command".to_string(),
                    );
                }
                after_lsn = committed.commit_lsn;
                commands.push(committed.command);
            }
            if page.next_lsn != after_lsn
                || (page.has_more && after_lsn >= view.commit_lsn)
                || (!page.has_more && after_lsn != view.commit_lsn)
            {
                return Err("Keeper Region pagination metadata is inconsistent".to_string());
            }
        }
        Ok(commands)
    }

    fn synchronize_from_region(&self) -> Result<(), String> {
        let view = self.region_view()?;
        if view.identity != self.identity {
            return Err("Keeper returned a Region view for another placement".to_string());
        }
        let base_source = if view.base_manifest_digest == [0; 32] {
            return Err("Region base is not initialized".to_string());
        } else if view.base_lsn == 0 && self.storage_policy == StoragePolicy::UnsafeLocal {
            let expected = snapshot::canonical_empty_base_manifest_digest(
                &self.identity,
                &empty_sqlite_page(),
            )?;
            if view.base_manifest_digest != expected {
                return Err("local development base digest is not canonical".to_string());
            }
            None
        } else {
            let current = self.base_snapshot();
            let snapshot = match current {
                Some(snapshot)
                    if snapshot.manifest_digest() == view.base_manifest_digest
                        && snapshot.manifest().head_lsn == view.base_lsn =>
                {
                    snapshot
                }
                _ => snapshot::load_by_digest(&self.identity, view.base_manifest_digest)?,
            };
            if snapshot.manifest().head_lsn != view.base_lsn
                || snapshot.manifest().page_size != view.page_size
            {
                return Err("Region base metadata disagrees with its S3 manifest".to_string());
            }
            Some(snapshot)
        };
        let base_page_size = base_source
            .as_ref()
            .map_or(SQLITE_PAGE_SIZE as u32, |snapshot| {
                snapshot.manifest().page_size
            });

        if base_page_size as usize != SQLITE_PAGE_SIZE {
            return Err("Granatum currently supports only 4096-byte SQLite pages".to_string());
        }
        let retained = self.fetch_region_tail(&view, view.generation_start_lsn)?;
        let mut expected_lsn = view.generation_start_lsn.saturating_add(1);
        let generation_start_page_count = view.generation_start_page_count;
        let mut commands = Vec::new();
        let mut head_record: Option<WalTxnRecordV1> = None;
        let mut last_record: Option<WalTxnRecordV1> = None;
        for command in retained {
            let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&command)?;
            if record.previous_lsn != expected_lsn.saturating_sub(1)
                || record.commit_lsn != expected_lsn
            {
                return Err("Region WAL tail has an LSN gap".to_string());
            }
            expected_lsn = expected_lsn.saturating_add(1);
            head_record = Some((*record).clone());
            last_record = Some((*record).clone());
            commands.push(command);
        }
        if expected_lsn != view.commit_lsn.saturating_add(1) {
            return Err("Region WAL tail does not reach Region head".to_string());
        }
        if let Some(record) = &head_record {
            if record.digest()? != view.commit_digest
                || record.page_size != view.page_size
                || record.db_size_after_commit != view.logical_page_count
            {
                return Err("Region WAL tail does not match Region head metadata".to_string());
            }
        } else if view.commit_lsn != view.generation_start_lsn {
            return Err("Region head is ahead of base without retained WAL".to_string());
        }

        let base = if view.generation_start_lsn == view.base_lsn {
            match base_source {
                Some(snapshot) => BaseImage::Remote(snapshot),
                None => BaseImage::Empty,
            }
        } else {
            BaseImage::RegionOverlay {
                base: base_source,
                base_lsn: view.base_lsn,
                head_lsn: view.generation_start_lsn,
                page_size: base_page_size,
                logical_page_count: generation_start_page_count,
            }
        };

        self.page_cache.clear()?;
        *self
            .base
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = base;
        let mut state = self.lock_state();
        state.writer_epoch = view.writer_epoch;
        state.generation = view.wal_generation;
        state.generation_command_bytes = view.wal_session_command_bytes;
        state.commit_lsn = view.commit_lsn;
        state.applied_lsn = view.commit_lsn;
        state.bootstrapping = false;
        state.poisoned = false;
        if let Some(record) = last_record {
            state.last_frame = record.end_frame;
            state.wal_salt = record.wal_salt;
            state.checksum_end = record.checksum_end;
        } else {
            state.last_frame = 0;
            state.wal_salt = [0; 8];
            state.checksum_end = [0; 2];
        }
        Self::rebuild_compute_wal_from_commands(
            &self.compute_dir,
            &self.anchor_path,
            &commands,
            &state,
            self.max_compute_wal_bytes,
        )?;
        Self::save_state_path(&self.state_path, &state)
    }

    pub fn keeper_metrics(&self) -> Result<crate::keeper_rpc::KeeperMetrics, String> {
        self.keeper_rpc
            .metrics(&self.keeper_endpoint, &self.identity)
            .map_err(|error| format!("read Keeper metrics: {error}"))
    }

    pub fn region_view(&self) -> Result<crate::keeper_rpc::RegionView, String> {
        self.keeper_rpc
            .region_view(&self.keeper_endpoint, &self.identity)
            .map_err(|error| format!("read Region state: {error}"))
    }

    /// Rotate a bounded local WAL at an idle connection boundary once its
    /// Region command budget reaches the configured threshold. The committed
    /// prefix becomes a fixed remote MAIN view backed by the installed S3 base
    /// plus retained Region records. Small WALs remain reusable across
    /// connections, avoiding needless cold remote reads.
    pub(crate) fn prepare_database_session(&self) -> Result<(), String> {
        let Some(_main_transition) = self.try_begin_idle_main_transition() else {
            // Concurrent connections share the same local WAL/SHM session.
            // The last one to close makes the next open eligible to rotate.
            return Ok(());
        };
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let view = self.region_view()?;
        if view.frozen_generation.is_some()
            || view.commit_lsn == view.generation_start_lsn
            || view.commit_lsn == 0
            || view.wal_session_command_bytes < self.wal_session_rotation_bytes
        {
            return Ok(());
        }
        if let Err(error) = self.keeper_rpc.rotate_wal_session(
            &self.keeper_endpoint,
            &self.identity,
            view.commit_lsn,
            view.commit_digest,
        ) {
            let observed = self.region_view()?;
            if observed.wal_generation != view.wal_generation
                || observed.generation_start_lsn != view.commit_lsn
                || observed.commit_lsn != view.commit_lsn
                || observed.commit_digest != view.commit_digest
            {
                return Err(format!("rotate local WAL session: {error}"));
            }
        }
        self.synchronize_from_region()
    }

    fn freeze_generation_for_checkpoint(&self) -> Result<Option<FrozenGenerationV1>, String> {
        let initial = self.region_view()?;
        if let Some(frozen) = initial.frozen_generation {
            return Ok(Some(frozen));
        }
        if initial.commit_lsn == initial.generation_start_lsn {
            return Ok(None);
        }

        // Block new main handles, let existing HTTP transactions drain, then
        // take the short commit latch. This order prevents a deadlock with an
        // existing handle that still needs xSync to finish and close.
        let _main_transition = self.begin_main_transition();
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let view = self.region_view()?;
        if let Some(frozen) = view.frozen_generation {
            return Ok(Some(frozen));
        }
        if view.commit_lsn == view.generation_start_lsn {
            return Ok(None);
        }
        {
            let state = self.lock_state();
            if state.poisoned
                || state.commit_lsn != view.commit_lsn
                || state.applied_lsn != view.commit_lsn
                || state.generation != view.wal_generation
                || state.writer_epoch != view.writer_epoch
            {
                return Err("local WAL is not synchronized with the Region freeze head".into());
            }
        }
        let new_generation = view
            .wal_generation
            .checked_add(1)
            .ok_or_else(|| "WAL generation overflow".to_string())?;
        let frozen = match self.keeper_rpc.freeze_generation(
            &self.keeper_endpoint,
            &self.identity,
            view.commit_lsn,
            view.commit_digest,
            new_generation,
        ) {
            Ok(frozen) => frozen,
            Err(error) => {
                let observed = self.region_view()?;
                observed
                    .frozen_generation
                    .filter(|frozen| {
                        frozen.end_lsn == view.commit_lsn
                            && frozen.end_commit_digest == view.commit_digest
                            && observed.wal_generation == new_generation
                    })
                    .ok_or_else(|| format!("freeze WAL generation: {error}"))?
            }
        };
        failpoint::crash("freeze-after-region");

        let base = self
            .base_snapshot()
            .ok_or_else(|| "checkpoint freeze requires an installed S3 base".to_string())?;
        if base.manifest().head_lsn != frozen.start_lsn
            || base.manifest_digest() != view.base_manifest_digest
            || base.manifest().page_size != frozen.page_size
        {
            return Err("frozen generation does not continue the installed S3 base".to_string());
        }
        self.page_cache.clear()?;
        *self
            .base
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = BaseImage::RegionOverlay {
            base: Some(base),
            base_lsn: frozen.start_lsn,
            head_lsn: frozen.end_lsn,
            page_size: frozen.page_size,
            logical_page_count: frozen.logical_page_count,
        };
        {
            let mut state = self.lock_state();
            state.generation = new_generation;
            state.last_frame = 0;
            state.wal_salt = [0; 8];
            state.checksum_end = [0; 2];
            state.generation_command_bytes = 0;
            Self::save_state_path(&self.state_path, &state)?;
        }
        for suffix in ["-wal", "-shm"] {
            let path = PathBuf::from(format!("{}{}", self.anchor_path.display(), suffix));
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(format!(
                        "remove frozen compute file {}: {error}",
                        path.display()
                    ))
                }
            }
        }
        sync_dir(&self.compute_dir)?;
        failpoint::crash("freeze-after-local-reset");
        Ok(Some(frozen))
    }

    pub fn publish_checkpoint(&self) -> Result<Option<PublishResult>, String> {
        if self.storage_policy == StoragePolicy::UnsafeLocal {
            return Err(
                "checkpoint publication is unavailable under the explicit UnsafeLocal storage policy"
                    .to_string(),
            );
        }
        // Serialize maintenance for this database without holding the writer
        // latch across any S3 operation. The frozen generation is immutable;
        // the next generation continues to accept commits during upload.
        let _maintenance_guard = self
            .maintenance_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(frozen) = self.freeze_generation_for_checkpoint()? else {
            return Ok(None);
        };
        let view = self.region_view()?;
        if view.frozen_generation.as_ref() != Some(&frozen)
            || view.wal_generation != frozen.wal_generation.saturating_add(1)
            || view.generation_start_lsn != frozen.end_lsn
            || view.commit_lsn < frozen.end_lsn
        {
            return Err("Region no longer exposes the selected frozen generation".to_string());
        }
        let base = self.base_snapshot();
        if base.as_ref().map(RemoteSnapshot::manifest_digest) != Some(view.base_manifest_digest)
            || base.as_ref().map(|snapshot| snapshot.manifest().head_lsn) != Some(frozen.start_lsn)
        {
            return Err("Region base is not installed as the active S3 snapshot".to_string());
        }
        let frozen_base = base
            .as_ref()
            .cloned()
            .ok_or_else(|| "frozen generation has no installed S3 base".to_string())?;
        let pending = view.catalog.pending_decision.clone();
        if pending.as_ref().is_some_and(|decision| {
            decision.wal_generation != frozen.wal_generation
                || decision.writer_epoch != frozen.writer_epoch
                || decision.base_lsn != frozen.start_lsn
                || decision.base_manifest_digest != view.base_manifest_digest
                || decision.head_lsn != frozen.end_lsn
                || decision.head_commit_digest != frozen.end_commit_digest
                || decision.page_size != frozen.page_size
                || decision.logical_page_count != frozen.logical_page_count
        }) {
            return Err("pending checkpoint decision is outside the frozen generation".into());
        }
        let reader = RegionCheckpointReader {
            runtime: self,
            base_lsn: frozen.start_lsn,
            head_lsn: frozen.end_lsn,
        };
        let source = CheckpointSource {
            identity: self.identity.clone(),
            frozen: frozen.clone(),
            checkpoint_generation: frozen.wal_generation,
            writer_epoch: frozen.writer_epoch,
            base_lsn: frozen.start_lsn,
            base_manifest_digest: view.base_manifest_digest,
            head_lsn: frozen.end_lsn,
            head_commit_digest: frozen.end_commit_digest,
            page_size: frozen.page_size,
            logical_page_count: frozen.logical_page_count,
            base,
            reader: &reader,
        };
        // Immutable content is safe to upload before consensus. The catalog
        // commit and CURRENT remain invisible until Region Raft accepts the
        // exact commit-byte digest as its checkpoint decision.
        let prepared = snapshot::prepare_next_checkpoint(&source)?;
        if let Some(decision) = &pending {
            if prepared.decision_id != decision.decision_id
                || prepared.catalog_commit_bytes != decision.catalog_commit_bytes
                || prepared.revision != decision.revision
                || prepared.head_lsn != decision.head_lsn
                || prepared.head_commit_digest != decision.head_commit_digest
                || prepared.manifest_digest != decision.manifest_digest
            {
                return Err(
                    "reconstructed catalog bytes disagree with the replicated decision".into(),
                );
            }
        }
        let observed = self.region_view()?;
        if observed.frozen_generation.as_ref() != Some(&frozen)
            || observed.base_lsn != frozen.start_lsn
            || observed.base_manifest_digest != view.base_manifest_digest
            || observed.wal_generation != frozen.wal_generation.saturating_add(1)
            || observed.commit_lsn < frozen.end_lsn
            || pending.as_ref().is_some_and(|decision| {
                observed.catalog.pending_decision.as_ref() != Some(decision)
            })
        {
            return Err("frozen generation changed while checkpoint was being published".into());
        }
        self.keeper_rpc
            .decide_checkpoint(
                &self.keeper_endpoint,
                &self.identity,
                prepared.decision_id,
                prepared.catalog_commit_bytes.clone(),
                prepared.revision,
                prepared.head_lsn,
                prepared.head_commit_digest,
                prepared.manifest_digest,
            )
            .map_err(|error| format!("decide checkpoint publication: {error}"))?;
        let result = snapshot::publish_prepared_checkpoint(prepared)?;

        // No S3 work is performed under this barrier. Install the completed
        // immutable image before Region drops the frozen WAL prefix, so every
        // main-page read always has one authoritative source.
        let _main_transition = self.begin_main_transition();
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let before_confirm = self.region_view()?;
        if before_confirm.frozen_generation.as_ref() != Some(&frozen)
            || before_confirm
                .catalog
                .pending_decision
                .as_ref()
                .map(|decision| decision.decision_id)
                != Some(result.decision_id)
        {
            return Err("Region checkpoint decision changed before local base install".into());
        }
        self.install_base(result.snapshot.clone())?;
        let confirmed = match self.keeper_rpc.confirm_published(
            &self.keeper_endpoint,
            &self.identity,
            result.decision_id,
        ) {
            Ok(_) => self.region_view()?,
            Err(confirm_error) => match self.region_view() {
                Ok(observed)
                    if observed.frozen_generation.is_none()
                        && observed.base_lsn == frozen.end_lsn
                        && observed.base_manifest_digest == result.manifest_digest =>
                {
                    observed
                }
                Ok(observed)
                    if observed.frozen_generation.as_ref() == Some(&frozen)
                        && observed.base_lsn == frozen.start_lsn
                        && observed.base_manifest_digest == view.base_manifest_digest =>
                {
                    // Confirm definitely did not take effect. Put the old S3
                    // base and immutable frozen overlay back before allowing
                    // this Runtime to serve or retry the publication.
                    self.page_cache.clear()?;
                    *self
                        .base
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                        BaseImage::RegionOverlay {
                            base: Some(frozen_base),
                            base_lsn: frozen.start_lsn,
                            head_lsn: frozen.end_lsn,
                            page_size: frozen.page_size,
                            logical_page_count: frozen.logical_page_count,
                        };
                    return Err(format!("confirm checkpoint publication: {confirm_error}"));
                }
                Ok(_) => {
                    self.lock_state().poisoned = true;
                    return Err(format!(
                        "confirm checkpoint publication returned {confirm_error}; Region moved to an incompatible state"
                    ));
                }
                Err(observe_error) => {
                    // The response may have been lost after Raft applied the
                    // command. Neither the old nor the new base can be chosen
                    // safely without the Region view, so fail closed until a
                    // fresh Runtime reconstructs it from Raft.
                    self.lock_state().poisoned = true;
                    return Err(format!(
                        "confirm checkpoint publication returned {confirm_error}; cannot determine the Raft outcome: {observe_error}"
                    ));
                }
            },
        };
        if confirmed.frozen_generation.is_some()
            || confirmed.base_lsn != frozen.end_lsn
            || confirmed.archived_lsn != frozen.end_lsn
            || confirmed.base_manifest_digest != result.manifest_digest
            || confirmed.wal_generation != frozen.wal_generation.saturating_add(1)
        {
            return Err("confirmed frozen checkpoint did not become the Region base".into());
        }
        Ok(Some(result))
    }

    pub fn append_record(
        &self,
        start_frame: u32,
        end_frame: u32,
        page_size: u32,
        db_pages: u32,
        payload: &[u8],
    ) -> Result<(), AppendRecordError> {
        if payload.len() as u64 > self.max_compute_wal_bytes {
            return Err(AppendRecordError::Fatal(format!(
                "WAL payload exceeds GRANATUM_MAX_COMPUTE_WAL_BYTES ({})",
                self.max_compute_wal_bytes
            )));
        }
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let state = self.lock_state();
        if (state.last_frame == 0 && start_frame != 1)
            || (state.last_frame > 0 && start_frame != state.last_frame + 1)
        {
            return Err("WAL transaction does not continue the runtime frame chain".into());
        }
        let lsn = state.commit_lsn + 1;
        let checksum_start = if start_frame == 1 {
            if payload.len() < 32 {
                return Err("captured WAL is missing its header".into());
            }
            [
                u32::from_be_bytes(payload[24..28].try_into().unwrap()),
                u32::from_be_bytes(payload[28..32].try_into().unwrap()),
            ]
        } else {
            state.checksum_end
        };
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "system clock is before UNIX epoch".to_string())?
            .as_micros();
        let timestamp = i64::try_from(timestamp)
            .map_err(|_| AppendRecordError::from("commit timestamp does not fit in i64"))?;
        let mut record = WalTxnRecordV1::from_capture(
            self.identity.clone(),
            state.writer_epoch,
            state.generation,
            state.commit_lsn,
            lsn,
            timestamp,
            start_frame,
            end_frame,
            page_size,
            db_pages,
            checksum_start,
            payload,
        )?;
        record.assign_request_identity()?;
        let request_id = record.request_id;
        let encoded = RaftCommandV1::CommitWal(Box::new(record.clone())).encode()?;
        let attempted_bytes = u64::try_from(encoded.len())
            .map_err(|_| AppendRecordError::from("encoded WAL command size overflow"))?;
        let next_generation_bytes = state
            .generation_command_bytes
            .checked_add(attempted_bytes)
            .ok_or_else(|| AppendRecordError::from("WAL generation byte budget overflow"))?;
        if next_generation_bytes > MAX_CHECKPOINT_GENERATION_BYTES {
            return Err(AppendRecordError::CheckpointRequired {
                current_bytes: state.generation_command_bytes,
                attempted_bytes,
                limit_bytes: MAX_CHECKPOINT_GENERATION_BYTES,
            });
        }
        let request = AppendCommitRequest::new(
            record.identity.storage_shard_id,
            record.identity.placement_epoch,
            record.writer_epoch,
            record.previous_lsn,
            record.commit_lsn,
            request_id,
            record.request_digest,
            encoded,
        )?;
        drop(state);
        let receipt = self
            .keeper
            .append_commit(&request)
            .map_err(|error| AppendRecordError::Fatal(error.to_string()))?;
        if receipt.commit_lsn != lsn {
            return Err("Keeper acknowledged an unexpected commit LSN".into());
        }
        let mut state = self.lock_state();
        if state.commit_lsn != record.previous_lsn
            || state.generation != record.wal_generation
            || state.writer_epoch != record.writer_epoch
        {
            state.poisoned = true;
            return Err("runtime state changed while Keeper commit was in flight".into());
        }
        state.commit_lsn = lsn;
        state.applied_lsn = lsn;
        state.last_frame = end_frame;
        state.wal_salt = record.wal_salt;
        state.checksum_end = record.checksum_end;
        state.generation_command_bytes = next_generation_bytes;
        state.durable_log_appends += 1;
        state.committed_frames += u64::from(end_frame - start_frame + 1);
        Ok(())
    }

    fn rebuild_compute_wal_from_commands(
        compute_dir: &Path,
        anchor: &Path,
        commands: &[Vec<u8>],
        state: &RuntimeState,
        max_compute_wal_bytes: u64,
    ) -> Result<(), String> {
        let wal_path = PathBuf::from(format!("{}-wal", anchor.display()));
        let shm_path = PathBuf::from(format!("{}-shm", anchor.display()));
        let temporary = PathBuf::from(format!("{}.rebuild.tmp", wal_path.display()));
        if commands.is_empty() {
            for path in [&wal_path, &shm_path, &temporary] {
                if path.exists() {
                    fs::remove_file(path)
                        .map_err(|error| format!("remove disposable compute file: {error}"))?;
                }
            }
            return sync_dir(compute_dir);
        }

        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| format!("create rebuilt compute WAL: {error}"))?;
        let mut expected_frame = 1_u32;
        let mut expected_header: Option<[u8; 32]> = None;
        let mut total = 0_u64;
        let mut checksum_end = None;
        for encoded in commands {
            let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(encoded)?;
            record.validate()?;
            if record.writer_epoch != state.writer_epoch
                || record.wal_generation != state.generation
                || record.start_frame != expected_frame
            {
                return Err("Region tail breaks the current WAL frame chain".to_string());
            }
            match expected_header {
                None => {
                    expected_header = Some(record.wal_header);
                    file.write_all(&record.wal_header)
                        .map_err(|error| format!("write rebuilt WAL header: {error}"))?;
                    total = 32;
                }
                Some(header) if header != record.wal_header => {
                    return Err("Region tail contains conflicting WAL headers".to_string());
                }
                Some(_) => {}
            }
            for frame in &record.frames {
                if frame.frame_no != expected_frame {
                    return Err("Region tail has a WAL frame gap".to_string());
                }
                file.write_all(&frame.frame_header)
                    .and_then(|_| file.write_all(&frame.page_bytes))
                    .map_err(|error| format!("write rebuilt WAL frame: {error}"))?;
                total = total
                    .checked_add(24 + frame.page_bytes.len() as u64)
                    .ok_or_else(|| "rebuilt WAL size overflow".to_string())?;
                if total > max_compute_wal_bytes {
                    return Err("rebuilt compute WAL exceeds the configured limit".to_string());
                }
                expected_frame = expected_frame
                    .checked_add(1)
                    .ok_or_else(|| "WAL frame number overflow".to_string())?;
            }
            checksum_end = Some(record.checksum_end);
        }
        if expected_frame.saturating_sub(1) != state.last_frame
            || checksum_end != Some(state.checksum_end)
        {
            return Err("rebuilt WAL does not match Region head".to_string());
        }
        file.sync_all()
            .map_err(|error| format!("sync rebuilt compute WAL: {error}"))?;
        drop(file);
        fs::rename(&temporary, &wal_path)
            .map_err(|error| format!("install rebuilt compute WAL: {error}"))?;
        if shm_path.exists() {
            fs::remove_file(&shm_path)
                .map_err(|error| format!("remove stale compute shm: {error}"))?;
        }
        sync_dir(compute_dir)
    }

    pub fn rollover(&self, publication: PublishResult) -> Result<(), String> {
        let view = self.region_view()?;
        if view.frozen_generation.is_some()
            || view.base_lsn != publication.archived_lsn
            || view.archived_lsn != publication.archived_lsn
            || view.base_manifest_digest != publication.manifest_digest
            || self
                .base_snapshot()
                .map(|snapshot| snapshot.manifest_digest())
                != Some(publication.manifest_digest)
        {
            return Err("checkpoint publication has not become the installed Region base".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod product_tests {
    use super::*;
    use std::os::unix::fs::symlink;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn canonical_empty_base_is_one_wal_mode_sqlite_page() {
        let page = empty_sqlite_page();
        assert_eq!(page.len(), SQLITE_PAGE_SIZE);
        assert_eq!(&page[..16], b"SQLite format 3\0");
        assert_eq!(u16::from_be_bytes(page[16..18].try_into().unwrap()), 4096);
        assert_eq!((page[18], page[19]), (2, 2));
        assert_eq!(u32::from_be_bytes(page[28..32].try_into().unwrap()), 1);
        assert_eq!(page[100], 13);
    }

    #[test]
    fn temp_quota_is_per_file_and_aggregate() {
        let quota = TempQuota::new(8, 10).unwrap();
        quota.resize(0, 6).unwrap();
        assert_eq!(quota.active_bytes(), 6);
        assert!(quota.resize(0, 5).is_err());
        assert!(quota.resize(6, 9).is_err());
        quota.resize(6, 4).unwrap();
        quota.resize(0, 6).unwrap();
        assert_eq!(quota.active_bytes(), 10);
        quota.release(4);
        quota.release(6);
        assert_eq!(quota.active_bytes(), 0);
    }

    #[test]
    fn configured_compute_wal_limit_fits_protocol_record() {
        assert_eq!(bounded_quota_u64("quota", None, 4, 2, 8), Ok(4));
        assert_eq!(bounded_quota_u64("quota", Some("8"), 4, 2, 8), Ok(8));
        assert!(bounded_quota_u64("quota", Some("1"), 4, 2, 8).is_err());
        assert!(bounded_quota_u64("quota", Some("9"), 4, 2, 8).is_err());
        assert!(bounded_quota_u64("quota", Some("wat"), 4, 2, 8).is_err());
        assert!(TempQuota::new(0, 1).is_err());
        assert!(TempQuota::new(2, 1).is_err());
        assert!(TempQuota::new(1, 1).is_ok());

        let valid = RuntimeResourceLimits {
            max_compute_wal_bytes: MIN_COMPUTE_WAL_BYTES,
            wal_session_rotation_bytes: 1,
            max_temp_file_bytes: 1,
            max_temp_bytes: 1,
            page_cache_bytes: SQLITE_PAGE_SIZE as u64,
            page_cache_pages: 1,
        };
        assert!(valid.validate().is_ok());
        assert!(RuntimeResourceLimits {
            page_cache_pages: MAX_PAGE_CACHE_PAGES + 1,
            ..valid
        }
        .validate()
        .is_err());
        assert!(RuntimeResourceLimits {
            page_cache_bytes: MAX_PAGE_CACHE_BYTES + 1,
            ..valid
        }
        .validate()
        .is_err());
    }

    #[test]
    fn production_storage_policy_fails_closed_without_s3() {
        let identity = WalIdentityV1 {
            tenant_id: "tenant".to_string(),
            db_id: "database".to_string(),
            timeline_id: "main".to_string(),
            storage_shard_id: 1,
            shard_incarnation: 1,
            placement_epoch: 1,
        };
        let production = RuntimeConfig::new(identity.clone(), "cluster".to_string()).unwrap();
        assert_eq!(production.storage_policy, StoragePolicy::S3Required);
        assert!(validate_storage_policy_configuration(production.storage_policy, false).is_err());
        assert!(validate_storage_policy_configuration(production.storage_policy, true).is_ok());

        let unsafe_local =
            RuntimeConfig::new_unsafe_local(identity, "cluster".to_string()).unwrap();
        assert_eq!(unsafe_local.storage_policy, StoragePolicy::UnsafeLocal);
        assert!(validate_storage_policy_configuration(unsafe_local.storage_policy, false).is_ok());
        assert!(validate_storage_policy_configuration(unsafe_local.storage_policy, true).is_err());
    }

    #[test]
    fn direct_runtime_identity_marker_fences_root_reuse() {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let root = std::env::temp_dir().join(format!(
            "granatum-runtime-identity-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let first = WalIdentityV1 {
            tenant_id: "tenant".to_string(),
            db_id: "first".to_string(),
            timeline_id: "main".to_string(),
            storage_shard_id: 1,
            shard_incarnation: 1,
            placement_epoch: 1,
        };
        let mut second = first.clone();
        second.db_id = "second".to_string();

        ensure_direct_runtime_identity(&root, &first).unwrap();
        ensure_direct_runtime_identity(&root, &first).unwrap();
        assert!(ensure_direct_runtime_identity(&root, &second)
            .unwrap_err()
            .contains("another database identity"));
        fs::remove_file(root.join(DIRECT_IDENTITY_MARKER)).unwrap();
        fs::remove_dir(root).unwrap();
    }

    #[test]
    fn runtime_open_rejects_disposable_path_symlinks() {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let suffix = NEXT.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "granatum-runtime-layout-{}-{suffix}",
            std::process::id()
        ));
        let external = std::env::temp_dir().join(format!(
            "granatum-runtime-layout-external-{}-{suffix}",
            std::process::id()
        ));
        fs::create_dir(&root).unwrap();
        fs::create_dir(&external).unwrap();
        fs::write(external.join("sentinel"), b"keep").unwrap();
        symlink(&external, root.join("compute")).unwrap();

        let error = prepare_runtime_directories(&root).unwrap_err();
        assert!(error.contains("compute path must be a real directory"));
        assert_eq!(fs::read(external.join("sentinel")).unwrap(), b"keep");

        fs::remove_file(root.join("compute")).unwrap();
        prepare_runtime_directories(&root).unwrap();
        symlink(
            external.join("sentinel"),
            root.join("wal-service/state.tmp"),
        )
        .unwrap();
        let error = prepare_runtime_directories(&root).unwrap_err();
        assert!(error.contains("Runtime state temporary path must be absent or a regular file"));
        assert_eq!(fs::read(external.join("sentinel")).unwrap(), b"keep");

        fs::remove_file(root.join("wal-service/state.tmp")).unwrap();
        fs::remove_dir(root.join("wal-service")).unwrap();
        fs::remove_dir(root.join("page-server")).unwrap();
        fs::remove_dir(root.join("compute")).unwrap();
        fs::remove_dir(&root).unwrap();
        fs::remove_file(external.join("sentinel")).unwrap();
        fs::remove_dir(&external).unwrap();
    }
}
