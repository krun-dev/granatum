use crate::database::Database;
use crate::keeper_node::KeeperInitialization;
use crate::protocol::{StreamKeyV1, WalIdentityV1};
use crate::store::{
    KeeperConnection, Runtime, RuntimeConfig, RuntimeResourceLimits, StoragePolicy,
    DEFAULT_WAL_SESSION_ROTATION_BYTES, MAX_PAGE_CACHE_BYTES, MAX_PAGE_CACHE_PAGES,
};
use crate::vfs::RegisteredVfs;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};

const IDENTITY_MARKER_VERSION: u32 = 1;
const DEFAULT_MAX_ACTIVE_RUNTIMES: usize = 64;
const DEFAULT_NODE_PAGE_CACHE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const DEFAULT_NODE_PAGE_CACHE_PAGES: usize = 1024 * 1024;
const DEFAULT_NODE_WAL_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const DEFAULT_NODE_TEMP_FILE_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const DEFAULT_NODE_TEMP_BYTES: u64 = 32 * 1024 * 1024 * 1024;
const MAX_ACTIVE_RUNTIMES: usize = 4096;
const MAX_NODE_BUDGET_PER_RUNTIME: u64 = 1024 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeManagerConfig {
    pub cluster_id: String,
    pub storage_policy: StoragePolicy,
    pub archive: crate::keeper_node::ArchiveConfig,
    pub max_active_runtimes: usize,
    pub wal_session_rotation_bytes: u64,
    pub node_page_cache_bytes: u64,
    pub node_page_cache_pages: usize,
    pub node_compute_wal_bytes: u64,
    pub node_temp_file_bytes: u64,
    pub node_temp_bytes: u64,
}

impl RuntimeManagerConfig {
    pub fn production_defaults(cluster_id: String) -> Self {
        Self {
            cluster_id,
            storage_policy: StoragePolicy::S3Required,
            archive: crate::keeper_node::ArchiveConfig::default(),
            max_active_runtimes: DEFAULT_MAX_ACTIVE_RUNTIMES,
            wal_session_rotation_bytes: DEFAULT_WAL_SESSION_ROTATION_BYTES,
            node_page_cache_bytes: DEFAULT_NODE_PAGE_CACHE_BYTES,
            node_page_cache_pages: DEFAULT_NODE_PAGE_CACHE_PAGES,
            node_compute_wal_bytes: DEFAULT_NODE_WAL_BYTES,
            node_temp_file_bytes: DEFAULT_NODE_TEMP_FILE_BYTES,
            node_temp_bytes: DEFAULT_NODE_TEMP_BYTES,
        }
    }

    fn per_runtime_limits(&self) -> Result<RuntimeResourceLimits, RuntimeManagerError> {
        self.archive
            .validate()
            .map_err(RuntimeManagerError::Invalid)?;
        if self.cluster_id.is_empty() || self.cluster_id.len() > u16::MAX as usize {
            return Err(RuntimeManagerError::Invalid(
                "invalid RuntimeManager cluster id".to_string(),
            ));
        }
        if !(1..=MAX_ACTIVE_RUNTIMES).contains(&self.max_active_runtimes) {
            return Err(RuntimeManagerError::Invalid(format!(
                "max_active_runtimes must be between 1 and {MAX_ACTIVE_RUNTIMES}"
            )));
        }
        let divisor = u64::try_from(self.max_active_runtimes).map_err(|_| {
            RuntimeManagerError::Invalid("max_active_runtimes does not fit u64".to_string())
        })?;
        let max_node_page_bytes = MAX_PAGE_CACHE_BYTES
            .checked_mul(divisor)
            .ok_or_else(|| RuntimeManagerError::Invalid("page-cache budget overflow".into()))?;
        let max_node_page_count = MAX_PAGE_CACHE_PAGES
            .checked_mul(self.max_active_runtimes)
            .ok_or_else(|| {
                RuntimeManagerError::Invalid("page-cache page budget overflow".into())
            })?;
        let max_node_generic = MAX_NODE_BUDGET_PER_RUNTIME
            .checked_mul(divisor)
            .ok_or_else(|| RuntimeManagerError::Invalid("node budget overflow".into()))?;
        if self.node_page_cache_bytes > max_node_page_bytes
            || self.node_page_cache_pages > max_node_page_count
            || self.node_compute_wal_bytes > max_node_generic
            || self.node_temp_file_bytes > max_node_generic
            || self.node_temp_bytes > max_node_generic
            || self.node_temp_file_bytes > self.node_temp_bytes
        {
            return Err(RuntimeManagerError::Invalid(
                "node resource budget exceeds its hard product limit".to_string(),
            ));
        }
        let page_cache_pages = self.node_page_cache_pages / self.max_active_runtimes;
        let limits = RuntimeResourceLimits {
            max_compute_wal_bytes: self.node_compute_wal_bytes / divisor,
            wal_session_rotation_bytes: self.wal_session_rotation_bytes,
            max_temp_file_bytes: self.node_temp_file_bytes / divisor,
            max_temp_bytes: self.node_temp_bytes / divisor,
            page_cache_bytes: self.node_page_cache_bytes / divisor,
            page_cache_pages,
        };
        limits.validate().map_err(RuntimeManagerError::Invalid)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeManagerError {
    Invalid(String),
    ResourceExhausted,
    IdentityConflict(String),
    Storage(String),
}

impl fmt::Display for RuntimeManagerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => write!(formatter, "invalid RuntimeManager config: {message}"),
            Self::ResourceExhausted => formatter.write_str(
                "RuntimeManager resource exhausted: every active database has a live lease",
            ),
            Self::IdentityConflict(message) => {
                write!(formatter, "database scratch identity conflict: {message}")
            }
            Self::Storage(message) => write!(formatter, "RuntimeManager storage error: {message}"),
        }
    }
}

impl std::error::Error for RuntimeManagerError {}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct IdentityMarkerV1 {
    format_version: u32,
    identity: WalIdentityV1,
}

struct ManagedRuntime {
    identity: WalIdentityV1,
    scratch_root: PathBuf,
    runtime: Arc<Runtime>,
    vfs: Arc<RegisteredVfs>,
}

impl fmt::Debug for ManagedRuntime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ManagedRuntime")
            .field("identity", &self.identity)
            .field("scratch_root", &self.scratch_root)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct RuntimeEntry {
    runtime: Arc<ManagedRuntime>,
    last_used: u64,
}

#[derive(Debug, Default)]
struct ManagerState {
    entries: HashMap<StreamKeyV1, RuntimeEntry>,
    opening: HashSet<StreamKeyV1>,
    clock: u64,
}

impl ManagerState {
    fn tick(&mut self) -> u64 {
        // Saturation is preferable to letting an impossible-in-practice LRU
        // counter overflow strand a Condvar waiter. At u64::MAX eviction is
        // still safe; ties merely make the idle victim choice arbitrary.
        self.clock = self.clock.saturating_add(1);
        self.clock
    }
}

#[derive(Debug)]
struct RuntimeManagerInner {
    root: PathBuf,
    config: RuntimeManagerConfig,
    per_runtime_limits: RuntimeResourceLimits,
    connection: Arc<KeeperConnection>,
    state: Mutex<ManagerState>,
    changed: Condvar,
    // Dropped last. Every manager clone shares this one open file description.
    _node_lock: File,
}

#[derive(Debug, Clone)]
pub struct RuntimeManager {
    inner: Arc<RuntimeManagerInner>,
}

#[derive(Debug, Clone)]
pub struct RuntimeLease {
    inner: Arc<ManagedRuntime>,
    // A lease also pins the node lock and shared Keeper connection. Dropping
    // RuntimeManager while a Database is live must not let a second manager
    // open the same Raft/page-cache files.
    _owner: Arc<RuntimeManagerInner>,
}

impl RuntimeLease {
    pub fn identity(&self) -> &WalIdentityV1 {
        &self.inner.identity
    }

    pub fn runtime(&self) -> &Runtime {
        &self.inner.runtime
    }

    pub fn same_instance(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub fn open_database(&self) -> Result<ManagedDatabase, String> {
        let database = Database::open(&self.inner.vfs)?;
        Ok(ManagedDatabase {
            database,
            // The lease is deliberately stored after Database so Database is
            // closed before the manager may consider this Runtime idle.
            _lease: self.clone(),
        })
    }
}

pub struct ManagedDatabase {
    database: Database,
    _lease: RuntimeLease,
}

impl Deref for ManagedDatabase {
    type Target = Database;

    fn deref(&self) -> &Self::Target {
        &self.database
    }
}

impl RuntimeManager {
    /// Archives one bounded batch from the selected Region, independently of other Regions.
    pub fn archive_journal(
        &self,
        region_id: u64,
    ) -> Result<Option<crate::journal::ArchiveResult>, String> {
        if self.inner.config.storage_policy != StoragePolicy::S3Required {
            return Err("Region journal archive requires S3Required storage".into());
        }
        self.inner.connection.archive_region(region_id)
    }
    pub fn open(
        root: impl AsRef<Path>,
        config: RuntimeManagerConfig,
        bootstrap_identity: WalIdentityV1,
    ) -> Result<Self, RuntimeManagerError> {
        bootstrap_identity
            .validate()
            .map_err(RuntimeManagerError::Invalid)?;
        let per_runtime_limits = config.per_runtime_limits()?;
        let root = root.as_ref().to_path_buf();
        prepare_node_root(&root)?;
        let node_lock = acquire_node_lock(&root)?;
        let initialization = keeper_initialization(&root, &bootstrap_identity)?;
        let connection = KeeperConnection::start_embedded(
            &root,
            config.cluster_id.clone(),
            bootstrap_identity.clone(),
            initialization,
            config.storage_policy,
            config.archive.clone(),
        )
        .map_err(RuntimeManagerError::Storage)?;
        let manager = Self {
            inner: Arc::new(RuntimeManagerInner {
                root,
                config,
                per_runtime_limits,
                connection,
                state: Mutex::new(ManagerState::default()),
                changed: Condvar::new(),
                _node_lock: node_lock,
            }),
        };
        // A Region is created from a real database identity. Initialize that
        // stream before another stream can trigger Raft snapshots.
        drop(manager.acquire(bootstrap_identity)?);
        Ok(manager)
    }

    /// Region registration is explicit; acquiring a database never invents a new Region.
    pub fn register_region(
        &self,
        bootstrap_identity: WalIdentityV1,
    ) -> Result<(), RuntimeManagerError> {
        self.inner
            .connection
            .register_region(bootstrap_identity)
            .map_err(RuntimeManagerError::Storage)
    }

    pub fn hosted_regions(&self) -> Vec<u64> {
        self.inner.connection.hosted_regions()
    }

    pub fn acquire(&self, identity: WalIdentityV1) -> Result<RuntimeLease, RuntimeManagerError> {
        identity.validate().map_err(RuntimeManagerError::Invalid)?;
        self.inner
            .connection
            .for_region(&identity)
            .map_err(RuntimeManagerError::IdentityConflict)?;
        let key = StreamKeyV1::from(&identity);
        let evicted = loop {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.entries.contains_key(&key) {
                let now = state.tick();
                let entry = state.entries.get_mut(&key).expect("entry was checked");
                if entry.runtime.identity != identity {
                    return Err(RuntimeManagerError::IdentityConflict(
                        "routing fields changed while the logical stream is active".to_string(),
                    ));
                }
                entry.last_used = now;
                return Ok(RuntimeLease {
                    inner: entry.runtime.clone(),
                    _owner: self.inner.clone(),
                });
            }
            if state.opening.contains(&key) {
                drop(
                    self.inner
                        .changed
                        .wait(state)
                        .unwrap_or_else(|poisoned| poisoned.into_inner()),
                );
                continue;
            }

            let mut evicted = None;
            if state.entries.len().saturating_add(state.opening.len())
                >= self.inner.config.max_active_runtimes
            {
                let candidate = state
                    .entries
                    .iter()
                    .filter(|(_, entry)| Arc::strong_count(&entry.runtime) == 1)
                    .min_by_key(|(_, entry)| entry.last_used)
                    .map(|(candidate, _)| candidate.clone());
                let Some(candidate) = candidate else {
                    return Err(RuntimeManagerError::ResourceExhausted);
                };
                evicted = state.entries.remove(&candidate).map(|entry| entry.runtime);
            }
            state.opening.insert(key.clone());
            break evicted;
        };
        // PageCache owns a process lock. It must be dropped before opening a
        // replacement Runtime, and never while holding the manager mutex.
        let evicted_scratch = evicted.as_ref().map(|runtime| runtime.scratch_root.clone());
        drop(evicted);
        if let Some(scratch) = evicted_scratch {
            if let Err(error) = purge_disposable_scratch(&scratch) {
                let mut state = self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.opening.remove(&key);
                self.inner.changed.notify_all();
                return Err(error);
            }
        }

        let opened = self.open_runtime(identity.clone());
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.opening.remove(&key);
        let result = match opened {
            Ok(runtime) => {
                let now = state.tick();
                let runtime = Arc::new(runtime);
                if state
                    .entries
                    .insert(
                        key,
                        RuntimeEntry {
                            runtime: runtime.clone(),
                            last_used: now,
                        },
                    )
                    .is_some()
                {
                    Err(RuntimeManagerError::Storage(
                        "duplicate Runtime insertion".to_string(),
                    ))
                } else {
                    Ok(RuntimeLease {
                        inner: runtime,
                        _owner: self.inner.clone(),
                    })
                }
            }
            Err(error) => Err(error),
        };
        self.inner.changed.notify_all();
        result
    }

    pub fn active_runtimes(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .len()
    }

    fn open_runtime(&self, identity: WalIdentityV1) -> Result<ManagedRuntime, RuntimeManagerError> {
        let connection = self
            .inner
            .connection
            .for_region(&identity)
            .map_err(RuntimeManagerError::IdentityConflict)?;
        let scratch_root = ensure_identity_marker(&self.inner.root, &identity)?;
        let runtime_config = match self.inner.config.storage_policy {
            StoragePolicy::S3Required => {
                RuntimeConfig::new(identity.clone(), self.inner.config.cluster_id.clone())
            }
            StoragePolicy::UnsafeLocal => RuntimeConfig::new_unsafe_local(
                identity.clone(),
                self.inner.config.cluster_id.clone(),
            ),
        }
        .map_err(RuntimeManagerError::Invalid)?;
        let runtime = Arc::new(
            Runtime::open_managed(
                &scratch_root,
                runtime_config,
                connection,
                self.inner.per_runtime_limits,
            )
            .map_err(RuntimeManagerError::Storage)?,
        );
        let vfs =
            Arc::new(RegisteredVfs::new(runtime.clone()).map_err(RuntimeManagerError::Storage)?);
        Ok(ManagedRuntime {
            identity,
            scratch_root,
            runtime,
            vfs,
        })
    }
}

fn keeper_initialization(
    root: &Path,
    identity: &WalIdentityV1,
) -> Result<KeeperInitialization, RuntimeManagerError> {
    let meta = root.join("keeper/meta/raft.redb").exists();
    let region = root
        .join(format!(
            "keeper/regions/{}/raft.redb",
            identity.storage_shard_id
        ))
        .exists();
    match (meta, region) {
        (false, false) => Ok(KeeperInitialization::New),
        (true, _) => Ok(KeeperInitialization::Existing),
        _ => Err(RuntimeManagerError::Storage(format!(
            "Keeper Raft state is incomplete (meta={meta}, region={region})"
        ))),
    }
}

fn prepare_node_root(root: &Path) -> Result<(), RuntimeManagerError> {
    fs::create_dir_all(root)
        .map_err(|error| RuntimeManagerError::Storage(format!("create node root: {error}")))?;
    let metadata = fs::symlink_metadata(root)
        .map_err(|error| RuntimeManagerError::Storage(format!("inspect node root: {error}")))?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(RuntimeManagerError::Storage(
            "node root must be a real directory".to_string(),
        ));
    }
    for entry in fs::read_dir(root)
        .map_err(|error| RuntimeManagerError::Storage(format!("read node root: {error}")))?
    {
        let entry = entry
            .map_err(|error| RuntimeManagerError::Storage(format!("read node entry: {error}")))?;
        let name = entry.file_name();
        if !matches!(name.to_str(), Some("node.lock" | "keeper" | "scratch")) {
            return Err(RuntimeManagerError::Storage(format!(
                "unsupported entry in node root: {}",
                entry.path().display()
            )));
        }
        if entry
            .file_type()
            .map_err(|error| RuntimeManagerError::Storage(error.to_string()))?
            .is_symlink()
        {
            return Err(RuntimeManagerError::Storage(format!(
                "node layout must not contain symlinks: {}",
                entry.path().display()
            )));
        }
    }
    let scratch = root.join("scratch");
    if scratch.exists() && !scratch.is_dir() {
        return Err(RuntimeManagerError::Storage(
            "scratch path is not a directory".to_string(),
        ));
    }
    let scratch_v1 = scratch.join("v1");
    fs::create_dir_all(&scratch_v1)
        .map_err(|error| RuntimeManagerError::Storage(format!("create scratch layout: {error}")))?;
    let metadata = fs::symlink_metadata(&scratch_v1).map_err(|error| {
        RuntimeManagerError::Storage(format!("inspect scratch layout: {error}"))
    })?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(RuntimeManagerError::Storage(
            "scratch/v1 must be a real directory".to_string(),
        ));
    }
    Ok(())
}

fn acquire_node_lock(root: &Path) -> Result<File, RuntimeManagerError> {
    let path = root.join("node.lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|error| RuntimeManagerError::Storage(format!("open node lock: {error}")))?;
    file.try_lock().map_err(|error| {
        RuntimeManagerError::Storage(format!(
            "node root already has a live RuntimeManager: {error}"
        ))
    })?;
    Ok(file)
}

fn purge_disposable_scratch(database_root: &Path) -> Result<(), RuntimeManagerError> {
    let metadata = fs::symlink_metadata(database_root).map_err(|error| {
        RuntimeManagerError::Storage(format!("inspect evicted scratch directory: {error}"))
    })?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(RuntimeManagerError::Storage(
            "evicted scratch path must be a real directory".to_string(),
        ));
    }
    for entry in fs::read_dir(database_root).map_err(|error| {
        RuntimeManagerError::Storage(format!("read evicted scratch directory: {error}"))
    })? {
        let entry = entry.map_err(|error| RuntimeManagerError::Storage(error.to_string()))?;
        let name = entry.file_name();
        match name.to_str() {
            Some("identity.json") => {
                let file_type = entry
                    .file_type()
                    .map_err(|error| RuntimeManagerError::Storage(error.to_string()))?;
                if !file_type.is_file() || file_type.is_symlink() {
                    return Err(RuntimeManagerError::IdentityConflict(
                        "identity marker changed while evicting Runtime".to_string(),
                    ));
                }
            }
            Some("compute" | "page-server" | "wal-service") => {
                let file_type = entry
                    .file_type()
                    .map_err(|error| RuntimeManagerError::Storage(error.to_string()))?;
                if !file_type.is_dir() || file_type.is_symlink() {
                    return Err(RuntimeManagerError::Storage(format!(
                        "disposable scratch entry is not a real directory: {}",
                        entry.path().display()
                    )));
                }
                fs::remove_dir_all(entry.path()).map_err(|error| {
                    RuntimeManagerError::Storage(format!(
                        "remove evicted scratch entry {}: {error}",
                        entry.path().display()
                    ))
                })?;
            }
            _ => {
                return Err(RuntimeManagerError::Storage(format!(
                    "unknown entry in database scratch root: {}",
                    entry.path().display()
                )));
            }
        }
    }
    File::open(database_root)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| {
            RuntimeManagerError::Storage(format!("sync evicted scratch directory: {error}"))
        })
}

fn ensure_identity_marker(
    root: &Path,
    identity: &WalIdentityV1,
) -> Result<PathBuf, RuntimeManagerError> {
    let digest = hex::encode(StreamKeyV1::from(identity).digest());
    let scratch_v1 = require_real_directory(&root.join("scratch/v1"), "scratch/v1")?;
    let prefix = create_real_directory_child(&scratch_v1, &digest[..2])?;
    let database_root = create_real_directory_child(&prefix, &digest)?;
    let marker = database_root.join("identity.json");
    let expected = serde_json::to_vec(&IdentityMarkerV1 {
        format_version: IDENTITY_MARKER_VERSION,
        identity: identity.clone(),
    })
    .map_err(|error| RuntimeManagerError::Storage(format!("encode identity marker: {error}")))?;
    if marker.exists() {
        let marker_metadata = fs::symlink_metadata(&marker).map_err(|error| {
            RuntimeManagerError::Storage(format!("inspect identity marker: {error}"))
        })?;
        if !marker_metadata.is_file()
            || marker_metadata.file_type().is_symlink()
            || marker_metadata.len() > 4096
        {
            return Err(RuntimeManagerError::IdentityConflict(
                "identity marker is not a bounded regular file".to_string(),
            ));
        }
        let actual = fs::read(&marker).map_err(|error| {
            RuntimeManagerError::Storage(format!("read identity marker: {error}"))
        })?;
        let decoded: IdentityMarkerV1 = serde_json::from_slice(&actual).map_err(|error| {
            RuntimeManagerError::IdentityConflict(format!("decode identity marker: {error}"))
        })?;
        if decoded.format_version != IDENTITY_MARKER_VERSION
            || decoded.identity != *identity
            || actual != expected
        {
            return Err(RuntimeManagerError::IdentityConflict(
                "identity marker does not exactly match the requested stream".to_string(),
            ));
        }
        return Ok(database_root);
    }
    if fs::read_dir(&database_root)
        .map_err(|error| RuntimeManagerError::Storage(error.to_string()))?
        .next()
        .is_some()
    {
        return Err(RuntimeManagerError::IdentityConflict(
            "scratch data exists without an identity marker".to_string(),
        ));
    }
    let temporary = database_root.join("identity.json.tmp");
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)
        .map_err(|error| {
            RuntimeManagerError::Storage(format!("create identity marker: {error}"))
        })?;
    file.write_all(&expected)
        .and_then(|()| file.sync_all())
        .map_err(|error| {
            RuntimeManagerError::Storage(format!("persist identity marker: {error}"))
        })?;
    fs::rename(&temporary, &marker).map_err(|error| {
        RuntimeManagerError::Storage(format!("publish identity marker: {error}"))
    })?;
    File::open(&database_root)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| {
            RuntimeManagerError::Storage(format!("sync database scratch directory: {error}"))
        })?;
    Ok(database_root)
}

fn require_real_directory(path: &Path, name: &str) -> Result<PathBuf, RuntimeManagerError> {
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        RuntimeManagerError::Storage(format!("inspect {name} directory: {error}"))
    })?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(RuntimeManagerError::Storage(format!(
            "{name} must be a real directory"
        )));
    }
    Ok(path.to_path_buf())
}

fn create_real_directory_child(parent: &Path, name: &str) -> Result<PathBuf, RuntimeManagerError> {
    let parent = require_real_directory(parent, "scratch parent")?;
    let path = parent.join(name);
    match fs::create_dir(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(RuntimeManagerError::Storage(format!(
                "create scratch directory {}: {error}",
                path.display()
            )))
        }
    }
    require_real_directory(&path, "scratch component")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{mpsc, Barrier};
    use std::thread;

    struct TestRoot(PathBuf);

    impl TestRoot {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(1);
            let root = std::env::temp_dir().join(format!(
                "granatum-runtime-manager-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&root).unwrap();
            Self(root)
        }
    }

    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn identity(db: &str) -> WalIdentityV1 {
        WalIdentityV1 {
            tenant_id: "manager-tests".to_string(),
            db_id: db.to_string(),
            timeline_id: "main".to_string(),
            storage_shard_id: 71,
            shard_incarnation: 1,
            placement_epoch: 1,
        }
    }

    fn config(max_active: usize) -> RuntimeManagerConfig {
        let active = u64::try_from(max_active).unwrap();
        RuntimeManagerConfig {
            cluster_id: "manager-test-cluster".to_string(),
            storage_policy: StoragePolicy::UnsafeLocal,
            archive: crate::keeper_node::ArchiveConfig {
                interval: std::time::Duration::ZERO,
                ..Default::default()
            },
            max_active_runtimes: max_active,
            wal_session_rotation_bytes: DEFAULT_WAL_SESSION_ROTATION_BYTES,
            node_page_cache_bytes: active * 4096 * 4,
            node_page_cache_pages: max_active * 4,
            node_compute_wal_bytes: active * 128 * 1024,
            node_temp_file_bytes: active * 1024 * 1024,
            node_temp_bytes: active * 2 * 1024 * 1024,
        }
    }

    #[test]
    fn multiple_regions_register_concurrently_run_sql_and_reopen_together() {
        let root = TestRoot::new();
        let first = identity("region-first");
        let mut second = identity("region-second");
        second.storage_shard_id = 72;
        second.shard_incarnation = 3;
        let manager = RuntimeManager::open(&root.0, config(4), first.clone()).unwrap();
        manager
            .acquire(first.clone())
            .unwrap()
            .open_database()
            .unwrap()
            .exec("CREATE TABLE data(value INTEGER); INSERT INTO data VALUES(100)")
            .unwrap();
        assert!(manager.acquire(second.clone()).is_err());
        assert!(!root.0.join("keeper/regions/72").exists());
        let barrier = Arc::new(Barrier::new(5));
        let workers = (0..4)
            .map(|_| {
                let manager = manager.clone();
                let identity = second.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    barrier.wait();
                    manager.register_region(identity).unwrap();
                })
            })
            .collect::<Vec<_>>();
        barrier.wait();
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(manager.hosted_regions(), vec![71, 72]);
        manager
            .acquire(second.clone())
            .unwrap()
            .open_database()
            .unwrap()
            .exec("CREATE TABLE data(value INTEGER); INSERT INTO data VALUES(200)")
            .unwrap();
        let workers = [first.clone(), second.clone()]
            .into_iter()
            .map(|identity| {
                let manager = manager.clone();
                thread::spawn(move || {
                    let database = manager.acquire(identity).unwrap().open_database().unwrap();
                    for _ in 0..8 {
                        database.exec("UPDATE data SET value=value+1").unwrap();
                    }
                })
            })
            .collect::<Vec<_>>();
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(manager.active_runtimes(), 2);
        for region in [71, 72] {
            assert!(root
                .0
                .join(format!("keeper/regions/{region}/raft.redb"))
                .is_file());
        }
        drop(manager);
        // Either Region can bootstrap the node; every registered group is recovered.
        let manager = RuntimeManager::open(&root.0, config(4), second.clone()).unwrap();
        assert_eq!(manager.hosted_regions(), vec![71, 72]);
        for (id, expected) in [(first, "108"), (second, "208")] {
            assert_eq!(
                manager
                    .acquire(id)
                    .unwrap()
                    .open_database()
                    .unwrap()
                    .query_text("SELECT value FROM data")
                    .unwrap(),
                Some(expected.into())
            );
        }
    }

    #[test]
    fn runtime_budget_and_eviction_are_shared_across_regions() {
        let root = TestRoot::new();
        let first = identity("budget-first");
        let mut second = identity("budget-second");
        second.storage_shard_id = 72;
        let manager = RuntimeManager::open(&root.0, config(1), first.clone()).unwrap();
        manager.register_region(second.clone()).unwrap();
        let lease = manager.acquire(first.clone()).unwrap();
        lease
            .open_database()
            .unwrap()
            .exec("CREATE TABLE saved(value); INSERT INTO saved VALUES(7)")
            .unwrap();
        assert!(matches!(
            manager.acquire(second.clone()),
            Err(RuntimeManagerError::ResourceExhausted)
        ));
        drop(lease);
        let other = manager.acquire(second).unwrap();
        assert_eq!(manager.active_runtimes(), 1);
        assert!(matches!(
            manager.acquire(first.clone()),
            Err(RuntimeManagerError::ResourceExhausted)
        ));
        drop(other);
        assert_eq!(
            manager
                .acquire(first)
                .unwrap()
                .open_database()
                .unwrap()
                .query_text("SELECT value FROM saved")
                .unwrap(),
            Some("7".into())
        );
        assert_eq!(manager.hosted_regions(), vec![71, 72]);
    }

    #[test]
    fn region_incarnation_and_database_placement_cannot_be_changed_by_acquire() {
        let root = TestRoot::new();
        let first = identity("placement");
        let mut second = identity("second");
        second.storage_shard_id = 72;
        let manager = RuntimeManager::open(&root.0, config(1), first.clone()).unwrap();
        manager.register_region(second.clone()).unwrap();
        let mut stale = second.clone();
        stale.shard_incarnation = 2;
        assert!(manager.register_region(stale.clone()).is_err());
        assert!(manager.acquire(stale).is_err());
        // Evict the first Runtime, then reject moving the same logical stream to another Region.
        drop(manager.acquire(second).unwrap());
        let mut moved = first.clone();
        moved.storage_shard_id = 72;
        assert!(matches!(
            manager.acquire(moved),
            Err(RuntimeManagerError::IdentityConflict(_))
        ));
        assert_eq!(
            manager.acquire(first).unwrap().identity().storage_shard_id,
            71
        );
    }

    #[test]
    fn missing_registered_region_store_is_not_recreated_on_restart() {
        let root = TestRoot::new();
        let first = identity("missing-first");
        let mut second = identity("missing-second");
        second.storage_shard_id = 72;
        let manager = RuntimeManager::open(&root.0, config(2), first.clone()).unwrap();
        manager.register_region(second.clone()).unwrap();
        manager
            .acquire(second.clone())
            .unwrap()
            .open_database()
            .unwrap()
            .exec("CREATE TABLE saved(value); INSERT INTO saved VALUES(9)")
            .unwrap();
        drop(manager);
        let path = root.0.join("keeper/regions/72/raft.redb");
        let parked = path.with_extension("parked");
        fs::rename(&path, &parked).unwrap();
        let error = RuntimeManager::open(&root.0, config(2), first.clone()).unwrap_err();
        assert!(
            error.to_string().contains("missing its durable Raft store"),
            "{error}"
        );
        assert!(!path.exists());
        assert!(parked.is_file());
        fs::rename(parked, path).unwrap();
        let manager = RuntimeManager::open(&root.0, config(2), first).unwrap();
        assert_eq!(
            manager
                .acquire(second)
                .unwrap()
                .open_database()
                .unwrap()
                .query_text("SELECT value FROM saved")
                .unwrap(),
            Some("9".into())
        );
    }

    #[test]
    fn concurrent_same_stream_opens_one_runtime() {
        let root = TestRoot::new();
        let stream = identity("same");
        let manager = RuntimeManager::open(&root.0, config(4), stream.clone()).unwrap();
        let barrier = Arc::new(Barrier::new(5));
        let (sender, receiver) = mpsc::channel();
        let mut threads = Vec::new();
        for _ in 0..4 {
            let manager = manager.clone();
            let stream = stream.clone();
            let barrier = barrier.clone();
            let sender = sender.clone();
            threads.push(thread::spawn(move || {
                barrier.wait();
                let lease = manager.acquire(stream).unwrap();
                sender.send(lease).unwrap();
            }));
        }
        barrier.wait();
        let leases: Vec<_> = (0..4).map(|_| receiver.recv().unwrap()).collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert!(leases.iter().all(|lease| lease.same_instance(&leases[0])));
        assert_eq!(manager.active_runtimes(), 1);
    }

    #[test]
    fn streams_share_keeper_but_keep_sqlite_state_isolated() {
        let root = TestRoot::new();
        let first = identity("first");
        let mut second = identity("second");
        second.placement_epoch = 2;
        let manager = RuntimeManager::open(&root.0, config(2), first.clone()).unwrap();
        let first = manager.acquire(first).unwrap();
        let second = manager.acquire(second).unwrap();
        first
            .open_database()
            .unwrap()
            .exec("CREATE TABLE isolated(value); INSERT INTO isolated VALUES('first')")
            .unwrap();
        second
            .open_database()
            .unwrap()
            .exec("CREATE TABLE isolated(value); INSERT INTO isolated VALUES('second')")
            .unwrap();
        assert_eq!(
            first
                .open_database()
                .unwrap()
                .query_text("SELECT value FROM isolated")
                .unwrap(),
            Some("first".to_string())
        );
        assert_eq!(
            second
                .open_database()
                .unwrap()
                .query_text("SELECT value FROM isolated")
                .unwrap(),
            Some("second".to_string())
        );
        assert_eq!(
            first.runtime().region_view().unwrap().identity,
            *first.identity()
        );
        assert_eq!(
            second.runtime().region_view().unwrap().identity,
            *second.identity()
        );
    }

    #[test]
    fn capacity_evicts_only_idle_runtime_and_lease_blocks_eviction() {
        let root = TestRoot::new();
        let first = identity("first");
        let second = identity("second");
        let manager = RuntimeManager::open(&root.0, config(1), first.clone()).unwrap();
        let live = manager.acquire(first.clone()).unwrap();
        live.open_database()
            .unwrap()
            .exec("CREATE TABLE durable(value); INSERT INTO durable VALUES(42)")
            .unwrap();
        assert_eq!(
            manager.acquire(second.clone()).unwrap_err(),
            RuntimeManagerError::ResourceExhausted
        );
        let first_digest = hex::encode(StreamKeyV1::from(&first).digest());
        let first_scratch = root
            .0
            .join("scratch/v1")
            .join(&first_digest[..2])
            .join(first_digest);
        drop(live);
        let second_lease = manager.acquire(second).unwrap();
        assert_eq!(manager.active_runtimes(), 1);
        assert!(!first_scratch.join("compute").exists());
        assert!(!first_scratch.join("page-server").exists());
        assert!(!first_scratch.join("wal-service").exists());
        drop(second_lease);
        let reopened = manager.acquire(first).unwrap();
        assert_eq!(reopened.identity().db_id, "first");
        assert_eq!(
            reopened
                .open_database()
                .unwrap()
                .query_text("SELECT value FROM durable")
                .unwrap(),
            Some("42".to_string())
        );
    }

    #[test]
    fn static_slices_never_exceed_node_budgets() {
        let root = TestRoot::new();
        let bootstrap = identity("budget");
        let configuration = config(4);
        let manager =
            RuntimeManager::open(&root.0, configuration.clone(), bootstrap.clone()).unwrap();
        let lease = manager.acquire(bootstrap).unwrap();
        let status = lease.runtime().status();
        assert!(status.page_cache_max_bytes * 4 <= configuration.node_page_cache_bytes);
        assert!(status.page_cache_max_pages * 4 <= configuration.node_page_cache_pages as u64);
        assert!(status.max_compute_wal_bytes * 4 <= configuration.node_compute_wal_bytes);
        assert!(status.max_temp_file_bytes * 4 <= configuration.node_temp_file_bytes);
        assert!(status.max_temp_bytes * 4 <= configuration.node_temp_bytes);
    }

    #[test]
    fn invalid_or_oversized_node_budgets_fail_before_allocation() {
        let mut configuration = config(1);
        configuration.node_page_cache_pages = MAX_PAGE_CACHE_PAGES + 1;
        assert!(matches!(
            configuration.per_runtime_limits(),
            Err(RuntimeManagerError::Invalid(_))
        ));

        let mut configuration = config(1);
        configuration.node_page_cache_bytes = MAX_PAGE_CACHE_BYTES + 1;
        assert!(matches!(
            configuration.per_runtime_limits(),
            Err(RuntimeManagerError::Invalid(_))
        ));

        let mut configuration = config(MAX_ACTIVE_RUNTIMES);
        configuration.max_active_runtimes = MAX_ACTIVE_RUNTIMES + 1;
        assert!(matches!(
            configuration.per_runtime_limits(),
            Err(RuntimeManagerError::Invalid(_))
        ));
    }

    #[test]
    fn marker_conflict_and_second_node_owner_fail_closed() {
        let root = TestRoot::new();
        let bootstrap = identity("owner");
        let manager = RuntimeManager::open(&root.0, config(2), bootstrap.clone()).unwrap();
        let second = RuntimeManager::open(&root.0, config(2), bootstrap.clone()).unwrap_err();
        assert!(second.to_string().contains("live RuntimeManager"));

        let lease = manager.acquire(bootstrap.clone()).unwrap();
        let digest = hex::encode(StreamKeyV1::from(&bootstrap).digest());
        let marker = root
            .0
            .join("scratch/v1")
            .join(&digest[..2])
            .join(digest)
            .join("identity.json");
        drop(manager);
        let while_lease = RuntimeManager::open(&root.0, config(2), bootstrap.clone()).unwrap_err();
        assert!(while_lease.to_string().contains("live RuntimeManager"));
        drop(lease);
        let mut wrong = bootstrap.clone();
        wrong.placement_epoch = 2;
        fs::write(
            marker,
            serde_json::to_vec(&IdentityMarkerV1 {
                format_version: IDENTITY_MARKER_VERSION,
                identity: wrong,
            })
            .unwrap(),
        )
        .unwrap();
        let error = RuntimeManager::open(&root.0, config(2), bootstrap).unwrap_err();
        assert!(matches!(error, RuntimeManagerError::IdentityConflict(_)));
    }

    #[cfg(unix)]
    #[test]
    fn scratch_prefix_symlink_is_rejected_without_touching_target() {
        use std::os::unix::fs::symlink;

        let root = TestRoot::new();
        let external = TestRoot::new();
        let bootstrap = identity("symlink");
        let digest = hex::encode(StreamKeyV1::from(&bootstrap).digest());
        fs::create_dir_all(root.0.join("scratch/v1")).unwrap();
        fs::write(external.0.join("sentinel"), b"keep").unwrap();
        symlink(&external.0, root.0.join("scratch/v1").join(&digest[..2])).unwrap();

        let error = RuntimeManager::open(&root.0, config(1), bootstrap).unwrap_err();
        assert!(error.to_string().contains("real directory"));
        assert_eq!(fs::read(external.0.join("sentinel")).unwrap(), b"keep");
    }

    #[cfg(unix)]
    #[test]
    fn eviction_does_not_follow_nested_scratch_symlinks() {
        use std::os::unix::fs::symlink;

        let database_root = TestRoot::new();
        let external = TestRoot::new();
        fs::write(database_root.0.join("identity.json"), b"marker").unwrap();
        fs::create_dir(database_root.0.join("compute")).unwrap();
        fs::write(external.0.join("sentinel"), b"keep").unwrap();
        symlink(
            &external.0,
            database_root.0.join("compute").join("external"),
        )
        .unwrap();

        purge_disposable_scratch(&database_root.0).unwrap();
        assert_eq!(fs::read(external.0.join("sentinel")).unwrap(), b"keep");
        assert!(!database_root.0.join("compute").exists());
        assert!(database_root.0.join("identity.json").exists());
    }
    #[test]
    fn region_journal_archives_two_databases_resumes_exact_pending_and_recovers_sql() {
        journal_roundtrip(
            Box::new(crate::journal::TestStore::default()),
            StoragePolicy::UnsafeLocal,
        );
    }

    #[test]
    #[ignore = "requires configured S3 endpoint and an isolated S3_ROOT"]
    fn region_journal_s3_roundtrip_recovers_two_databases() {
        journal_roundtrip(
            Box::new(crate::s3_store::S3Store::from_env().unwrap()),
            StoragePolicy::S3Required,
        );
    }

    #[test]
    #[ignore = "requires configured S3 endpoint and an isolated S3_ROOT"]
    fn region_journal_s3_roundtrip_recovers_multiple_regions() {
        use crate::journal;
        let store = crate::s3_store::S3Store::from_env().unwrap();
        let configuration = || {
            let mut settings = config(2);
            settings.cluster_id = "manager-multi-region-s3".into();
            settings.storage_policy = StoragePolicy::S3Required;
            settings
        };
        let first = identity("wire-first-region");
        let mut second = identity("wire-second-region");
        second.storage_shard_id = 72;
        second.shard_incarnation = 2;
        let source = TestRoot::new();
        let destination = TestRoot::new();
        let manager = RuntimeManager::open(&source.0, configuration(), first.clone()).unwrap();
        manager.register_region(second.clone()).unwrap();
        for (id, value) in [(&first, 11), (&second, 22)] {
            manager.acquire(id.clone()).unwrap().open_database().unwrap()
                .exec(&format!("BEGIN; CREATE TABLE data(value INTEGER); INSERT INTO data VALUES({value}); COMMIT")).unwrap();
        }
        assert_eq!(manager.archive_journal(71).unwrap().unwrap().revision, 1);
        assert_eq!(
            manager
                .acquire(second.clone())
                .unwrap()
                .runtime()
                .region_view()
                .unwrap()
                .archived_lsn,
            0
        );
        assert_eq!(manager.archive_journal(72).unwrap().unwrap().revision, 1);
        for id in [&first, &second] {
            let lease = manager.acquire(id.clone()).unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while lease.runtime().journal_local_bytes().unwrap() != 0 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "confirmed Region Journal not pruned"
                );
                thread::sleep(std::time::Duration::from_millis(1));
            }
            let view = lease.runtime().region_view().unwrap();
            assert_eq!(view.archived_lsn, view.commit_lsn);
        }
        drop(manager);
        fs::remove_dir_all(&source.0).unwrap();
        let recovered =
            RuntimeManager::open(&destination.0, configuration(), first.clone()).unwrap();
        recovered.register_region(second.clone()).unwrap();
        for id in [&first, &second] {
            let namespace = journal::Namespace {
                cluster_id: configuration().cluster_id,
                region_id: id.storage_shard_id,
                incarnation: id.shard_incarnation,
            };
            assert_eq!(
                journal::replay_archive(&store, &namespace, |event| recovered
                    .inner
                    .connection
                    .replay_journal_event(event))
                .unwrap()
                .0,
                1
            );
        }
        drop(recovered);
        let recovered =
            RuntimeManager::open(&destination.0, configuration(), second.clone()).unwrap();
        assert_eq!(recovered.hosted_regions(), vec![71, 72]);
        for (id, expected) in [(first, "11"), (second, "22")] {
            assert_eq!(
                recovered
                    .acquire(id)
                    .unwrap()
                    .open_database()
                    .unwrap()
                    .query_text("SELECT value FROM data")
                    .unwrap(),
                Some(expected.into())
            );
        }
    }

    #[test]
    #[ignore = "requires configured S3 endpoint and an isolated S3_ROOT"]
    fn region_journal_s3_roundtrip_three_layer_background_reads_survive_restart() {
        let configuration = || {
            let mut settings = config(2);
            settings.cluster_id = "manager-three-layer-s3".into();
            settings.storage_policy = StoragePolicy::S3Required;
            settings.wal_session_rotation_bytes = 1;
            settings.archive = crate::keeper_node::ArchiveConfig {
                interval: std::time::Duration::from_millis(50),
                target_bytes: 64 * 1024,
            };
            settings
        };
        let root = TestRoot::new();
        let first = identity("three-layer-first");
        let mut second = identity("three-layer-second");
        second.storage_shard_id = 72;
        let manager = RuntimeManager::open(&root.0, configuration(), first.clone()).unwrap();
        manager.register_region(second.clone()).unwrap();
        for id in [&first, &second] {
            manager.acquire(id.clone()).unwrap().open_database().unwrap().exec(
                "BEGIN; CREATE TABLE data(value TEXT); INSERT INTO data VALUES('initial'); CREATE TABLE payload(value BLOB); INSERT INTO payload VALUES(zeroblob(16384)); COMMIT"
            ).unwrap();
        }
        let wait = |manager: &RuntimeManager, id: &WalIdentityV1| {
            let lease = manager.acquire(id.clone()).unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                let view = lease.runtime().region_view().unwrap();
                if view.archived_lsn == view.commit_lsn && view.commit_lsn > 0 {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "background archive stalled: {:?}",
                    lease.runtime().archive_status()
                );
                thread::sleep(std::time::Duration::from_millis(5));
            }
        };
        for id in [&first, &second] {
            wait(&manager, id);
        }
        let lease = manager.acquire(first.clone()).unwrap();
        let reader = lease.open_database().unwrap(); // rotates into an archived fixed MAIN view.
        reader.exec("BEGIN").unwrap();
        assert_eq!(
            reader.query_text("SELECT value FROM data").unwrap(),
            Some("initial".into())
        );
        let writer = lease.open_database().unwrap();
        writer.exec("UPDATE data SET value='later'").unwrap();
        wait(&manager, &first);
        assert_eq!(
            reader.query_text("SELECT value FROM data").unwrap(),
            Some("initial".into())
        );
        reader.exec("COMMIT").unwrap();
        drop(reader);
        drop(writer);
        drop(lease);
        for id in [&first, &second] {
            let lease = manager.acquire(id.clone()).unwrap();
            let database = lease.open_database().unwrap(); // releases the archived previous local WAL session.
            assert_eq!(
                database
                    .query_text("SELECT length(value) FROM payload")
                    .unwrap(),
                Some("16384".into())
            );
            drop(database);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while lease.runtime().keeper_metrics().unwrap().retained_records != 0 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "archived local WAL was not pruned"
                );
                thread::sleep(std::time::Duration::from_millis(5));
            }
            assert!(lease.runtime().archive_read_stats().range_requests > 0);
        }
        drop(manager);
        // Lose disposable Compute state and cached pages; Region contains only the directory/metadata.
        fs::remove_dir_all(root.0.join("scratch")).unwrap();
        let manager = RuntimeManager::open(&root.0, configuration(), second.clone()).unwrap();
        for (id, expected) in [(first, "later"), (second, "initial")] {
            let lease = manager.acquire(id).unwrap();
            assert_eq!(
                lease.runtime().keeper_metrics().unwrap().retained_records,
                0
            );
            assert_eq!(
                lease
                    .open_database()
                    .unwrap()
                    .query_text("SELECT value FROM data")
                    .unwrap(),
                Some(expected.into())
            );
        }
    }

    fn journal_roundtrip(
        objects: Box<dyn crate::journal::JournalObjectStore>,
        storage_policy: StoragePolicy,
    ) {
        use crate::journal::{self, JournalObjectStore};
        use std::sync::atomic::AtomicBool;
        struct LoseCommitResponse {
            store: Box<dyn JournalObjectStore>,
            fail: AtomicBool,
        }
        impl JournalObjectStore for LoseCommitResponse {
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
                if key.contains("/archive-commits/") && self.fail.swap(false, Ordering::SeqCst) {
                    return Err("injected lost commit PUT response".into());
                }
                Ok(())
            }
            fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
                self.store.read_optional(key, limit)
            }
        }
        let configuration = || {
            let mut c = config(2);
            c.storage_policy = storage_policy;
            c
        };
        let source = TestRoot::new();
        let destination = TestRoot::new();
        let first = identity("journal-first");
        let second = identity("journal-second");
        let store = LoseCommitResponse {
            store: objects,
            fail: AtomicBool::new(true),
        };
        let manager = RuntimeManager::open(&source.0, configuration(), first.clone()).unwrap();
        for (id, value) in [(&first, "first"), (&second, "second")] {
            manager
                .acquire(id.clone())
                .unwrap()
                .open_database()
                .unwrap()
                .exec(&format!(
                    "CREATE TABLE data(value TEXT); INSERT INTO data VALUES('{value}')"
                ))
                .unwrap();
        }
        let before = manager
            .acquire(first.clone())
            .unwrap()
            .runtime()
            .region_view()
            .unwrap();
        assert!(manager
            .inner
            .connection
            .archive_journal_to(&store)
            .unwrap_err()
            .contains("lost commit"));
        assert_eq!(
            manager
                .acquire(first.clone())
                .unwrap()
                .runtime()
                .region_view()
                .unwrap()
                .archived_lsn,
            0
        );
        // S3 already has the commit even though online Raft confirmation has not happened.
        let namespace = journal::Namespace {
            cluster_id: "manager-test-cluster".into(),
            region_id: 71,
            incarnation: 1,
        };
        let decided = store
            .read_optional(&namespace.commit_key(1).unwrap(), journal::MAX_COMMIT_BYTES)
            .unwrap()
            .unwrap();
        let mut recovered_before_confirm = 0;
        journal::replay_archive(&store, &namespace, |_| {
            recovered_before_confirm += 1;
            Ok(())
        })
        .unwrap();
        assert!(recovered_before_confirm >= 4);
        // Foreground commits continue while the precise older archive decision remains pending.
        manager
            .acquire(first.clone())
            .unwrap()
            .open_database()
            .unwrap()
            .exec("INSERT INTO data VALUES('later')")
            .unwrap();
        drop(manager);
        let manager = RuntimeManager::open(&source.0, configuration(), first.clone()).unwrap();
        assert_eq!(
            manager
                .inner
                .connection
                .archive_journal_to(&store)
                .unwrap()
                .unwrap()
                .revision,
            1
        );
        assert_eq!(
            store
                .read_optional(&namespace.commit_key(1).unwrap(), journal::MAX_COMMIT_BYTES)
                .unwrap()
                .unwrap(),
            decided
        );
        let view = manager
            .acquire(first.clone())
            .unwrap()
            .runtime()
            .region_view()
            .unwrap();
        assert_eq!(view.base_lsn, 0);
        assert_eq!(view.archived_lsn, before.commit_lsn);
        assert!(view.commit_lsn > view.archived_lsn);
        assert_eq!(
            manager
                .inner
                .connection
                .archive_journal_to(&store)
                .unwrap()
                .unwrap()
                .revision,
            2
        );
        assert!(manager
            .inner
            .connection
            .archive_journal_to(&store)
            .unwrap()
            .is_none());
        let expected = manager
            .acquire(first.clone())
            .unwrap()
            .runtime()
            .region_view()
            .unwrap();
        assert_eq!(expected.base_lsn, 0);
        assert_eq!(expected.archived_lsn, expected.commit_lsn);
        {
            let first_live = manager.acquire(first.clone()).unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while first_live.runtime().journal_local_bytes().unwrap() != 0 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "confirmed journal was not pruned"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            assert_eq!(
                first_live
                    .runtime()
                    .journal_state()
                    .unwrap()
                    .unarchived_bytes,
                0
            );
            assert_eq!(
                first_live
                    .open_database()
                    .unwrap()
                    .query_text("SELECT count(*) FROM data")
                    .unwrap(),
                Some("2".into())
            );
        }
        drop(manager);
        // Lose every local source file. The only remaining recovery material is immutable OSS.
        std::fs::remove_dir_all(&source.0).unwrap();
        let recovered =
            RuntimeManager::open(&destination.0, configuration(), first.clone()).unwrap();
        let (revision, _) = journal::replay_archive(&store, &namespace, |event| {
            recovered.inner.connection.replay_journal_event(event)
        })
        .unwrap();
        assert_eq!(revision, 2);
        // Recovery completes before exposing Compute: discard the bootstrap Runtime view.
        drop(recovered);
        let recovered =
            RuntimeManager::open(&destination.0, configuration(), first.clone()).unwrap();
        assert_eq!(
            recovered
                .acquire(first.clone())
                .unwrap()
                .open_database()
                .unwrap()
                .query_text("SELECT group_concat(value, ',') FROM data")
                .unwrap(),
            Some("first,later".into())
        );
        assert_eq!(
            recovered
                .acquire(second)
                .unwrap()
                .open_database()
                .unwrap()
                .query_text("SELECT value FROM data")
                .unwrap(),
            Some("second".into())
        );
        let actual = recovered
            .acquire(first)
            .unwrap()
            .runtime()
            .region_view()
            .unwrap();
        assert_eq!(actual.commit_lsn, expected.commit_lsn);
        assert_eq!(actual.commit_digest, expected.commit_digest);
    }
}
