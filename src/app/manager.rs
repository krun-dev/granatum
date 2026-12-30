use crate::keeper::node::KeeperInitialization;
use crate::model::protocol::{StreamKeyV1, WalIdentityV1};
use crate::runtime::engine::{
    KeeperConnection, Runtime, RuntimeConfig, RuntimeResourceLimits, StoragePolicy,
    DEFAULT_WAL_SESSION_ROTATION_BYTES, MAX_PAGE_CACHE_BYTES, MAX_PAGE_CACHE_PAGES,
};
use crate::sqlite::connection::Database;
use crate::sqlite::vfs::RegisteredVfs;
use crate::storage::page_cache::{PageCacheConfig, PageCachePool};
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
const DEFAULT_NODE_WAL_BYTES: u64 = 8 * 1024 * 1024 * 1024;
const DEFAULT_NODE_TEMP_FILE_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const DEFAULT_NODE_TEMP_BYTES: u64 = 32 * 1024 * 1024 * 1024;
const MAX_ACTIVE_RUNTIMES: usize = 4096;
const MAX_NODE_BUDGET_PER_RUNTIME: u64 = 1024 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeManagerConfig {
    pub cluster_id: String,
    pub storage_policy: StoragePolicy,
    pub archive: crate::keeper::node::ArchiveConfig,
    pub max_active_runtimes: usize,
    pub wal_session_rotation_bytes: u64,
    pub wal_idle_rotation_bytes: u64,
    pub wal_idle_rotation_ms: u64,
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
            archive: crate::keeper::node::ArchiveConfig::default(),
            max_active_runtimes: DEFAULT_MAX_ACTIVE_RUNTIMES,
            wal_session_rotation_bytes: DEFAULT_WAL_SESSION_ROTATION_BYTES,
            wal_idle_rotation_bytes: 16 * 1024 * 1024,
            wal_idle_rotation_ms: 1000,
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
        let page_cache_pages = self.node_page_cache_pages.min(MAX_PAGE_CACHE_PAGES);
        let limits = RuntimeResourceLimits {
            max_compute_wal_bytes: self.node_compute_wal_bytes / divisor,
            wal_session_rotation_bytes: self.wal_session_rotation_bytes,
            wal_idle_rotation_bytes: self.wal_idle_rotation_bytes,
            wal_idle_rotation_ms: self.wal_idle_rotation_ms,
            max_temp_file_bytes: self.node_temp_file_bytes / divisor,
            max_temp_bytes: self.node_temp_bytes / divisor,
            page_cache_bytes: self.node_page_cache_bytes.min(MAX_PAGE_CACHE_BYTES),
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

// SQLite multi-thread mode permits ownership transfer between calls. Only completed
// autocommit D1 requests enter this slot. Statements, callbacks and execution TLS
// have finished before handoff, and the connection is never shared concurrently.
struct IdleD1(Database, tokio::sync::OwnedSemaphorePermit);
unsafe impl Send for IdleD1 {}

const MAX_IDLE_D1_PER_DB: usize = 128;

struct ManagedRuntime {
    idle_d1: Mutex<Vec<IdleD1>>,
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
    last_activity: std::time::Instant,
}

#[derive(Debug, Default)]
struct ManagerState {
    entries: HashMap<StreamKeyV1, RuntimeEntry>,
    opening: HashSet<StreamKeyV1>,
    retiring: HashSet<StreamKeyV1>,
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
    idle_d1_budget: Arc<tokio::sync::Semaphore>,
    root: PathBuf,
    config: RuntimeManagerConfig,
    per_runtime_limits: RuntimeResourceLimits,
    cache: PageCachePool,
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

    pub(super) fn status(&self) -> crate::runtime::engine::Status {
        self.runtime().status()
    }

    pub(super) fn local_file_sizes(&self) -> (u64, u64, u64, u64) {
        self.runtime().local_file_sizes()
    }

    pub(super) fn archive_read_stats(&self) -> crate::storage::reader::ReadStats {
        self.runtime().archive_read_stats()
    }

    pub(super) fn keeper_metrics(&self) -> Result<crate::keeper::rpc::KeeperMetrics, String> {
        self.runtime().keeper_metrics()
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

    pub(crate) fn take_d1(&self) -> Result<ManagedDatabase, String> {
        let idle = self
            .inner
            .idle_d1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop();
        match idle {
            Some(IdleD1(database, _permit)) => {
                database.relieve_wal_pressure()?;
                Ok(ManagedDatabase {
                    database,
                    _lease: self.clone(),
                })
            }
            None => {
                let db = self.open_database()?;
                db.exec("PRAGMA foreign_keys = ON")?;
                Ok(db)
            }
        }
    }

    pub(crate) fn park_d1(&self, connection: ManagedDatabase) {
        debug_assert!(self.same_instance(&connection._lease));
        debug_assert!(connection.is_autocommit());
        if let Ok(permit) = self._owner.idle_d1_budget.clone().try_acquire_owned() {
            let mut idle = self.inner.idle_d1.lock().unwrap_or_else(|e| e.into_inner());
            if idle.len() < MAX_IDLE_D1_PER_DB {
                idle.push(IdleD1(connection.database, permit));
            }
        }
    }

    /// Backfill eligible frames without closing connections or invalidating readers.
    /// A long reader can limit PASSIVE progress; the configured WAL cap bounds growth.
    pub fn maintain_wal(
        &self,
        connection: &mut Option<ManagedDatabase>,
        idle_for: std::time::Duration,
    ) -> Result<bool, String> {
        let Some((threshold, forced)) = self.runtime().wal_rotation_due(idle_for) else {
            return Ok(false);
        };
        if let Some(db) = connection.as_ref() {
            if !self.same_instance(&db._lease) {
                return Err("WAL maintenance connection belongs to another Runtime".into());
            }
            if !db.is_autocommit() {
                return Ok(false);
            }
        }
        self.runtime().try_wal_maintenance(|| {
            let mut trace = crate::support::rotation::begin(threshold, forced);
            if connection.is_none() {
                *connection = Some(self.open_database()?);
            }
            let rotated = connection.as_ref().unwrap().checkpoint_and_reset()?;
            trace.set_rotated(rotated);
            trace.complete();
            Ok(rotated)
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
    pub fn compact(
        &self,
        identity: &WalIdentityV1,
    ) -> Result<Option<crate::keeper::node::CompactionResult>, String> {
        if self.inner.config.storage_policy != StoragePolicy::S3Required {
            return Err("compaction requires S3Required storage".into());
        }
        self.inner.connection.compact(identity)
    }
    /// Archives one bounded batch from the selected Region, independently of other Regions.
    pub fn archive_journal(
        &self,
        region_id: u64,
    ) -> Result<Option<crate::formats::journal::ArchiveResult>, String> {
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
        Self::open_inner(root, config, bootstrap_identity, None)
    }
    pub fn open_recovered(
        root: impl AsRef<Path>,
        config: RuntimeManagerConfig,
        state: crate::formats::recovery::RecoveryState,
        recovery_root: crate::formats::recovery::RecoveryRoot,
    ) -> Result<Self, RuntimeManagerError> {
        if config.storage_policy != StoragePolicy::S3Required
            || config.cluster_id != state.namespace.cluster_id
            || root.as_ref().join("keeper").exists()
        {
            return Err(RuntimeManagerError::Invalid(
                "recovery requires fresh stores and target S3 cluster configuration".into(),
            ));
        }
        let identity = state
            .streams
            .values()
            .next()
            .ok_or_else(|| RuntimeManagerError::Invalid("empty recovery Region".into()))?
            .head
            .identity
            .clone();
        Self::open_inner(
            root,
            config,
            identity,
            Some(KeeperInitialization::Recovered {
                state: Box::new(state),
                root: Box::new(recovery_root),
            }),
        )
    }
    /// Compute-only root; Keeper storage and quorum live on the selected nodes.
    pub fn open_remote(
        root: impl AsRef<Path>,
        config: RuntimeManagerConfig,
        bootstrap_identity: WalIdentityV1,
        seed_keepers: Vec<String>,
    ) -> Result<Self, RuntimeManagerError> {
        bootstrap_identity
            .validate()
            .map_err(RuntimeManagerError::Invalid)?;
        let per_runtime_limits = config.per_runtime_limits()?;
        let root = root.as_ref().to_path_buf();
        prepare_node_root(&root)?;
        let node_lock = acquire_node_lock(&root)?;
        let connection = KeeperConnection::connect_remote(
            config.cluster_id.clone(),
            bootstrap_identity.clone(),
            config.storage_policy,
            seed_keepers,
        )
        .map_err(RuntimeManagerError::Storage)?;
        let cache = PageCachePool::open(
            std::env::var_os("GRANATUM_NODE_CACHE_ROOT")
                .map(PathBuf::from)
                .unwrap_or_else(|| root.join("node-pages")),
            PageCacheConfig {
                page_size: 4096,
                max_bytes: config.node_page_cache_bytes,
                max_pages: config.node_page_cache_pages,
            },
            config.node_page_cache_bytes,
        )
        .map_err(RuntimeManagerError::Storage)?;
        let manager = Self {
            inner: Arc::new(RuntimeManagerInner {
                idle_d1_budget: Arc::new(tokio::sync::Semaphore::new(512)),
                root,
                config,
                per_runtime_limits,
                cache,
                connection,
                state: Mutex::new(ManagerState::default()),
                changed: Condvar::new(),
                _node_lock: node_lock,
            }),
        };
        drop(manager.acquire(bootstrap_identity)?);
        Ok(manager)
    }
    fn open_inner(
        root: impl AsRef<Path>,
        config: RuntimeManagerConfig,
        bootstrap_identity: WalIdentityV1,
        recovered: Option<KeeperInitialization>,
    ) -> Result<Self, RuntimeManagerError> {
        bootstrap_identity
            .validate()
            .map_err(RuntimeManagerError::Invalid)?;
        let per_runtime_limits = config.per_runtime_limits()?;
        let root = root.as_ref().to_path_buf();
        prepare_node_root(&root)?;
        let node_lock = acquire_node_lock(&root)?;
        let initialization = match recovered {
            Some(init) => init,
            None => keeper_initialization(&root, &bootstrap_identity)?,
        };
        let connection = KeeperConnection::start_embedded(
            &root,
            config.cluster_id.clone(),
            bootstrap_identity.clone(),
            initialization,
            config.storage_policy,
            config.archive.clone(),
        )
        .map_err(RuntimeManagerError::Storage)?;
        let cache = PageCachePool::open(
            std::env::var_os("GRANATUM_NODE_CACHE_ROOT")
                .map(PathBuf::from)
                .unwrap_or_else(|| root.join("node-pages")),
            PageCacheConfig {
                page_size: 4096,
                max_bytes: config.node_page_cache_bytes,
                max_pages: config.node_page_cache_pages,
            },
            config.node_page_cache_bytes,
        )
        .map_err(RuntimeManagerError::Storage)?;
        let manager = Self {
            inner: Arc::new(RuntimeManagerInner {
                idle_d1_budget: Arc::new(tokio::sync::Semaphore::new(512)),
                root,
                config,
                per_runtime_limits,
                cache,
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

    pub fn register_recovered_region(
        &self,
        state: crate::formats::recovery::RecoveryState,
        root: crate::formats::recovery::RecoveryRoot,
    ) -> Result<(), RuntimeManagerError> {
        self.inner
            .connection
            .register_recovered_region(state, root)
            .map_err(RuntimeManagerError::Storage)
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

    pub(crate) fn cluster_id(&self) -> &str {
        &self.inner.config.cluster_id
    }

    pub fn hosted_regions(&self) -> Vec<u64> {
        self.inner.connection.hosted_regions()
    }

    /// Acquire the configured owner for a routed D1 request. Each SQLite
    /// operation still checks its writer session and Keeper fences the commit.
    pub(crate) fn acquire_owner(
        &self,
        identity: WalIdentityV1,
    ) -> Result<RuntimeLease, RuntimeManagerError> {
        identity.validate().map_err(RuntimeManagerError::Invalid)?;
        let key = StreamKeyV1::from(&identity);
        {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(lease) = self.resident(&mut state, &key, &identity)? {
                return Ok(lease);
            }
        }
        self.acquire(identity)
    }

    fn resident(
        &self,
        state: &mut ManagerState,
        key: &StreamKeyV1,
        identity: &WalIdentityV1,
    ) -> Result<Option<RuntimeLease>, RuntimeManagerError> {
        let now = state.tick();
        let Some(entry) = state.entries.get_mut(key) else {
            return Ok(None);
        };
        if entry.runtime.identity != *identity {
            return Err(RuntimeManagerError::IdentityConflict(
                "routing fields changed while the logical stream is active".into(),
            ));
        }
        // Session validity is a local check. An idle, unusable owner must
        // go through the normal reserved purge before reopening.
        if Arc::strong_count(&entry.runtime) == 1 && entry.runtime.runtime.check_session().is_err()
        {
            return Ok(None);
        }
        entry.last_activity = std::time::Instant::now();
        entry.last_used = now;
        Ok(Some(RuntimeLease {
            inner: entry.runtime.clone(),
            _owner: self.inner.clone(),
        }))
    }

    pub fn acquire(&self, identity: WalIdentityV1) -> Result<RuntimeLease, RuntimeManagerError> {
        self.acquire_with_purge(identity, purge_disposable_scratch)
    }

    fn acquire_with_purge(
        &self,
        identity: WalIdentityV1,
        purge: impl FnOnce(&Path) -> Result<(), RuntimeManagerError>,
    ) -> Result<RuntimeLease, RuntimeManagerError> {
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
            if let Some(lease) = self.resident(&mut state, &key, &identity)? {
                return Ok(lease);
            }
            if state.opening.contains(&key) || state.retiring.contains(&key) {
                drop(
                    self.inner
                        .changed
                        .wait(state)
                        .unwrap_or_else(|poisoned| poisoned.into_inner()),
                );
                continue;
            }

            let mut evicted = None;
            if let Some(stale) = state.entries.remove(&key) {
                // resident() declines an existing entry only if idle and invalid.
                state.retiring.insert(key.clone());
                evicted = Some((key.clone(), stale.runtime));
            } else if state.entries.len().saturating_add(state.opening.len())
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
                let entry = state
                    .entries
                    .remove(&candidate)
                    .expect("selected idle entry");
                state.retiring.insert(candidate.clone());
                evicted = Some((candidate, entry.runtime));
            }
            state.opening.insert(key.clone());
            break evicted;
        };
        if let Some((retiring, runtime)) = evicted {
            // The evicted key stays reserved until all of its scratch has been
            // removed. A concurrent reopen must never race another owner's purge.
            let scratch = runtime.scratch_root.clone();
            drop(runtime);
            let result = purge(&scratch);
            let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            state.retiring.remove(&retiring);
            if result.is_err() {
                state.opening.remove(&key);
            }
            self.inner.changed.notify_all();
            result?;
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
                            last_activity: std::time::Instant::now(),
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

    pub(crate) fn node_root(&self) -> &Path {
        &self.inner.root
    }

    pub(crate) fn check_request(
        &self,
        identity: &WalIdentityV1,
        token: crate::model::request::RequestToken,
    ) -> Result<Option<crate::model::request::RequestReceipt>, String> {
        self.inner.connection.check_request(identity, token)
    }

    /// Never pin the rest of the LRU while one database checkpoints.
    pub(crate) fn resident_keys(&self) -> Vec<StreamKeyV1> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entries
            .keys()
            .cloned()
            .collect()
    }

    pub(crate) fn maintenance_lease(
        &self,
        key: &StreamKeyV1,
    ) -> Option<(RuntimeLease, std::time::Duration)> {
        let state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        let entry = state.entries.get(key)?;
        let idle_for = if Arc::strong_count(&entry.runtime) == 1 {
            entry.last_activity.elapsed()
        } else {
            std::time::Duration::ZERO
        };
        Some((
            RuntimeLease {
                inner: entry.runtime.clone(),
                _owner: self.inner.clone(),
            },
            idle_for,
        ))
    }

    /// Caller holds the route exclusively, draining SQL, usage and maintenance.
    pub(crate) fn retire_owner(&self, identity: &WalIdentityV1) -> Result<(), RuntimeManagerError> {
        let key = StreamKeyV1::from(identity);
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        while state.retiring.contains(&key) || state.opening.contains(&key) {
            state = self
                .inner
                .changed
                .wait(state)
                .unwrap_or_else(|p| p.into_inner());
        }
        let Some(entry) = state.entries.get(&key) else {
            return Ok(());
        };
        if entry.runtime.identity != *identity || Arc::strong_count(&entry.runtime) != 1 {
            return Err(RuntimeManagerError::IdentityConflict(
                "cannot retire a live or mismatched owner".into(),
            ));
        }
        let entry = state.entries.remove(&key).unwrap();
        state.retiring.insert(key.clone());
        drop(state);
        let scratch = entry.runtime.scratch_root.clone();
        drop(entry);
        let result = purge_disposable_scratch(&scratch);
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        state.retiring.remove(&key);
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
                self.inner.cache.clone(),
            )
            .map_err(RuntimeManagerError::Storage)?,
        );
        let vfs =
            Arc::new(RegisteredVfs::new(runtime.clone()).map_err(RuntimeManagerError::Storage)?);
        Ok(ManagedRuntime {
            idle_d1: Mutex::default(),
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
    let meta = root.join("keeper/meta/state.checkpoint").exists();
    let region = root
        .join(format!(
            "keeper/regions/{}/state.checkpoint",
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
        if !matches!(
            name.to_str(),
            Some(
                "node.lock"
                    | "keeper"
                    | "scratch"
                    | "node-pages"
                    | "object-cache-v1"
                    | "journal-cache-v1"
            )
        ) {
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
mod tests;
