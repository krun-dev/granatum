//! Durable, single-Compute D1 registrations. Static routes remain read-only.
use super::*;
use crate::model::protocol::WalIdentityV1;
use crate::support::path_safety::reject_symlink_components;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::{RwLock, RwLockReadGuard};

const MAX_DATABASES: usize = 4096;
const MAX_BYTES: u64 = 4 * 1024 * 1024;
pub(super) type Key = (String, String);

pub(super) fn validate_ids(tenant: &str, db: &str) -> Result<(), String> {
    validate_id(tenant)?;
    validate_id(db)
}

pub(super) fn validate_id(id: &str) -> Result<(), String> {
    if id.is_empty()
        || id.len() > 255
        || matches!(id, "." | "..")
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err("invalid D1 tenant_id or db_id".into());
    }
    Ok(())
}

#[derive(Serialize, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
struct Owner {
    version: u32,
    compute: String,
    cluster: String,
    bootstrap: WalIdentityV1,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    owner: Owner,
    databases: Vec<Record>,
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    pub tenant_id: String,
    pub db_id: String,
    pub enabled: bool,
}

#[derive(Clone)]
pub(super) struct Target {
    pub identity: WalIdentityV1,
    pub writer: WriteQueue,
    pub gate: Arc<RwLock<bool>>,
}

pub(super) fn admit(
    gate: &RwLock<bool>,
) -> Result<RwLockReadGuard<'_, bool>, (StatusCode, String)> {
    let guard = gate.read().unwrap_or_else(|e| e.into_inner());
    if !*guard {
        return Err((StatusCode::NOT_FOUND, "Database not found".into()));
    }
    Ok(guard)
}

type Entries = BTreeMap<Key, Option<Target>>;

pub(super) struct Catalog {
    owner: Owner,
    dir: PathBuf,
    directory: File,
    entries: RwLock<Entries>,
    // Only blocking admin jobs take this lock. SQL never waits for disk I/O
    // under the lookup lock, and cancellation cannot interrupt publication.
    changes: Mutex<Publication>,
    pub admin_token: String,
    pub change_slots: Arc<Semaphore>,
    pub usage_slots: Arc<Semaphore>,
}

#[derive(Default)]
struct Publication {
    dir_dirty: bool,
}

impl Publication {
    fn sync(&mut self, directory: &File) -> io::Result<()> {
        if self.dir_dirty {
            directory.sync_all()?;
            self.dir_dirty = false;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum Change {
    Create,
    Disable,
    Enable,
}

pub(super) enum Error {
    Missing,
    Conflict,
    Full,
    Storage(io::Error),
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Storage(error)
    }
}

impl Catalog {
    pub fn from_env(service: &Service) -> Result<Option<Arc<Self>>, String> {
        let (dir, token) = match (
            std::env::var_os("GRANATUM_HTTP_CATALOG_DIR"),
            std::env::var_os("GRANATUM_HTTP_ADMIN_TOKEN"),
        ) {
            (None, None) => return Ok(None),
            (Some(dir), Some(token)) => (
                PathBuf::from(dir),
                token.into_string().map_err(|_| "invalid admin token")?,
            ),
            _ => {
                return Err(
                    "set both GRANATUM_HTTP_CATALOG_DIR and GRANATUM_HTTP_ADMIN_TOKEN".into(),
                )
            }
        };
        if token.is_empty()
            || !token.bytes().all(|b| b.is_ascii_graphic())
            || token == service.token
        {
            return Err("require a distinct nonempty HTTP admin token".into());
        }
        let compute =
            std::env::var("GRANATUM_COMPUTE_ID").map_err(|_| "missing GRANATUM_COMPUTE_ID")?;
        if compute.is_empty() || compute.len() > 255 {
            return Err("invalid GRANATUM_COMPUTE_ID".into());
        }
        let owner = Owner {
            version: 1,
            compute,
            cluster: service.databases.manager.cluster_id().to_owned(),
            bootstrap: service.databases.lease.identity().clone(),
        };
        reject_symlink_components(&dir, "D1 catalog directory", false)?;
        let dir =
            fs::canonicalize(dir).map_err(|e| format!("resolve D1 catalog directory: {e}"))?;
        let root = fs::canonicalize(service.databases.manager.node_root())
            .map_err(|e| format!("resolve node root: {e}"))?;
        if dir.starts_with(root) {
            return Err("use a dedicated D1 catalog directory outside the node root".into());
        }
        if let Some(routes) = std::env::var_os("GRANATUM_HTTP_ROUTES_DIR") {
            let routes = fs::canonicalize(routes)
                .map_err(|e| format!("resolve static routes directory: {e}"))?;
            if dir.starts_with(routes) {
                return Err(
                    "use a dedicated D1 catalog directory outside the static routes directory"
                        .into(),
                );
            }
        }
        let directory = File::options()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&dir)
            .map_err(|e| format!("open D1 catalog directory: {e}"))?;
        directory
            .try_lock()
            .map_err(|e| format!("lock D1 catalog: {e}"))?;
        let catalog = Self {
            owner,
            dir,
            directory,
            entries: RwLock::new(Entries::new()),
            changes: Mutex::default(),
            admin_token: token,
            change_slots: Arc::new(Semaphore::new(16)),
            usage_slots: Arc::new(Semaphore::new(16)),
        };
        catalog
            .restore(&service.routes)
            .map_err(|e| format!("load D1 catalog: {e}"))?;
        Ok(Some(Arc::new(catalog)))
    }

    fn restore(&self, routes: &routes::Routes) -> io::Result<()> {
        self.check_files()?;
        let file = match File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(self.dir.join("catalog.json"))
        {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.publish(Vec::new())?;
                return self.directory.sync_all();
            }
            Err(e) => return Err(e),
        };
        let mut data = Vec::new();
        file.take(MAX_BYTES + 1).read_to_end(&mut data)?;
        if data.len() as u64 > MAX_BYTES {
            return Err(io::Error::other("oversized catalog"));
        }
        let snapshot: Snapshot = serde_json::from_slice(&data)?;
        if snapshot.owner != self.owner || snapshot.databases.len() > MAX_DATABASES {
            return Err(io::Error::other("catalog owner, version or size mismatch"));
        }
        let mut entries = Entries::new();
        for record in snapshot.databases {
            let key = (record.tenant_id, record.db_id);
            validate_ids(&key.0, &key.1).map_err(io::Error::other)?;
            if self.reserved(routes, &key) || entries.contains_key(&key) {
                return Err(io::Error::other("conflicting D1 catalog entry"));
            }
            let target = record.enabled.then(|| self.target(&key));
            entries.insert(key, target);
        }
        *self.entries.write().unwrap() = entries;
        Ok(())
    }

    fn reserved(&self, routes: &routes::Routes, key: &Key) -> bool {
        let b = &self.owner.bootstrap;
        (b.tenant_id == key.0 && b.db_id == key.1)
            || routes.local.contains_key(key)
            || routes.elsewhere.contains(key)
    }

    fn target(&self, key: &Key) -> Target {
        Target {
            identity: WalIdentityV1 {
                tenant_id: key.0.clone(),
                db_id: key.1.clone(),
                ..self.owner.bootstrap.clone()
            },
            writer: Default::default(),
            gate: Arc::new(RwLock::new(true)),
        }
    }

    pub fn lookup(&self, key: &Key) -> Option<Target> {
        self.entries.read().unwrap().get(key).cloned().flatten()
    }

    pub fn get(&self, key: &Key) -> Option<Record> {
        self.entries
            .read()
            .unwrap()
            .get(key)
            .map(|entry| record(key, entry.is_some()))
    }

    pub fn list(&self, tenant: String, after: String) -> Vec<Record> {
        use std::ops::Bound::{Excluded, Unbounded};
        self.entries
            .read()
            .unwrap()
            .range((Excluded((tenant.clone(), after)), Unbounded))
            .take_while(|(key, _)| key.0 == tenant)
            .take(101)
            .map(|(key, entry)| record(key, entry.is_some()))
            .collect()
    }

    pub fn change(
        &self,
        routes: &routes::Routes,
        manager: &RuntimeManager,
        key: Key,
        change: Change,
    ) -> Result<(Record, bool), Error> {
        if self.reserved(routes, &key) {
            return Err(Error::Conflict);
        }
        // Drain just this generation. Never wait for SQL or a WriterSession
        // release while holding the global publication lock.
        let old = if matches!(change, Change::Disable) {
            self.lookup(&key)
        } else {
            None
        };
        let gate = old
            .as_ref()
            .map(|t| t.gate.write().unwrap_or_else(|e| e.into_inner()));
        if let (Some(target), Some(active)) = (&old, &gate) {
            if **active {
                manager
                    .retire_owner(&target.identity)
                    .map_err(io::Error::other)?;
            }
        }
        let mut publication = self.changes.lock().unwrap();
        let existing = self.entries.read().unwrap().get(&key).cloned();
        let enabled = !matches!(change, Change::Disable);
        match (&existing, change) {
            (None, Change::Enable | Change::Disable) => return Err(Error::Missing),
            (Some(None), Change::Create) => return Err(Error::Conflict),
            (Some(current), _) if current.is_some() == enabled => {
                publication.sync(&self.directory)?;
                return Ok((record(&key, enabled), false));
            }
            (Some(Some(current)), Change::Disable)
                if !old
                    .as_ref()
                    .is_some_and(|t| Arc::ptr_eq(&current.gate, &t.gate)) =>
            {
                // A concurrent create/enable installed a generation we never drained.
                return Err(Error::Conflict);
            }
            (None, _) if self.entries.read().unwrap().len() >= MAX_DATABASES => {
                return Err(Error::Full)
            }
            _ => {}
        }
        let mut records: Vec<_> = self
            .entries
            .read()
            .unwrap()
            .iter()
            .filter(|(k, _)| **k != key)
            .map(|(k, target)| record(k, target.is_some()))
            .collect();
        let updated = record(&key, enabled);
        records.push(updated.clone());
        let next = enabled.then(|| self.target(&key));
        let created = existing.is_none();
        self.publish(records)?;
        publication.dir_dirty = true;
        if let Some(mut active) = gate {
            *active = false;
        }
        self.entries.write().unwrap().insert(key, next);
        // Rename is the visibility point. If the directory sync fails, return
        // an error but keep memory consistent with the visible file.
        publication.sync(&self.directory)?;
        Ok((updated, created))
    }

    fn check_files(&self) -> io::Result<()> {
        for name in ["catalog.json", "catalog.json.tmp"] {
            match fs::symlink_metadata(self.dir.join(name)) {
                Ok(m) if !m.is_file() => {
                    return Err(io::Error::other(format!("{name} must be a regular file")))
                }
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        Ok(())
    }

    fn publish(&self, databases: Vec<Record>) -> io::Result<()> {
        self.check_files()?;
        let bytes = serde_json::to_vec(&Snapshot {
            owner: self.owner.clone(),
            databases,
        })?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(io::Error::other("oversized catalog"));
        }
        let staging = self.dir.join("catalog.json.tmp");
        match fs::remove_file(&staging) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let mut file = File::create_new(&staging)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(staging, self.dir.join("catalog.json"))
    }
}

fn record(key: &Key, enabled: bool) -> Record {
    Record {
        tenant_id: key.0.clone(),
        db_id: key.1.clone(),
        enabled,
    }
}
