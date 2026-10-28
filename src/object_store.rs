use crate::failpoint;
use crate::store::Runtime;
use opendal::blocking::Operator as BlockingOperator;
use opendal::options::{ReadOptions, WriteOptions};
use opendal::services::S3;
use opendal::{ErrorKind, Operator};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Debug, Serialize, Deserialize)]
struct ObjectRef {
    key: String,
    sha256: String,
    size: usize,
}

#[derive(Debug, Serialize, Deserialize)]
struct Manifest {
    format_version: u32,
    db_id: String,
    timeline_id: String,
    generation: u64,
    writer_epoch: u64,
    head_lsn: u64,
    applied_lsn: u64,
    logical_db_size: usize,
    image: ObjectRef,
    wal: ObjectRef,
    state: ObjectRef,
}

#[derive(Debug, Serialize, Deserialize)]
struct DatabaseUpdate {
    db_id: String,
    manifest_key: String,
    manifest_sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct Delta {
    format_version: u32,
    revision: u64,
    db_updates: Vec<DatabaseUpdate>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Commit {
    format_version: u32,
    revision: u64,
    previous_revision: Option<u64>,
    previous_commit_key: Option<String>,
    previous_commit_sha256: Option<String>,
    delta_key: String,
    delta_sha256: String,
    archived_lsn: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct Current {
    format_version: u32,
    revision: u64,
    commit_key: String,
    commit_sha256: String,
}

struct S3Store {
    // Drop the operator before its runtime.
    op: BlockingOperator,
    _runtime: tokio::runtime::Runtime,
}

impl S3Store {
    fn from_env() -> Result<Self, String> {
        opendal::install_default();
        let bucket = required_env("S3_BUCKET")?;
        let region = env::var("S3_REGION").unwrap_or_else(|_| "us-east-1".to_string());
        let object_root = env::var("S3_ROOT").unwrap_or_else(|_| "granatum".to_string());
        let mut builder = S3::default()
            .bucket(&bucket)
            .region(&region)
            .root(&object_root);
        if let Ok(endpoint) = env::var("S3_ENDPOINT") {
            builder = builder.endpoint(&endpoint);
        }
        match (
            env::var("S3_ACCESS_KEY_ID").ok(),
            env::var("S3_SECRET_ACCESS_KEY").ok(),
        ) {
            (Some(access_key), Some(secret_key)) => {
                builder = builder
                    .access_key_id(&access_key)
                    .secret_access_key(&secret_key);
            }
            (None, None) => {}
            _ => {
                return Err(
                    "S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY must be set together".to_string(),
                );
            }
        }

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|error| format!("create OpenDAL runtime: {error}"))?;
        let op = {
            let _guard = runtime.enter();
            let async_op = Operator::new(builder)
                .map_err(|error| format!("build OpenDAL S3 operator: {error}"))?;
            BlockingOperator::new(async_op)
                .map_err(|error| format!("build blocking OpenDAL operator: {error}"))?
        };
        let capability = op.info().capability();
        if !capability.read || !capability.write || !capability.write_with_if_not_exists {
            return Err(
                "configured OpenDAL backend must support read, write, and write_with_if_not_exists"
                    .to_string(),
            );
        }
        Ok(Self {
            op,
            _runtime: runtime,
        })
    }

    fn read(&self, key: &str) -> Result<Vec<u8>, String> {
        self.op
            .read(key)
            .map(|buffer| buffer.to_vec())
            .map_err(|error| format!("OpenDAL GET {key}: {error}"))
    }

    fn read_optional(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        match self.op.read(key) {
            Ok(buffer) => Ok(Some(buffer.to_vec())),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(format!("OpenDAL GET {key}: {error}")),
        }
    }

    fn read_range(&self, key: &str, range: std::ops::Range<u64>) -> Result<Vec<u8>, String> {
        let options = ReadOptions {
            range: range.into(),
            ..ReadOptions::default()
        };
        self.op
            .read_options(key, options)
            .map(|buffer| buffer.to_vec())
            .map_err(|error| format!("OpenDAL range GET {key}: {error}"))
    }

    fn put(&self, key: &str, bytes: &[u8], content_type: &str) -> Result<(), String> {
        let options = WriteOptions {
            content_type: Some(content_type.to_string()),
            ..WriteOptions::default()
        };
        self.op
            .write_options(key, bytes.to_vec(), options)
            .map(|_| ())
            .map_err(|error| format!("OpenDAL PUT {key}: {error}"))
    }

    fn put_immutable(&self, key: &str, bytes: &[u8], content_type: &str) -> Result<(), String> {
        let options = WriteOptions {
            content_type: Some(content_type.to_string()),
            if_not_exists: true,
            ..WriteOptions::default()
        };
        match self.op.write_options(key, bytes.to_vec(), options) {
            Ok(_) => Ok(()),
            Err(error) if error.kind() == ErrorKind::ConditionNotMatch => {
                let existing = self.read(key)?;
                if sha256(&existing) == sha256(bytes) {
                    Ok(())
                } else {
                    Err(format!("immutable object collision at {key}"))
                }
            }
            Err(error) => Err(format!("OpenDAL conditional PUT {key}: {error}")),
        }
    }
}

fn required_env(name: &str) -> Result<String, String> {
    env::var(name).map_err(|_| format!("{name} is required"))
}

fn db_id() -> Result<String, String> {
    let value = env::var("DB_ID").unwrap_or_else(|_| "db-000001".to_string());
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err("DB_ID may contain only ASCII letters, digits, '-' and '_'".to_string());
    }
    Ok(value)
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn json_bytes<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    serde_json::to_vec(value).map_err(|error| format!("serialize object: {error}"))
}

fn read_json<T: for<'de> Deserialize<'de>>(
    store: &S3Store,
    key: &str,
    expected_digest: Option<&str>,
) -> Result<(Vec<u8>, T), String> {
    let bytes = store.read(key)?;
    if expected_digest.is_some_and(|expected| sha256(&bytes) != expected) {
        return Err(format!("SHA-256 mismatch for {key}"));
    }
    let value = serde_json::from_slice(&bytes).map_err(|error| format!("parse {key}: {error}"))?;
    Ok((bytes, value))
}

fn object_ref(prefix: &str, db_id: &str, suffix: &str, bytes: &[u8]) -> ObjectRef {
    let digest = sha256(bytes);
    ObjectRef {
        key: format!("objects/{prefix}/{db_id}/{digest}.{suffix}"),
        sha256: digest,
        size: bytes.len(),
    }
}

pub fn archive(root: &Path, revision: u64, previous_revision: Option<u64>) -> Result<(), String> {
    if revision == 0 {
        return Err("catalog revision must be positive".to_string());
    }
    if (revision == 1 && previous_revision.is_some())
        || (revision > 1 && previous_revision != Some(revision - 1))
    {
        return Err("catalog revisions must form a contiguous rN -> rN+1 chain".to_string());
    }
    let store = S3Store::from_env()?;
    let db_id = db_id()?;
    let runtime = Runtime::open(root)?;
    let status = runtime.status();
    if status.applied_lsn != status.commit_lsn {
        return Err("archive requires rollover through commit_lsn".to_string());
    }
    let image = fs::read(&runtime.page_path).map_err(|error| error.to_string())?;
    let wal = fs::read(&runtime.log_path).map_err(|error| error.to_string())?;
    let state = fs::read(&runtime.state_path).map_err(|error| error.to_string())?;
    if !image.starts_with(b"SQLite format 3\0") {
        return Err("page-server image is not a SQLite database".to_string());
    }

    let image_ref = object_ref("images", &db_id, "db", &image);
    let wal_ref = object_ref("wal", &db_id, "log", &wal);
    let state_ref = object_ref("state", &db_id, "state", &state);
    store.put_immutable(&image_ref.key, &image, "application/octet-stream")?;
    store.put_immutable(&wal_ref.key, &wal, "application/octet-stream")?;
    store.put_immutable(&state_ref.key, &state, "text/plain")?;
    failpoint::crash("archive-after-objects");

    let manifest = Manifest {
        format_version: 1,
        db_id: db_id.clone(),
        timeline_id: "main".to_string(),
        generation: status.generation,
        writer_epoch: status.writer_epoch,
        head_lsn: status.commit_lsn,
        applied_lsn: status.applied_lsn,
        logical_db_size: image.len(),
        image: image_ref,
        wal: wal_ref,
        state: state_ref,
    };
    let manifest_bytes = json_bytes(&manifest)?;
    let manifest_key = format!("manifests/{db_id}/r{revision:020}.json");
    store.put_immutable(&manifest_key, &manifest_bytes, "application/json")?;
    failpoint::crash("archive-after-manifest");

    let delta = Delta {
        format_version: 1,
        revision,
        db_updates: vec![DatabaseUpdate {
            db_id,
            manifest_key: manifest_key.clone(),
            manifest_sha256: sha256(&manifest_bytes),
        }],
    };
    let delta_bytes = json_bytes(&delta)?;
    let delta_key = format!("catalog/deltas/r{revision:020}.json");
    store.put_immutable(&delta_key, &delta_bytes, "application/json")?;
    failpoint::crash("archive-after-delta");

    let (previous_commit_key, previous_commit_sha256) = match previous_revision {
        Some(previous) => {
            let key = format!("catalog/commits/r{previous:020}.json");
            let bytes = store.read(&key)?;
            let commit: Commit = serde_json::from_slice(&bytes)
                .map_err(|error| format!("parse previous commit {key}: {error}"))?;
            if commit.revision != previous {
                return Err("previous commit revision mismatch".to_string());
            }
            (Some(key), Some(sha256(&bytes)))
        }
        None => (None, None),
    };
    let commit = Commit {
        format_version: 1,
        revision,
        previous_revision,
        previous_commit_key,
        previous_commit_sha256,
        delta_key,
        delta_sha256: sha256(&delta_bytes),
        archived_lsn: status.commit_lsn,
    };
    let commit_bytes = json_bytes(&commit)?;
    let commit_key = format!("catalog/commits/r{revision:020}.json");
    store.put_immutable(&commit_key, &commit_bytes, "application/json")?;
    // Deliberately repeat the conditional PUT to verify idempotency.
    store.put_immutable(&commit_key, &commit_bytes, "application/json")?;
    failpoint::crash("archive-after-commit");
    let current = Current {
        format_version: 1,
        revision,
        commit_key,
        commit_sha256: sha256(&commit_bytes),
    };
    store.put(
        "refs/CURRENT.json",
        &json_bytes(&current)?,
        "application/json",
    )?;
    failpoint::crash("archive-after-current");
    println!(
        "{}",
        serde_json::json!({
            "command": "archive",
            "revision": revision,
            "commit_lsn": status.commit_lsn,
            "generation": status.generation,
            "backend": "OpenDAL S3",
        })
    );
    Ok(())
}

fn resolve_latest_commit(store: &S3Store) -> Result<(u64, u64, Commit), String> {
    let (_, current): (_, Current) = read_json(store, "refs/CURRENT.json", None)?;
    let (mut commit_bytes, mut commit): (Vec<u8>, Commit) =
        read_json(store, &current.commit_key, Some(&current.commit_sha256))?;
    if current.format_version != 1
        || commit.format_version != 1
        || current.revision != commit.revision
    {
        return Err("CURRENT and catalog commit disagree".to_string());
    }
    let hint_revision = current.revision;
    let mut revision = current.revision;
    let mut commit_key = current.commit_key;
    loop {
        let next_revision = revision
            .checked_add(1)
            .ok_or_else(|| "catalog revision overflow".to_string())?;
        let next_key = format!("catalog/commits/r{next_revision:020}.json");
        let Some(next_bytes) = store.read_optional(&next_key)? else {
            break;
        };
        let next: Commit = serde_json::from_slice(&next_bytes)
            .map_err(|error| format!("parse {next_key}: {error}"))?;
        if next.format_version != 1
            || next.revision != next_revision
            || next.previous_revision != Some(revision)
            || next.previous_commit_key.as_deref() != Some(&commit_key)
            || next.previous_commit_sha256.as_deref() != Some(&sha256(&commit_bytes))
        {
            return Err(format!(
                "catalog successor {next_key} does not match predecessor"
            ));
        }
        revision = next_revision;
        commit_key = next_key;
        commit_bytes = next_bytes;
        commit = next;
    }
    Ok((hint_revision, revision, commit))
}

fn verify_object(name: &str, bytes: &[u8], object: &ObjectRef) -> Result<(), String> {
    if bytes.len() != object.size || sha256(bytes) != object.sha256 {
        return Err(format!("restored {name} does not match manifest"));
    }
    Ok(())
}

fn sync_dir(path: &Path) -> Result<(), String> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|error| format!("sync directory {}: {error}", path.display()))
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path.parent().ok_or("object path has no parent")?;
    fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    let temporary = PathBuf::from(format!("{}.tmp", path.display()));
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)
        .map_err(|error| error.to_string())?;
    file.write_all(bytes).map_err(|error| error.to_string())?;
    file.sync_all().map_err(|error| error.to_string())?;
    drop(file);
    fs::rename(&temporary, path).map_err(|error| error.to_string())?;
    sync_dir(parent)
}

pub fn restore(root: &Path) -> Result<(), String> {
    if root.exists()
        && root
            .read_dir()
            .map_err(|error| error.to_string())?
            .next()
            .is_some()
    {
        return Err("restore root must be absent or empty".to_string());
    }
    let store = S3Store::from_env()?;
    let db_id = db_id()?;
    let (hint_revision, revision, commit) = resolve_latest_commit(&store)?;
    let (_, delta): (_, Delta) = read_json(&store, &commit.delta_key, Some(&commit.delta_sha256))?;
    if delta.format_version != 1 || delta.revision != revision {
        return Err("catalog delta and commit disagree".to_string());
    }
    let mut updates = delta
        .db_updates
        .into_iter()
        .filter(|update| update.db_id == db_id);
    let update = updates
        .next()
        .ok_or_else(|| format!("catalog revision does not contain {db_id}"))?;
    if updates.next().is_some() {
        return Err(format!(
            "catalog revision contains duplicate {db_id} updates"
        ));
    }
    let (_, manifest): (_, Manifest) =
        read_json(&store, &update.manifest_key, Some(&update.manifest_sha256))?;
    if manifest.format_version != 1
        || manifest.db_id != db_id
        || manifest.head_lsn != commit.archived_lsn
        || manifest.applied_lsn != manifest.head_lsn
    {
        return Err("database manifest and catalog disagree".to_string());
    }
    let first_page = store.read_range(&manifest.image.key, 0..4096)?;
    if !first_page.starts_with(b"SQLite format 3\0") {
        return Err("range GET did not return SQLite page 1".to_string());
    }
    let image = store.read(&manifest.image.key)?;
    let wal = store.read(&manifest.wal.key)?;
    let state = store.read(&manifest.state.key)?;
    verify_object("image", &image, &manifest.image)?;
    verify_object("wal", &wal, &manifest.wal)?;
    verify_object("state", &state, &manifest.state)?;
    if image.len() != manifest.logical_db_size {
        return Err("logical database size mismatch".to_string());
    }

    atomic_write(&root.join("page-server/main.db"), &image)?;
    atomic_write(&root.join("wal-service/commits.log"), &wal)?;
    atomic_write(&root.join("wal-service/state"), &state)?;
    fs::create_dir_all(root.join("compute")).map_err(|error| error.to_string())?;
    sync_dir(root)?;
    // Opening performs the same durable-record checksum and contiguous-LSN
    // validation used during normal recovery.
    let runtime = Runtime::open(root)?;
    let status = runtime.status();
    if status.commit_lsn != manifest.head_lsn || status.applied_lsn != manifest.applied_lsn {
        return Err("restored durable WAL head does not match manifest".to_string());
    }
    println!(
        "{}",
        serde_json::json!({
            "command": "restore",
            "current_hint_revision": hint_revision,
            "revision": revision,
            "commit_lsn": manifest.head_lsn,
            "generation": manifest.generation,
            "range_get_bytes": first_page.len(),
            "backend": "OpenDAL S3",
        })
    );
    Ok(())
}

pub fn set_current(revision: u64) -> Result<(), String> {
    if revision == 0 {
        return Err("catalog revision must be positive".to_string());
    }
    let store = S3Store::from_env()?;
    let commit_key = format!("catalog/commits/r{revision:020}.json");
    let bytes = store.read(&commit_key)?;
    let commit: Commit =
        serde_json::from_slice(&bytes).map_err(|error| format!("parse {commit_key}: {error}"))?;
    if commit.revision != revision {
        return Err("requested revision and commit disagree".to_string());
    }
    let current = Current {
        format_version: 1,
        revision,
        commit_key,
        commit_sha256: sha256(&bytes),
    };
    store.put(
        "refs/CURRENT.json",
        &json_bytes(&current)?,
        "application/json",
    )?;
    println!(
        "{}",
        serde_json::json!({"command": "set-current", "revision": revision})
    );
    Ok(())
}
