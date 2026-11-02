use crate::path_safety::reject_symlink_components;
use crate::protocol::WalIdentityV1;
use crate::snapshot;
use crate::store::{Runtime, RuntimeConfig};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const RESTORE_MARKER: &str = ".granatum-restore.json";
const RESTORE_MARKER_FORMAT: u32 = 1;
static RESTORE_STAGING_SEQUENCE: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RestoreMarker {
    format_version: u32,
    identity: WalIdentityV1,
    cluster_id: String,
    current_hint_revision: u64,
    resolved_revision: u64,
    decision_sha256: String,
    head_lsn: u64,
    generation: u64,
    manifest_sha256: String,
}

struct RestoreStaging {
    destination: PathBuf,
    parent: PathBuf,
    path: PathBuf,
    published: bool,
}

impl RestoreStaging {
    fn create(destination: &Path) -> Result<Self, String> {
        reject_symlink_components(destination, "restore destination", true)?;
        validate_restore_destination(destination, true)?;
        let parent = destination
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        reject_symlink_components(parent, "restore destination parent", false)?;
        let parent_metadata = fs::symlink_metadata(parent).map_err(|error| {
            format!(
                "inspect restore destination parent {}: {error}",
                parent.display()
            )
        })?;
        if parent_metadata.file_type().is_symlink() || !parent_metadata.is_dir() {
            return Err(format!(
                "restore destination parent {} must be a real directory",
                parent.display()
            ));
        }
        if destination.file_name().is_none() {
            return Err(
                "restore destination must name a directory below an existing parent".into(),
            );
        }
        for _ in 0..1024 {
            let sequence = RESTORE_STAGING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let path = parent.join(format!(
                ".granatum-restore-{}-{sequence}",
                std::process::id()
            ));
            match fs::create_dir(&path) {
                Ok(()) => {
                    return Ok(Self {
                        destination: destination.to_path_buf(),
                        parent: parent.to_path_buf(),
                        path,
                        published: false,
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(format!(
                        "create restore staging directory {}: {error}",
                        path.display()
                    ));
                }
            }
        }
        Err("could not allocate an exclusive restore staging directory".into())
    }

    fn publish(mut self) -> Result<(), String> {
        sync_restore_tree(&self.path)?;
        match fs::symlink_metadata(&self.destination) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(format!(
                        "restore destination {} must be absent or an empty real directory",
                        self.destination.display()
                    ));
                }
                if fs::read_dir(&self.destination)
                    .map_err(|error| {
                        format!(
                            "inspect restore destination {}: {error}",
                            self.destination.display()
                        )
                    })?
                    .next()
                    .is_some()
                {
                    return Err(format!(
                        "restore destination {} changed before publication",
                        self.destination.display()
                    ));
                }
                fs::remove_dir(&self.destination).map_err(|error| {
                    format!(
                        "remove empty restore destination {}: {error}",
                        self.destination.display()
                    )
                })?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!(
                    "inspect restore destination {}: {error}",
                    self.destination.display()
                ));
            }
        }
        fs::rename(&self.path, &self.destination).map_err(|error| {
            format!(
                "atomically publish restored database {}: {error}",
                self.destination.display()
            )
        })?;
        self.published = true;
        sync_directory(&self.parent).map_err(|error| {
            format!(
                "sync restore destination parent {}: {error}",
                self.parent.display()
            )
        })
    }
}

impl Drop for RestoreStaging {
    fn drop(&mut self) {
        if !self.published {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

fn validate_restore_destination(root: &Path, allow_empty: bool) -> Result<(), String> {
    match fs::symlink_metadata(root) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(format!(
                    "restore destination {} must be absent or a real directory",
                    root.display()
                ));
            }
            if !allow_empty
                || fs::read_dir(root)
                    .map_err(|error| {
                        format!("inspect restore destination {}: {error}", root.display())
                    })?
                    .next()
                    .is_some()
            {
                return Err(format!(
                    "restore destination {} must be absent or empty",
                    root.display()
                ));
            }
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!(
            "inspect restore destination {}: {error}",
            root.display()
        )),
    }
}

fn sync_directory(path: &Path) -> std::io::Result<()> {
    File::open(path)?.sync_all()
}

fn sync_restore_tree(path: &Path) -> Result<(), String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| format!("inspect restore staging {}: {error}", path.display()))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(format!(
            "restore staging {} must remain a real directory",
            path.display()
        ));
    }
    for entry in fs::read_dir(path)
        .map_err(|error| format!("read restore staging {}: {error}", path.display()))?
    {
        let entry = entry.map_err(|error| format!("read restore staging entry: {error}"))?;
        let child = entry.path();
        let metadata = fs::symlink_metadata(&child)
            .map_err(|error| format!("inspect restore staging {}: {error}", child.display()))?;
        if metadata.file_type().is_symlink() {
            return Err(format!(
                "restore staging contains a symbolic link: {}",
                child.display()
            ));
        }
        if metadata.is_dir() {
            sync_restore_tree(&child)?;
        } else if metadata.is_file() {
            File::open(&child)
                .and_then(|file| file.sync_all())
                .map_err(|error| format!("sync restored file {}: {error}", child.display()))?;
        } else {
            return Err(format!(
                "restore staging contains an unsupported file type: {}",
                child.display()
            ));
        }
    }
    sync_directory(path)
        .map_err(|error| format!("sync restore staging {}: {error}", path.display()))
}

fn write_restore_marker(root: &Path, marker: &RestoreMarker) -> Result<(), String> {
    let bytes = serde_json::to_vec(marker)
        .map_err(|error| format!("encode restore completion marker: {error}"))?;
    let path = root.join(RESTORE_MARKER);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(|error| {
            format!(
                "create restore completion marker {}: {error}",
                path.display()
            )
        })?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(|error| {
            format!(
                "persist restore completion marker {}: {error}",
                path.display()
            )
        })
}

fn read_restore_marker(root: &Path) -> Result<RestoreMarker, String> {
    let path = root.join(RESTORE_MARKER);
    let metadata = fs::symlink_metadata(&path).map_err(|error| {
        format!(
            "inspect restore completion marker {}: {error}",
            path.display()
        )
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.len() > 64 * 1024 {
        return Err("restore completion marker must be a bounded regular file".into());
    }
    let bytes = fs::read(&path)
        .map_err(|error| format!("read restore completion marker {}: {error}", path.display()))?;
    let marker: RestoreMarker = serde_json::from_slice(&bytes)
        .map_err(|error| format!("decode restore completion marker: {error}"))?;
    if marker.format_version != RESTORE_MARKER_FORMAT
        || serde_json::to_vec(&marker)
            .map_err(|error| format!("encode restore completion marker: {error}"))?
            != bytes
    {
        return Err("restore completion marker is incompatible or non-canonical".into());
    }
    Ok(marker)
}

/// Explicit checkpoint publication used by the operational CLI and crash
/// tests. Normal serving calls the same Runtime method, so there is only one
/// S3 layout and one durability path.
pub fn archive(
    root: &Path,
    config: RuntimeConfig,
    expected_revision: u64,
    expected_previous: Option<u64>,
) -> Result<(), String> {
    if expected_revision == 0
        || expected_previous
            != expected_revision
                .checked_sub(1)
                .filter(|previous| *previous > 0)
    {
        return Err("catalog revisions must form a contiguous rN -> rN+1 chain".to_string());
    }
    let runtime = Runtime::open(root, config)?;
    let result = runtime
        .publish_checkpoint()?
        .ok_or_else(|| "archive requires a non-empty Region head and configured S3".to_string())?;
    if result.revision != expected_revision {
        return Err(format!(
            "published catalog revision {}, expected {expected_revision}",
            result.revision
        ));
    }
    println!(
        "{}",
        json!({
            "command": "archive",
            "revision": result.revision,
            "decision_id": hex::encode(result.decision_id),
            "archived_lsn": result.archived_lsn,
            "checkpoint_generation": result.checkpoint_generation,
            "manifest_sha256": hex::encode(result.manifest_digest),
            "published": result.published,
        })
    );
    Ok(())
}

/// Restore only immutable metadata and a fresh Region checkpoint. No database
/// image, WAL history, or page cache is downloaded into the destination.
pub fn restore(root: &Path, config: RuntimeConfig) -> Result<(), String> {
    reject_symlink_components(root, "restore destination", true)?;
    match fs::symlink_metadata(root) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
            return Err(format!(
                "restore destination {} must be absent or a real directory",
                root.display()
            ));
        }
        Ok(_) => {
            let non_empty = fs::read_dir(root)
                .map_err(|error| {
                    format!("inspect restore destination {}: {error}", root.display())
                })?
                .next()
                .is_some();
            if non_empty {
                let marker = read_restore_marker(root).map_err(|error| {
                    format!(
                        "restore destination {} is non-empty and has no valid completion marker: {error}",
                        root.display()
                    )
                })?;
                return reopen_completed_restore(root, config, marker);
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(format!(
                "inspect restore destination {}: {error}",
                root.display()
            ));
        }
    }
    let staging = RestoreStaging::create(root)?;
    let identity = config.identity.clone();
    let (hint_revision, resolved_catalog, snapshot) = snapshot::resolve_latest_snapshot(&identity)?;
    let resolved_revision = resolved_catalog.revision;
    let decision_id = resolved_catalog.decision_id;
    let manifest_digest = snapshot.manifest_digest();
    let head_lsn = snapshot.manifest().head_lsn;
    let generation = snapshot.manifest().restore_generation;
    let marker = RestoreMarker {
        format_version: RESTORE_MARKER_FORMAT,
        identity,
        cluster_id: config.cluster_id.clone(),
        current_hint_revision: hint_revision,
        resolved_revision,
        decision_sha256: hex::encode(decision_id),
        head_lsn,
        generation,
        manifest_sha256: hex::encode(manifest_digest),
    };
    let runtime = Runtime::open_restored(&staging.path, config, resolved_catalog, snapshot)?;
    let view = runtime.region_view()?;
    if view.base_lsn != head_lsn
        || view.commit_lsn != head_lsn
        || view.base_manifest_digest != manifest_digest
        || view.wal_generation != generation
        || view.catalog.sealed.revision != resolved_revision
        || view.catalog.sealed.decision_id != decision_id
    {
        return Err("restored Region does not match the selected S3 snapshot".to_string());
    }
    drop(runtime);
    write_restore_marker(&staging.path, &marker)?;
    staging.publish()?;
    print_restore_result(&marker);
    Ok(())
}

fn reopen_completed_restore(
    root: &Path,
    config: RuntimeConfig,
    marker: RestoreMarker,
) -> Result<(), String> {
    if marker.identity != config.identity || marker.cluster_id != config.cluster_id {
        return Err("restore completion marker belongs to another database or cluster".into());
    }
    let manifest_digest: [u8; 32] = hex::decode(&marker.manifest_sha256)
        .ok()
        .filter(|bytes| bytes.len() == 32)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| "restore completion marker has an invalid manifest digest".to_string())?;
    if marker.manifest_sha256 != hex::encode(manifest_digest) {
        return Err("restore completion marker manifest digest is not canonical".into());
    }
    let decision_id: [u8; 32] = hex::decode(&marker.decision_sha256)
        .ok()
        .filter(|bytes| bytes.len() == 32)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| "restore completion marker has an invalid decision digest".to_string())?;
    if marker.decision_sha256 != hex::encode(decision_id) {
        return Err("restore completion marker decision digest is not canonical".into());
    }
    if marker.resolved_revision == 0 || marker.generation == 0 {
        return Err("restore completion marker contains invalid zero metadata".into());
    }
    let runtime = Runtime::open(root, config)?;
    let view = runtime.region_view()?;
    if view.base_lsn != marker.head_lsn
        || view.commit_lsn != marker.head_lsn
        || view.base_manifest_digest != manifest_digest
        || view.wal_generation != marker.generation
        || view.catalog.sealed.revision != marker.resolved_revision
        || view.catalog.sealed.decision_id != decision_id
    {
        return Err("completed restore marker disagrees with the local Region".into());
    }
    drop(runtime);
    print_restore_result(&marker);
    Ok(())
}

fn print_restore_result(marker: &RestoreMarker) {
    println!(
        "{}",
        json!({
            "command": "restore",
            "current_hint_revision": marker.current_hint_revision,
            "resolved_revision": marker.resolved_revision,
            "head_lsn": marker.head_lsn,
            "generation": marker.generation,
            "manifest_sha256": marker.manifest_sha256,
            "downloaded_database_bytes": 0,
        })
    );
}

pub fn set_current(config: RuntimeConfig, revision: u64) -> Result<(), String> {
    snapshot::set_current(&config.identity, revision)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_TEST_ROOT: AtomicU64 = AtomicU64::new(1);

    fn test_parent(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "granatum-restore-{label}-{}-{}",
            std::process::id(),
            NEXT_TEST_ROOT.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[test]
    fn restore_staging_is_exclusive_atomic_and_cleanup_is_owned() {
        let parent = test_parent("staging");
        fs::create_dir(&parent).unwrap();
        let destination = parent.join("database");

        let staging = RestoreStaging::create(&destination).unwrap();
        let abandoned = staging.path.clone();
        fs::write(abandoned.join("partial"), b"partial").unwrap();
        drop(staging);
        assert!(!abandoned.exists());
        assert!(!destination.exists());

        fs::create_dir(&destination).unwrap();
        let staging = RestoreStaging::create(&destination).unwrap();
        fs::write(staging.path.join("complete"), b"complete").unwrap();
        staging.publish().unwrap();
        assert_eq!(fs::read(destination.join("complete")).unwrap(), b"complete");

        assert!(RestoreStaging::create(&destination).is_err());
        fs::remove_dir_all(parent).unwrap();
    }

    #[test]
    fn restore_marker_is_strict_and_bounded() {
        let parent = test_parent("marker");
        fs::create_dir(&parent).unwrap();
        let identity = WalIdentityV1 {
            tenant_id: "tenant".into(),
            db_id: "database".into(),
            timeline_id: "main".into(),
            storage_shard_id: 1,
            shard_incarnation: 2,
            placement_epoch: 3,
        };
        let marker = RestoreMarker {
            format_version: RESTORE_MARKER_FORMAT,
            identity,
            cluster_id: "cluster".into(),
            current_hint_revision: 4,
            resolved_revision: 5,
            decision_sha256: hex::encode([9; 32]),
            head_lsn: 6,
            generation: 7,
            manifest_sha256: hex::encode([8; 32]),
        };
        write_restore_marker(&parent, &marker).unwrap();
        assert_eq!(read_restore_marker(&parent).unwrap(), marker);
        let path = parent.join(RESTORE_MARKER);
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        value["unknown"] = serde_json::Value::Bool(true);
        fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        assert!(read_restore_marker(&parent).is_err());
        fs::remove_dir_all(parent).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn restore_destination_symlink_is_rejected_without_touching_target() {
        use std::os::unix::fs::symlink;

        let parent = test_parent("symlink");
        fs::create_dir(&parent).unwrap();
        let target = parent.join("target");
        fs::create_dir(&target).unwrap();
        fs::write(target.join("sentinel"), b"keep").unwrap();
        let destination = parent.join("database");
        symlink(&target, &destination).unwrap();
        assert!(RestoreStaging::create(&destination).is_err());
        assert_eq!(fs::read(target.join("sentinel")).unwrap(), b"keep");
        fs::remove_file(destination).unwrap();

        let ancestor = parent.join("ancestor");
        symlink(&target, &ancestor).unwrap();
        assert!(RestoreStaging::create(&ancestor.join("database")).is_err());
        assert!(!target.join("database").exists());
        fs::remove_file(ancestor).unwrap();
        fs::remove_dir_all(parent).unwrap();
    }
}
