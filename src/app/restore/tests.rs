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
        decision_digest: hex::encode([9; 32]),
        head_lsn: 6,
        generation: 7,
        manifest_digest: hex::encode([8; 32]),
    };
    write_restore_marker(&parent, &marker).unwrap();
    assert_eq!(read_restore_marker(&parent).unwrap(), marker);
    let path = parent.join(RESTORE_MARKER);
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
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
