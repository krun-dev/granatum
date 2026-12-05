use super::*;
use std::sync::atomic::AtomicU64;

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Root(std::path::PathBuf);
impl Root {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "granatum-memory-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn db(&self) -> std::path::PathBuf {
        self.0.join("state.checkpoint")
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn metadata_and_payloads_are_volatile_and_do_not_write_the_checkpoint() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let baseline = std::fs::read(root.db()).unwrap();
    store.write().journal.insert(
        1,
        EventBlob {
            bytes: Arc::new(vec![3; 1024 * 1024]),
            record: None,
        },
    );
    assert_eq!(std::fs::read(root.db()).unwrap(), baseline);
    assert_eq!(std::fs::read_dir(&root.0).unwrap().count(), 1);
    assert_eq!(store.memory_bytes().1, 1024 * 1024);
    drop(store);
    let reopened = LocalStore::open(root.db()).unwrap();
    assert_eq!(reopened.memory_bytes().1, 0);
    assert!(reopened.read_checkpoint().unwrap().is_none());
}

#[test]
fn shared_slices_and_anchors_are_bounded_and_deduplicate_payload_accounting() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let mut buffer = Vec::with_capacity(8192);
    buffer.extend_from_slice(b"header:command:tail");
    let capacity = buffer.capacity();
    let event = Arc::new(buffer);
    let slice = RecordSlice::new(Arc::clone(&event), 7, 7).unwrap();
    assert_eq!(slice.as_slice(), b"command");
    assert!(RecordSlice::new(Arc::clone(&event), 15, 10).is_err());
    assert!(RecordSlice::new(Arc::clone(&event), usize::MAX, 1).is_err());
    let anchor = AnchorValue::new([1; 32], Arc::clone(&event), 7, 7).unwrap();
    assert_eq!(anchor.as_slice(), b"command");
    assert!(AnchorValue::new([1; 32], Arc::clone(&event), 15, 10).is_err());
    let stream = StreamKeyV1 {
        tenant_id: "t".into(),
        db_id: "d".into(),
        timeline_id: "main".into(),
    };
    {
        let mut mem = store.write();
        mem.journal.insert(
            1,
            EventBlob {
                bytes: Arc::clone(&event),
                record: Some((stream.clone(), 1, 7)),
            },
        );
        mem.records.entry(stream).or_default().insert(1, slice);
        mem.anchors.insert((1, 1), anchor);
    }
    // Same underlying Arc is counted once across journal, records, and anchors.
    assert_eq!(store.memory_bytes().1, capacity);
    let snapshot = store.read().clone();
    store.write().clear();
    assert_eq!(store.memory_bytes().1, 0);
    // Cloned snapshot keeps Arc-backed payloads alive until dropped.
    assert_eq!(
        snapshot.journal[&1].bytes.as_slice(),
        b"header:command:tail"
    );
    assert_eq!(snapshot.memory_bytes().1, capacity);
}
#[test]
fn checkpoint_publication_is_monotonic_and_staging_is_not_authoritative() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    assert!(store.publish_checkpoint(Some(10), b"snapshot ten").unwrap());
    assert!(!store.publish_checkpoint(Some(9), b"stale").unwrap());
    std::fs::write(root.db().with_extension("checkpoint-next"), b"partial").unwrap();
    drop(store);
    let reopened = LocalStore::open(root.db()).unwrap();
    assert_eq!(
        reopened.read_checkpoint().unwrap().unwrap(),
        b"snapshot ten"
    );
    assert!(!reopened
        .publish_checkpoint(Some(8), b"old installed snapshot")
        .unwrap());
}
#[cfg(unix)]
#[test]
fn checkpoint_rejects_symlinks_and_old_formats() {
    let root = Root::new();
    let target = root.0.join("target");
    std::fs::write(&target, b"sentinel").unwrap();
    std::os::unix::fs::symlink(&target, root.db()).unwrap();
    assert!(LocalStore::open(root.db()).is_err());
    std::fs::remove_file(root.db()).unwrap();
    std::fs::write(root.db(), b"legacy disk KV").unwrap();
    assert!(LocalStore::open(root.db()).is_err());
    assert_eq!(std::fs::read(target).unwrap(), b"sentinel");
}

#[cfg(feature = "test-failpoints")]
#[test]
fn checkpoint_crash_child() {
    let Ok(path) = std::env::var("GRANATUM_CHECKPOINT_CRASH_PATH") else {
        return;
    };
    let store = LocalStore::open(path).unwrap();
    store
        .publish_checkpoint(Some(20), &vec![0x42; 1024 * 1024])
        .unwrap();
    panic!("crash point not reached");
}
#[cfg(feature = "test-failpoints")]
#[test]
fn crashes_publish_either_the_previous_or_the_complete_new_snapshot() {
    for point in [
        "snapshot-before-sync",
        "snapshot-before-publish",
        "snapshot-after-publish",
    ] {
        let root = Root::new();
        let store = LocalStore::open(root.db()).unwrap();
        store
            .publish_checkpoint(Some(10), b"previous snapshot")
            .unwrap();
        drop(store);
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "keeper::files::tests::checkpoint_crash_child",
                "--nocapture",
            ])
            .env("GRANATUM_CHECKPOINT_CRASH_PATH", root.db())
            .env("GRANATUM_FAILPOINT", point)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(crate::support::failpoint::EXIT_CODE),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let store = LocalStore::open(root.db()).unwrap();
        let recovered = store.read_checkpoint().unwrap().unwrap();
        if point == "snapshot-after-publish" {
            assert_eq!(recovered, vec![0x42; 1024 * 1024]);
        } else {
            assert_eq!(recovered, b"previous snapshot");
        }
    }
}

#[test]
fn checkpoint_parts_reuse_immutable_files_and_reclaim_only_after_publication() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let a = vec![1; 1024 * 1024];
    let b = vec![2; 1024 * 1024];
    let c = vec![3; 1024 * 1024];
    store
        .publish_checkpoint_parts(Some(10), b"ten", &[a.clone(), b.clone()])
        .unwrap();
    let directory = root.db().with_extension("checkpoint.d");
    let file = directory.join(format!(
        "{}.part",
        hex::encode(crate::model::objects::checksum(&b))
    ));
    let before = std::fs::metadata(&file).unwrap().modified().unwrap();
    store
        .publish_checkpoint_parts(Some(11), b"eleven", &[a, b.clone(), c.clone()])
        .unwrap();
    assert_eq!(
        std::fs::metadata(&file).unwrap().modified().unwrap(),
        before
    );
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 3);
    store
        .publish_checkpoint_parts(Some(12), b"twelve", &[b.clone(), c.clone()])
        .unwrap();
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 2);
    assert!(!store
        .publish_checkpoint_parts(Some(11), b"stale", &[vec![9; 100]])
        .unwrap());
    drop(store);
    let store = LocalStore::open(root.db()).unwrap();
    assert_eq!(
        store.read_checkpoint_parts().unwrap(),
        Some((b"twelve".to_vec(), vec![b, c]))
    );
    assert!(!store
        .publish_checkpoint_parts(Some(10), b"old", &[])
        .unwrap());
}

#[test]
fn checkpoint_parts_fail_closed_on_missing_or_corrupt_data_but_ignore_unpublished_files() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let bytes = vec![4; 4096];
    store
        .publish_checkpoint_parts(Some(1), b"metadata", std::slice::from_ref(&bytes))
        .unwrap();
    let directory = root.db().with_extension("checkpoint.d");
    let part = directory.join(format!(
        "{}.part",
        hex::encode(crate::model::objects::checksum(&bytes))
    ));
    std::fs::write(
        directory.join(format!("{}.part", "a".repeat(32))),
        b"unpublished partial file",
    )
    .unwrap();
    drop(store);
    let store = LocalStore::open(root.db()).unwrap();
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 1);
    std::fs::write(&part, vec![5; 4096]).unwrap();
    assert!(store.read_checkpoint_parts().is_err());
    drop(store);
    assert!(LocalStore::open(root.db()).is_err());
    std::fs::remove_file(part).unwrap();
    assert!(LocalStore::open(root.db()).is_err());
}

#[cfg(feature = "test-failpoints")]
#[test]
fn checkpoint_parts_crash_child() {
    let Ok(path) = std::env::var("GRANATUM_CHECKPOINT_PARTS_CRASH_PATH") else {
        return;
    };
    let store = LocalStore::open(path).unwrap();
    store
        .publish_checkpoint_parts(Some(20), b"new", &[vec![2; 1024 * 1024]])
        .unwrap();
    panic!("crash point not reached");
}
#[cfg(feature = "test-failpoints")]
#[test]
fn checkpoint_part_crashes_never_publish_missing_parts_or_reclaim_the_live_cut() {
    for point in [
        "checkpoint-part-before-sync",
        "checkpoint-parts-durable",
        "snapshot-before-sync",
        "snapshot-before-publish",
        "snapshot-after-publish",
        "checkpoint-during-reclaim",
    ] {
        let root = Root::new();
        let store = LocalStore::open(root.db()).unwrap();
        store
            .publish_checkpoint_parts(Some(10), b"old", &[vec![1; 1024 * 1024]])
            .unwrap();
        drop(store);
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "keeper::files::tests::checkpoint_parts_crash_child",
                "--nocapture",
            ])
            .env("GRANATUM_CHECKPOINT_PARTS_CRASH_PATH", root.db())
            .env("GRANATUM_FAILPOINT", point)
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(crate::support::failpoint::EXIT_CODE),
            "{point}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let store = LocalStore::open(root.db()).unwrap();
        let new = point == "snapshot-after-publish" || point == "checkpoint-during-reclaim";
        assert_eq!(
            store.read_checkpoint_parts().unwrap().unwrap(),
            (
                if new {
                    b"new".to_vec()
                } else {
                    b"old".to_vec()
                },
                vec![vec![if new { 2 } else { 1 }; 1024 * 1024]]
            )
        );
        assert_eq!(
            std::fs::read_dir(root.db().with_extension("checkpoint.d"))
                .unwrap()
                .count(),
            1
        );
    }
}
