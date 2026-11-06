use super::*;
use std::sync::atomic::AtomicU64;
const INDEX: TableDefinition<u64, &[u8]> = TableDefinition::new("file_store_test_index");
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
fn put(store: &LocalStore, key: u64, bytes: &[u8]) -> [u8; 48] {
    let _pin = store.files.pin();
    let reference = store.files.batch().append(bytes).unwrap();
    let tx = store.begin_write().unwrap();
    tx.open_table(INDEX)
        .unwrap()
        .insert(key, reference.as_slice())
        .unwrap();
    tx.commit().unwrap();
    reference
}
#[test]
fn metadata_and_payloads_are_volatile_and_do_not_write_the_checkpoint() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let baseline = std::fs::read(root.db()).unwrap();
    put(&store, 1, &vec![3; 1024 * 1024]);
    assert_eq!(std::fs::read(root.db()).unwrap(), baseline);
    assert_eq!(std::fs::read_dir(&root.0).unwrap().count(), 1);
    assert_eq!(store.memory_bytes().1, 1024 * 1024);
    drop(store);
    let reopened = LocalStore::open(root.db()).unwrap();
    assert_eq!(reopened.memory_bytes().1, 0);
    assert!(reopened.read_checkpoint().unwrap().is_none());
}
#[test]
fn mvcc_reader_pins_payload_until_its_view_is_released() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let reference = put(&store, 1, b"old snapshot");
    let reader = store.begin_read().unwrap();
    let tx = store.begin_write().unwrap();
    tx.open_table(INDEX).unwrap().remove(1).unwrap();
    tx.commit().unwrap();
    store.files.request_gc();
    assert!(store.gc_files().unwrap());
    assert_eq!(store.files.read(&reference).unwrap(), b"old snapshot");
    drop(reader);
    assert!(!store.gc_files().unwrap());
    assert!(store.files.read(&reference).is_err());
}
#[test]
fn newer_overlapping_readers_do_not_keep_retired_payloads_alive() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let reference = put(&store, 1, &vec![7; 1024 * 1024]);
    let old = store.begin_read().unwrap();
    let tx = store.begin_write().unwrap();
    tx.open_table(INDEX).unwrap().remove(1).unwrap();
    tx.commit().unwrap();
    store.files.request_gc();
    assert!(store.gc_files().unwrap());
    let newer = store.begin_read().unwrap();
    assert!(newer.open_table(INDEX).unwrap().get(1).unwrap().is_none());
    assert_eq!(store.files.read(&reference).unwrap().len(), 1024 * 1024);
    drop(old);
    // There is always a reader, but the remaining view cannot reference the
    // retired payload. Requiring a globally reader-free instant leaks backlog.
    assert!(!store.gc_files().unwrap());
    assert_eq!(store.memory_bytes().1, 0);
    drop(newer);
}
#[test]
fn payload_published_after_gc_cut_is_not_reclaimed_from_an_older_scan() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    put(&store, 1, b"before cut");
    store.files.request_gc();
    let mut added = None;
    store
        .gc_files_with_hook(|| {
            added = Some(put(&store, 2, b"after cut"));
            store.files.request_gc();
        })
        .unwrap();
    assert_eq!(store.files.read(&added.unwrap()).unwrap(), b"after cut");
    assert!(!store.gc_files().unwrap());
}
#[test]
fn shared_slices_are_bounded_and_pin_their_original_payload() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let reference = put(&store, 1, b"header:command:tail");
    let slice = FileRef::decode(&reference).unwrap().slice(7, 7).unwrap();
    assert_eq!(store.files.read(&slice).unwrap(), b"command");
    assert!(store.files.read_range(&slice, 6, 2).is_err());
    assert!(store.files.read_range(&slice, u64::MAX, 1).is_err());
    let tx = store.begin_write().unwrap();
    {
        let mut table = tx.open_table(INDEX).unwrap();
        table.remove(1).unwrap();
        table.insert(2, slice.as_slice()).unwrap();
    }
    tx.commit().unwrap();
    store.files.request_gc();
    store.gc_files().unwrap();
    assert_eq!(store.files.read(&slice).unwrap(), b"command");
}
#[test]
fn pending_publication_and_gc_requests_during_scan_are_not_lost() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let pin = store.files.pin();
    let reference = store.files.batch().append(b"pending").unwrap();
    store.files.request_gc();
    assert!(store.gc_files().unwrap());
    let tx = store.begin_write().unwrap();
    tx.open_table(INDEX)
        .unwrap()
        .insert(1, reference.as_slice())
        .unwrap();
    tx.commit().unwrap();
    drop(pin);
    assert!(store
        .gc_files_with_hook(|| store.files.request_gc())
        .unwrap());
    assert!(!store.gc_files().unwrap());
    assert_eq!(store.files.read(&reference).unwrap(), b"pending");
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
    reopened.note_checkpoint(Some(10));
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
fn shared_event_buffer_survives_owner_release_without_copying_or_losing_capacity_accounting() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let mut buffer = Vec::with_capacity(8192);
    buffer.extend_from_slice(&[7; 4096]);
    let capacity = buffer.capacity();
    let mut shared = Arc::new(buffer);
    let pointer = shared.as_ptr();
    let pin = store.files.pin();
    let reference = store.files.batch().append_shared(shared.clone()).unwrap();
    let id = FileRef::decode(&reference).unwrap().id;
    assert_eq!(
        store.files.writer.lock().unwrap().blobs[&id].as_ptr(),
        pointer
    );
    assert_eq!(store.files.memory_bytes(), capacity);
    // Copy-on-write in the producer cannot mutate the published arena blob.
    Arc::make_mut(&mut shared)[0] = 9;
    drop(shared);
    assert_eq!(store.files.read(&reference).unwrap(), vec![7; 4096]);
    store.files.request_gc();
    assert!(store.gc_files().unwrap());
    assert_eq!(store.files.read(&reference).unwrap(), vec![7; 4096]);
    drop(pin);
    assert!(!store.gc_files().unwrap());
    assert!(store.files.read(&reference).is_err());
    assert_eq!(store.files.memory_bytes(), 0);
}
