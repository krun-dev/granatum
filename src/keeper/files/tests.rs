use super::*;
use redb::Durability;
use std::sync::atomic::AtomicU64;

static NEXT: AtomicU64 = AtomicU64::new(0);
const INDEX: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_log_v2");

struct Root(PathBuf);
impl Root {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "granatum-files-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn db(&self) -> PathBuf {
        self.0.join("metadata.redb")
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn put(store: &LocalStore, key: u64, value: &[u8], separate: bool) -> [u8; 32] {
    let _pin = store.files.pin();
    let mut tx = store.begin_write().unwrap();
    tx.set_durability(Durability::Immediate).unwrap();
    let mut batch = store.files.batch();
    let reference = batch.append(value, separate).unwrap();
    batch.sync().unwrap();
    tx.open_table(INDEX)
        .unwrap()
        .insert(key, reference.as_slice())
        .unwrap();
    tx.commit().unwrap();
    reference
}

#[test]
fn synced_references_reopen_and_unpublished_torn_files_are_reclaimed() {
    let root = Root::new();
    let reference;
    let orphan;
    {
        let store = LocalStore::open(root.db()).unwrap();
        reference = put(&store, 1, b"committed WAL", false);
        let mut batch = store.files.batch();
        orphan = FileRef::decode(&batch.append(b"not published", true).unwrap()).unwrap();
        // Simulate a process dying during the next unreferenced write.
        std::fs::write(store.files.path(orphan.id), b"partial").unwrap();
    }
    let store = LocalStore::open(root.db()).unwrap();
    assert_eq!(store.files.read(&reference).unwrap(), b"committed WAL");
    assert!(!store.gc_files().unwrap());
    assert!(!store.files.path(orphan.id).exists());
    let next = put(&store, 2, b"new WAL", false);
    assert_eq!(store.files.read(&next).unwrap(), b"new WAL");
    assert_eq!(store.files.read(&reference).unwrap(), b"committed WAL");
}

#[test]
fn old_read_transaction_pins_file_until_its_view_is_released() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let reference = put(&store, 1, b"old snapshot", true);
    let reader = store.begin_read().unwrap();
    let old = reader
        .open_table(INDEX)
        .unwrap()
        .get(1)
        .unwrap()
        .unwrap()
        .value()
        .to_vec();
    let mut tx = store.begin_write().unwrap();
    tx.set_durability(Durability::Immediate).unwrap();
    tx.open_table(INDEX).unwrap().remove(1).unwrap();
    tx.commit().unwrap();
    store.files.request_gc();
    assert!(store.gc_files().unwrap());
    assert_eq!(store.files.read(&old).unwrap(), b"old snapshot");
    drop(reader);
    assert!(!store.gc_files().unwrap());
    assert!(store.files.read(&reference).is_err());
}

#[test]
fn large_snapshot_does_not_expand_hot_metadata_pages() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let snapshot = vec![0x79; 24 * 1024 * 1024];
    let reference = put(&store, 1, &snapshot, true);
    const HOT: TableDefinition<&str, &[u8]> = TableDefinition::new("hot-state");
    for value in 0..100u64 {
        let tx = store.begin_write().unwrap();
        {
            let mut table = tx.open_table(HOT).unwrap();
            table.insert("snapshot", reference.as_slice()).unwrap();
            table
                .insert("journal_local_bytes", value.to_be_bytes().as_slice())
                .unwrap();
        }
        tx.commit().unwrap();
    }
    assert!(std::fs::metadata(root.db()).unwrap().len() < 8 * 1024 * 1024);
    assert_eq!(store.files.read(&reference).unwrap(), snapshot);
}

#[test]
fn referenced_torn_payload_and_wrong_frame_boundary_are_rejected() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let encoded = put(&store, 1, b"durable", true);
    let mut reference = FileRef::decode(&encoded).unwrap();
    reference.offset += 1;
    assert!(store.files.read(&reference.encode()).is_err());
    let file = OpenOptions::new()
        .write(true)
        .open(store.files.path(FileRef::decode(&encoded).unwrap().id))
        .unwrap();
    file.set_len(18).unwrap();
    assert!(store.files.read(&encoded).is_err());
}

#[test]
fn missing_payload_directory_is_not_silently_recreated() {
    let root = Root::new();
    {
        let store = LocalStore::open(root.db()).unwrap();
        put(&store, 1, b"durable", true);
    }
    std::fs::remove_dir_all(root.db().with_extension("files")).unwrap();
    assert!(LocalStore::open(root.db()).is_err());
    assert!(!root.db().with_extension("files").exists());
}

#[test]
fn frame_range_reads_are_bounded_by_the_original_published_record() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let first = put(&store, 1, b"abcdef", false);
    put(&store, 2, b"another record", false);
    assert_eq!(store.files.read_range(&first, 2, 3).unwrap(), b"cde");
    assert!(store.files.read_range(&first, 5, 2).is_err());
    assert!(store.files.read_range(&first, u64::MAX, 1).is_err());
}

#[test]
fn pending_file_publication_is_pinned_until_metadata_commit() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let pin = store.files.pin();
    let reference = {
        let mut batch = store.files.batch();
        let value = batch.append(b"awaiting reference commit", true).unwrap();
        batch.sync().unwrap();
        value
    };
    assert!(store.gc_files().unwrap());
    let mut tx = store.begin_write().unwrap();
    tx.set_durability(Durability::Immediate).unwrap();
    tx.open_table(INDEX)
        .unwrap()
        .insert(1, reference.as_slice())
        .unwrap();
    tx.commit().unwrap();
    drop(pin);
    assert!(!store.gc_files().unwrap());
    assert_eq!(
        store.files.read(&reference).unwrap(),
        b"awaiting reference commit"
    );
}

#[test]
fn old_metadata_only_format_is_rejected_without_creating_payload_files() {
    let root = Root::new();
    {
        let db = Database::create(root.db()).unwrap();
        let tx = db.begin_write().unwrap();
        tx.open_table(TableDefinition::<u64, &[u8]>::new("raft_log_v1"))
            .unwrap();
        tx.commit().unwrap();
    }
    assert!(LocalStore::open(root.db()).is_err());
    assert!(!root.db().with_extension("files").exists());
}

#[test]
fn interrupted_empty_bootstrap_is_restartable() {
    let root = Root::new();
    let directory = root.db().with_extension("files");
    std::fs::create_dir(&directory).unwrap();
    std::fs::write(directory.join("FORMAT"), &FORMAT[..5]).unwrap();
    let store = LocalStore::open(root.db()).unwrap();
    let reference = put(&store, 1, b"first durable record", false);
    assert_eq!(
        store.files.read(&reference).unwrap(),
        b"first durable record"
    );
}

#[test]
fn concurrent_reference_retirement_is_not_lost_when_file_gc_finishes() {
    let root = Root::new();
    let store = LocalStore::open(root.db()).unwrap();
    let retained = put(&store, 1, b"keep", true);
    let retired = put(&store, 2, b"retire while GC holds its old view", true);
    assert!(store
        .gc_files_with_hook(|| {
            let mut tx = store.begin_write().unwrap();
            tx.set_durability(Durability::Immediate).unwrap();
            tx.open_table(INDEX).unwrap().remove(2).unwrap();
            tx.commit().unwrap();
            store.files.request_gc();
        })
        .unwrap());
    assert!(!store.gc_files().unwrap());
    assert!(store.files.read(&retired).is_err());
    assert_eq!(store.files.read(&retained).unwrap(), b"keep");
}
