use super::*;
use crate::model::objects::{checksum, digest};
use crate::storage::objects::TestStore;
use std::io::{Seek, SeekFrom};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{atomic::AtomicBool, Arc, Barrier};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture {
    root: PathBuf,
    store: Arc<CountingStore>,
}
#[derive(Default)]
struct CountingStore {
    data: TestStore,
    reads: AtomicU64,
    short: AtomicBool,
}
impl ObjectStore for CountingStore {
    fn read_range(
        &self,
        key: &str,
        size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(5));
        let mut bytes = self.data.read_range(key, size, offset, length)?;
        if self.short.swap(false, Ordering::SeqCst) {
            bytes.pop();
        }
        Ok(bytes)
    }
    fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
        self.data.put_immutable(key, bytes)
    }
    fn read_optional(&self, _: &str, _: usize) -> Result<Option<Vec<u8>>, String> {
        unreachable!()
    }
}
impl Fixture {
    fn new() -> Self {
        Self {
            root: std::env::temp_dir().canonicalize().unwrap().join(format!(
                "granatum-object-cache-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::SeqCst)
            )),
            store: Arc::new(CountingStore::default()),
        }
    }
    fn object(&self, key: &str, byte: u8, size: usize) -> ObjectRef {
        let bytes = vec![byte; size];
        self.store.put_immutable(key, &bytes).unwrap();
        ObjectRef {
            key: key.into(),
            size: size as u64,
            digest: digest(&bytes),
        }
    }
    fn cache(&self, capacity: u64) -> Arc<ObjectCache> {
        Arc::new(ObjectCache::open(&self.root, "bucket/root".into(), capacity).unwrap())
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn concurrent_misses_download_once_and_restart_reuses_verified_disk_bytes() {
    let f = Fixture::new();
    let object = f.object("bundle", 7, 140_000);
    let cache = f.cache(200_000);
    let barrier = Arc::new(Barrier::new(12));
    std::thread::scope(|scope| {
        for _ in 0..12 {
            let (barrier, cache, object, store) = (
                barrier.clone(),
                cache.clone(),
                object.clone(),
                f.store.clone(),
            );
            scope.spawn(move || {
                barrier.wait();
                assert_eq!(
                    cache.read(store, &object, 65530, 20, None).unwrap(),
                    vec![7; 20]
                );
            });
        }
    });
    assert_eq!(f.store.reads.load(Ordering::SeqCst), 1);
    assert_eq!(cache.stats().download_bytes, object.size);
    assert_eq!(cache.stats().resident_bytes, object.size);
    drop(cache);
    let cache = f.cache(200_000);
    assert_eq!(
        cache
            .read(f.store.clone(), &object, 139990, 10, None)
            .unwrap(),
        vec![7; 10]
    );
    assert_eq!(cache.stats().downloads, 0);
    assert_eq!(f.store.reads.load(Ordering::SeqCst), 1);
}

#[test]
fn short_and_wrong_digest_downloads_never_publish_and_can_retry() {
    let f = Fixture::new();
    let object = f.object("index", 3, 100);
    let cache = f.cache(200);
    f.store.short.store(true, Ordering::SeqCst);
    assert!(cache.read(f.store.clone(), &object, 0, 10, None).is_err());
    assert_eq!(cache.stats().resident_bytes, 0);
    let mut wrong = object.clone();
    wrong.digest = digest(&[4; 100]);
    assert!(cache.read(f.store.clone(), &wrong, 0, 10, None).is_err());
    assert!(!f.root.join(cache.name(&wrong)).exists());
    assert_eq!(
        cache.read(f.store.clone(), &object, 0, 10, None).unwrap(),
        vec![3; 10]
    );
    assert_eq!(cache.stats().downloads, 3);
}

#[test]
fn corruption_is_refetched_both_during_residency_and_after_restart() {
    let f = Fixture::new();
    let object = f.object("bundle", 5, 140_000);
    let cache = f.cache(200_000);
    cache.read(f.store.clone(), &object, 0, 10, None).unwrap();
    let path = f.root.join(cache.name(&object));
    let corrupt = || {
        let mut file = OpenOptions::new().write(true).open(&path).unwrap();
        file.seek(SeekFrom::Start(70_000)).unwrap();
        file.write_all(&[9]).unwrap();
    };
    corrupt();
    assert_eq!(
        cache
            .read(f.store.clone(), &object, 69_999, 10, None)
            .unwrap(),
        vec![5; 10]
    );
    assert_eq!(cache.stats().corruptions, 1);
    drop(cache);
    corrupt();
    let cache = f.cache(200_000);
    assert_eq!(
        cache.read(f.store.clone(), &object, 0, 10, None).unwrap(),
        vec![5; 10]
    );
    assert_eq!(cache.stats().corruptions, 1);
    assert_eq!(f.store.reads.load(Ordering::SeqCst), 3);
}

#[test]
fn retaining_a_new_object_evicts_a_single_entry_when_needed() {
    let f = Fixture::new();
    let old = f.object("old", 1, 100);
    let new = f.object("new", 2, 100);
    let cache = f.cache(100);
    cache.retain(&old, &[1; 100]);
    assert_eq!(cache.lookup(&old, 90, 1).unwrap(), Some(vec![1]));
    cache.retain(&new, &[2; 100]);
    assert_eq!(cache.lookup(&old, 90, 1).unwrap(), None);
    assert_eq!(cache.lookup(&new, 90, 1).unwrap(), Some(vec![2]));
    assert_eq!(cache.stats().resident_bytes, 100);
}

#[test]
fn lru_budget_includes_download_space_and_is_reapplied_on_restart() {
    let f = Fixture::new();
    let a = f.object("a", 1, 100);
    let b = f.object("b", 2, 100);
    let c = f.object("c", 3, 100);
    let cache = f.cache(200);
    for object in [&a, &b, &a, &c] {
        cache.read(f.store.clone(), object, 0, 1, None).unwrap();
    }
    assert_eq!(cache.stats().resident_bytes, 200);
    assert_eq!(cache.stats().evictions, 1);
    assert!(f.root.join(cache.name(&a)).exists());
    assert!(!f.root.join(cache.name(&b)).exists());
    drop(cache);
    let cache = f.cache(100);
    assert_eq!(cache.stats().resident_bytes, 100);
    assert_eq!(cache.stats().evictions, 1);
    assert!(!cache.accepts(&ObjectRef {
        size: 101,
        ..a.clone()
    }));
    assert!(!cache.accepts(&ObjectRef {
        size: MAX_OBJECT_BYTES + 1,
        ..a
    }));
}

#[test]
fn namespace_and_object_identity_prevent_stale_reuse() {
    let f = Fixture::new();
    let a = f.object("same-key", 1, 100);
    let cache = f.cache(1000);
    cache.read(f.store.clone(), &a, 0, 1, None).unwrap();
    let name = cache.name(&a);
    drop(cache);
    let cache = Arc::new(ObjectCache::open(&f.root, "other-bucket/root".into(), 1000).unwrap());
    assert_ne!(name, cache.name(&a));
    cache.read(f.store.clone(), &a, 0, 1, None).unwrap();
    let mut b = a.clone();
    b.digest = digest(&[2; 100]);
    f.store
        .data
        .0
        .lock()
        .unwrap()
        .insert(b.key.clone(), vec![2; 100]);
    assert_ne!(cache.name(&a), cache.name(&b));
    assert_eq!(
        cache.read(f.store.clone(), &b, 0, 1, None).unwrap(),
        vec![2]
    );
    assert_eq!(f.store.reads.load(Ordering::SeqCst), 3);
}

#[test]
fn exclusive_owner_orphan_cleanup_and_unknown_path_protection() {
    let f = Fixture::new();
    let cache = f.cache(100);
    assert!(ObjectCache::open(&f.root, "bucket/root".into(), 100).is_err());
    drop(cache);
    let part = f.root.join(format!("{}.part", "a".repeat(64)));
    fs::write(&part, b"incomplete").unwrap();
    drop(f.cache(100));
    assert!(!part.exists());
    let unknown = f.root.join("user-data");
    fs::write(&unknown, b"preserve").unwrap();
    assert!(ObjectCache::open(&f.root, "bucket/root".into(), 100).is_err());
    assert_eq!(fs::read(&unknown).unwrap(), b"preserve");
}

#[test]
fn failed_disk_install_disables_whole_object_downloads() {
    let f = Fixture::new();
    let object = f.object("bundle", 5, 100);
    let cache = f.cache(1000);
    // Simulate an install I/O failure without depending on user permissions.
    let part = f.root.join(cache.name(&object).replace(".blob", ".part"));
    fs::write(part, b"incomplete").unwrap();
    assert!(cache.read(f.store.clone(), &object, 5, 10, None).is_err());
    assert_eq!(cache.stats().install_failures, 1);
    assert_eq!(cache.stats().resident_bytes, 0);
    assert!(!cache.accepts(&object));
}

#[cfg(unix)]
#[test]
fn symlink_cache_paths_are_rejected_without_touching_target() {
    let f = Fixture::new();
    fs::create_dir_all(&f.root).unwrap();
    let target = f.root.join("target");
    fs::create_dir(&target).unwrap();
    let link = f.root.join("link");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    assert!(ObjectCache::open(&link, "bucket/root".into(), 100).is_err());
    assert_eq!(fs::read_dir(target).unwrap().count(), 0);
}

struct PausedStore {
    resume: Mutex<Receiver<()>>,
    prefix_written: SyncSender<()>,
}
impl ObjectStore for PausedStore {
    fn stream_immutable(
        &self,
        _: &ObjectRef,
        consume: &mut dyn FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        consume(&[7; 65536])?;
        self.prefix_written.send(()).unwrap();
        self.resume
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .map_err(|e| format!("waiting to resume stream: {e}"))?;
        consume(&[9; 8])
    }
    fn read_range(&self, _: &str, _: u64, _: u64, _: u64) -> Result<Vec<u8>, String> {
        unreachable!()
    }
    fn put_immutable(&self, _: &str, _: &[u8]) -> Result<(), String> {
        unreachable!()
    }
    fn read_optional(&self, _: &str, _: usize) -> Result<Option<Vec<u8>>, String> {
        unreachable!()
    }
}

#[test]
fn background_range_miss_returns_before_tail_and_reuses_the_download() {
    let f = Fixture::new();
    let cache = f.cache(100_000);
    let mut bytes = vec![7; 65536];
    bytes.extend_from_slice(&[9; 8]);
    let object = ObjectRef {
        key: "paused".into(),
        size: bytes.len() as u64,
        digest: digest(&bytes),
    };
    let (resume, paused) = mpsc::sync_channel(1);
    let (prefix_written, prefix) = mpsc::sync_channel(1);
    let store = Arc::new(PausedStore {
        resume: Mutex::new(paused),
        prefix_written,
    });

    // The range starts in the written prefix and ends in the gated tail.
    let expected = &bytes[65532..65540];
    let read = || {
        cache.try_read_or_start_background(
            store.clone(),
            &object,
            65532,
            8,
            Some(checksum(expected)),
        )
    };
    assert_eq!(read().unwrap(), None);
    prefix.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(read().unwrap(), None);
    resume.send(()).unwrap();
    cache.wait_for_download();
    assert_eq!(read().unwrap().as_deref(), Some(expected));
    assert_eq!(cache.stats().downloads, 1);
}

#[test]
fn verified_prefix_is_readable_before_tail_and_bad_tail_stays_uncached() {
    let f = Fixture::new();
    let cache = f.cache(100_000);
    let object = ObjectRef {
        key: "paused".into(),
        size: 65544,
        digest: digest(&[7; 65544]),
    };
    let (resume, paused) = mpsc::sync_channel(1);
    let (prefix_written, prefix) = mpsc::sync_channel(1);
    let store = Arc::new(PausedStore {
        resume: Mutex::new(paused),
        prefix_written,
    });
    let (got, result) = mpsc::sync_channel(1);
    let reader = {
        let (cache, store, object) = (cache.clone(), store.clone(), object.clone());
        std::thread::spawn(move || {
            let bytes = cache.read(store, &object, 10, 18, Some(checksum(&[7; 18])));
            got.send(bytes).unwrap();
        })
    };
    let timeout = Duration::from_secs(5);
    let paused = prefix.recv_timeout(timeout);
    let early = result.recv_timeout(timeout);
    let bad_chunk = cache.read(store, &object, 10, 18, Some(checksum(&[8; 18])));
    let download = cache
        .download
        .active
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    resume.send(()).unwrap();
    reader.join().unwrap();
    paused.unwrap();
    assert_eq!(early.unwrap().unwrap(), vec![7; 18]);
    assert!(bad_chunk.is_err());
    assert!(download.read(65536, 8, None).is_err());
    assert_eq!(cache.stats().downloads, 1);
    assert_eq!(cache.stats().resident_bytes, 0);
    assert!(!f.root.join(cache.name(&object)).exists());
}
