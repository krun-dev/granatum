use super::*;
use crate::model::objects::{digest, ObjectRef};
use crate::storage::objects::TestStore;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;

static NEXT: AtomicU64 = AtomicU64::new(0);
#[derive(Default)]
struct Store {
    data: TestStore,
    calls: Mutex<Vec<(String, u64, u64, Instant)>>,
    hold: Mutex<bool>,
    changed: Condvar,
    fail: AtomicBool,
    panic: AtomicBool,
}
impl ObjectStore for Store {
    fn read_range(
        &self,
        key: &str,
        size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        self.data.read_range(key, size, offset, length)
    }
    fn stream_range(
        &self,
        key: &str,
        size: u64,
        offset: u64,
        length: u64,
        consume: &mut dyn FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        self.calls
            .lock()
            .unwrap()
            .push((key.into(), offset, length, Instant::now()));
        assert!(
            !self.panic.swap(false, Ordering::SeqCst),
            "injected worker panic"
        );
        let bytes = self.data.read_range(key, size, offset, length)?;
        for block in bytes.chunks(BLOCK as usize) {
            consume(block)?;
            let mut hold = self.hold.lock().unwrap();
            while *hold {
                hold = self.changed.wait(hold).unwrap();
            }
            if self.fail.swap(false, Ordering::SeqCst) {
                return Err("injected stream failure".into());
            }
        }
        Ok(())
    }
    fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
        self.data.put_immutable(key, bytes)
    }
    fn read_optional(&self, _: &str, _: usize) -> Result<Option<Vec<u8>>, String> {
        unreachable!()
    }
}
struct Fixture {
    root: PathBuf,
    store: Arc<Store>,
}
impl Fixture {
    fn new() -> Self {
        Self {
            root: std::env::temp_dir().canonicalize().unwrap().join(format!(
                "granatum-fast-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::SeqCst)
            )),
            store: Arc::new(Store::default()),
        }
    }
    fn chunk(&self, key: &str, block: u64) -> ChunkRef {
        let mut bytes = vec![0; HEADER as usize];
        for b in 0..8 {
            bytes.extend(vec![b as u8 + 1; BLOCK as usize]);
        }
        self.store.put_immutable(key, &bytes).unwrap();
        ChunkRef {
            source_lsns: vec![0; 16],
            first: 1 + block as u32 * 16,
            count: 16,
            bundle: ObjectRef {
                key: key.into(),
                size: bytes.len() as u64,
                digest: digest(&bytes),
            },
            offset: HEADER + block * BLOCK,
            checksum: checksum(&vec![block as u8 + 1; BLOCK as usize]),
        }
    }
    fn cache(&self, capacity: u64) -> Arc<WindowCache> {
        Arc::new(
            WindowCache::open(
                &self.root,
                "bucket/root".into(),
                capacity,
                4 * BLOCK,
                100,
                self.store.clone(),
            )
            .unwrap(),
        )
    }
    fn release(&self) {
        *self.store.hold.lock().unwrap() = false;
        self.store.changed.notify_all();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.release();
        let _ = fs::remove_dir_all(&self.root);
    }
}
fn drain(cache: &WindowCache) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut state = cache.0.state.lock().unwrap();
    while state.stats.active > 0 {
        assert!(Instant::now() < deadline, "worker did not drain");
        state = cache
            .0
            .changed
            .wait_timeout(state, Duration::from_millis(50))
            .unwrap()
            .0;
    }
}

#[test]
fn target_first_returns_before_tail_and_coalesces_waiters_without_blocking_other_object() {
    let f = Fixture::new();
    let chunk = f.chunk("a", 2);
    let other = f.chunk("b", 3);
    *f.store.hold.lock().unwrap() = true;
    let cache = f.cache(8 * BLOCK);
    let (tx, rx) = mpsc::channel();
    let worker = {
        let (cache, chunk) = (cache.clone(), chunk.clone());
        std::thread::spawn(move || tx.send(cache.read(&chunk)).unwrap())
    };
    let early = rx.recv_timeout(Duration::from_secs(2));
    if early.is_err() {
        f.release();
    }
    assert_eq!(early.unwrap().unwrap(), vec![3; BLOCK as usize]);
    assert_eq!(cache.stats().active, 1);
    assert_eq!(cache.read(&chunk).unwrap(), vec![3; BLOCK as usize]);
    let (tx, rx) = mpsc::channel();
    let second = {
        let cache = cache.clone();
        std::thread::spawn(move || tx.send(cache.read(&other)).unwrap())
    };
    let early_other = rx.recv_timeout(Duration::from_secs(2));
    f.release();
    assert_eq!(early_other.unwrap().unwrap(), vec![4; BLOCK as usize]);
    worker.join().unwrap();
    second.join().unwrap();
    drain(&cache);
    let calls = f.store.calls.lock().unwrap();
    assert_eq!(calls.len(), 4); // suffix + prefix per window, no waiter GET.
    assert_eq!(calls[0].1, chunk.offset);
    assert_eq!(cache.stats().bytes, 8 * BLOCK);
    assert!(cache.stats().joined >= 1);
    assert!(cache.stats().early_returns >= 3);
}

#[test]
fn beginning_middle_and_end_of_object_reuse_windows_after_restart() {
    let f = Fixture::new();
    let chunks: Vec<_> = [0, 3, 4, 7].into_iter().map(|b| f.chunk("a", b)).collect();
    let cache = f.cache(8 * BLOCK);
    for chunk in &chunks {
        assert_eq!(
            cache.read(chunk).unwrap()[0],
            (chunk.first - 1) as u8 / 16 + 1
        );
    }
    drain(&cache);
    assert_eq!(cache.stats().gets, 2); // started at each window's beginning.
    assert_eq!(cache.stats().resident_bytes, 8 * BLOCK);
    drop(cache);
    let cache = f.cache(8 * BLOCK);
    for chunk in &chunks {
        cache.read(chunk).unwrap();
    }
    assert_eq!(cache.stats().gets, 0);
    assert_eq!(cache.stats().hits, 4);
}

#[test]
fn late_failure_preserves_verified_return_but_never_publishes_partial_file() {
    let f = Fixture::new();
    let chunk = f.chunk("a", 1);
    let missing = f.chunk("a", 0);
    *f.store.hold.lock().unwrap() = true;
    f.store.fail.store(true, Ordering::SeqCst);
    let cache = f.cache(4 * BLOCK);
    let (tx, rx) = mpsc::channel();
    let worker = {
        let (cache, chunk) = (cache.clone(), chunk.clone());
        std::thread::spawn(move || tx.send(cache.read(&chunk)).unwrap())
    };
    let result = rx.recv_timeout(Duration::from_secs(2));
    f.release();
    assert_eq!(result.unwrap().unwrap(), vec![2; BLOCK as usize]);
    worker.join().unwrap();
    drain(&cache);
    assert_eq!(cache.stats().resident_bytes, 0);
    assert_eq!(cache.stats().failures, 1);
    cache.read(&missing).unwrap();
    drain(&cache);
    assert_eq!(cache.stats().resident_bytes, 4 * BLOCK);
}

#[test]
fn trusted_checksum_rejects_corrupt_network_and_disk_bytes() {
    let f = Fixture::new();
    let chunk = f.chunk("a", 0);
    let cache = f.cache(4 * BLOCK);
    f.store.data.0.lock().unwrap().get_mut("a").unwrap()[HEADER as usize] ^= 1;
    assert!(cache.read(&chunk).is_err());
    drain(&cache);
    assert_eq!(cache.stats().resident_bytes, 0);
    f.store.data.0.lock().unwrap().get_mut("a").unwrap()[HEADER as usize] ^= 1;
    cache.read(&chunk).unwrap();
    drain(&cache);
    let path = cache.0.root.join(cache.0.name(&chunk, HEADER, 4 * BLOCK));
    fs::write(&path, vec![9; 4 * BLOCK as usize]).unwrap();
    cache.read(&chunk).unwrap();
    drain(&cache);
    assert_eq!(cache.stats().corruptions, 2);
    drop(cache);
    fs::write(path, vec![9; 4 * BLOCK as usize]).unwrap();
    let cache = f.cache(4 * BLOCK);
    cache.read(&chunk).unwrap();
    drain(&cache);
    assert_eq!(cache.stats().corruptions, 1);
}

#[test]
fn disk_budget_eviction_identity_and_rate_limit() {
    let f = Fixture::new();
    let cache = f.cache(4 * BLOCK);
    for b in [1, 5, 1] {
        cache.read(&f.chunk("a", b)).unwrap();
        drain(&cache);
        assert!(cache.stats().resident_bytes + cache.stats().reserved_bytes <= 4 * BLOCK);
    }
    assert_eq!(cache.stats().gets, 6);
    assert_eq!(cache.stats().evictions, 2);
    let calls = f.store.calls.lock().unwrap();
    for pair in calls.windows(2) {
        assert!(pair[1].3.duration_since(pair[0].3) >= Duration::from_millis(8));
    }
    drop(calls);
    drop(cache);
    let cache = WindowCache::open(
        &f.root,
        "different namespace".into(),
        4 * BLOCK,
        4 * BLOCK,
        100,
        f.store.clone(),
    )
    .unwrap();
    cache.read(&f.chunk("a", 1)).unwrap();
    drain(&cache);
    assert_eq!(cache.stats().gets, 2);
}

#[test]
fn panic_short_stream_and_install_error_release_waiters_and_reservations() {
    let f = Fixture::new();
    let chunk = f.chunk("a", 0);
    let cache = f.cache(4 * BLOCK);
    f.store.panic.store(true, Ordering::SeqCst);
    assert!(cache.read(&chunk).is_err());
    drain(&cache);
    assert_eq!(cache.stats().reserved_bytes, 0);
    let part = cache.0.root.join(
        cache
            .0
            .name(&chunk, HEADER, 4 * BLOCK)
            .replace(".window", ".part"),
    );
    fs::write(part, b"incomplete").unwrap();
    assert_eq!(cache.read(&chunk).unwrap(), vec![1; BLOCK as usize]);
    drain(&cache);
    assert_eq!(cache.stats().install_failures, 1);
    assert!(!cache.accepts(&chunk));
    assert_eq!(cache.stats().resident_bytes, 0);
}

#[test]
fn ownership_orphan_cleanup_and_path_safety() {
    let f = Fixture::new();
    let cache = f.cache(4 * BLOCK);
    assert!(WindowCache::open(
        &f.root,
        "bucket/root".into(),
        4 * BLOCK,
        4 * BLOCK,
        100,
        f.store.clone()
    )
    .is_err());
    drop(cache);
    let part = f.root.join(format!("{}.part", "a".repeat(64)));
    fs::write(&part, b"incomplete").unwrap();
    drop(f.cache(4 * BLOCK));
    assert!(!part.exists());
    fs::write(f.root.join("user-file"), b"preserve").unwrap();
    assert!(WindowCache::open(
        &f.root,
        "bucket/root".into(),
        4 * BLOCK,
        4 * BLOCK,
        100,
        f.store.clone()
    )
    .is_err());
    assert_eq!(fs::read(f.root.join("user-file")).unwrap(), b"preserve");
}

#[test]
fn shutdown_releases_ownership_even_if_finished_worker_retains_shared_state() {
    let f = Fixture::new();
    let cache = f.cache(4 * BLOCK);
    cache.read(&f.chunk("a", 0)).unwrap();
    drain(&cache);
    let finished_worker = cache.0.clone();
    drop(cache);
    let reopened = f.cache(4 * BLOCK);
    drop(finished_worker);
    assert!(WindowCache::open(
        &f.root,
        "bucket/root".into(),
        4 * BLOCK,
        4 * BLOCK,
        100,
        f.store.clone()
    )
    .is_err());
    reopened.read(&f.chunk("a", 0)).unwrap();
    assert_eq!(reopened.stats().gets, 0);
}
