use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize};

struct Store {
    size: u64,
    calls: AtomicUsize,
    short: AtomicBool,
    observed: Mutex<Option<mpsc::Sender<(u64, u64)>>>,
}
impl ObjectStore for Store {
    fn read_range(&self, _: &str, size: u64, offset: u64, length: u64) -> Result<Vec<u8>, String> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if size != self.size || offset + length > size {
            return Err("bad object range".into());
        }
        if let Some(sender) = self.observed.lock().unwrap().as_ref() {
            let _ = sender.send((offset, length));
        }
        let len = length as usize - usize::from(self.short.swap(false, Ordering::AcqRel));
        Ok((0..len)
            .map(|i| ((offset + i as u64) / 4096 % 251) as u8)
            .collect())
    }
    fn put_immutable(&self, _: &str, _: &[u8]) -> Result<(), String> {
        unreachable!()
    }
    fn read_optional(&self, _: &str, _: usize) -> Result<Option<Vec<u8>>, String> {
        unreachable!()
    }
}
fn object(size: u64) -> ObjectRef {
    ObjectRef {
        key: "segment".into(),
        size,
        digest: [1; 32],
    }
}
fn fixture(size: u64) -> (Arc<Store>, RangeCache) {
    let store = Arc::new(Store {
        size,
        calls: AtomicUsize::new(0),
        short: AtomicBool::new(false),
        observed: Mutex::new(None),
    });
    let cache = RangeCache::compaction(store.clone(), Arc::new(RangeStats::default()), None);
    (store, cache)
}
#[test]
fn logical_batches_share_physical_windows_and_clip_at_eof() {
    let size = COMPACTION_WINDOW_BYTES + 123;
    let (store, cache) = fixture(size);
    assert_eq!(
        cache.read(&object(size), 4096, 4096, false).unwrap(),
        vec![1; 4096]
    );
    assert_eq!(
        cache.read(&object(size), 8192, 4096, false).unwrap(),
        vec![2; 4096]
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), 1);
    let bytes = cache
        .read(&object(size), COMPACTION_WINDOW_BYTES - 3, 126, false)
        .unwrap();
    assert_eq!(bytes.len(), 126);
    assert_eq!(
        &bytes[..3],
        &[((COMPACTION_WINDOW_BYTES - 1) / 4096 % 251) as u8; 3]
    );
    assert_eq!(
        &bytes[3..],
        &[((COMPACTION_WINDOW_BYTES / 4096) % 251) as u8; 123]
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), 2);
    assert!(cache.read(&object(size), size, 1, false).is_err());
    assert!(cache.read(&object(size), u64::MAX, 2, false).is_err());
}
#[test]
fn concurrent_misses_issue_one_get_and_do_not_reuse_other_object_sizes() {
    let (store, cache) = fixture(COMPACTION_WINDOW_BYTES);
    let barrier = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let cache = &cache;
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                assert_eq!(
                    cache
                        .read(&object(COMPACTION_WINDOW_BYTES), 0, 4096, false)
                        .unwrap(),
                    vec![0; 4096]
                );
            });
        }
    });
    assert_eq!(store.calls.load(Ordering::Relaxed), 1);
    assert!(cache
        .read(&object(COMPACTION_WINDOW_BYTES - 1), 0, 1, false)
        .is_err());
    assert_eq!(store.calls.load(Ordering::Relaxed), 2);
}
#[test]
fn failed_or_short_fetch_is_not_cached() {
    let (store, cache) = fixture(4096);
    store.short.store(true, Ordering::Release);
    assert!(cache.read(&object(4096), 0, 4096, false).is_err());
    assert_eq!(
        cache.read(&object(4096), 0, 4096, false).unwrap(),
        vec![0; 4096]
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), 2);
}
#[test]
fn sequential_read_starts_next_window_without_a_demand_for_it() {
    let size = COMPACTION_WINDOW_BYTES * 2;
    let (store, cache) = fixture(size);
    let (sender, receiver) = mpsc::channel();
    *store.observed.lock().unwrap() = Some(sender);
    cache
        .read(&object(size), COMPACTION_WINDOW_BYTES * 3 / 4, 4096, false)
        .unwrap();
    assert_eq!(
        receiver
            .recv_timeout(std::time::Duration::from_secs(3))
            .unwrap(),
        (0, COMPACTION_WINDOW_BYTES)
    );
    assert_eq!(
        receiver
            .recv_timeout(std::time::Duration::from_secs(3))
            .unwrap(),
        (COMPACTION_WINDOW_BYTES, COMPACTION_WINDOW_BYTES)
    );
    cache
        .read(&object(size), COMPACTION_WINDOW_BYTES, 4096, false)
        .unwrap();
    assert_eq!(store.calls.load(Ordering::Relaxed), 2);
}
#[test]
fn physical_cache_evicts_with_a_fixed_byte_budget() {
    let size = COMPACTION_WINDOW_BYTES * (COMPACTION_WINDOWS as u64 + 2);
    let (store, cache) = fixture(size);
    for i in 0..COMPACTION_WINDOWS + 2 {
        cache
            .read(&object(size), i as u64 * COMPACTION_WINDOW_BYTES, 1, false)
            .unwrap();
    }
    let state = cache.shared.state.lock().unwrap();
    let entries = &state.entries;
    assert_eq!(entries.len(), COMPACTION_WINDOWS);
    assert_eq!(
        entries
            .iter()
            .map(|e| e.bytes.as_ref().unwrap().len())
            .sum::<usize>(),
        COMPACTION_WINDOWS * COMPACTION_WINDOW_BYTES as usize
    );
    drop(state);
    cache.read(&object(size), 0, 1, false).unwrap();
    assert_eq!(store.calls.load(Ordering::Relaxed), COMPACTION_WINDOWS + 3);
}

#[test]
fn dropping_prefetch_wakes_demand_waiters_without_caching_an_error() {
    struct Blocking {
        started: mpsc::Sender<()>,
        release: Mutex<mpsc::Receiver<()>>,
    }
    impl ObjectStore for Blocking {
        fn read_range(&self, _: &str, _: u64, _: u64, length: u64) -> Result<Vec<u8>, String> {
            self.started.send(()).unwrap();
            self.release.lock().unwrap().recv().unwrap();
            Ok(vec![0; length as usize])
        }
        fn put_immutable(&self, _: &str, _: &[u8]) -> Result<(), String> {
            unreachable!()
        }
        fn read_optional(&self, _: &str, _: usize) -> Result<Option<Vec<u8>>, String> {
            unreachable!()
        }
    }
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let cache = RangeCache::compaction(
        Arc::new(Blocking {
            started: started_tx,
            release: Mutex::new(release_rx),
        }),
        Arc::default(),
        None,
    );
    let range = Range {
        object: object(4096),
        offset: 0,
        length: 4096,
    };
    let shared = cache.shared.clone();
    let first = range.clone();
    let reading = std::thread::spawn(move || shared.fetch(first, false, false));
    started_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    let shared = cache.shared.clone();
    let (result_tx, result_rx) = mpsc::channel();
    let waiting = std::thread::spawn(move || {
        result_tx.send(shared.fetch(range, false, false)).unwrap();
    });
    drop(cache);
    let result = result_rx.recv_timeout(std::time::Duration::from_secs(2));
    release_tx.send(()).unwrap();
    reading.join().unwrap().unwrap();
    waiting.join().unwrap();
    assert!(result.expect("cancellation did not wake demand").is_err());
    assert!(
        started_rx.try_recv().is_err(),
        "cancelled demand launched another GET"
    );
}
