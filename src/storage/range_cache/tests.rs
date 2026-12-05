use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Default)]
struct Store {
    reads: Mutex<Vec<(u64, u64)>>,
    short: AtomicBool,
    active: AtomicUsize,
    peak: AtomicUsize,
}
impl ObjectStore for Store {
    fn read_range(&self, _: &str, size: u64, offset: u64, length: u64) -> Result<Vec<u8>, String> {
        assert!(offset + length <= size);
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        self.reads.lock().unwrap().push((offset, length));
        std::thread::sleep(std::time::Duration::from_millis(5));
        self.active.fetch_sub(1, Ordering::SeqCst);
        let length = length as usize - usize::from(self.short.swap(false, Ordering::SeqCst));
        Ok((0..length)
            .map(|i| ((offset + i as u64) % 251) as u8)
            .collect())
    }
    fn put_immutable(&self, _: &str, _: &[u8]) -> Result<(), String> {
        unreachable!()
    }
    fn read_optional(&self, _: &str, _: usize) -> Result<Option<Vec<u8>>, String> {
        unreachable!()
    }
}
fn fixture() -> (Arc<Store>, RangeCache, ObjectRef) {
    let store = Arc::new(Store::default());
    let cache = RangeCache::new(store.clone(), Arc::default(), None);
    (
        store,
        cache,
        ObjectRef {
            key: "immutable".into(),
            size: 32 * 1024 * 1024,
            digest: [1; 32],
        },
    )
}
#[test]
fn random_reads_remain_narrow_reuse_subranges_and_isolate_object_identity() {
    let (store, cache, object) = fixture();
    let bytes = cache.read(&object, 123, 4096, false).unwrap();
    assert_eq!(cache.read(&object, 124, 10, false).unwrap(), bytes[1..11]);
    assert_eq!(*store.reads.lock().unwrap(), vec![(123, 4096)]);
    assert!(cache.worker.lock().unwrap().is_none());
    let mut other = object.clone();
    other.digest = [2; 32];
    cache.read(&other, 123, 4096, false).unwrap();
    other.size -= 1;
    cache.read(&other, 123, 4096, false).unwrap();
    other.key = "other".into();
    cache.read(&other, 123, 4096, false).unwrap();
    assert_eq!(store.reads.lock().unwrap().len(), 4);
}
#[test]
fn concurrent_misses_coalesce_and_distinct_ranges_have_bounded_io() {
    let (store, cache, object) = fixture();
    let barrier = std::sync::Barrier::new(12);
    std::thread::scope(|s| {
        for _ in 0..12 {
            s.spawn(|| {
                barrier.wait();
                cache.read(&object, 0, 4096, false).unwrap();
            });
        }
    });
    assert_eq!(store.reads.lock().unwrap().len(), 1);
    std::thread::scope(|s| {
        for i in 1..=12 {
            let (cache, object) = (&cache, &object);
            s.spawn(move || {
                cache.read(object, i * 4096, 4096, false).unwrap();
            });
        }
    });
    assert!(store.peak.load(Ordering::SeqCst) <= MAX_IN_FLIGHT);
    assert!(store.peak.load(Ordering::SeqCst) > 1);
}
#[test]
fn scan_widens_reads_prefetches_and_clips_at_eof() {
    let (store, cache, mut object) = fixture();
    object.size = SCAN_WINDOW + 123;
    cache.read(&object, 0, 4096, true).unwrap();
    assert_eq!(*store.reads.lock().unwrap(), vec![(0, SCAN_WINDOW)]);
    cache
        .read(&object, SCAN_WINDOW * 3 / 4, 4096, true)
        .unwrap();
    // Join the lazy worker to deterministically observe its speculative I/O.
    let Worker { sender, handle } = cache.worker.lock().unwrap().take().unwrap();
    drop(sender);
    handle.join().unwrap();
    assert_eq!(
        *store.reads.lock().unwrap(),
        vec![(0, SCAN_WINDOW), (SCAN_WINDOW, 123)]
    );
    let bytes = cache.read(&object, SCAN_WINDOW - 3, 126, false).unwrap();
    assert_eq!(
        bytes,
        (SCAN_WINDOW - 3..object.size)
            .map(|p| (p % 251) as u8)
            .collect::<Vec<_>>()
    );
    // A cross-boundary demand is bounded, even if it cannot reuse two separate entries.
    assert!(cache.read(&object, object.size, 1, false).is_err());
    assert!(cache.read(&object, u64::MAX, 1, false).is_err());
}
#[test]
fn failed_ranges_retry_and_cache_memory_and_descriptors_are_bounded() {
    let (store, cache, object) = fixture();
    store.short.store(true, Ordering::SeqCst);
    assert!(cache.read(&object, 0, 4096, false).is_err());
    cache.read(&object, 0, 4096, false).unwrap();
    assert_eq!(store.reads.lock().unwrap().len(), 2);
    for i in 0..12 {
        cache
            .read(&object, i * MAX_RANGE, MAX_RANGE, false)
            .unwrap();
    }
    for i in 0..140 {
        cache
            .read(&object, 16 * MAX_RANGE + i * 4096, 4096, false)
            .unwrap();
    }
    let state = cache.shared.state.lock().unwrap();
    let entries = &state.entries;
    assert!(entries.len() <= CACHE_ENTRIES);
    assert!(entries.iter().map(|e| e.range.length).sum::<u64>() <= CACHE_BYTES);
}

#[test]
fn speculation_leaves_one_io_slot_for_foreground_demand() {
    struct Blocking {
        started: mpsc::Sender<u64>,
        release: Mutex<mpsc::Receiver<()>>,
    }
    impl ObjectStore for Blocking {
        fn read_range(&self, _: &str, _: u64, offset: u64, length: u64) -> Result<Vec<u8>, String> {
            self.started.send(offset).unwrap();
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
    let cache = RangeCache::new(
        Arc::new(Blocking {
            started: started_tx,
            release: Mutex::new(release_rx),
        }),
        Arc::default(),
        None,
    );
    let object = ObjectRef {
        key: "blocked".into(),
        size: (MAX_IN_FLIGHT as u64 + 1) * 4096,
        digest: [0; 32],
    };
    std::thread::scope(|s| {
        for i in 0..(MAX_IN_FLIGHT as u64 - 1) {
            let shared = cache.shared.clone();
            let range = Range {
                object: object.clone(),
                offset: i * 4096,
                length: 4096,
            };
            s.spawn(move || shared.fetch(range, true, false).unwrap());
            started_rx
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
        }
        let last_offset = (MAX_IN_FLIGHT as u64 - 1) * 4096;
        let fourth = Range {
            object: object.clone(),
            offset: last_offset,
            length: 4096,
        };
        assert!(cache.shared.fetch(fourth.clone(), true, false).is_err());
        let shared = cache.shared.clone();
        s.spawn(move || shared.fetch(fourth, false, false).unwrap());
        let foreground = started_rx.recv_timeout(std::time::Duration::from_secs(2));
        for _ in 0..MAX_IN_FLIGHT {
            release_tx.send(()).unwrap();
        }
        assert_eq!(foreground.unwrap(), last_offset);
    });
}
