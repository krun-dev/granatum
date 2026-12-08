use super::*;
use std::sync::atomic::AtomicUsize;
use std::sync::Barrier;

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "granatum-node-cache-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn config(pages: usize) -> PageCacheConfig {
    PageCacheConfig {
        page_size: 512,
        max_bytes: pages as u64 * 512,
        max_pages: pages,
    }
}
fn key(n: u64) -> PageKey {
    PageKey {
        version: 7,
        page_no: n,
    }
}

#[test]
fn node_pool_lends_idle_capacity_across_databases_without_static_slices() {
    let root = Directory::new();
    let pool = PageCachePool::open(&root.0, config(4), 2048).unwrap();
    let a = pool.scoped([1; 32]);
    let b = pool.scoped([2; 32]);
    for n in 1..=4 {
        assert!(a.try_put(key(n), &[n as u8; 512]).unwrap());
        a.drain().unwrap();
    }
    assert_eq!(a.stats().ram_pages, 4);
    for n in 1..=4 {
        assert!(b.try_put(key(n), &[9; 512]).unwrap());
        b.drain().unwrap();
    }
    assert!(b.stats().ram_pages <= 4);
    let mut out = [0; 512];
    assert!(b
        .read_into(key(4), 0, &mut out, |_| panic!("resident page missed"))
        .unwrap());
    assert_eq!(out, [9; 512]);
    let (bytes, _) = a.read_through(key(1), |_| Ok(vec![1; 512])).unwrap();
    assert_eq!(bytes, vec![1; 512]);
    assert_eq!(a.usage().unwrap().file_bytes, 0);
}

#[test]
fn history_identity_and_visible_interval_gate_candidates() {
    let root = Directory::new();
    let pool = PageCachePool::open(&root.0, config(8), 4096).unwrap();
    let a = pool.scoped([1; 32]);
    let b = pool.scoped([2; 32]);
    a.put_page(key(1), &[4; 512]).unwrap();
    a.confirm_visible(key(1), 10).unwrap();
    assert_eq!(a.known_at(10, 1).unwrap().0, key(1));
    assert!(a.known_at(11, 1).is_none());
    assert!(b.known_at(10, 1).is_none());
    assert_eq!(
        a.read_through(key(1), |_| panic!("sealed page missed"))
            .unwrap(),
        (vec![4; 512], true)
    );
    assert_eq!(
        b.read_through(key(1), |_| Ok(vec![8; 512])).unwrap(),
        (vec![8; 512], false)
    );
    assert!(a
        .put_page(key(1), &[8; 512])
        .unwrap_err()
        .contains("different content"));
}

#[test]
fn pins_keep_physical_ram_charged_after_eviction_and_release_exactly_once() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(1)).unwrap();
    cache.put_page(key(1), &[7; 512]).unwrap();
    cache.drain().unwrap();
    let one = cache.pin(key(1)).unwrap();
    let two = cache.pin(key(1)).unwrap();
    assert_eq!(cache.stats().pinned_bytes, 512);
    cache.try_put(key(2), &[8; 512]).unwrap();
    cache.drain().unwrap();
    assert_eq!(&*one, &[7; 512]);
    assert_eq!(cache.stats().ram_pages, 1);
    drop(one);
    assert_eq!(cache.stats().pinned_bytes, 512);
    drop(two);
    assert_eq!(cache.stats().pinned_bytes, 0);
    assert_eq!(cache.stats().ram_pages, 1);
    cache.pool.0.budget.reclaim_idle_credits().unwrap();
}

#[test]
fn one_miss_owner_and_failed_or_panicking_loader_releases_waiters() {
    let root = Directory::new();
    let cache = Arc::new(PageCache::open(&root.0, config(8)).unwrap());
    let barrier = Arc::new(Barrier::new(8));
    let calls = Arc::new(AtomicUsize::new(0));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let c = cache.clone();
            let b = barrier.clone();
            let calls = calls.clone();
            std::thread::spawn(move || {
                b.wait();
                c.read_through(key(1), |_| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(10));
                    Ok(vec![7; 512])
                })
                .unwrap()
                .0
            })
        })
        .collect();
    for t in threads {
        assert_eq!(t.join().unwrap(), vec![7; 512]);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(cache
        .read_through(key(2), |_| Err("upstream failed".into()))
        .is_err());
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        cache.read_through(key(2), |_| panic!("loader panic"))
    }));
    assert_eq!(
        cache.read_through(key(2), |_| Ok(vec![2; 512])).unwrap().0,
        vec![2; 512]
    );
}

#[test]
fn short_read_zero_fills_and_rejects_invalid_pages() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(4)).unwrap();
    let mut out = [9; 600];
    let result = cache
        .read_at(7, 600, 500, &mut out, |k| Ok(vec![k.page_no as u8; 512]))
        .unwrap();
    assert!(result.short_read);
    assert_eq!(&out[..12], &[1; 12]);
    assert_eq!(&out[12..100], &[2; 88]);
    assert!(out[100..].iter().all(|x| *x == 0));
    assert!(cache.try_put(key(1), &[0; 511]).is_err());
    assert!(cache.read_through(key(3), |_| Ok(vec![0; 511])).is_err());
}

#[test]
fn unknown_files_are_preserved_and_symlinks_rejected() {
    let root = Directory::new();
    fs::write(root.0.join("sentinel"), b"keep").unwrap();
    assert!(PageCache::open(&root.0, config(4))
        .unwrap_err()
        .contains("unknown"));
    assert_eq!(fs::read(root.0.join("sentinel")).unwrap(), b"keep");
    fs::remove_file(root.0.join("sentinel")).unwrap();
    std::os::unix::fs::symlink("/private/tmp", root.0.join("extents")).unwrap();
    assert!(PageCache::open(&root.0, config(4)).is_err());
}

#[test]
fn prefetch_workers_and_queue_are_bounded_and_drain_waits_for_completion() {
    #[derive(Debug)]
    struct Task {
        gate: Arc<(Mutex<bool>, Condvar)>,
        active: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
        _credit: Charge,
    }
    impl PrefetchWork for Task {
        fn run(self: Box<Self>) {
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(active, Ordering::SeqCst);
            let (lock, changed) = &*self.gate;
            let _guard = changed
                .wait_while(lock.lock().unwrap(), |open| !*open)
                .unwrap();
            self.active.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(64)).unwrap();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let mut accepted = 0;
    for _ in 0..32 {
        let task = Task {
            gate: gate.clone(),
            active: active.clone(),
            peak: peak.clone(),
            _credit: cache.prefetch_credit(64).unwrap(),
        };
        if cache.submit_prefetch(Box::new(task)) {
            accepted += 1;
        }
    }
    assert!(accepted <= 10);
    assert!(cache.pool.0.prefetch.lock().unwrap().queue.len() <= 8);
    assert!(cache.stats().inflight_bytes <= 10 * 64);
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
    cache.drain().unwrap();
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert!(peak.load(Ordering::SeqCst) <= 2);
    assert_eq!(cache.stats().inflight_bytes, 0);
}

#[test]
fn metadata_pressure_recycles_a_cold_entry_before_page_count_capacity() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(8)).unwrap();
    cache.put_page(key(1), &[1; 512]).unwrap();
    cache.drain().unwrap();
    let budget = &cache.pool.0.budget;
    let occupied = budget
        .reserve(
            Kind::Metadata,
            budget.limits.metadata - budget.used()[Kind::Metadata as usize],
        )
        .unwrap();
    assert!(cache.put_page(key(2), &[2; 512]).unwrap());
    assert!(!cache.contains(key(1)));
    assert!(cache.contains(key(2)));
    drop(occupied);
    cache.drain().unwrap();
}

#[test]
fn mandatory_directory_credit_reclaims_more_than_sixteen_entries() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(64)).unwrap();
    for n in 1..=64 {
        cache.put_page(key(n), &[1; 512]).unwrap();
    }
    cache.drain().unwrap();
    let budget = &cache.pool.0.budget;
    let occupied = budget
        .reserve(
            Kind::Metadata,
            budget.limits.metadata - budget.used()[Kind::Metadata as usize],
        )
        .unwrap();
    let scratch = cache.metadata_credit(16 * ENTRY_CHARGE + 528).unwrap();
    assert!(cache.usage().unwrap().pages <= 46);
    drop(scratch);
    drop(occupied);
}

#[test]
fn mandatory_metadata_waits_for_another_owner_to_yield_credits() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(64)).unwrap();
    cache.pool.0.budget.reclaim_idle_credits().unwrap();
    let other = NodeBudget::open(&root.0, cache.pool.0.budget.limits).unwrap();
    let held = other
        .reserve(
            Kind::Metadata,
            other.limits.metadata - cache.pool.0.budget.used()[Kind::Metadata as usize],
        )
        .unwrap();
    let worker = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(30));
        drop(held);
        other.reclaim_idle_credits().unwrap();
    });
    let scratch = cache.metadata_credit(8720).unwrap();
    worker.join().unwrap();
    drop(scratch);
}

#[test]
fn superseded_versions_preserve_working_set_and_physical_reader_pins() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(64), 64 * 512).unwrap();
    for n in 1..=32 {
        cache.put_page(key(n), &[n as u8; 512]).unwrap();
        cache.confirm_visible(key(n), 7).unwrap();
    }
    cache.drain().unwrap();
    let old = cache.pin(key(1)).unwrap();
    for version in 8..=2000 {
        let changed = PageKey {
            version,
            page_no: 1,
        };
        assert!(cache
            .try_put(changed, &[(version % 251) as u8; 512])
            .unwrap());
        cache.confirm_visible(changed, version).unwrap();
    }
    assert_eq!(&*old, &[1; 512]);
    assert_eq!(cache.stats().pinned_bytes, 512);
    assert_eq!(cache.usage().unwrap().pages, 32);
    // Looking up an old retained version must not replace the current candidate.
    assert!(!cache.try_put(key(1), &[1; 512]).unwrap());
    assert_eq!(
        cache.read_through(key(1), |_| Ok(vec![1; 512])).unwrap().0,
        vec![1; 512]
    );
    for n in 2..=32 {
        assert_eq!(
            cache
                .read_through(key(n), |_| panic!("unchanged page evicted"))
                .unwrap()
                .0,
            vec![n as u8; 512]
        );
    }
    cache.drain().unwrap();
    drop(old);
    assert_eq!(cache.stats().pinned_bytes, 0);
    assert_eq!(cache.known_at(2000, 1).unwrap().0.version, 2000);
}

#[test]
fn continuous_commit_certificates_preserve_unchanged_candidates() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(16)).unwrap();
    for n in 1..=4 {
        cache.put_page(key(n), &[n as u8; 512]).unwrap();
        cache.confirm_visible(key(n), 7).unwrap();
    }
    cache.begin_view(7, 4);
    let updated = PageKey {
        version: 8,
        page_no: 1,
    };
    cache.put_page(updated, &[9; 512]).unwrap();
    cache.confirm_visible(updated, 8).unwrap();
    cache.advance_view(7, 8, 4, [1]);
    assert_eq!(cache.known_at(8, 2).unwrap().0, key(2));
    assert_eq!(cache.known_at(8, 1).unwrap().0, updated);
    cache.drain().unwrap();
}

#[test]
fn certificates_reject_admission_gaps_late_old_reads_and_truncated_pages() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(16)).unwrap();
    for n in 1..=4 {
        cache.put_page(key(n), &[n as u8; 512]).unwrap();
        cache.confirm_visible(key(n), 7).unwrap();
    }
    cache.begin_view(7, 4);
    // Page 1 changed but its new bytes were not admitted.
    cache.advance_view(7, 8, 4, [1]);
    assert!(cache.known_at(8, 1).is_none());
    cache.put_page(key(1), &[1; 512]).unwrap();
    cache.confirm_visible(key(1), 7).unwrap(); // delayed historical reader
    cache.advance_view(8, 9, 4, []);
    assert!(cache.known_at(9, 1).is_none());
    assert_eq!(cache.known_at(9, 2).unwrap().0, key(2));
    cache.advance_view(9, 10, 2, []);
    cache.advance_view(10, 11, 4, []);
    assert!(
        cache.known_at(11, 3).is_none(),
        "truncate/regrow lifted stale bytes"
    );
    cache.advance_view(20, 21, 4, []);
    assert!(
        cache.known_at(21, 2).is_none(),
        "missing commits were assumed unchanged"
    );
    cache.drain().unwrap();
}

#[test]
fn acknowledged_admission_preserves_proofs_pins_and_rejects_late_history() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(8)).unwrap();
    let first = PageKey {
        version: 1,
        page_no: 1,
    };
    let second = PageKey {
        version: 2,
        page_no: 1,
    };
    cache.begin_view(0, 0);
    // A concurrently fetched candidate may already exist without a certificate.
    cache.try_put(first, &[1; 512]).unwrap();
    assert!(cache.known_at(1, 1).is_none());
    cache
        .admit_committed(first, &[1; 512], crate::model::objects::checksum(&[1; 512]))
        .unwrap();
    cache.advance_view(0, 1, 1, [1]);
    let old = cache.pin(first).unwrap();
    cache.drain().unwrap();
    cache
        .admit_committed(
            second,
            &[2; 512],
            crate::model::objects::checksum(&[2; 512]),
        )
        .unwrap();
    cache.advance_view(1, 2, 1, [1]);
    assert_eq!(&*old, &[1; 512]);
    assert!(!cache.try_put(first, &[1; 512]).unwrap());
    cache.confirm_visible(first, 1).unwrap();
    assert!(cache.known_at(1, 1).is_none());
    // A late failed read / CLOCK tombstone for the old version must not
    // remove the current candidate at the same history/page address.
    cache.pool.0.remove_from_shard(
        &mut cache.shard(first.page_no).state.lock().unwrap(),
        cache.scoped(first),
    );
    assert_eq!(cache.known_at(2, 1).unwrap().0, second);
    assert!(cache
        .admit_committed(
            second,
            &[3; 512],
            crate::model::objects::checksum(&[3; 512])
        )
        .is_err());
    drop(old);
    cache.drain().unwrap();
}

#[test]
fn closed_pool_returns_each_released_pin_credit_to_other_owners() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(8), 4096).unwrap();
    let limits = cache.pool.0.budget.limits;
    for n in [1, 2] {
        cache.put_page(key(n), &[n as u8; 512]).unwrap();
    }
    cache.drain().unwrap();
    let first = cache.pin(key(1)).unwrap();
    let second = cache.pin(key(2)).unwrap();
    cache.pool.0.budget.reclaim_idle_credits().unwrap();
    let weak = Arc::downgrade(&cache.pool.0);
    drop(cache);
    let until = std::time::Instant::now() + Duration::from_secs(2);
    while weak.strong_count() > 0 && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(weak.strong_count(), 0);
    let other = NodeBudget::open(&root.0, limits).unwrap();
    let shared = other
        .reserve(Kind::Ram, 3072)
        .expect("closed pool hoarded unused credits");
    assert!(
        other.reserve(Kind::Ram, 1).is_none(),
        "live pins must remain charged"
    );
    drop(first);
    let released = other
        .reserve(Kind::Ram, 512)
        .expect("released pin credit remained trapped in closed pool");
    assert_eq!(&*second, &[2; 512]);
    drop(second);
    let last = other.reserve(Kind::Ram, 512).unwrap();
    drop((shared, released, last, other));
}

#[test]
fn idle_pool_lends_cached_credits_when_another_owner_requests_them() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(8), 4096).unwrap();
    let budget = &cache.pool.0.budget;
    let held = budget.reserve(Kind::Ram, 4096).unwrap();
    drop(held);
    let other = NodeBudget::open(&root.0, budget.limits).unwrap();
    assert!(other.reserve(Kind::Ram, 4096).is_none());
    let until = std::time::Instant::now() + Duration::from_secs(2);
    let lent = loop {
        if let Some(charge) = other.reserve(Kind::Ram, 4096) {
            break charge;
        }
        assert!(
            std::time::Instant::now() < until,
            "idle credits were not lent"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    assert!(budget.reserve(Kind::Ram, 1).is_none());
    drop(lent);
    other.reclaim_idle_credits().unwrap();
    assert!(budget.reserve(Kind::Ram, 4096).is_some());
}

#[test]
fn lru_and_stream_clear_preserve_other_streams() {
    let root = Directory::new();
    let pool = PageCachePool::open(&root.0, config(3), 1536).unwrap();
    let a = pool.scoped([1; 32]);
    let b = pool.scoped([2; 32]);
    a.try_put(key(1), &[1; 512]).unwrap();
    a.try_put(key(2), &[2; 512]).unwrap();
    b.try_put(key(3), &[3; 512]).unwrap();
    assert!(a.pin(key(1)).is_some());
    b.try_put(key(4), &[4; 512]).unwrap();
    assert!(!a.contains(key(2)));
    assert!(a.contains(key(1)));
    a.clear().unwrap();
    assert!(b.contains(key(3)) && b.contains(key(4)));
    assert_eq!(b.usage().unwrap().file_bytes, 0);
}

#[test]
fn pages_of_one_stream_use_all_sixteen_shards_and_create_no_segments() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(32)).unwrap();
    for n in 1..=16 {
        assert!(cache.try_put(key(n), &[n as u8; 512]).unwrap());
    }
    for slot in &cache.pool.0.shards {
        assert_eq!(slot.state.lock().unwrap().entries.keys().count(), 1);
    }
    cache.drain().unwrap();
    assert_eq!(
        std::fs::read_dir(root.0.join("extents")).unwrap().count(),
        0
    );
    assert_eq!(cache.usage().unwrap().file_bytes, 0);
}

#[test]
fn pinned_pages_block_admission_until_released() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(1)).unwrap();
    assert!(cache.try_put(key(1), &[1; 512]).unwrap());
    let pinned = cache.pin(key(1)).unwrap();
    assert!(!cache.try_put(key(2), &[2; 512]).unwrap());
    assert!(cache.contains(key(1)));
    assert_eq!(&*pinned, &[1; 512]);
    drop(pinned);
    assert!(cache.try_put(key(2), &[2; 512]).unwrap());
    assert!(!cache.contains(key(1)));
}

#[test]
fn root_symlink_is_rejected_without_creating_files() {
    let root = Directory::new();
    let target = root.0.join("target");
    fs::create_dir(&target).unwrap();
    let link = root.0.join("link");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    assert!(PageCache::open(link.join("nested"), config(1)).is_err());
    assert_eq!(fs::read_dir(target).unwrap().count(), 0);
}

#[test]
fn superseded_page_remains_readable_through_pin() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(2)).unwrap();
    let old = PageKey {
        version: 1,
        page_no: 1,
    };
    let new = PageKey {
        version: 2,
        page_no: 1,
    };
    assert!(cache.try_put(old, &[1; 512]).unwrap());
    let pinned = cache.pin(old).unwrap();
    assert!(cache.try_put(new, &[2; 512]).unwrap());
    assert_eq!(&*pinned, &[1; 512]);
    assert_eq!(&*cache.pin(new).unwrap(), &[2; 512]);
    assert!(!cache.try_put(old, &[1; 512]).unwrap());
    assert_eq!(cache.stats().pinned_bytes, 512);
    drop(pinned);
    assert_eq!(cache.stats().pinned_bytes, 0);
}

#[test]
fn disabled_ram_cache_loads_from_authority() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(2), 0).unwrap();
    assert!(!cache.try_put(key(1), &[1; 512]).unwrap());
    assert_eq!(
        cache.read_through(key(1), |_| Ok(vec![1; 512])).unwrap(),
        (vec![1; 512], false)
    );
    assert!(!cache.contains(key(1)));
    assert_eq!(cache.usage().unwrap().file_bytes, 0);
}
