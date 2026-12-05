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
    assert!(pool.0.disk_usage().unwrap() <= 2048);
}

#[test]
fn history_identity_and_visible_interval_gate_restart_candidates() {
    let root = Directory::new();
    {
        let a = PageCache::open_scoped(&root.0, config(8), 4096, [1; 32]).unwrap();
        a.put_page(key(1), &[4; 512]).unwrap();
        a.confirm_visible(key(1), 10).unwrap();
        a.drain().unwrap();
    }
    let pool = PageCachePool::open(&root.0, config(8), 4096).unwrap();
    let a = pool.scoped([1; 32]);
    let b = pool.scoped([2; 32]);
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
    assert_eq!(cache.stats().ram_pages, 0);
    cache.pool.0.budget.reclaim_idle_credits().unwrap();
}

#[test]
fn ram_disabled_disk_hit_and_corruption_fall_back_to_authority() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(4), 0).unwrap();
    cache.put_page(key(1), &[3; 512]).unwrap();
    cache.confirm_visible(key(1), 8).unwrap();
    cache.drain().unwrap();
    let mut out = [0; 512];
    assert!(cache
        .read_into(key(1), 0, &mut out, |_| panic!("L2 missed"))
        .unwrap());
    assert_eq!(out, [3; 512]);
    let location = cache.shard().state.lock().unwrap().entries[&cache.scoped(key(1))]
        .disk
        .clone()
        .unwrap();
    let file = OpenOptions::new()
        .write(true)
        .open(root.0.join("extents").join(location.name.as_ref()))
        .unwrap();
    file.write_all_at(&[9; 512], location.offset).unwrap();
    assert!(!cache
        .read_into(key(1), 0, &mut out, |_| Ok(vec![3; 512]))
        .unwrap());
    assert_eq!(out, [3; 512]);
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
fn background_queue_is_bounded_and_ram_only_admission_catches_up() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(32)).unwrap();
    for n in 1..=32 {
        assert!(cache.try_put(key(n), &[n as u8; 512]).unwrap());
    }
    let stats = cache.stats();
    assert!(stats.inflight_bytes <= cache.pool.0.budget.limits.inflight);
    cache.drain().unwrap();
    // Background index scans may still hold decode credits. Drain promises
    // completed prefetch and persisted candidates, not an idle scanner thread.
    assert!(cache.stats().inflight_bytes <= cache.pool.0.budget.limits.inflight);
    assert!(cache.pool.0.disk.lock().unwrap().queue.is_empty());
    let shard = cache.shard().state.lock().unwrap();
    assert!(shard.entries.values().all(|e| e.disk.is_some()));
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
fn separate_process_reads_sealed_extent_and_cannot_reclaim_a_pinned_file() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(1)).unwrap();
    cache.put_page(key(1), &[4; 512]).unwrap();
    cache.confirm_visible(key(1), 7).unwrap();
    cache.drain().unwrap();
    cache.pool.0.budget.reclaim_idle_credits().unwrap();
    let _ram_pin = cache.pin(key(1)).unwrap();
    let location = cache.shard().state.lock().unwrap().entries[&cache.scoped(key(1))]
        .disk
        .clone()
        .unwrap();
    let pin = File::open(root.0.join("extents").join(location.name.as_ref())).unwrap();
    pin.lock_shared().unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "storage::page_cache::tests::cache_process_probe",
            "--nocapture",
        ])
        .env("GRANATUM_CACHE_PROBE_ROOT", &root.0)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(root.0.join("extents").join(location.name.as_ref()).exists());
    drop(pin);
}

#[test]
fn cache_process_probe() {
    let Some(root) = std::env::var_os("GRANATUM_CACHE_PROBE_ROOT") else {
        return;
    };
    let cache = PageCache::open(PathBuf::from(root), config(1)).unwrap();
    // Credit grants held by the publisher are returned asynchronously. A
    // transient decode-credit miss must be retried even without an mtime change.
    let until = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while !cache.contains(key(1)) && std::time::Instant::now() < until {
        cache.pool.0.refresh().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(
        cache
            .read_through(key(1), |_| panic!("cross-process sealed cache miss"))
            .unwrap()
            .0,
        vec![4; 512]
    );
    // Parent owns all RAM credits and pins its disk extent. A new candidate may
    // be queued, but cannot overwrite the pinned file or exceed either quota.
    assert_eq!(cache.stats().ram_pages, 0);
    cache.try_put(key(2), &[9; 512]).unwrap();
    let drained = cache.drain();
    assert!(drained.is_err() || cache.stats().admission_drops > 0);
    assert!(cache.pool.0.disk_usage().unwrap() <= 512);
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
fn background_discovery_does_not_resurrect_evicted_candidates() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(8)).unwrap();
    cache.put_page(key(1), &[1; 512]).unwrap();
    cache.confirm_visible(key(1), 10).unwrap();
    cache.drain().unwrap();
    {
        let mut disk = cache.pool.0.disk.lock().unwrap_or_else(|e| e.into_inner());
        assert!(
            !disk.seen.is_empty(),
            "publisher should mark its own extents known"
        );
        disk.scanned = None; // Force discovery even without an mtime change.
        drop(disk);
        let mut shard = cache
            .shard()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache
            .pool
            .0
            .remove_from_shard(&mut shard, cache.scoped(key(1)));
    }
    cache.pool.0.refresh().unwrap();
    assert!(
        !cache.contains(key(1)),
        "background indexing undid CLOCK eviction"
    );
    // Eviction is local policy, not corruption/deletion: a fresh process can
    // still discover the immutable file and reuse its authoritative candidate.
    drop(cache);
    let reopened = PageCache::open(&root.0, config(8)).unwrap();
    assert_eq!(reopened.known_at(10, 1).unwrap().0, key(1));
    assert_eq!(
        reopened
            .read_through(key(1), |_| panic!("sealed candidate lost"))
            .unwrap()
            .0,
        vec![1; 512]
    );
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
fn vectored_sealed_extent_preserves_every_page_across_multiple_iov_batches() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(2048), 64 * 1024 * 1024).unwrap();
    for n in 1..=2048 {
        cache.put_page(key(n), &[(n % 251) as u8; 512]).unwrap();
    }
    cache.drain().unwrap();
    drop(cache);
    let cache = PageCache::open_with_ram(&root.0, config(2048), 64 * 1024 * 1024).unwrap();
    for n in 1..=2048 {
        assert_eq!(
            cache
                .read_through(key(n), |_| panic!("sealed page missing"))
                .unwrap()
                .0,
            vec![(n % 251) as u8; 512]
        );
    }
}

#[test]
fn superseded_versions_preserve_working_set_and_physical_reader_pins() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(64), 64 * 512).unwrap();
    // Keep this deterministic: explicit drains exercise the same worker path.
    cache.pool.0.stopped.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_millis(20));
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
    let shard = cache.shard().state.lock().unwrap();
    assert_eq!(shard.entries.len(), 32);
    assert!(shard.clock.len() <= 1024);
    drop(shard);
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
    drop(cache);
    let cache = PageCache::open_with_ram(&root.0, config(64), 64 * 512).unwrap();
    assert_eq!(cache.known_at(2000, 1).unwrap().0.version, 2000);
    assert_eq!(cache.shard().state.lock().unwrap().entries.len(), 32);
    assert_eq!(
        cache
            .read_through(
                PageKey {
                    version: 2000,
                    page_no: 1
                },
                |_| panic!("latest sealed version missing")
            )
            .unwrap()
            .0,
        vec![(2000 % 251) as u8; 512]
    );
}

#[test]
fn continuous_commit_certificates_persist_unchanged_candidates() {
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
    drop(cache);
    let cache = PageCache::open(&root.0, config(16)).unwrap();
    for n in 2..=4 {
        assert_eq!(cache.known_at(8, n).unwrap().0, key(n));
    }
    assert!(cache.known_at(9, 2).is_none());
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
    drop(cache);
    let cache = PageCache::open(&root.0, config(16)).unwrap();
    assert!(cache.known_at(21, 2).is_none());
    assert!(cache.known_at(11, 3).is_none());
    assert!(cache.known_at(9, 1).is_none());
}

#[test]
fn l2_evicts_obsolete_extents_before_unchanged_current_pages() {
    let root = Directory::new();
    let cache = PageCache::open(&root.0, config(8)).unwrap();
    for n in 1..=5 {
        cache.put_page(key(n), &[n as u8; 512]).unwrap();
        cache.confirm_visible(key(n), 7).unwrap();
    }
    cache.begin_view(7, 5);
    cache.drain().unwrap();
    for version in 8..=40 {
        let hot = PageKey {
            version,
            page_no: 5,
        };
        cache.put_page(hot, &[(version % 251) as u8; 512]).unwrap();
        cache.confirm_visible(hot, version).unwrap();
        cache.advance_view(version - 1, version, 5, [5]);
        cache.drain().unwrap();
    }
    drop(cache);
    let cache = PageCache::open(&root.0, config(8)).unwrap();
    for n in 1..=4 {
        assert_eq!(cache.known_at(40, n).unwrap().0, key(n));
        assert_eq!(
            cache
                .read_through(key(n), |_| panic!("live cold extent was evicted"))
                .unwrap()
                .0,
            vec![n as u8; 512]
        );
    }
}

#[test]
fn packing_small_sealed_files_preserves_candidates_and_bounded_file_count() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(512), 8 * 1024 * 1024).unwrap();
    cache.pool.0.stopped.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_millis(20));
    for n in 1..=300 {
        cache.put_page(key(n), &[(n % 251) as u8; 512]).unwrap();
        cache.confirm_visible(key(n), 7).unwrap();
        cache.drain().unwrap();
    }
    let before = fs::read_dir(root.0.join("extents")).unwrap().count();
    cache.pool.0.compact_extents().unwrap();
    cache.drain().unwrap();
    let after = fs::read_dir(root.0.join("extents")).unwrap().count();
    assert!(after + 20 < before, "small extents did not coalesce");
    assert!(cache.stats().compacted_extents >= 32);
    drop(cache);
    let cache = PageCache::open_with_ram(&root.0, config(512), 8 * 1024 * 1024).unwrap();
    for n in 1..=300 {
        assert_eq!(cache.known_at(7, n).unwrap().0, key(n));
        assert_eq!(
            cache
                .read_through(key(n), |_| panic!("compacted cache candidate lost"))
                .unwrap()
                .0,
            vec![(n % 251) as u8; 512]
        );
    }
}

#[test]
fn proof_file_quota_keeps_the_latest_certificate_and_data_file() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(512), 8 * 1024 * 1024).unwrap();
    cache.pool.0.stopped.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_millis(20));
    cache.put_page(key(1), &[3; 512]).unwrap();
    cache.confirm_visible(key(1), 7).unwrap();
    cache.drain().unwrap();
    for view in 8..550 {
        cache.confirm_visible(key(1), view).unwrap();
        cache.drain().unwrap();
    }
    let files: Vec<_> = fs::read_dir(root.0.join("extents"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(
        files
            .iter()
            .filter(|p| p.extension().is_some_and(|s| s == "data"))
            .count(),
        1
    );
    assert!(
        files
            .iter()
            .filter(|p| p.extension().is_some_and(|s| s == "proof"))
            .count()
            <= MAX_PROOF_EXTENTS
    );
    drop(cache);
    let cache = PageCache::open_with_ram(&root.0, config(512), 8 * 1024 * 1024).unwrap();
    assert_eq!(cache.known_at(549, 1).unwrap().0, key(1));
    assert_eq!(
        cache
            .read_through(key(1), |_| panic!("proof publication evicted data"))
            .unwrap()
            .0,
        vec![3; 512]
    );
}

#[test]
fn background_flush_stops_after_one_bounded_batch() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(10000), 64 * 1024 * 1024).unwrap();
    cache.pool.0.stopped.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_millis(20));
    for n in 1..=9000 {
        cache.put_page(key(n), &[3; 512]).unwrap();
    }
    cache.pool.0.flush_mode(false).unwrap();
    assert!(
        !cache.pool.0.disk.lock().unwrap().queue.is_empty(),
        "background flush consumed future coalescing work"
    );
    cache.drain().unwrap();
    assert!(cache.pool.0.disk.lock().unwrap().queue.is_empty());
}

#[test]
fn fragmented_large_extents_retain_the_current_working_set_after_reopen() {
    let root = Directory::new();
    let cfg = PageCacheConfig {
        page_size: 4096,
        max_bytes: 12 * 1024 * 1024,
        max_pages: 3072,
    };
    let cache = PageCache::open_with_ram(&root.0, cfg, 128 * 1024 * 1024).unwrap();
    cache.pool.0.stopped.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_millis(20));
    for n in 1..=2048 {
        cache.put_page(key(n), &[(n % 251) as u8; 4096]).unwrap();
        cache.confirm_visible(key(n), 7).unwrap();
    }
    cache.begin_view(7, 2048);
    cache.drain().unwrap();
    let mut versions = vec![7; 2049];
    // Spread updates across every old extent: no whole file becomes garbage.
    for version in 8..=19 {
        let changed: Vec<_> = (1..=2048).filter(|n| n % 4 == version % 3 + 1).collect();
        for &n in &changed {
            let updated = PageKey {
                version,
                page_no: n,
            };
            cache.put_page(updated, &[(n % 251) as u8; 4096]).unwrap();
            cache.confirm_visible(updated, version).unwrap();
            versions[n as usize] = version;
        }
        cache.advance_view(
            version - 1,
            version,
            2048,
            changed.into_iter().map(|n| n as u32),
        );
        cache.pool.0.compact_extents().unwrap();
        cache.drain().unwrap();
        assert!(cache.pool.0.disk_usage().unwrap() <= cfg.max_bytes);
    }
    drop(cache);
    let cache = PageCache::open_with_ram(&root.0, cfg, 128 * 1024 * 1024).unwrap();
    for n in 1..=2048 {
        let expected = PageKey {
            version: versions[n as usize],
            page_no: n,
        };
        assert_eq!(
            cache.known_at(19, n).map(|v| v.0),
            Some(expected),
            "page {n} lost"
        );
        assert_eq!(
            cache
                .read_through(expected, |_| panic!(
                    "current page evicted from fragmented L2"
                ))
                .unwrap()
                .0,
            vec![(n % 251) as u8; 4096]
        );
    }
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
        &mut cache.shard().state.lock().unwrap(),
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
    drop(cache);
    let cache = PageCache::open(&root.0, config(8)).unwrap();
    assert_eq!(cache.known_at(2, 1).unwrap().0, second);
    assert_eq!(
        cache
            .read_through(second, |_| panic!("acknowledged page lost after reopen"))
            .unwrap()
            .0,
        vec![2; 512]
    );
    assert!(cache.known_at(3, 1).is_none());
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
fn version_replacement_reuses_exclusive_bytes_but_preserves_shared_bytes_and_pins() {
    let root = Directory::new();
    let cache = PageCache::open_with_ram(&root.0, config(8), 512).unwrap();
    let key = |version| PageKey {
        version,
        page_no: 1,
    };
    cache.try_put(key(1), &[1; 512]).unwrap();
    cache.drain().unwrap();
    let address = cache.pin(key(1)).unwrap().as_ptr();
    let metadata = cache.stats().metadata_bytes;
    cache.try_put(key(2), &[2; 512]).unwrap();
    assert_eq!(cache.pin(key(2)).unwrap().as_ptr(), address);
    assert_eq!(cache.stats().metadata_bytes, metadata);
    // A flushing L2 job shares Bytes without holding a RAM pin. Its original
    // bytes must survive replacement even though the MemoryPage is exclusive.
    let queued_bytes = {
        let shard = cache.shard().state.lock().unwrap();
        shard.entries[&cache.scoped(key(2))]
            .ram
            .as_ref()
            .unwrap()
            .data
            .clone()
    };
    cache.try_put(key(3), &[3; 512]).unwrap();
    assert_eq!(&queued_bytes[..], &[2; 512]);
    let pinned = cache.pin(key(3)).unwrap();
    assert_ne!(pinned.as_ptr(), queued_bytes.as_ptr());
    drop(queued_bytes);
    cache.drain().unwrap();
    assert!(cache.try_put(key(4), &[4; 512]).unwrap());
    assert_eq!(&*pinned, &[3; 512]);
    assert_eq!(cache.stats().pinned_bytes, 512);
    cache.drain().unwrap();
    assert_eq!(
        cache
            .read_through(key(4), |_| panic!("replacement lost"))
            .unwrap()
            .0,
        vec![4; 512]
    );
    drop(pinned);
    assert_eq!(cache.stats().pinned_bytes, 0);
}
