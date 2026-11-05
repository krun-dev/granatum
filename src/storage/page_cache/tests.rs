use super::*;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new(name: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let path = std::env::temp_dir().join(format!(
            "granatum-slot-cache-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cache(root: &Path, pages: usize) -> PageCache {
    PageCache::open(
        root,
        PageCacheConfig {
            page_size: 512,
            max_bytes: (pages * 512) as u64,
            max_pages: pages,
        },
    )
    .unwrap()
}

#[test]
fn one_slot_file_never_exceeds_quota_or_creates_main_db() {
    let directory = TestDirectory::new("quota");
    let cache = cache(&directory.0, 2);
    for page_no in 1..=100 {
        assert!(cache
            .put_page(PageKey::new(7, page_no).unwrap(), &vec![page_no as u8; 512])
            .unwrap());
        let usage = cache.usage().unwrap();
        assert!(usage.pages <= 2);
        assert!(usage.resident_bytes <= 1024);
        assert!(usage.file_bytes <= 1024);
    }
    let names = fs::read_dir(&directory.0)
        .unwrap()
        .map(|item| item.unwrap().file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    assert_eq!(names.len(), 3);
    assert!(names.contains(&CACHE_FILE_NAME.to_string()));
    assert!(names.contains(&INDEX_FILE_NAME.to_string()));
    assert!(!directory.0.join("main.db").exists());
}

#[test]
fn unknown_cache_entry_is_preserved_and_open_fails_closed() {
    let directory = TestDirectory::new("unknown-entry");
    let sentinel = directory.0.join("do-not-delete");
    fs::write(&sentinel, b"owned by another component").unwrap();

    let error = PageCache::open(
        &directory.0,
        PageCacheConfig {
            page_size: 512,
            max_bytes: 512,
            max_pages: 1,
        },
    )
    .unwrap_err();
    assert!(error.contains("unknown entry"));
    assert_eq!(fs::read(&sentinel).unwrap(), b"owned by another component");
}

#[test]
fn cache_file_has_one_live_owner() {
    let directory = TestDirectory::new("single-owner");
    let first = cache(&directory.0, 2);
    first
        .put_page(PageKey::new(1, 1).unwrap(), &[7; 512])
        .unwrap();

    let error = PageCache::open(
        &directory.0,
        PageCacheConfig {
            page_size: 512,
            max_bytes: 1024,
            max_pages: 2,
        },
    )
    .unwrap_err();
    assert!(error.contains("already owned"));
    assert_eq!(first.usage().unwrap().file_bytes, 512);

    drop(first);
    let reopened = cache(&directory.0, 2);
    assert_eq!(reopened.usage().unwrap().file_bytes, 512);
}

#[test]
fn non_aligned_byte_quota_is_rounded_down_to_whole_slots() {
    let directory = TestDirectory::new("unaligned-quota");
    let cache = PageCache::open(
        &directory.0,
        PageCacheConfig {
            page_size: 512,
            max_bytes: 700,
            max_pages: 99,
        },
    )
    .unwrap();
    for page_no in 1..=10 {
        cache
            .put_page(PageKey::new(1, page_no).unwrap(), &[3; 512])
            .unwrap();
        let usage = cache.usage().unwrap();
        assert_eq!(usage.max_pages, 1);
        assert!(usage.file_bytes <= 700);
        assert!(usage.resident_bytes <= 512);
    }
}

#[test]
fn restart_recovers_verified_immutable_candidates() {
    let directory = TestDirectory::new("restart");
    {
        let cache = cache(&directory.0, 2);
        cache
            .put_page(PageKey::new(3, 9).unwrap(), &[9; 512])
            .unwrap();
        assert_eq!(cache.usage().unwrap().file_bytes, 512);
    }
    let cache = cache(&directory.0, 2);
    assert!(cache.contains(PageKey::new(3, 9).unwrap()));
    assert_eq!(cache.usage().unwrap().file_bytes, 512);
    let (page, hit) = cache
        .read_through(PageKey::new(3, 9).unwrap(), |_| Ok(vec![8; 512]))
        .unwrap();
    assert!(hit);
    assert_eq!(page, vec![9; 512]);
}

#[test]
fn corrupted_cached_page_is_discarded_and_refetched() {
    let directory = TestDirectory::new("checksum");
    let cache = cache(&directory.0, 2);
    let key = PageKey::new(4, 7).unwrap();
    cache.put_page(key, &[7; 512]).unwrap();
    let slot = cache.lock_state().entries[&key].slot;
    cache.write_slot(slot, &[9; 512]).unwrap();
    // Verified RAM is unaffected by a damaged L2. Drop RAM to exercise disk verification.
    cache.lock_state().entries.get_mut(&key).unwrap().resident = None;
    cache.lock_state().ram_pages = 0;

    let loads = AtomicUsize::new(0);
    let (page, hit) = cache
        .read_through(key, |_| {
            loads.fetch_add(1, Ordering::SeqCst);
            Ok(vec![7; 512])
        })
        .unwrap();
    assert!(!hit);
    assert_eq!(loads.load(Ordering::SeqCst), 1);
    assert_eq!(page, vec![7; 512]);
}

#[test]
fn concurrent_miss_loads_a_page_once() {
    let directory = TestDirectory::new("deduplicate");
    let cache = Arc::new(cache(&directory.0, 4));
    let loads = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(8));
    let mut threads = Vec::new();
    for _ in 0..8 {
        let cache = cache.clone();
        let loads = loads.clone();
        let barrier = barrier.clone();
        threads.push(thread::spawn(move || {
            barrier.wait();
            cache
                .read_through(PageKey::new(11, 2).unwrap(), |_| {
                    loads.fetch_add(1, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(25));
                    Ok(vec![42; 512])
                })
                .unwrap()
                .0
        }));
    }
    for thread in threads {
        assert_eq!(thread.join().unwrap(), vec![42; 512]);
    }
    assert_eq!(loads.load(Ordering::SeqCst), 1);
}

#[test]
fn pack_fanout_never_waits_on_another_page_loader() {
    let directory = TestDirectory::new("fanout-no-cycle");
    let cache = Arc::new(cache(&directory.0, 4));
    let barrier = Arc::new(Barrier::new(2));
    let mut threads = Vec::new();
    for (own_page, other_page) in [(1, 2), (2, 1)] {
        let cache = cache.clone();
        let barrier = barrier.clone();
        threads.push(thread::spawn(move || {
            cache
                .read_through(PageKey::new(9, own_page).unwrap(), |_| {
                    barrier.wait();
                    assert!(!cache
                        .try_put(PageKey::new(9, other_page).unwrap(), &[7; 512])
                        .unwrap());
                    Ok(vec![own_page as u8; 512])
                })
                .unwrap()
                .0
        }));
    }
    assert_eq!(threads.remove(0).join().unwrap(), vec![1; 512]);
    assert_eq!(threads.remove(0).join().unwrap(), vec![2; 512]);
}

#[test]
fn cross_page_read_zero_fills_after_logical_eof() {
    let directory = TestDirectory::new("read-at");
    let cache = cache(&directory.0, 4);
    let mut output = vec![0xff; 700];
    let outcome = cache
        .read_at(5, 900, 400, &mut output, |key| {
            Ok(vec![key.page_no as u8; 512])
        })
        .unwrap();
    assert_eq!(&output[..112], &[1; 112]);
    assert_eq!(&output[112..500], &[2; 388]);
    assert_eq!(&output[500..], &[0; 200]);
    assert!(outcome.short_read);
    assert_eq!(outcome.cache_misses, 2);
    assert_eq!(outcome.cache_hits, 0);
}

#[test]
fn versions_do_not_alias_and_clear_releases_all_slots() {
    let directory = TestDirectory::new("versions");
    let cache = cache(&directory.0, 4);
    cache
        .put_page(PageKey::new(1, 1).unwrap(), &[1; 512])
        .unwrap();
    cache
        .put_page(PageKey::new(2, 1).unwrap(), &[2; 512])
        .unwrap();
    assert_eq!(
        cache
            .read_through(PageKey::new(1, 1).unwrap(), |_| unreachable!())
            .unwrap()
            .0,
        vec![1; 512]
    );
    assert_eq!(
        cache
            .read_through(PageKey::new(2, 1).unwrap(), |_| unreachable!())
            .unwrap()
            .0,
        vec![2; 512]
    );
    cache.clear().unwrap();
    assert_eq!(cache.usage().unwrap().pages, 0);
    assert_eq!(cache.usage().unwrap().file_bytes, 0);
}

#[test]
fn verified_ram_hits_do_not_read_or_rewrite_l2_and_ram_quota_is_independent() {
    let directory = TestDirectory::new("ram-quota");
    let cache = PageCache::open_with_ram(
        &directory.0,
        PageCacheConfig {
            page_size: 512,
            max_bytes: 2048,
            max_pages: 4,
        },
        512,
    )
    .unwrap();
    for page in 1..=4 {
        cache
            .put_page(PageKey::new(1, page).unwrap(), &[7; 512])
            .unwrap();
    }
    assert_eq!(cache.stats().ram_pages, 1);
    let key = PageKey::new(1, 4).unwrap();
    let before = cache.stats();
    let mut bytes = [0; 512];
    for _ in 0..100 {
        assert!(cache
            .read_into(key, 0, &mut bytes, |_| panic!("RAM hit fetched remotely"))
            .unwrap());
    }
    assert_eq!(bytes, [7; 512]);
    let after = cache.stats();
    assert_eq!(after.ram_hits - before.ram_hits, 100);
    assert_eq!(after.disk_hits, before.disk_hits);
    assert_eq!(after.disk_write_bytes, before.disk_write_bytes);
}

#[test]
fn torn_persistent_candidate_is_a_miss_after_restart() {
    let directory = TestDirectory::new("torn-index");
    let key = PageKey::new(44, 18).unwrap();
    {
        let c = cache(&directory.0, 2);
        c.put_page(key, &[9; 512]).unwrap();
    }
    let index = OpenOptions::new()
        .write(true)
        .open(directory.0.join(INDEX_FILE_NAME))
        .unwrap();
    index.write_all_at(&[255; 4], 4).unwrap();
    drop(index);
    let c = cache(&directory.0, 2);
    let (bytes, hit) = c.read_through(key, |_| Ok(vec![9; 512])).unwrap();
    assert!(!hit);
    assert_eq!(bytes, vec![9; 512]);
}

#[test]
fn persisted_view_intervals_never_claim_visibility_after_the_verified_cut() {
    let directory = TestDirectory::new("views");
    let old = PageKey::new(3, 9).unwrap();
    let new = PageKey::new(8, 9).unwrap();
    {
        let c = cache(&directory.0, 4);
        c.put_page(old, &[3; 512]).unwrap();
        c.confirm_visible(old, 7).unwrap();
        c.put_page(new, &[8; 512]).unwrap();
        c.confirm_visible(new, 12).unwrap();
    }
    let c = cache(&directory.0, 4);
    for cut in 3..=7 {
        assert_eq!(c.known_at(cut, 9).unwrap().0, old);
    }
    for cut in 8..=12 {
        assert_eq!(c.known_at(cut, 9).unwrap().0, new);
    }
    assert!(c.known_at(2, 9).is_none());
    assert!(c.known_at(13, 9).is_none());
    let absent = PageKey::new(0, 10).unwrap();
    c.put_page(absent, &[0; 512]).unwrap();
    c.confirm_visible(absent, 15).unwrap();
    assert!(c.known_at(14, 10).is_none());
    assert!(c.known_at(16, 10).is_none());
    assert!(c.known_at(15, 10).is_some());
}

#[test]
fn cache_history_identity_fences_equal_page_numbers_and_lsns() {
    let directory = TestDirectory::new("history");
    let config = PageCacheConfig {
        page_size: 512,
        max_bytes: 1024,
        max_pages: 2,
    };
    {
        let c = PageCache::open_scoped(&directory.0, config, 512, [1; 32]).unwrap();
        c.put_page(PageKey::new(1, 1).unwrap(), &[1; 512]).unwrap();
    }
    assert!(PageCache::open_scoped(&directory.0, config, 512, [2; 32])
        .unwrap_err()
        .contains("another history"));
}
