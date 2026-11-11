use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

fn directory(ram_nodes: usize, disk_nodes: usize) -> (PageDirectory, std::path::PathBuf) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().canonicalize().unwrap().join(format!(
        "granatum-radix-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let dir = PageDirectory::open(
        &path,
        (ram_nodes * RESIDENT_CHARGE) as u64,
        (disk_nodes * RECORD) as u64,
    )
    .unwrap();
    (dir, path)
}
fn reference(n: u64, version: u64) -> PageRef {
    PageRef {
        key: PageKey {
            page_no: n,
            version,
        },
        read_lsn: version + 5,
        checksum: [n as u8; 16],
    }
}

#[test]
fn sparse_hundred_gib_directory_pages_under_tiny_metadata_quota() {
    let (d, path) = directory(3, 600);
    let pages = [
        1,
        256,
        257,
        65536,
        65537,
        100 * 1024 * 1024 * 1024 / 4096,
        u32::MAX as u64,
    ];
    for p in pages {
        d.insert(reference(p, 7)).unwrap();
    }
    for _ in 0..3 {
        for p in pages {
            assert_eq!(d.get(p).unwrap(), Some(reference(p, 7)));
        }
        assert_eq!(d.get(2).unwrap(), None);
    }
    let usage = d.usage();
    assert!(usage.reads > 0 && usage.writes > 0);
    assert!(usage.resident_bytes <= usage.ram_limit);
    assert!(usage.file_bytes <= usage.disk_limit);
    drop(d);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn truncate_regrow_reuses_nodes_without_resurrecting_old_pages() {
    let (d, path) = directory(3, 20);
    for generation in 1..=30 {
        for p in [1, 255, 256, 65536, 1 << 24] {
            d.insert(reference(p, generation)).unwrap();
        }
        d.truncate(255).unwrap();
        assert_eq!(d.get(255).unwrap(), Some(reference(255, generation)));
        for p in [256, 65536, 1 << 24] {
            assert_eq!(d.get(p).unwrap(), None);
        }
    }
    drop(d);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn full_directory_preserves_existing_references_and_clear_reclaims_space() {
    let (d, path) = directory(2, 4);
    d.insert(reference(1, 1)).unwrap();
    assert!(d.insert(reference(256, 2)).unwrap_err().contains("quota"));
    assert_eq!(d.get(1).unwrap(), Some(reference(1, 1)));
    d.clear().unwrap();
    d.insert(reference(256, 2)).unwrap();
    assert_eq!(d.get(1).unwrap(), None);
    assert_eq!(d.get(256).unwrap(), Some(reference(256, 2)));
    drop(d);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn corrupt_spilled_metadata_fails_closed_instead_of_selecting_another_version() {
    let (d, path) = directory(2, 30);
    d.insert(reference(1, 1)).unwrap();
    d.insert(reference(1 << 24, 2)).unwrap();
    // A one-node resident cache guarantees that the root is spilled.
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    file.write_all_at(&[0xff], 32).unwrap();
    assert!(d.get(1).unwrap_err().contains("corrupt"));
    drop(d);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn directory_nodes_share_the_node_metadata_quota_and_spill_under_pressure() {
    use crate::storage::page_cache::{PageCacheConfig, PageCachePool};
    let root = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("granatum-directory-shared-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let pool = PageCachePool::open(
        root.join("cache"),
        PageCacheConfig {
            page_size: 4096,
            max_bytes: 4096 * 8,
            max_pages: 8,
        },
        4096 * 8,
    )
    .unwrap();
    let cache = pool.scoped([9; 32]);
    let a = PageDirectory::open_shared(
        &root.join("a"),
        1024 * 1024,
        16 * 1024 * 1024,
        cache.clone(),
    )
    .unwrap();
    let b = PageDirectory::open_shared(
        &root.join("b"),
        1024 * 1024,
        16 * 1024 * 1024,
        cache.clone(),
    )
    .unwrap();
    for n in 1..=32 {
        let page = PageRef {
            key: PageKey {
                version: n,
                page_no: n * 65536,
            },
            checksum: [n as u8; 16],
            read_lsn: n,
        };
        a.insert(page).unwrap();
        b.insert(page).unwrap();
    }
    let before = cache.stats().metadata_bytes;
    assert!(before > 4 * RESIDENT_CHARGE as u64);
    <Mutex<Pager> as MetadataReclaimer>::reclaim(&a.0);
    <Mutex<Pager> as MetadataReclaimer>::reclaim(&b.0);
    assert_eq!(
        cache.stats().metadata_bytes,
        4 * 1024 * 1024 + 2 * RESIDENT_CHARGE as u64
    );
    assert_eq!(a.get(32 * 65536).unwrap().unwrap().key.version, 32);
    assert_eq!(b.get(65536).unwrap().unwrap().key.version, 1);
    drop(a);
    drop(b);
    drop(cache);
    drop(pool);
    std::fs::remove_dir_all(root).unwrap();
}
