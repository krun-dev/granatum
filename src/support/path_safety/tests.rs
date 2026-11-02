use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_PATH: AtomicU64 = AtomicU64::new(1);

#[cfg(unix)]
#[test]
fn rejects_an_existing_ancestor_symlink() {
    use std::os::unix::fs::symlink;

    let base = std::env::temp_dir().join(format!(
        "granatum-path-safety-{}-{}",
        std::process::id(),
        NEXT_PATH.fetch_add(1, Ordering::Relaxed)
    ));
    let real = base.join("real");
    fs::create_dir_all(&real).unwrap();
    let link = base.join("link");
    symlink(&real, &link).unwrap();
    assert!(reject_symlink_components(&link.join("new/file"), "test", true).is_err());
    assert!(!real.join("new").exists());
    fs::remove_file(link).unwrap();
    fs::remove_dir_all(base).unwrap();

    let cwd = std::env::current_dir().unwrap();
    let local = cwd.join(format!(
        ".granatum-path-safety-{}-{}",
        std::process::id(),
        NEXT_PATH.fetch_add(1, Ordering::Relaxed)
    ));
    let real = local.join("real");
    fs::create_dir_all(&real).unwrap();
    let link = local.join("link");
    symlink(&real, &link).unwrap();
    let relative = link.strip_prefix(&cwd).unwrap().join("missing/target");
    assert!(reject_symlink_components(&relative, "relative test", true).is_err());
    fs::remove_file(link).unwrap();
    fs::remove_dir_all(local).unwrap();
}
