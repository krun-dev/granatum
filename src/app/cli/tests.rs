use super::*;
use std::os::unix::fs::PermissionsExt;

#[test]
fn sqlite_cli_memory_root_is_private_and_unique() {
    let first = create_cli_temp_root().unwrap();
    let second = create_cli_temp_root().unwrap();
    assert_ne!(first, second);
    assert_eq!(
        fs::metadata(&first).unwrap().permissions().mode() & 0o777,
        0o700
    );
    fs::write(first.join("owned"), b"owned").unwrap();
    cleanup_cli_root(&first);
    cleanup_cli_root(&second);
    assert!(!first.exists());
    assert!(!second.exists());
}
