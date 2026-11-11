use std::process::{Command, Stdio};

#[test]
fn unknown_command_cannot_create_a_database() {
    let root = std::env::temp_dir().join(format!("granatum-cli-contract-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_granatum"))
        .current_dir(&root)
        .arg("unknown-command")
        .env("GRANATUM_UNSAFE_LOCAL_NO_S3", "1")
        .env("GRANATUM_BASE_DISK_CACHE_BYTES", "1073741824")
        .env_remove("S3_BUCKET")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let created = root.join("unknown-command.granatum").exists();
    std::fs::remove_dir_all(&root).unwrap();
    assert!(
        !output.status.success(),
        "unknown command accepted as a database path"
    );
    assert!(
        !created,
        "unknown command created a database before reporting an error"
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid arguments"));
}
