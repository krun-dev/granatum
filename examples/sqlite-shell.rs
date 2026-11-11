//! SQLite CLI adapter for the external SQLTest corpus, not a production command.
use granatum::model::protocol::WalIdentityV1;
use granatum::runtime::engine::{Runtime, RuntimeConfig};
use granatum::sqlite::{connection::Database, vfs::RegisteredVfs};
use std::{
    env, fs,
    io::{self, Read},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{SystemTime, UNIX_EPOCH},
};

fn cleanup_cli_root(root: &Path) {
    let _ = fs::remove_dir_all(root);
}

fn create_cli_temp_root() -> Result<PathBuf, String> {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "system clock is before UNIX epoch".to_string())?
        .as_nanos();
    for _ in 0..32 {
        let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
        let root = env::temp_dir().join(format!(
            "granatum-{}-{timestamp:x}-{sequence:x}",
            std::process::id()
        ));
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700);
        match builder.create(&root) {
            Ok(()) => return Ok(root),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(format!(
                    "create private SQLite CLI temporary directory: {error}"
                ))
            }
        }
    }
    Err("could not allocate a unique SQLite CLI temporary directory".to_string())
}

fn sqlite_cli_compat(database_arg: &str) -> Result<(), String> {
    let memory = database_arg == ":memory:";
    let root = if memory {
        create_cli_temp_root()?
    } else {
        PathBuf::from(format!("{database_arg}.granatum"))
    };
    let result = (|| {
        let runtime = Arc::new(Runtime::open(
            &root,
            RuntimeConfig::new_unsafe_local(
                WalIdentityV1 {
                    tenant_id: "sqltest".into(),
                    db_id: "sqlite-shell".into(),
                    timeline_id: "main".into(),
                    storage_shard_id: 1,
                    shard_incarnation: 1,
                    placement_epoch: 1,
                },
                "sqlite-shell".into(),
            )?,
        )?);
        let vfs = Arc::new(RegisteredVfs::new(runtime.clone())?);
        let database = Database::open(&vfs)?;
        let mut sql = String::new();
        io::stdin()
            .read_to_string(&mut sql)
            .map_err(|e| e.to_string())?;
        database.exec_printing(&sql)
    })();
    if memory {
        cleanup_cli_root(&root);
    }
    result
}

fn main() -> ExitCode {
    let args: Vec<_> = env::args().collect();
    let result = if args.len() == 2 {
        sqlite_cli_compat(&args[1])
    } else {
        Err("usage: sqlite-shell DATABASE".into())
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            if let Some((code, message)) = error
                .strip_prefix("execute SQL: rc=")
                .and_then(|rest| rest.split_once(": "))
            {
                eprintln!("Runtime error: {message} ({code})");
            } else {
                eprintln!("Error: {error}");
            }
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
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
}
