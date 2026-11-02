#![recursion_limit = "256"]
mod archive_reader;

pub mod compaction;
mod database;
mod failpoint;
mod ffi;
pub mod journal;
mod keeper;
mod keeper_node;
mod keeper_rpc;
mod object_store;
mod page_cache;
mod path_safety;
pub mod protocol;
mod raft_state;
mod raft_store;
pub mod runtime_manager;
mod s3_store;
mod snapshot;
mod store;
mod vfs;

use crate::database::{run_script, run_stdin};
use crate::protocol::{WalIdentityV1, MAX_CHECKPOINT_GENERATION_BYTES};
use crate::store::{Runtime, RuntimeConfig};
use crate::vfs::RegisteredVfs;
use serde_json::json;
use std::env;
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn print_status(runtime: &Runtime) -> Result<(), String> {
    let status = runtime.status();
    let view = runtime.region_view()?;
    let metrics = runtime.keeper_metrics()?;
    let journal = runtime.journal_state()?;
    let (page, anchor, wal, shm) = runtime.local_file_sizes();
    println!(
        "{}",
        json!({
            "writer_epoch": status.writer_epoch,
            "generation": status.generation,
            "commit_lsn": status.commit_lsn,
            "applied_lsn": status.applied_lsn,
            "remote_main_bytes": page,
            "compute_anchor_bytes": anchor,
            "compute_wal_bytes": wal,
            "compute_shm_bytes": shm,
            "logical_db_bytes": status.logical_db_bytes,
            "page_cache_pages": status.page_cache_pages,
            "page_cache_bytes": status.page_cache_bytes,
            "page_cache_file_bytes": status.page_cache_file_bytes,
            "page_cache_max_pages": status.page_cache_max_pages,
            "page_cache_max_bytes": status.page_cache_max_bytes,
            "max_compute_wal_bytes": status.max_compute_wal_bytes,
            "wal_session_rotation_bytes": status.wal_session_rotation_bytes,
            "temp_active_bytes": status.temp_active_bytes,
            "max_temp_file_bytes": status.max_temp_file_bytes,
            "max_temp_bytes": status.max_temp_bytes,
            "page_cache_hits": status.page_cache_hits,
            "page_cache_misses": status.page_cache_misses,
            "replayed_frames": status.replayed_frames,
            "archived_lsn": view.archived_lsn,
            "base_lsn": view.base_lsn,
            "region_seq": journal.region_seq,
            "archived_region_seq": journal.archived_seq,
            "archive_revision": journal.archive_revision,
            "archive_pending": journal.pending.is_some(),
            "archive_background": runtime.archive_status()?,
            "archive_reads": runtime.archive_read_stats(),
            "journal_unarchived_bytes": journal.unarchived_bytes,
            "journal_local_bytes": runtime.journal_local_bytes()?,
            "generation_wal_bytes": view.generation_command_bytes,
            "wal_session_start_lsn": view.generation_start_lsn,
            "wal_session_bytes": view.wal_session_command_bytes,
            "generation_wal_limit_bytes": MAX_CHECKPOINT_GENERATION_BYTES,
            "frozen_generation": view.frozen_generation.as_ref().map(|frozen| frozen.wal_generation),
            "frozen_start_lsn": view.frozen_generation.as_ref().map(|frozen| frozen.start_lsn),
            "frozen_end_lsn": view.frozen_generation.as_ref().map(|frozen| frozen.end_lsn),
            "frozen_wal_bytes": view.frozen_generation.as_ref().map(|frozen| frozen.command_bytes),
            "raft_last_log_index": metrics.last_log_index,
            "raft_committed_index": metrics.committed_index,
            "raft_applied_index": metrics.applied_index,
            "meta_raft_applied_index": metrics.meta_applied_index,
            "keeper_client_writes": metrics.client_writes,
            "keeper_rpc_requests": metrics.rpc_requests,
            "fetch_rpc_requests": metrics.fetch_rpc_requests,
            "page_read_requests": metrics.page_read_requests,
            "retained_records": metrics.retained_records,
            "retained_bytes": metrics.retained_bytes,
            "oldest_retained_lsn": metrics.oldest_retained_lsn,
            "compacted_lsn": metrics.compacted_lsn,
            "embedded_transport": metrics.embedded_transport,
        })
    );
    Ok(())
}

fn env_id(name: &str, default: &str) -> Result<String, String> {
    let value = env::var(name).unwrap_or_else(|_| default.to_string());
    if value.is_empty() || value.len() > u16::MAX as usize {
        return Err(format!("invalid {name}"));
    }
    Ok(value)
}

fn env_epoch(name: &str, default: u64) -> Result<u64, String> {
    match env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .ok()
            .filter(|value| *value > 0)
            .ok_or_else(|| format!("{name} must be a positive integer")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => Err(format!("{name} must contain valid UTF-8")),
    }
}

fn runtime_config_from_env() -> Result<RuntimeConfig, String> {
    let identity = WalIdentityV1 {
        tenant_id: env_id("TENANT_ID", "tenant-default")?,
        db_id: env_id("DB_ID", "db-000001")?,
        timeline_id: env_id("TIMELINE_ID", "main")?,
        storage_shard_id: env_epoch("STORAGE_SHARD_ID", 1)?,
        shard_incarnation: env_epoch("SHARD_INCARNATION", 1)?,
        placement_epoch: env_epoch("PLACEMENT_EPOCH", 1)?,
    };
    let cluster_id = env_id("CLUSTER_ID", "granatum-local")?;
    match env::var("GRANATUM_UNSAFE_LOCAL_NO_S3") {
        Err(env::VarError::NotPresent) => RuntimeConfig::new(identity, cluster_id),
        Ok(value) if value == "1" => RuntimeConfig::new_unsafe_local(identity, cluster_id),
        Ok(_) => Err("GRANATUM_UNSAFE_LOCAL_NO_S3 must be exactly 1 when enabled".to_string()),
        Err(env::VarError::NotUnicode(_)) => {
            Err("GRANATUM_UNSAFE_LOCAL_NO_S3 must contain valid UTF-8".to_string())
        }
    }
}

fn command_run(root: &str, sql_path: &str) -> Result<(), String> {
    let runtime = Arc::new(Runtime::open(root, runtime_config_from_env()?)?);
    let vfs = Arc::new(RegisteredVfs::new(runtime.clone())?);
    run_script(&vfs, sql_path)?;
    let status = runtime.status();
    let view = runtime.region_view()?;
    let metrics = runtime.keeper_metrics()?;
    println!(
        "{}",
        json!({
            "command": "run",
            "script": sql_path,
            "commit_lsn": status.commit_lsn,
            "applied_lsn": status.applied_lsn,
            "generation": status.generation,
            "remote_reads": status.remote_reads,
            "remote_read_bytes": status.remote_read_bytes,
            "bootstrap_main_writes": status.bootstrap_main_writes,
            "bootstrap_main_write_bytes": status.bootstrap_main_write_bytes,
            "wal_writes": status.wal_writes,
            "wal_write_bytes": status.wal_write_bytes,
            "wal_syncs": status.wal_syncs,
            "wal_truncates": status.wal_truncates,
            "temp_opens": status.temp_opens,
            "temp_reads": status.temp_reads,
            "temp_read_bytes": status.temp_read_bytes,
            "temp_writes": status.temp_writes,
            "temp_write_bytes": status.temp_write_bytes,
            "durable_log_appends": status.durable_log_appends,
            "committed_frames": status.committed_frames,
            "replayed_frames": status.replayed_frames,
            "logical_db_bytes": status.logical_db_bytes,
            "page_cache_pages": status.page_cache_pages,
            "page_cache_bytes": status.page_cache_bytes,
            "page_cache_file_bytes": status.page_cache_file_bytes,
            "page_cache_max_pages": status.page_cache_max_pages,
            "page_cache_max_bytes": status.page_cache_max_bytes,
            "max_compute_wal_bytes": status.max_compute_wal_bytes,
            "wal_session_rotation_bytes": status.wal_session_rotation_bytes,
            "temp_active_bytes": status.temp_active_bytes,
            "max_temp_file_bytes": status.max_temp_file_bytes,
            "max_temp_bytes": status.max_temp_bytes,
            "page_cache_hits": status.page_cache_hits,
            "page_cache_misses": status.page_cache_misses,
            "archived_lsn": view.archived_lsn,
            "base_lsn": view.base_lsn,
            "generation_wal_bytes": view.generation_command_bytes,
            "wal_session_start_lsn": view.generation_start_lsn,
            "wal_session_bytes": view.wal_session_command_bytes,
            "generation_wal_limit_bytes": MAX_CHECKPOINT_GENERATION_BYTES,
            "frozen_generation": view.frozen_generation.as_ref().map(|frozen| frozen.wal_generation),
            "frozen_start_lsn": view.frozen_generation.as_ref().map(|frozen| frozen.start_lsn),
            "frozen_end_lsn": view.frozen_generation.as_ref().map(|frozen| frozen.end_lsn),
            "frozen_wal_bytes": view.frozen_generation.as_ref().map(|frozen| frozen.command_bytes),
            "raft_last_log_index": metrics.last_log_index,
            "raft_committed_index": metrics.committed_index,
            "raft_applied_index": metrics.applied_index,
            "meta_raft_applied_index": metrics.meta_applied_index,
            "keeper_client_writes": metrics.client_writes,
            "keeper_rpc_requests": metrics.rpc_requests,
            "fetch_rpc_requests": metrics.fetch_rpc_requests,
            "page_read_requests": metrics.page_read_requests,
            "retained_records": metrics.retained_records,
            "retained_bytes": metrics.retained_bytes,
            "oldest_retained_lsn": metrics.oldest_retained_lsn,
            "compacted_lsn": metrics.compacted_lsn,
            "embedded_transport": metrics.embedded_transport,
        })
    );
    Ok(())
}

fn command_checkpoint(root: &str) -> Result<(), String> {
    let runtime = Runtime::open(root, runtime_config_from_env()?)?;
    if let Some(publication) = runtime.publish_checkpoint()? {
        runtime.rollover(publication)?;
    }
    print_status(&runtime)?;
    Ok(())
}

fn command_status(root: &str) -> Result<(), String> {
    let runtime = Runtime::open(root, runtime_config_from_env()?)?;
    print_status(&runtime)
}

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
        let runtime = Arc::new(Runtime::open(&root, runtime_config_from_env()?)?);
        let vfs = Arc::new(RegisteredVfs::new(runtime.clone())?);
        run_stdin(&vfs)
    })();
    if memory {
        cleanup_cli_root(&root);
    }
    result
}

fn usage(program: &str) {
    eprintln!(
        "usage:\n  {program} run ROOT SQL_FILE\n  {program} checkpoint ROOT\n  {program} status ROOT\n  {program} archive ROOT REVISION [PREVIOUS_REVISION]\n  {program} restore ROOT\n  {program} set-current REVISION\n  {program} journal-archive ROOT\n  {program} journal-inspect"
    );
}

fn positive_revision(value: &str) -> Result<u64, String> {
    value
        .parse::<u64>()
        .ok()
        .filter(|revision| *revision > 0)
        .ok_or_else(|| format!("invalid catalog revision: {value}"))
}

fn real_main() -> Result<(), String> {
    let args: Vec<String> = env::args().collect();
    if args.len() == 2
        && !matches!(
            args[1].as_str(),
            "run"
                | "checkpoint"
                | "status"
                | "archive"
                | "restore"
                | "set-current"
                | "journal-archive"
                | "journal-inspect"
        )
    {
        return sqlite_cli_compat(&args[1]);
    }
    match args.get(1).map(String::as_str) {
        Some("journal-archive") if args.len() == 3 => {
            let runtime = Runtime::open(&args[2], runtime_config_from_env()?)?;
            let result = runtime.archive_journal()?;
            println!(
                "{}",
                json!({"command": "journal-archive", "archive": result})
            );
            Ok(())
        }
        Some("journal-inspect") if args.len() == 2 => {
            let config = runtime_config_from_env()?;
            let namespace = journal::Namespace {
                cluster_id: config.cluster_id,
                region_id: config.identity.storage_shard_id,
                incarnation: config.identity.shard_incarnation,
            };
            let store = s3_store::S3Store::from_env()?;
            let mut streams = std::collections::BTreeMap::new();
            let (revision, seq) = journal::replay_archive(&store, &namespace, |event| {
                streams.insert(
                    protocol::StreamKeyV1::from(&event.payload.identity()?),
                    event.payload.position()?.0,
                );
                Ok(())
            })?;
            println!(
                "{}",
                json!({"command": "journal-inspect", "archive_revision": revision, "archived_region_seq": seq, "streams": streams.into_iter().map(|(stream, lsn)| json!({"stream": stream, "commit_lsn": lsn})).collect::<Vec<_>>()})
            );
            Ok(())
        }
        Some("run") if args.len() == 4 => command_run(&args[2], &args[3]),
        Some("checkpoint") if args.len() == 3 => command_checkpoint(&args[2]),
        Some("status") if args.len() == 3 => command_status(&args[2]),
        Some("archive") if args.len() == 4 || args.len() == 5 => {
            let revision = positive_revision(&args[3])?;
            let previous = args
                .get(4)
                .map(|value| positive_revision(value))
                .transpose()?;
            object_store::archive(
                Path::new(&args[2]),
                runtime_config_from_env()?,
                revision,
                previous,
            )
        }
        Some("restore") if args.len() == 3 => {
            object_store::restore(Path::new(&args[2]), runtime_config_from_env()?)
        }
        Some("set-current") if args.len() == 3 => {
            object_store::set_current(runtime_config_from_env()?, positive_revision(&args[2])?)
        }
        _ => {
            usage(args.first().map(String::as_str).unwrap_or("granatum"));
            Err("invalid arguments".to_string())
        }
    }
}

fn main() -> ExitCode {
    let arguments: Vec<String> = env::args().collect();
    let sqlite_cli = arguments.len() == 2
        && !matches!(
            arguments[1].as_str(),
            "run"
                | "checkpoint"
                | "status"
                | "archive"
                | "restore"
                | "set-current"
                | "journal-archive"
                | "journal-inspect"
        );
    match real_main() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            if sqlite_cli {
                if let Some(rest) = error.strip_prefix("execute SQL: rc=") {
                    if let Some((code, message)) = rest.split_once(": ") {
                        eprintln!("Runtime error: {message} ({code})");
                    } else {
                        eprintln!("Error: {error}");
                    }
                } else {
                    eprintln!("Error: {error}");
                }
            } else {
                eprintln!("granatum: {error}");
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
