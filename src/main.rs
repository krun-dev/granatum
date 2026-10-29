mod database;
mod failpoint;
mod ffi;
mod keeper;
mod keeper_node;
mod keeper_rpc;
mod object_store;
pub mod protocol;
mod raft_state;
mod raft_store;
mod store;
mod vfs;

use crate::database::{run_script, run_stdin};
use crate::object_store::{CheckpointSource, PublishResult};
use crate::store::Runtime;
use crate::vfs::RegisteredVfs;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

fn print_status(runtime: &Runtime) -> Result<(), String> {
    let status = runtime.status();
    let view = runtime.region_view()?;
    let metrics = runtime.keeper_metrics()?;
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
            "replayed_frames": status.replayed_frames,
            "pageserver_applied_lsn": status.applied_lsn,
            "archived_lsn": view.archived_lsn,
            "s3_archived_lsn": env::var_os("S3_BUCKET").map(|_| view.archived_lsn),
            "region_base_lsn": view.base_lsn,
            "raft_last_log_index": metrics.last_log_index,
            "raft_committed_index": metrics.committed_index,
            "raft_applied_index": metrics.applied_index,
            "meta_raft_applied_index": metrics.meta_applied_index,
            "keeper_client_writes": metrics.client_writes,
            "keeper_rpc_requests": metrics.rpc_requests,
            "embedded_transport": metrics.embedded_transport,
        })
    );
    Ok(())
}

fn publish_checkpoint(runtime: &Runtime) -> Result<Option<PublishResult>, String> {
    runtime.flush_pageserver()?;
    let status = runtime.status();
    let view = runtime.region_view()?;
    if status.commit_lsn != view.commit_lsn || status.applied_lsn != view.commit_lsn {
        return Err("PageServer and Region heads disagree before S3 publication".to_string());
    }
    let automatic_publish = env::var("GRANATUM_AUTO_PUBLISH")
        .map(|value| value != "0")
        .unwrap_or(true);
    if status.commit_lsn == 0 || env::var_os("S3_BUCKET").is_none() || !automatic_publish {
        return Ok(None);
    }
    let result = object_store::publish_next_checkpoint(&CheckpointSource {
        image_path: runtime.page_path.clone(),
        log_path: runtime.log_path.clone(),
        state_path: runtime.state_path.clone(),
        generation: status.generation,
        writer_epoch: status.writer_epoch,
        head_lsn: status.commit_lsn,
        head_commit_digest: view.commit_digest,
        applied_lsn: status.applied_lsn,
    })?;
    if result.archived_lsn != view.commit_lsn {
        return Err("S3 checkpoint archived an unexpected Region LSN".to_string());
    }
    runtime.confirm_archive(result.archived_lsn, view.commit_digest)?;
    Ok(Some(result))
}

fn local_checkpoint_digest(runtime: &Runtime) -> Result<[u8; 32], String> {
    let mut hasher = Sha256::new();
    hasher.update(b"granatum-local-checkpoint-v1\0");
    for path in [&runtime.page_path, &runtime.log_path, &runtime.state_path] {
        let bytes = fs::read(path)
            .map_err(|error| format!("read local checkpoint {}: {error}", path.display()))?;
        hasher.update((bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    }
    Ok(hasher.finalize().into())
}

fn command_run(root: &str, sql_path: &str) -> Result<(), String> {
    let runtime = Arc::new(Runtime::open(root)?);
    let _vfs = RegisteredVfs::new(runtime.clone())?;
    run_script(&runtime, sql_path)?;
    let publication = publish_checkpoint(&runtime)?;
    let status = runtime.status();
    let view = runtime.region_view()?;
    let metrics = runtime.keeper_metrics()?;
    println!(
        "{}",
        json!({
            "command": "run",
            "script": sql_path,
            "commit_lsn": status.commit_lsn,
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
            "pageserver_applied_lsn": status.applied_lsn,
            "archived_lsn": view.archived_lsn,
            "s3_archived_lsn": env::var_os("S3_BUCKET").map(|_| view.archived_lsn),
            "s3_revision": publication.as_ref().map(|result| result.revision),
            "s3_published": publication.as_ref().map(|result| result.published),
            "raft_last_log_index": metrics.last_log_index,
            "raft_committed_index": metrics.committed_index,
            "raft_applied_index": metrics.applied_index,
            "meta_raft_applied_index": metrics.meta_applied_index,
            "keeper_client_writes": metrics.client_writes,
            "keeper_rpc_requests": metrics.rpc_requests,
            "embedded_transport": metrics.embedded_transport,
        })
    );
    Ok(())
}

fn command_rollover(root: &str) -> Result<(), String> {
    let runtime = Runtime::open(root)?;
    let publication = publish_checkpoint(&runtime)?;
    let view = runtime.region_view()?;
    let manifest_digest = match publication {
        Some(result) => result.manifest_digest,
        None => {
            if env::var("GRANATUM_ALLOW_LOCAL_CHECKPOINT").as_deref() != Ok("1") {
                return Err(
                    "rollover requires an S3 checkpoint; set GRANATUM_ALLOW_LOCAL_CHECKPOINT=1 only for local tests"
                        .to_string(),
                );
            }
            runtime.confirm_archive(view.commit_lsn, view.commit_digest)?;
            local_checkpoint_digest(&runtime)?
        }
    };
    runtime.rollover(manifest_digest)?;
    print_status(&runtime)?;
    Ok(())
}

fn command_status(root: &str) -> Result<(), String> {
    let runtime = Runtime::open(root)?;
    print_status(&runtime)
}

fn cleanup_cli_root(root: &Path) {
    let _ = fs::remove_dir_all(root);
}

fn sqlite_cli_compat(database_arg: &str) -> Result<(), String> {
    let memory = database_arg == ":memory:";
    let root = if memory {
        env::temp_dir().join(format!("granatum-{}", std::process::id()))
    } else {
        PathBuf::from(format!("{database_arg}.granatum"))
    };
    let result = (|| {
        let runtime = Arc::new(Runtime::open(&root)?);
        let _vfs = RegisteredVfs::new(runtime.clone())?;
        run_stdin(&runtime)
    })();
    if memory {
        cleanup_cli_root(&root);
    }
    result
}

fn usage(program: &str) {
    eprintln!(
        "usage:\n  {program} run ROOT SQL_FILE\n  {program} rollover ROOT\n  {program} status ROOT\n  {program} archive ROOT REVISION [PREVIOUS_REVISION]\n  {program} restore ROOT\n  {program} set-current REVISION"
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
            "run" | "rollover" | "status" | "archive" | "restore" | "set-current"
        )
    {
        return sqlite_cli_compat(&args[1]);
    }
    match args.get(1).map(String::as_str) {
        Some("run") if args.len() == 4 => command_run(&args[2], &args[3]),
        Some("rollover") if args.len() == 3 => command_rollover(&args[2]),
        Some("status") if args.len() == 3 => command_status(&args[2]),
        Some("archive") if args.len() == 4 || args.len() == 5 => {
            let revision = positive_revision(&args[3])?;
            let previous = args
                .get(4)
                .map(|value| positive_revision(value))
                .transpose()?;
            object_store::archive(Path::new(&args[2]), revision, previous)
        }
        Some("restore") if args.len() == 3 => object_store::restore(Path::new(&args[2])),
        Some("set-current") if args.len() == 3 => {
            object_store::set_current(positive_revision(&args[2])?)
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
            "run" | "rollover" | "status" | "archive" | "restore" | "set-current"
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
