mod database;
mod failpoint;
mod ffi;
mod keeper;
mod object_store;
pub mod protocol;
mod store;
mod vfs;

use crate::database::{run_script, run_stdin};
use crate::store::Runtime;
use crate::vfs::RegisteredVfs;
use serde_json::json;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

fn print_status(runtime: &Runtime) {
    let status = runtime.status();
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
        })
    );
}

fn command_run(root: &str, sql_path: &str) -> Result<(), String> {
    let runtime = Arc::new(Runtime::open(root)?);
    let _vfs = RegisteredVfs::new(runtime.clone())?;
    run_script(&runtime, sql_path)?;
    let status = runtime.status();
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
        })
    );
    Ok(())
}

fn command_rollover(root: &str) -> Result<(), String> {
    let runtime = Runtime::open(root)?;
    runtime.rollover()?;
    print_status(&runtime);
    Ok(())
}

fn command_status(root: &str) -> Result<(), String> {
    let runtime = Runtime::open(root)?;
    print_status(&runtime);
    Ok(())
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
