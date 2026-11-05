use crate::app::restore as object_store;
use crate::formats::journal;
use crate::model::protocol;
use crate::model::protocol::{WalIdentityV1, MAX_CHECKPOINT_GENERATION_BYTES};
use crate::runtime::engine::{Runtime, RuntimeConfig};
use crate::sqlite::connection::{run_script, run_stdin};
use crate::sqlite::vfs::RegisteredVfs;
use crate::storage::s3 as s3_store;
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
            "wal_idle_rotation_bytes": status.wal_idle_rotation_bytes,
            "wal_idle_rotation_ms": status.wal_idle_rotation_ms,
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
            "compaction_background": runtime.compaction_status()?,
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
            "region_metadata_image_bytes": metrics.metadata_image_bytes,
            "region_payload_memory_bytes": metrics.payload_memory_bytes,
            "region_page_index_bytes": metrics.page_index_bytes,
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
            "wal_idle_rotation_bytes": status.wal_idle_rotation_bytes,
            "wal_idle_rotation_ms": status.wal_idle_rotation_ms,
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
            "region_metadata_image_bytes": metrics.metadata_image_bytes,
            "region_payload_memory_bytes": metrics.payload_memory_bytes,
            "region_page_index_bytes": metrics.page_index_bytes,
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
        "usage:\n  {program} run ROOT SQL_FILE\n  {program} checkpoint ROOT\n  {program} status ROOT\n  {program} archive ROOT REVISION [PREVIOUS_REVISION]\n  {program} restore ROOT\n  {program} set-current REVISION\n  {program} journal-archive ROOT\n  {program} journal-inspect\n  {program} compact ROOT\n  {program} request-key\n  {program} sql-request ROOT REQUEST_JSON\n  {program} recovery-checkpoint ROOT\n  {program} restore-region ROOT SOURCE_CLUSTER [UNIX_MICROS]\n  {program} recover-open ROOT\n  {program} keeper-node ROOT CLUSTER CONFIG_JSON\n  {program} raft-admin ENDPOINT CLUSTER ADMIN_JSON\n  {program} remote-run ROOT SEEDS_JSON SQL_FILE"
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
            "recovery-checkpoint"
                | "restore-region"
                | "recover-open"
                | "request-key"
                | "sql-request"
                | "run"
                | "checkpoint"
                | "status"
                | "archive"
                | "restore"
                | "set-current"
                | "journal-archive"
                | "journal-inspect"
                | "compact"
                | "keeper-node"
                | "raft-admin"
                | "remote-run"
        )
    {
        return sqlite_cli_compat(&args[1]);
    }
    match args.get(1).map(String::as_str) {
        Some("keeper-node") if args.len() == 5 => {
            let config: crate::keeper::node::KeeperNodeConfig =
                serde_json::from_slice(&fs::read(&args[4]).map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
            let policy = runtime_config_from_env()?.storage_policy;
            let store = match policy {
                crate::runtime::engine::StoragePolicy::S3Required => {
                    Some(Arc::new(s3_store::S3Store::from_env()?))
                }
                crate::runtime::engine::StoragePolicy::UnsafeLocal => {
                    if env::var_os("S3_BUCKET").is_some() {
                        return Err("UnsafeLocal cannot be combined with S3_BUCKET".into());
                    }
                    None
                }
            };
            if config.bootstrap && !Path::new(&args[2]).join("keeper/node.json").exists() {
                if let Some(store) = &store {
                    use crate::storage::objects::ObjectStore;
                    for seed in &config.regions {
                        let namespace = journal::Namespace {
                            cluster_id: args[3].clone(),
                            region_id: seed.storage_shard_id,
                            incarnation: seed.shard_incarnation,
                        };
                        if crate::storage::recovery::current_root(store.as_ref(), &namespace)?
                            .is_some()
                            || store
                                .read_optional(
                                    &namespace.commit_key(1)?,
                                    journal::MAX_COMMIT_BYTES,
                                )?
                                .is_some()
                        {
                            return Err("Region already has S3 history; use a fresh cluster namespace or explicit offline recovery".into());
                        }
                    }
                }
            }
            let archive = crate::keeper::node::ArchiveConfig::from_env()?;
            archive.validate()?;
            let mut host = crate::keeper::node::KeeperHost::start_node(
                Path::new(&args[2]),
                args[3].clone(),
                config,
            )?;
            if let Some(store) = store {
                host.enable_archive(store, archive)?;
            }
            println!(
                "{}",
                json!({"command":"keeper-node","node_id":host.node_id(),"endpoint":host.endpoint()})
            );
            loop {
                std::thread::park();
            }
        }
        Some("raft-admin") if args.len() == 5 => {
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Admin {
                group: crate::keeper::node::RaftGroup,
                action: crate::keeper::node::RaftAdminAction,
            }
            let admin: Admin =
                serde_json::from_slice(&fs::read(&args[4]).map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
            let result = crate::keeper::rpc::RpcClient::default()
                .call(
                    &args[2],
                    crate::keeper::rpc::RpcRequest::RaftAdmin {
                        cluster_id: args[3].clone(),
                        group: admin.group,
                        action: admin.action,
                    },
                )
                .map_err(|e| e.to_string())?;
            let crate::keeper::rpc::RpcResponse::RaftStatus(status) = result else {
                return Err("unexpected Raft admin response".into());
            };
            println!(
                "{}",
                serde_json::to_string(&status).map_err(|e| e.to_string())?
            );
            Ok(())
        }
        Some("remote-run") if args.len() == 5 => {
            let seeds: Vec<String> =
                serde_json::from_slice(&fs::read(&args[3]).map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
            let runtime = runtime_config_from_env()?;
            let mut config =
                super::manager::RuntimeManagerConfig::production_defaults(runtime.cluster_id);
            config.storage_policy = runtime.storage_policy;
            let manager = super::manager::RuntimeManager::open_remote(
                &args[2],
                config,
                runtime.identity.clone(),
                seeds,
            )
            .map_err(|e| e.to_string())?;
            let lease = manager
                .acquire(runtime.identity)
                .map_err(|e| e.to_string())?;
            let db = lease.open_database()?;
            db.exec_printing(&fs::read_to_string(&args[4]).map_err(|e| e.to_string())?)?;
            if db.query_text("PRAGMA quick_check")?.as_deref() != Some("ok") {
                return Err("quick_check failed".into());
            }
            println!(
                "{}",
                json!({"command":"remote-run","commit_lsn":lease.runtime().status().commit_lsn})
            );
            Ok(())
        }
        #[cfg(feature = "benchmarks")]
        Some("benchmark") => super::benchmark::run(&args[2..]),
        Some("recovery-checkpoint") if args.len() == 3 => {
            let runtime = Runtime::open(&args[2], runtime_config_from_env()?)?;
            runtime.archive_journal()?;
            let root = runtime
                .recovery_checkpoint()?
                .ok_or("no archived data to checkpoint")?;
            println!(
                "{}",
                json!({"recovery_root":root.reference()?,"archived_region_seq":root.cursor.seq,"archive_revision":root.cursor.revision,"committed_at_micros":root.cursor.time})
            );
            Ok(())
        }
        Some("restore-region") if args.len() == 4 || args.len() == 5 => {
            let config = runtime_config_from_env()?;
            let source = journal::Namespace {
                cluster_id: args[3].clone(),
                region_id: config.identity.storage_shard_id,
                incarnation: config.identity.shard_incarnation,
            };
            let time = args
                .get(4)
                .map(|t| {
                    t.parse::<i64>()
                        .map_err(|_| "target time must be Unix microseconds")
                })
                .transpose()?;
            let store = s3_store::S3Store::from_env()?;
            let (state, root) = crate::storage::recovery::prepare_restore(
                &store,
                &source,
                &config.cluster_id,
                time,
                crate::model::request::now_micros()?,
                crate::storage::recovery::retention_secs_from_env()?,
            )?;
            let identities: Vec<_> = state
                .streams
                .values()
                .map(|s| s.head.identity.clone())
                .collect();
            let runtime = Runtime::open_recovered(&args[2], config, state, root.clone())?;
            println!(
                "{}",
                json!({"restored_region_seq":root.cursor.seq,"restored_at_micros":root.cursor.time,"streams":identities,"commit_lsn":runtime.status().commit_lsn})
            );
            Ok(())
        }
        Some("recover-open") if args.len() == 3 => {
            let config = runtime_config_from_env()?;
            let store = s3_store::S3Store::from_env()?;
            let namespace = journal::Namespace {
                cluster_id: config.cluster_id.clone(),
                region_id: config.identity.storage_shard_id,
                incarnation: config.identity.shard_incarnation,
            };
            let root = crate::storage::recovery::current_root(&store, &namespace)?
                .ok_or("RecoveryRoot is missing")?;
            let state = crate::storage::recovery::checkpoint(&store, &root)?;
            let runtime = Runtime::open_recovered(&args[2], config, state, root)?;
            print_status(&runtime)
        }
        Some("request-key") if args.len() == 2 => {
            println!(
                "{}",
                hex::encode(crate::model::request::new_key(
                    crate::model::request::now_micros()?
                )?)
            );
            Ok(())
        }
        Some("sql-request") if args.len() == 4 => {
            let bytes = fs::read(&args[3]).map_err(|e| e.to_string())?;
            if bytes.len() > 4 * 1024 * 1024 {
                return Err("request exceeds 4 MiB".into());
            }
            let request: crate::model::request::SqlRequest =
                serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
            let runtime = Arc::new(Runtime::open(&args[2], runtime_config_from_env()?)?);
            let vfs = Arc::new(RegisteredVfs::new(runtime)?);
            let db = crate::sqlite::connection::Database::open(&vfs)?;
            println!(
                "{}",
                serde_json::to_string(&db.execute_request(&request)?).map_err(|e| e.to_string())?
            );
            Ok(())
        }
        Some("compact") if args.len() == 3 => {
            let runtime = Runtime::open(&args[2], runtime_config_from_env()?)?;
            println!(
                "{}",
                json!({"command":"compact","compaction":runtime.compact()?})
            );
            Ok(())
        }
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
            let (revision, seq) =
                if let Some(root) = crate::storage::recovery::current_root(&store, &namespace)? {
                    let mut state = crate::storage::recovery::checkpoint(&store, &root)?;
                    crate::storage::recovery::advance_to(&store, &mut state, None)?;
                    for (stream, state) in state.streams {
                        streams.insert(stream, state.head.commit_lsn);
                    }
                    (state.cursor.revision, state.cursor.seq)
                } else {
                    crate::storage::replay::replay_archive(&store, &namespace, |event| {
                        streams.insert(
                            protocol::StreamKeyV1::from(&event.payload.identity()?),
                            event.payload.position()?.0,
                        );
                        Ok(())
                    })?
                };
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

pub fn run() -> ExitCode {
    let arguments: Vec<String> = env::args().collect();
    let sqlite_cli = arguments.len() == 2
        && !matches!(
            arguments[1].as_str(),
            "recovery-checkpoint"
                | "restore-region"
                | "recover-open"
                | "request-key"
                | "sql-request"
                | "run"
                | "checkpoint"
                | "status"
                | "archive"
                | "restore"
                | "set-current"
                | "journal-archive"
                | "journal-inspect"
                | "compact"
                | "keeper-node"
                | "raft-admin"
                | "remote-run"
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
mod tests;
