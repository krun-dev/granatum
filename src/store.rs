use crate::failpoint;
use crate::keeper::{AppendCommitRequest, KeeperClient, KeeperClientConfig};
#[cfg(test)]
use crate::keeper::{ClusterMap, CommitReceipt, CommitStatus, EmbeddedKeeperTransport, RpcError};
use crate::keeper_node::{KeeperHost, KeeperInitialization};
use crate::keeper_rpc::{RpcClient, TcpKeeperTransport};
use crate::protocol::{
    command_framed_len, RaftCommandV1, WalIdentityV1, WalTxnRecordV1, ENVELOPE_SIZE,
};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

pub const MAX_WAL_BYTES: usize = 16 * 1024 * 1024;
const GENERATION_PENDING_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct GenerationPending {
    version: u32,
    old_generation: u64,
    new_generation: u64,
    base_lsn: u64,
    base_manifest_digest: [u8; 32],
}

impl GenerationPending {
    fn validate(&self) -> Result<(), String> {
        if self.version != GENERATION_PENDING_VERSION
            || self.old_generation == 0
            || self.new_generation != self.old_generation.saturating_add(1)
            || self.base_lsn == 0
            || self.base_manifest_digest == [0; 32]
        {
            return Err("invalid generation.pending intent".to_string());
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeState {
    pub writer_epoch: u64,
    pub generation: u64,
    pub commit_lsn: u64,
    pub applied_lsn: u64,
    pub last_frame: u32,
    pub wal_salt: [u8; 8],
    pub checksum_end: [u32; 2],
    pub bootstrapping: bool,
    pub poisoned: bool,
    pub remote_reads: u64,
    pub remote_read_bytes: u64,
    pub bootstrap_main_writes: u64,
    pub bootstrap_main_write_bytes: u64,
    pub wal_writes: u64,
    pub wal_write_bytes: u64,
    pub wal_syncs: u64,
    pub wal_truncates: u64,
    pub temp_opens: u64,
    pub temp_reads: u64,
    pub temp_read_bytes: u64,
    pub temp_writes: u64,
    pub temp_write_bytes: u64,
    pub durable_log_appends: u64,
    pub committed_frames: u64,
    pub replayed_frames: u64,
}

#[derive(Debug)]
pub struct Runtime {
    pub compute_dir: PathBuf,
    pub anchor_path: PathBuf,
    pub page_path: PathBuf,
    pub log_path: PathBuf,
    pub state_path: PathBuf,
    generation_pending_path: PathBuf,
    pub identity: WalIdentityV1,
    state: Mutex<RuntimeState>,
    commit_guard: Mutex<()>,
    keeper: KeeperClient,
    keeper_rpc: RpcClient,
    keeper_endpoint: String,
    _keeper_host: KeeperHost,
}

#[derive(Debug, Clone)]
pub struct Status {
    pub writer_epoch: u64,
    pub generation: u64,
    pub commit_lsn: u64,
    pub applied_lsn: u64,
    pub remote_reads: u64,
    pub remote_read_bytes: u64,
    pub bootstrap_main_writes: u64,
    pub bootstrap_main_write_bytes: u64,
    pub wal_writes: u64,
    pub wal_write_bytes: u64,
    pub wal_syncs: u64,
    pub wal_truncates: u64,
    pub temp_opens: u64,
    pub temp_reads: u64,
    pub temp_read_bytes: u64,
    pub temp_writes: u64,
    pub temp_write_bytes: u64,
    pub durable_log_appends: u64,
    pub committed_frames: u64,
    pub replayed_frames: u64,
}

fn read_u32_be(bytes: &[u8], offset: usize) -> Result<u32, String> {
    bytes
        .get(offset..offset + 4)
        .ok_or_else(|| "short be u32".to_string())?
        .try_into()
        .map(u32::from_be_bytes)
        .map_err(|_| "invalid be u32".to_string())
}

fn sync_dir(path: &Path) -> Result<(), String> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|error| format!("sync directory {}: {error}", path.display()))
}

fn write_generation_pending(path: &Path, pending: &GenerationPending) -> Result<(), String> {
    pending.validate()?;
    let parent = path.parent().ok_or("generation.pending has no parent")?;
    let temporary = parent.join("generation.pending.tmp");
    let bytes = serde_json::to_vec(pending)
        .map_err(|error| format!("encode generation.pending: {error}"))?;
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)
        .map_err(|error| format!("create generation.pending: {error}"))?;
    file.write_all(&bytes)
        .map_err(|error| format!("write generation.pending: {error}"))?;
    file.sync_all()
        .map_err(|error| format!("sync generation.pending: {error}"))?;
    drop(file);
    fs::rename(&temporary, path).map_err(|error| format!("install generation.pending: {error}"))?;
    sync_dir(parent)
}

fn read_generation_pending(path: &Path) -> Result<Option<GenerationPending>, String> {
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path).map_err(|error| format!("read generation.pending: {error}"))?;
    let pending: GenerationPending = serde_json::from_slice(&bytes)
        .map_err(|error| format!("decode generation.pending: {error}"))?;
    pending.validate()?;
    Ok(Some(pending))
}

fn remove_generation_pending(path: &Path) -> Result<(), String> {
    fs::remove_file(path).map_err(|error| format!("remove generation.pending: {error}"))?;
    sync_dir(path.parent().ok_or("generation.pending has no parent")?)
}

fn append_command_file(path: &Path, encoded: &[u8]) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|error| error.to_string())?;
    if failpoint::active("command-log-after-partial-write") {
        let split = ENVELOPE_SIZE + (encoded.len() - ENVELOPE_SIZE) / 2;
        file.write_all(&encoded[..split])
            .map_err(|error| error.to_string())?;
        failpoint::crash("command-log-after-partial-write");
    }
    file.write_all(encoded).map_err(|error| error.to_string())?;
    failpoint::crash("command-log-after-write");
    file.sync_all().map_err(|error| error.to_string())?;
    failpoint::crash("command-log-after-file-sync");
    drop(file);
    sync_dir(path.parent().ok_or("log has no parent")?)?;
    failpoint::crash("command-log-after-directory-sync");
    Ok(())
}

fn scan_command_bytes(
    path: &Path,
    identity: &WalIdentityV1,
    tolerate_torn_tail: bool,
) -> Result<(Vec<Vec<u8>>, bool), String> {
    if !path.exists() {
        return Ok((Vec::new(), true));
    }
    let mut log = File::open(path).map_err(|error| error.to_string())?;
    let size = log.metadata().map_err(|error| error.to_string())?.len();
    let mut offset = 0_u64;
    let mut commands = Vec::new();
    while offset < size {
        if size - offset < ENVELOPE_SIZE as u64 {
            if tolerate_torn_tail {
                return Ok((commands, false));
            }
            return Err("truncated Keeper command header".to_string());
        }
        let mut header = [0_u8; ENVELOPE_SIZE];
        log.seek(SeekFrom::Start(offset))
            .and_then(|_| log.read_exact(&mut header))
            .map_err(|error| error.to_string())?;
        let total = match command_framed_len(&header) {
            Ok(total) => total,
            Err(_) if tolerate_torn_tail => return Ok((commands, false)),
            Err(error) => return Err(error),
        };
        if size - offset < total as u64 {
            if tolerate_torn_tail {
                return Ok((commands, false));
            }
            return Err("truncated Keeper command body".to_string());
        }
        let mut encoded = vec![0_u8; total];
        encoded[..ENVELOPE_SIZE].copy_from_slice(&header);
        log.read_exact(&mut encoded[ENVELOPE_SIZE..])
            .map_err(|error| error.to_string())?;
        let command = match RaftCommandV1::decode(&encoded) {
            Ok(command) => command,
            Err(_) if tolerate_torn_tail => return Ok((commands, false)),
            Err(error) => return Err(error),
        };
        let RaftCommandV1::CommitWal(record) = command else {
            return Err("PageServer log contains a non-WAL command".to_string());
        };
        if &record.identity != identity {
            return Err("Keeper history belongs to a different database stream".to_string());
        }
        commands.push(encoded);
        offset += total as u64;
    }
    Ok((commands, true))
}

fn derive_writer_and_generation(
    path: &Path,
    identity: &WalIdentityV1,
) -> Result<Option<(u64, u64)>, String> {
    let (commands, _) = scan_command_bytes(path, identity, true)?;
    let mut writer_epoch = None;
    let mut generation = 0_u64;
    let mut previous_lsn = 0_u64;
    for encoded in commands {
        let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&encoded)? else {
            unreachable!("scan_command_bytes only returns WAL commands");
        };
        if record.previous_lsn != previous_lsn || record.commit_lsn != previous_lsn + 1 {
            return Err("cannot derive cache state from non-contiguous WAL".to_string());
        }
        if writer_epoch.is_some_and(|epoch| epoch != record.writer_epoch) {
            return Err("cannot derive cache state across writer epochs".to_string());
        }
        if generation == 0 {
            if record.wal_generation != 1 {
                return Err("cache log is missing WAL generation 1".to_string());
            }
        } else if record.wal_generation != generation
            && record.wal_generation != generation.saturating_add(1)
        {
            return Err("cache log contains a non-contiguous WAL generation".to_string());
        }
        writer_epoch = Some(record.writer_epoch);
        generation = record.wal_generation;
        previous_lsn = record.commit_lsn;
    }
    Ok(writer_epoch.map(|writer_epoch| (writer_epoch, generation)))
}

#[cfg(test)]
fn scan_commit_receipts(
    path: &Path,
    identity: &WalIdentityV1,
    tolerate_torn_tail: bool,
) -> Result<(Vec<CommitReceipt>, bool), String> {
    let (commands, clean_tail) = scan_command_bytes(path, identity, tolerate_torn_tail)?;
    let mut receipts = Vec::new();
    for encoded in commands {
        let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&encoded)? else {
            unreachable!("scan_command_bytes only returns WAL commands");
        };
        if record.request_id == [0; 16] {
            continue;
        }
        let receipt = CommitReceipt {
            region_id: record.identity.storage_shard_id,
            commit_lsn: record.commit_lsn,
            request_id: record.request_id,
            request_digest: record.request_digest,
            leader_id: 1,
            term: 1,
        };
        if receipts.iter().any(|previous: &CommitReceipt| {
            previous.request_id == receipt.request_id && previous != &receipt
        }) {
            return Err("conflicting request identity in Keeper history".to_string());
        }
        receipts.push(receipt);
    }
    Ok((receipts, clean_tail))
}

#[cfg(test)]
fn local_commit_status(
    path: &Path,
    identity: &WalIdentityV1,
    request: &AppendCommitRequest,
) -> Result<CommitStatus, RpcError> {
    if path.exists() {
        File::open(path)
            .and_then(|file| file.sync_all())
            .map_err(|error| RpcError::OutcomeUnknown(format!("sync local Keeper log: {error}")))?;
        sync_dir(
            path.parent()
                .ok_or_else(|| RpcError::Protocol("Keeper log has no parent".to_string()))?,
        )
        .map_err(|error| RpcError::OutcomeUnknown(format!("sync Keeper directory: {error}")))?;
    }
    let (receipts, clean_tail) = scan_commit_receipts(path, identity, true)
        .map_err(|error| RpcError::OutcomeUnknown(format!("scan local Keeper log: {error}")))?;
    if let Some(receipt) = receipts
        .into_iter()
        .find(|receipt| receipt.request_id == request.request_id)
    {
        if receipt.request_digest != request.request_digest {
            return Err(RpcError::RequestConflict);
        }
        return Ok(CommitStatus::Committed(receipt));
    }
    if clean_tail {
        Ok(CommitStatus::Absent {
            leader_id: 1,
            term: 1,
        })
    } else {
        Ok(CommitStatus::Unknown)
    }
}

fn file_size(path: &Path) -> u64 {
    fs::metadata(path)
        .map(|metadata| metadata.len())
        .unwrap_or(0)
}

fn env_id(name: &str, default: &str) -> Result<String, String> {
    let value = std::env::var(name).unwrap_or_else(|_| default.to_string());
    if value.is_empty() || value.len() > u16::MAX as usize {
        return Err(format!("invalid {name}"));
    }
    Ok(value)
}

fn env_epoch(name: &str, default: u64) -> Result<u64, String> {
    match std::env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .ok()
            .filter(|value| *value > 0)
            .ok_or_else(|| format!("{name} must be a positive integer")),
        Err(_) => Ok(default),
    }
}

fn runtime_identity() -> Result<WalIdentityV1, String> {
    let identity = WalIdentityV1 {
        tenant_id: env_id("TENANT_ID", "tenant-default")?,
        db_id: env_id("DB_ID", "db-000001")?,
        timeline_id: env_id("TIMELINE_ID", "main")?,
        storage_shard_id: env_epoch("STORAGE_SHARD_ID", 1)?,
        shard_incarnation: env_epoch("SHARD_INCARNATION", 1)?,
        placement_epoch: env_epoch("PLACEMENT_EPOCH", 1)?,
    };
    identity.validate()?;
    Ok(identity)
}

impl Runtime {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, String> {
        Self::open_inner(root, None)
    }

    pub fn open_restored(
        root: impl AsRef<Path>,
        expected_generation: u64,
        manifest_sha256: [u8; 32],
    ) -> Result<Self, String> {
        if expected_generation == 0 || manifest_sha256 == [0; 32] {
            return Err(
                "restored checkpoint generation and manifest digest must be non-zero".to_string(),
            );
        }
        Self::open_inner(root, Some((expected_generation, manifest_sha256)))
    }

    fn open_inner(
        root: impl AsRef<Path>,
        restored: Option<(u64, [u8; 32])>,
    ) -> Result<Self, String> {
        let root = root.as_ref().to_path_buf();
        let identity = runtime_identity()?;
        let compute_dir = root.join("compute");
        let page_dir = root.join("page-server");
        let wal_dir = root.join("wal-service");
        fs::create_dir_all(&compute_dir).map_err(|error| error.to_string())?;
        fs::create_dir_all(&page_dir).map_err(|error| error.to_string())?;
        fs::create_dir_all(&wal_dir).map_err(|error| error.to_string())?;
        let anchor_path = compute_dir.join("main.anchor");
        let page_path = page_dir.join("main.db");
        let log_path = wal_dir.join("commits.log");
        let state_path = wal_dir.join("state");
        let generation_pending_path = wal_dir.join("generation.pending");
        let page_missing = !page_path.exists();
        let log_missing = !log_path.exists();
        let state_missing = !state_path.exists();
        let meta_raft_path = root.join("keeper/meta/raft.redb");
        let region_raft_path = root.join(format!(
            "keeper/regions/{}/raft.redb",
            identity.storage_shard_id
        ));
        let meta_raft_exists = meta_raft_path.exists();
        let region_raft_exists = region_raft_path.exists();
        let local_cache_exists = !page_missing
            || !log_missing
            || !state_missing
            || generation_pending_path.exists()
            || anchor_path.exists()
            || PathBuf::from(format!("{}-wal", anchor_path.display())).exists()
            || PathBuf::from(format!("{}-shm", anchor_path.display())).exists();
        let keeper_initialization = match restored {
            Some(_) => {
                if meta_raft_exists || region_raft_exists {
                    return Err(
                        "explicit restore requires absent Meta and Region Raft stores".to_string(),
                    );
                }
                None
            }
            None if meta_raft_exists && region_raft_exists => Some(KeeperInitialization::Existing),
            None if meta_raft_exists || region_raft_exists => {
                return Err(format!(
                    "Keeper Raft state is incomplete (meta={meta_raft_exists}, region={region_raft_exists}); restore from S3 explicitly"
                ));
            }
            None if local_cache_exists => {
                return Err(
                    "Region Raft state is missing while local cache exists; restore from S3 explicitly"
                        .to_string(),
                );
            }
            None => Some(KeeperInitialization::New),
        };
        let pending = read_generation_pending(&generation_pending_path)?;
        let mut state = Self::load_state(&state_path)?;
        if state_missing {
            if let Some((writer_epoch, generation)) =
                derive_writer_and_generation(&log_path, &identity)?
            {
                state.writer_epoch = writer_epoch;
                state.generation = generation;
            }
        }
        if page_missing || log_missing || state_missing {
            state.applied_lsn = 0;
        }
        Self::scan_log_inner(&log_path, &page_path, &identity, &mut state, false)?;
        state.bootstrapping = file_size(&page_path) == 0;
        let cluster_id = env_id("CLUSTER_ID", "granatum-local")?;
        let bootstrap_commands = scan_command_bytes(&log_path, &identity, false)?.0;
        let keeper_initialization =
            keeper_initialization.unwrap_or(KeeperInitialization::Restored {
                commands: bootstrap_commands,
            });
        let keeper_host = KeeperHost::start(
            &root,
            cluster_id.clone(),
            identity.clone(),
            keeper_initialization,
        )?;
        let endpoint = keeper_host.endpoint().to_string();
        let transport = TcpKeeperTransport::default();
        let keeper_rpc = transport.rpc_client().clone();
        let keeper = KeeperClient::new(
            KeeperClientConfig {
                cluster_id,
                seed_keepers: vec![endpoint.clone()],
                max_route_refreshes: 3,
            },
            Arc::new(transport),
        )?;
        let runtime = Self {
            compute_dir,
            anchor_path,
            page_path,
            log_path,
            state_path,
            generation_pending_path,
            identity,
            state: Mutex::new(state),
            commit_guard: Mutex::new(()),
            keeper,
            keeper_rpc,
            keeper_endpoint: endpoint,
            _keeper_host: keeper_host,
        };
        let initial_region = runtime.region_view()?;
        if state_missing {
            for path in [&runtime.page_path, &runtime.log_path] {
                if path.exists() {
                    fs::remove_file(path).map_err(|error| {
                        format!("discard untrusted cache {}: {error}", path.display())
                    })?;
                }
            }
            sync_dir(
                runtime
                    .page_path
                    .parent()
                    .ok_or("page cache has no parent")?,
            )?;
            sync_dir(
                runtime
                    .log_path
                    .parent()
                    .ok_or("PageServer log has no parent")?,
            )?;
            for suffix in ["-wal", "-shm"] {
                let path = PathBuf::from(format!("{}{}", runtime.anchor_path.display(), suffix));
                if path.exists() {
                    fs::remove_file(&path).map_err(|error| {
                        format!(
                            "discard untrusted compute cache {}: {error}",
                            path.display()
                        )
                    })?;
                }
            }
            sync_dir(&runtime.compute_dir)?;
            let mut local = runtime.lock_state();
            local.writer_epoch = initial_region.writer_epoch;
            local.generation = pending
                .as_ref()
                .map(|pending| pending.old_generation)
                .unwrap_or(initial_region.wal_generation);
            local.commit_lsn = 0;
            local.applied_lsn = 0;
            local.last_frame = 0;
            local.wal_salt = [0; 8];
            local.checksum_end = [0; 2];
            local.bootstrapping = true;
            Self::save_state_path(&runtime.state_path, &local)?;
        }
        runtime.flush_pageserver()?;
        runtime.recover_generation_pending()?;
        {
            let mut local = runtime.lock_state();
            Self::reconcile_compute_wal(
                &runtime.compute_dir,
                &runtime.anchor_path,
                &runtime.log_path,
                &runtime.page_path,
                &runtime.state_path,
                &runtime.identity,
                &mut local,
            )?;
            local.bootstrapping = file_size(&runtime.page_path) == 0;
        }
        let region = runtime.region_view()?;
        let local = runtime.status();
        match restored {
            None => {
                if region.writer_epoch != local.writer_epoch
                    || region.wal_generation != local.generation
                {
                    return Err(format!(
                        "local writer/generation {}/{} disagrees with Region {}/{}; restore must explicitly bootstrap the checkpoint generation",
                        local.writer_epoch,
                        local.generation,
                        region.writer_epoch,
                        region.wal_generation
                    ));
                }
            }
            Some((expected_generation, manifest_sha256)) => {
                if local.generation != expected_generation
                    || region.writer_epoch != local.writer_epoch
                    || region.commit_lsn != local.commit_lsn
                    || local.applied_lsn != local.commit_lsn
                {
                    return Err(format!(
                        "restored checkpoint {}/{} cannot bootstrap Region writer/generation/commit {}/{}/{}",
                        local.writer_epoch,
                        local.generation,
                        region.writer_epoch,
                        region.wal_generation,
                        region.commit_lsn
                    ));
                }

                if let Err(error) = runtime.confirm_archive(region.commit_lsn, region.commit_digest)
                {
                    let observed = runtime.region_view()?;
                    if observed.archived_lsn != region.commit_lsn {
                        return Err(error);
                    }
                }
                let sealed = if region.wal_generation == local.generation {
                    false
                } else if region.wal_generation.checked_add(1) == Some(local.generation) {
                    if let Err(error) = runtime.seal_generation(
                        local.generation,
                        region.commit_lsn,
                        manifest_sha256,
                    ) {
                        let observed = runtime.region_view()?;
                        if observed.wal_generation != local.generation
                            || observed.base_lsn != region.commit_lsn
                        {
                            return Err(error);
                        }
                    }
                    true
                } else {
                    return Err(format!(
                        "restored checkpoint generation {} is not Region generation {} or its direct successor",
                        local.generation, region.wal_generation
                    ));
                };
                let observed = runtime.region_view()?;
                if observed.writer_epoch != local.writer_epoch
                    || observed.commit_lsn != local.commit_lsn
                    || observed.archived_lsn != local.commit_lsn
                    || observed.wal_generation != local.generation
                    || (sealed && observed.base_lsn != local.commit_lsn)
                {
                    return Err("Region did not converge to the restored checkpoint".to_string());
                }
            }
        }
        Ok(runtime)
    }

    fn load_state(path: &Path) -> Result<RuntimeState, String> {
        let mut state = RuntimeState {
            writer_epoch: 1,
            generation: 1,
            commit_lsn: 0,
            applied_lsn: 0,
            last_frame: 0,
            wal_salt: [0; 8],
            checksum_end: [0; 2],
            bootstrapping: false,
            poisoned: false,
            remote_reads: 0,
            remote_read_bytes: 0,
            bootstrap_main_writes: 0,
            bootstrap_main_write_bytes: 0,
            wal_writes: 0,
            wal_write_bytes: 0,
            wal_syncs: 0,
            wal_truncates: 0,
            temp_opens: 0,
            temp_reads: 0,
            temp_read_bytes: 0,
            temp_writes: 0,
            temp_write_bytes: 0,
            durable_log_appends: 0,
            committed_frames: 0,
            replayed_frames: 0,
        };
        if !path.exists() {
            Self::save_state_path(path, &state)?;
            return Ok(state);
        }
        let text = fs::read_to_string(path).map_err(|error| error.to_string())?;
        let mut version = None;
        let mut epoch = None;
        let mut generation = None;
        let mut applied = None;
        for line in text.lines() {
            let mut fields = line.split_whitespace();
            let key = fields
                .next()
                .ok_or_else(|| "empty state line".to_string())?;
            let value: u64 = fields
                .next()
                .ok_or_else(|| "missing state value".to_string())?
                .parse()
                .map_err(|_| "invalid state value".to_string())?;
            if fields.next().is_some() {
                return Err("extra state fields".to_string());
            }
            match key {
                "version" => version = Some(value),
                "writer_epoch" => epoch = Some(value),
                "generation" => generation = Some(value),
                "applied_lsn" => applied = Some(value),
                _ => return Err(format!("unknown state key {key}")),
            }
        }
        if version != Some(1) {
            return Err("unsupported state version".to_string());
        }
        state.writer_epoch = epoch.filter(|value| *value > 0).ok_or("invalid epoch")?;
        state.generation = generation
            .filter(|value| *value > 0)
            .ok_or("invalid generation")?;
        state.applied_lsn = applied.ok_or("missing applied_lsn")?;
        Ok(state)
    }

    fn save_state_path(path: &Path, state: &RuntimeState) -> Result<(), String> {
        let parent = path.parent().ok_or("state has no parent")?;
        let temporary = parent.join("state.tmp");
        let bytes = format!(
            "version 1\nwriter_epoch {}\ngeneration {}\napplied_lsn {}\n",
            state.writer_epoch, state.generation, state.applied_lsn
        );
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| error.to_string())?;
        file.write_all(bytes.as_bytes())
            .map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())?;
        failpoint::crash("state-after-temp-sync");
        drop(file);
        fs::rename(&temporary, path).map_err(|error| error.to_string())?;
        failpoint::crash("state-after-rename");
        sync_dir(parent)
    }

    pub fn lock_state(&self) -> MutexGuard<'_, RuntimeState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn status(&self) -> Status {
        let state = self.lock_state();
        Status {
            writer_epoch: state.writer_epoch,
            generation: state.generation,
            commit_lsn: state.commit_lsn,
            applied_lsn: state.applied_lsn,
            remote_reads: state.remote_reads,
            remote_read_bytes: state.remote_read_bytes,
            bootstrap_main_writes: state.bootstrap_main_writes,
            bootstrap_main_write_bytes: state.bootstrap_main_write_bytes,
            wal_writes: state.wal_writes,
            wal_write_bytes: state.wal_write_bytes,
            wal_syncs: state.wal_syncs,
            wal_truncates: state.wal_truncates,
            temp_opens: state.temp_opens,
            temp_reads: state.temp_reads,
            temp_read_bytes: state.temp_read_bytes,
            temp_writes: state.temp_writes,
            temp_write_bytes: state.temp_write_bytes,
            durable_log_appends: state.durable_log_appends,
            committed_frames: state.committed_frames,
            replayed_frames: state.replayed_frames,
        }
    }

    pub fn storage_stat(&self, name: &str) -> Option<u64> {
        let state = self.lock_state();
        Some(match name {
            "main_reads" => state.remote_reads,
            "main_read_bytes" => state.remote_read_bytes,
            "bootstrap_main_writes" => state.bootstrap_main_writes,
            "bootstrap_main_write_bytes" => state.bootstrap_main_write_bytes,
            "wal_writes" => state.wal_writes,
            "wal_write_bytes" => state.wal_write_bytes,
            "wal_syncs" => state.wal_syncs,
            "wal_truncates" => state.wal_truncates,
            "temp_opens" => state.temp_opens,
            "temp_reads" => state.temp_reads,
            "temp_read_bytes" => state.temp_read_bytes,
            "temp_writes" => state.temp_writes,
            "temp_write_bytes" => state.temp_write_bytes,
            "durable_log_appends" => state.durable_log_appends,
            "committed_frames" => state.committed_frames,
            "replayed_frames" => state.replayed_frames,
            _ => return None,
        })
    }

    pub fn local_file_sizes(&self) -> (u64, u64, u64, u64) {
        (
            file_size(&self.page_path),
            file_size(&self.anchor_path),
            file_size(&PathBuf::from(format!(
                "{}-wal",
                self.anchor_path.display()
            ))),
            file_size(&PathBuf::from(format!(
                "{}-shm",
                self.anchor_path.display()
            ))),
        )
    }

    /// Pull committed Region records through the Keeper RPC API, append them
    /// to the PageServer's local replay log, and materialize the page cache.
    ///
    /// The Region Raft state is authoritative.  The local command log and
    /// materialized database are rebuildable PageServer cache state only.
    pub fn flush_pageserver(&self) -> Result<(), String> {
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.flush_pageserver_locked()
    }

    fn flush_pageserver_locked(&self) -> Result<(), String> {
        let view = self
            .keeper_rpc
            .region_view(&self.keeper_endpoint, self.identity.storage_shard_id)
            .map_err(|error| format!("read committed Region state: {error}"))?;
        if view.region_id != self.identity.storage_shard_id
            || view.placement_epoch != self.identity.placement_epoch
        {
            return Err("Keeper returned a Region view for another placement".to_string());
        }

        let (local_commands, clean_tail) =
            scan_command_bytes(&self.log_path, &self.identity, false)?;
        if !clean_tail {
            return Err("PageServer command log has a torn tail".to_string());
        }
        let mut local_head = match local_commands.last() {
            Some(encoded) => {
                let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(encoded)? else {
                    unreachable!("scan_command_bytes only returns WAL commands");
                };
                record.commit_lsn
            }
            None => 0,
        };
        if local_head > view.commit_lsn {
            return Err(format!(
                "PageServer log LSN {local_head} is ahead of Region LSN {}",
                view.commit_lsn
            ));
        }

        while local_head < view.commit_lsn {
            let records = self
                .keeper_rpc
                .fetch_region_records(
                    &self.keeper_endpoint,
                    self.identity.storage_shard_id,
                    local_head,
                )
                .map_err(|error| format!("fetch committed Region records: {error}"))?;
            if records.is_empty() {
                return Err(format!(
                    "Keeper returned no records after LSN {local_head}, but Region head is {}",
                    view.commit_lsn
                ));
            }
            for committed in records {
                if committed.region_id != self.identity.storage_shard_id
                    || committed.commit_lsn != local_head.saturating_add(1)
                    || committed.commit_lsn > view.commit_lsn
                {
                    return Err("Keeper returned a non-contiguous Region record".to_string());
                }
                let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&committed.command)?
                else {
                    return Err("Keeper returned a non-WAL Region record".to_string());
                };
                if record.identity != self.identity
                    || record.commit_lsn != committed.commit_lsn
                    || record.request_id != committed.request_id
                    || record.request_digest != committed.request_digest
                {
                    return Err(
                        "Keeper Region record metadata disagrees with its WAL command".to_string(),
                    );
                }
                append_command_file(&self.log_path, &committed.command)?;
                local_head = committed.commit_lsn;
            }
        }

        let mut state = self.lock_state();
        Self::scan_log_inner(
            &self.log_path,
            &self.page_path,
            &self.identity,
            &mut state,
            true,
        )?;
        if state.commit_lsn != view.commit_lsn || state.applied_lsn != view.commit_lsn {
            return Err(format!(
                "PageServer stopped at committed/applied LSN {}/{}, Region is at {}",
                state.commit_lsn, state.applied_lsn, view.commit_lsn
            ));
        }
        state.bootstrapping = file_size(&self.page_path) == 0;
        Self::save_state_path(&self.state_path, &state)
    }

    pub fn keeper_metrics(&self) -> Result<crate::keeper_rpc::KeeperMetrics, String> {
        self.keeper_rpc
            .metrics(&self.keeper_endpoint, self.identity.storage_shard_id)
            .map_err(|error| format!("read Keeper metrics: {error}"))
    }

    pub fn region_view(&self) -> Result<crate::keeper_rpc::RegionView, String> {
        self.keeper_rpc
            .region_view(&self.keeper_endpoint, self.identity.storage_shard_id)
            .map_err(|error| format!("read Region state: {error}"))
    }

    pub fn confirm_archive(&self, lsn: u64, digest: [u8; 32]) -> Result<u64, String> {
        self.keeper_rpc
            .confirm_archive(
                &self.keeper_endpoint,
                self.identity.storage_shard_id,
                self.identity.placement_epoch,
                lsn,
                digest,
            )
            .map_err(|error| format!("confirm archived checkpoint: {error}"))
    }

    pub fn seal_generation(
        &self,
        new_generation: u64,
        base_lsn: u64,
        base_manifest_digest: [u8; 32],
    ) -> Result<u64, String> {
        self.keeper_rpc
            .seal_generation(
                &self.keeper_endpoint,
                self.identity.storage_shard_id,
                self.identity.placement_epoch,
                new_generation,
                base_lsn,
                base_manifest_digest,
            )
            .map_err(|error| format!("seal WAL generation: {error}"))
    }

    pub fn append_record(
        &self,
        start_frame: u32,
        end_frame: u32,
        page_size: u32,
        db_pages: u32,
        payload: &[u8],
    ) -> Result<(), String> {
        if payload.len() > MAX_WAL_BYTES {
            return Err("WAL payload exceeds limit".to_string());
        }
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.generation_pending_path.exists() {
            return Err("WAL generation transition is pending recovery".to_string());
        }
        let state = self.lock_state();
        if (state.last_frame == 0 && start_frame != 1)
            || (state.last_frame > 0 && start_frame != state.last_frame + 1)
        {
            return Err("WAL transaction does not continue the runtime frame chain".to_string());
        }
        let lsn = state.commit_lsn + 1;
        let checksum_start = if start_frame == 1 {
            if payload.len() < 32 {
                return Err("captured WAL is missing its header".to_string());
            }
            [
                u32::from_be_bytes(payload[24..28].try_into().unwrap()),
                u32::from_be_bytes(payload[28..32].try_into().unwrap()),
            ]
        } else {
            state.checksum_end
        };
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "system clock is before UNIX epoch".to_string())?
            .as_micros();
        let timestamp = i64::try_from(timestamp)
            .map_err(|_| "commit timestamp does not fit in i64".to_string())?;
        let mut record = WalTxnRecordV1::from_capture(
            self.identity.clone(),
            state.writer_epoch,
            state.generation,
            state.commit_lsn,
            lsn,
            timestamp,
            start_frame,
            end_frame,
            page_size,
            db_pages,
            checksum_start,
            payload,
        )?;
        record.assign_request_identity()?;
        let request_id = record.request_id;
        let encoded = RaftCommandV1::CommitWal(Box::new(record.clone())).encode()?;
        let request = AppendCommitRequest::new(
            record.identity.storage_shard_id,
            record.identity.placement_epoch,
            record.writer_epoch,
            record.previous_lsn,
            record.commit_lsn,
            request_id,
            record.request_digest,
            encoded,
        )?;
        drop(state);
        let receipt = self
            .keeper
            .append_commit(&request)
            .map_err(|error| error.to_string())?;
        if receipt.commit_lsn != lsn {
            return Err("Keeper acknowledged an unexpected commit LSN".to_string());
        }
        let mut state = self.lock_state();
        if state.commit_lsn != record.previous_lsn
            || state.generation != record.wal_generation
            || state.writer_epoch != record.writer_epoch
        {
            state.poisoned = true;
            return Err("runtime state changed while Keeper commit was in flight".to_string());
        }
        state.commit_lsn = lsn;
        state.last_frame = end_frame;
        state.wal_salt = record.wal_salt;
        state.checksum_end = record.checksum_end;
        state.durable_log_appends += 1;
        state.committed_frames += u64::from(end_frame - start_frame + 1);
        Ok(())
    }

    fn apply_record(file: &File, record: &WalTxnRecordV1) -> Result<(), String> {
        record.validate()?;
        for frame in &record.frames {
            file.write_all_at(
                &frame.page_bytes,
                u64::from(frame.page_no - 1) * u64::from(record.page_size),
            )
            .map_err(|error| error.to_string())?;
        }
        file.set_len(u64::from(record.db_size_after_commit) * u64::from(record.page_size))
            .map_err(|error| error.to_string())
    }

    fn scan_log_inner(
        log_path: &Path,
        page_path: &Path,
        identity: &WalIdentityV1,
        state: &mut RuntimeState,
        apply: bool,
    ) -> Result<(), String> {
        state.commit_lsn = 0;
        state.last_frame = 0;
        state.wal_salt = [0; 8];
        state.checksum_end = [0; 2];
        if !log_path.exists() {
            return Ok(());
        }
        let mut log = OpenOptions::new()
            .read(true)
            .write(true)
            .open(log_path)
            .map_err(|error| error.to_string())?;
        let size = log.metadata().map_err(|error| error.to_string())?.len();
        let page = if apply {
            Some(
                OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(page_path)
                    .map_err(|error| error.to_string())?,
            )
        } else {
            None
        };
        let mut offset = 0_u64;
        let mut previous_lsn = 0_u64;
        let mut applied = state.applied_lsn;
        let mut log_generation = 0_u64;
        let mut generation_last_frame = 0_u32;
        let mut generation_salt = [0_u8; 8];
        let mut generation_checksum = [0_u32; 2];
        while offset < size {
            if size - offset < ENVELOPE_SIZE as u64 {
                log.set_len(offset).map_err(|error| error.to_string())?;
                break;
            }
            let mut header = [0_u8; ENVELOPE_SIZE];
            log.seek(SeekFrom::Start(offset))
                .map_err(|error| error.to_string())?;
            log.read_exact(&mut header)
                .map_err(|error| error.to_string())?;
            let total = command_framed_len(&header)?;
            if size - offset < total as u64 {
                log.set_len(offset).map_err(|error| error.to_string())?;
                break;
            }
            let mut encoded = vec![0_u8; total];
            encoded[..ENVELOPE_SIZE].copy_from_slice(&header);
            log.read_exact(&mut encoded[ENVELOPE_SIZE..])
                .map_err(|error| error.to_string())?;
            let command = RaftCommandV1::decode(&encoded)?;
            let RaftCommandV1::CommitWal(record) = command else {
                return Err("PoC command log contains an unsupported non-WAL command".to_string());
            };
            if &record.identity != identity {
                return Err("durable WAL record belongs to a different database stream".to_string());
            }
            if record.writer_epoch != state.writer_epoch {
                return Err("durable WAL record has an unexpected writer epoch".to_string());
            }
            if record.commit_lsn != previous_lsn + 1 || record.previous_lsn != previous_lsn {
                return Err("non-contiguous durable WAL".to_string());
            }
            if log_generation == 0 && record.wal_generation != 1 {
                return Err("durable WAL log is missing its first generation".to_string());
            }
            if log_generation == 0 || record.wal_generation == log_generation + 1 {
                if log_generation != 0 && generation_last_frame == 0 {
                    return Err("empty WAL generation in durable command log".to_string());
                }
                if record.start_frame != 1 {
                    return Err("new WAL generation does not start at frame 1".to_string());
                }
                log_generation = record.wal_generation;
                generation_last_frame = 0;
                generation_salt = record.wal_salt;
                generation_checksum = record.checksum_start;
            } else if record.wal_generation != log_generation {
                return Err("non-contiguous WAL generation in durable command log".to_string());
            }
            if record.start_frame != generation_last_frame + 1
                || record.wal_salt != generation_salt
                || record.checksum_start != generation_checksum
            {
                return Err("durable WAL record breaks its generation checksum chain".to_string());
            }
            if apply && record.commit_lsn > state.applied_lsn {
                Self::apply_record(page.as_ref().unwrap(), &record)?;
                applied = record.commit_lsn;
                state.replayed_frames += record.frames.len() as u64;
            }
            generation_last_frame = record.end_frame;
            generation_checksum = record.checksum_end;
            if record.wal_generation == state.generation {
                state.last_frame = record.end_frame;
                state.wal_salt = record.wal_salt;
                state.checksum_end = record.checksum_end;
            }
            previous_lsn = record.commit_lsn;
            offset += total as u64;
        }
        if state.applied_lsn > previous_lsn {
            return Err("materialized page state is ahead of the durable WAL log".to_string());
        }
        if log_generation > 0
            && state.generation != log_generation
            && state.generation != log_generation + 1
        {
            return Err("runtime generation disagrees with the durable WAL log".to_string());
        }
        state.commit_lsn = previous_lsn;
        if let Some(page) = page {
            if applied > state.applied_lsn {
                page.sync_all().map_err(|error| error.to_string())?;
                failpoint::crash("page-replay-after-file-sync");
                state.applied_lsn = applied;
            }
        }
        Ok(())
    }

    fn rebuild_compute_wal(
        compute_dir: &Path,
        wal_path: &Path,
        log_path: &Path,
        identity: &WalIdentityV1,
        state: &RuntimeState,
    ) -> Result<(), String> {
        if state.last_frame == 0 {
            return Err("cannot rebuild an empty WAL generation".to_string());
        }
        let (commands, clean_tail) = scan_command_bytes(log_path, identity, false)?;
        if !clean_tail {
            return Err("cannot rebuild compute WAL from a torn PageServer log".to_string());
        }

        let mut bytes = Vec::new();
        let mut expected_frame = 1_u32;
        let mut expected_header: Option<[u8; 32]> = None;
        let mut checksum_end = None;
        for encoded in commands {
            let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&encoded)? else {
                unreachable!("scan_command_bytes only returns WAL commands");
            };
            if record.wal_generation != state.generation {
                continue;
            }
            record.validate()?;
            if record.start_frame != expected_frame {
                return Err("current WAL generation is not frame-contiguous".to_string());
            }
            match expected_header {
                None => {
                    if record.start_frame != 1 {
                        return Err("current WAL generation does not start at frame 1".to_string());
                    }
                    expected_header = Some(record.wal_header);
                    bytes.extend_from_slice(&record.wal_header);
                }
                Some(header) if header != record.wal_header => {
                    return Err("current WAL generation contains conflicting headers".to_string());
                }
                Some(_) => {}
            }
            for frame in &record.frames {
                if frame.frame_no != expected_frame {
                    return Err("current WAL generation has a frame gap".to_string());
                }
                bytes.extend_from_slice(&frame.frame_header);
                bytes.extend_from_slice(&frame.page_bytes);
                if bytes.len() > MAX_WAL_BYTES {
                    return Err("rebuilt compute WAL exceeds the configured limit".to_string());
                }
                expected_frame = expected_frame
                    .checked_add(1)
                    .ok_or_else(|| "WAL frame number overflow".to_string())?;
            }
            checksum_end = Some(record.checksum_end);
        }
        if expected_header.is_none() || expected_frame - 1 != state.last_frame {
            return Err("PageServer log cannot reconstruct the current compute WAL".to_string());
        }
        let header = expected_header.unwrap();
        if header[16..24] != state.wal_salt {
            return Err("rebuilt compute WAL salt disagrees with runtime state".to_string());
        }
        if checksum_end != Some(state.checksum_end) {
            return Err("rebuilt compute WAL checksum disagrees with runtime state".to_string());
        }

        let temporary = PathBuf::from(format!("{}.rebuild.tmp", wal_path.display()));
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| format!("create rebuilt compute WAL: {error}"))?;
        file.write_all(&bytes)
            .map_err(|error| format!("write rebuilt compute WAL: {error}"))?;
        file.sync_all()
            .map_err(|error| format!("sync rebuilt compute WAL: {error}"))?;
        drop(file);
        fs::rename(&temporary, wal_path)
            .map_err(|error| format!("install rebuilt compute WAL: {error}"))?;
        sync_dir(compute_dir)
    }

    fn reconcile_compute_wal(
        compute_dir: &Path,
        anchor: &Path,
        log: &Path,
        page: &Path,
        state_path: &Path,
        identity: &WalIdentityV1,
        state: &mut RuntimeState,
    ) -> Result<(), String> {
        let wal_path = PathBuf::from(format!("{}-wal", anchor.display()));
        let shm_path = PathBuf::from(format!("{}-shm", anchor.display()));
        let mut wal_is_durable = false;
        if wal_path.exists() && state.last_frame > 0 {
            let mut header = [0_u8; 32];
            if let Ok(mut wal) = OpenOptions::new().read(true).write(true).open(&wal_path) {
                if wal.read_exact(&mut header).is_ok() {
                    let magic = read_u32_be(&header, 0)?;
                    let raw_page_size = read_u32_be(&header, 8)?;
                    let page_size = if raw_page_size == 1 {
                        65_536_u64
                    } else {
                        u64::from(raw_page_size)
                    };
                    let expected_size = 32_u64
                        + u64::from(state.last_frame)
                            .saturating_mul(24_u64.saturating_add(page_size));
                    let actual_size = wal.metadata().map_err(|error| error.to_string())?.len();
                    wal_is_durable = matches!(magic, 0x377f_0682 | 0x377f_0683)
                        && (512..=65_536).contains(&page_size)
                        && page_size.is_power_of_two()
                        && header[16..24] == state.wal_salt
                        && actual_size >= expected_size;
                    if wal_is_durable && actual_size != expected_size {
                        wal.set_len(expected_size)
                            .map_err(|error| error.to_string())?;
                        wal.sync_all().map_err(|error| error.to_string())?;
                    }
                }
            }
        }
        if wal_is_durable {
            if shm_path.exists() {
                fs::remove_file(&shm_path).map_err(|error| error.to_string())?;
                sync_dir(compute_dir)?;
            }
            return Ok(());
        }
        if wal_path.exists() {
            fs::remove_file(&wal_path).map_err(|error| error.to_string())?;
        }
        if state.applied_lsn < state.commit_lsn {
            Self::scan_log_inner(log, page, identity, state, true)?;
        }
        if state.last_frame > 0 {
            Self::rebuild_compute_wal(compute_dir, &wal_path, log, identity, state)?;
        }
        Self::save_state_path(state_path, state)?;
        if shm_path.exists() {
            fs::remove_file(&shm_path).map_err(|error| error.to_string())?;
        }
        sync_dir(compute_dir)?;
        Ok(())
    }

    fn recover_generation_pending(&self) -> Result<(), String> {
        let Some(pending) = read_generation_pending(&self.generation_pending_path)? else {
            return Ok(());
        };
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut state = self.lock_state();
        if !matches!(
            state.generation,
            generation if generation == pending.old_generation || generation == pending.new_generation
        ) || state.commit_lsn != pending.base_lsn
            || state.applied_lsn != pending.base_lsn
        {
            return Err("generation.pending disagrees with local durable state".to_string());
        }

        let mut view = self.region_view()?;
        if view.commit_lsn != pending.base_lsn
            || view.archived_lsn != pending.base_lsn
            || view.writer_epoch != state.writer_epoch
        {
            return Err("generation.pending disagrees with Region head".to_string());
        }
        match view.wal_generation {
            generation if generation == pending.old_generation => {
                if state.generation != pending.old_generation {
                    return Err("local generation advanced before Region seal".to_string());
                }
                if let Err(error) = self.seal_generation(
                    pending.new_generation,
                    pending.base_lsn,
                    pending.base_manifest_digest,
                ) {
                    view = self.region_view()?;
                    if view.wal_generation != pending.new_generation
                        || view.base_lsn != pending.base_lsn
                        || view.base_manifest_digest != pending.base_manifest_digest
                    {
                        return Err(error);
                    }
                } else {
                    view = self.region_view()?;
                }
            }
            generation if generation == pending.new_generation => {}
            _ => {
                return Err("Region generation is incompatible with generation.pending".to_string())
            }
        }
        if view.wal_generation != pending.new_generation
            || view.base_lsn != pending.base_lsn
            || view.base_manifest_digest != pending.base_manifest_digest
        {
            return Err("Region seal does not match generation.pending".to_string());
        }

        if state.generation == pending.old_generation {
            state.generation = pending.new_generation;
            state.last_frame = 0;
            state.wal_salt = [0; 8];
            state.checksum_end = [0; 2];
            Self::save_state_path(&self.state_path, &state)?;
        } else if state.last_frame != 0 || state.wal_salt != [0; 8] || state.checksum_end != [0; 2]
        {
            return Err("advanced local generation retained an old WAL chain".to_string());
        }
        drop(state);
        for suffix in ["-wal", "-shm"] {
            let path = PathBuf::from(format!("{}{}", self.anchor_path.display(), suffix));
            if path.exists() {
                fs::remove_file(path).map_err(|error| error.to_string())?;
            }
        }
        sync_dir(&self.compute_dir)?;
        remove_generation_pending(&self.generation_pending_path)
    }

    pub fn rollover(&self, base_manifest_digest: [u8; 32]) -> Result<(), String> {
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut state = self.lock_state();
        if read_generation_pending(&self.generation_pending_path)?.is_some() {
            return Err("generation.pending must be recovered before rollover".to_string());
        }
        Self::scan_log_inner(
            &self.log_path,
            &self.page_path,
            &self.identity,
            &mut state,
            true,
        )?;
        if state.last_frame == 0 {
            return Ok(());
        }
        let view = self
            .keeper_rpc
            .region_view(&self.keeper_endpoint, self.identity.storage_shard_id)
            .map_err(|error| format!("read Region before generation seal: {error}"))?;
        if view.commit_lsn != state.commit_lsn
            || view.archived_lsn != view.commit_lsn
            || view.wal_generation != state.generation
        {
            return Err("generation seal requires an archived Region head".to_string());
        }
        let new_generation = state
            .generation
            .checked_add(1)
            .ok_or_else(|| "WAL generation overflow".to_string())?;
        let pending = GenerationPending {
            version: GENERATION_PENDING_VERSION,
            old_generation: state.generation,
            new_generation,
            base_lsn: state.commit_lsn,
            base_manifest_digest,
        };
        write_generation_pending(&self.generation_pending_path, &pending)?;
        if let Err(error) =
            self.seal_generation(new_generation, state.commit_lsn, base_manifest_digest)
        {
            let observed = self.region_view()?;
            if observed.wal_generation != new_generation
                || observed.base_lsn != state.commit_lsn
                || observed.base_manifest_digest != base_manifest_digest
            {
                return Err(error);
            }
        }
        let sealed = self.region_view()?;
        if sealed.wal_generation != new_generation
            || sealed.base_lsn != state.commit_lsn
            || sealed.base_manifest_digest != base_manifest_digest
        {
            return Err("Region seal does not match generation.pending".to_string());
        }
        state.generation = new_generation;
        state.last_frame = 0;
        state.wal_salt = [0; 8];
        state.checksum_end = [0; 2];
        Self::save_state_path(&self.state_path, &state)?;
        for suffix in ["-wal", "-shm"] {
            let path = PathBuf::from(format!("{}{}", self.anchor_path.display(), suffix));
            if path.exists() {
                fs::remove_file(path).map_err(|error| error.to_string())?;
            }
        }
        sync_dir(&self.compute_dir)?;
        remove_generation_pending(&self.generation_pending_path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;

    static NEXT_TEST_DIRECTORY: AtomicU64 = AtomicU64::new(1);

    struct TestDirectory {
        path: PathBuf,
    }

    impl TestDirectory {
        fn new(name: &str) -> Self {
            let sequence = NEXT_TEST_DIRECTORY.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "granatum-store-{name}-{}-{sequence}",
                std::process::id()
            ));
            fs::create_dir(&path).unwrap();
            Self { path }
        }

        fn path(&self, name: &str) -> PathBuf {
            self.path.join(name)
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn record(previous_lsn: u64, start_frame: u32) -> WalTxnRecordV1 {
        let mut record = crate::protocol::tests::record(previous_lsn, 1, start_frame);
        record.identity.storage_shard_id = 17;
        record.identity.placement_epoch = 1;
        record.assign_request_identity().unwrap();
        record
    }

    fn request(record: &WalTxnRecordV1) -> AppendCommitRequest {
        let command = RaftCommandV1::CommitWal(Box::new(record.clone()))
            .encode()
            .unwrap();
        AppendCommitRequest::new(
            record.identity.storage_shard_id,
            record.identity.placement_epoch,
            record.writer_epoch,
            record.previous_lsn,
            record.commit_lsn,
            record.request_id,
            record.request_digest,
            command,
        )
        .unwrap()
    }

    fn runtime_record(previous_lsn: u64, generation: u64, start_frame: u32) -> WalTxnRecordV1 {
        let mut record = crate::protocol::tests::record(previous_lsn, generation, start_frame);
        record.identity = runtime_identity().unwrap();
        record.assign_request_identity().unwrap();
        record
    }

    fn seed_runtime_cache(directory: &TestDirectory) -> WalTxnRecordV1 {
        let page_dir = directory.path("page-server");
        let wal_dir = directory.path("wal-service");
        fs::create_dir(&page_dir).unwrap();
        fs::create_dir(&wal_dir).unwrap();
        let record = runtime_record(0, 1, 1);
        append_command_file(&wal_dir.join("commits.log"), &request(&record).command).unwrap();
        let page = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(page_dir.join("main.db"))
            .unwrap();
        Runtime::apply_record(&page, &record).unwrap();
        page.sync_all().unwrap();
        let state_path = wal_dir.join("state");
        let mut state = Runtime::load_state(&state_path).unwrap();
        state.applied_lsn = record.commit_lsn;
        Runtime::save_state_path(&state_path, &state).unwrap();
        let runtime = Runtime::open_restored(&directory.path, 1, [7; 32]).unwrap();
        assert_eq!(runtime.status().applied_lsn, record.commit_lsn);
        drop(runtime);
        record
    }

    #[test]
    fn file_history_restores_embedded_keeper_idempotency() {
        let directory = TestDirectory::new("history");
        let log_path = directory.path("commits.log");
        let record = record(0, 1);
        let request = request(&record);
        append_command_file(&log_path, &request.command).unwrap();
        let original_length = fs::metadata(&log_path).unwrap().len();

        let (history, clean_tail) =
            scan_commit_receipts(&log_path, &record.identity, false).unwrap();
        assert!(clean_tail);
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].request_id, request.request_id);
        assert_eq!(history[0].request_digest, request.request_digest);

        let applied = Arc::new(AtomicUsize::new(0));
        let applied_by_handler = applied.clone();
        let handler_log_path = log_path.clone();
        let cluster_map = ClusterMap::single_node(
            "test-cluster".to_string(),
            1,
            "embedded://keeper-1".to_string(),
            request.region_id,
            request.placement_epoch,
        )
        .unwrap();
        let transport = Arc::new(
            EmbeddedKeeperTransport::new_with_history_and_status(
                cluster_map,
                history,
                move |request| {
                    applied_by_handler.fetch_add(1, Ordering::SeqCst);
                    append_command_file(&handler_log_path, &request.command)
                        .map_err(RpcError::OutcomeUnknown)
                },
                |_| Ok(CommitStatus::Unknown),
            )
            .unwrap(),
        );
        let client = KeeperClient::new(
            KeeperClientConfig {
                cluster_id: "test-cluster".to_string(),
                seed_keepers: vec!["embedded://keeper-1".to_string()],
                max_route_refreshes: 2,
            },
            transport,
        )
        .unwrap();

        let restored = client.append_commit(&request).unwrap();
        assert_eq!(restored.request_id, request.request_id);
        assert_eq!(restored.request_digest, request.request_digest);
        assert_eq!(applied.load(Ordering::SeqCst), 0);
        assert_eq!(fs::metadata(&log_path).unwrap().len(), original_length);
    }

    #[test]
    fn local_commit_status_distinguishes_committed_absent_and_torn_tail() {
        let directory = TestDirectory::new("status");
        let log_path = directory.path("commits.log");
        let committed_record = record(0, 1);
        let committed_request = request(&committed_record);
        append_command_file(&log_path, &committed_request.command).unwrap();

        let committed =
            local_commit_status(&log_path, &committed_record.identity, &committed_request).unwrap();
        assert!(matches!(
            committed,
            CommitStatus::Committed(ref receipt)
                if receipt.request_id == committed_request.request_id
                    && receipt.request_digest == committed_request.request_digest
        ));

        let absent_request = request(&record(1, 2));
        assert_eq!(
            local_commit_status(&log_path, &committed_record.identity, &absent_request,).unwrap(),
            CommitStatus::Absent {
                leader_id: 1,
                term: 1,
            }
        );

        let mut log = OpenOptions::new().append(true).open(&log_path).unwrap();
        log.write_all(b"partial-record").unwrap();
        log.sync_all().unwrap();
        drop(log);

        assert_eq!(
            local_commit_status(&log_path, &committed_record.identity, &absent_request,).unwrap(),
            CommitStatus::Unknown
        );
        assert!(matches!(
            local_commit_status(&log_path, &committed_record.identity, &committed_request,)
                .unwrap(),
            CommitStatus::Committed(_)
        ));
    }

    #[test]
    fn compute_wal_is_rebuilt_byte_for_byte_from_committed_records() {
        let directory = TestDirectory::new("rebuild-compute-wal");
        let compute_dir = directory.path("compute");
        fs::create_dir(&compute_dir).unwrap();
        let log_path = directory.path("commits.log");
        let wal_path = compute_dir.join("main.anchor-wal");
        let first = record(0, 1);
        let second = record(1, 2);
        append_command_file(&log_path, &request(&first).command).unwrap();
        append_command_file(&log_path, &request(&second).command).unwrap();

        let mut state = Runtime::load_state(&directory.path("state")).unwrap();
        state.last_frame = second.end_frame;
        state.wal_salt = second.wal_salt;
        state.checksum_end = second.checksum_end;
        Runtime::rebuild_compute_wal(&compute_dir, &wal_path, &log_path, &first.identity, &state)
            .unwrap();

        let mut expected = first.wal_header.to_vec();
        for record in [&first, &second] {
            expected.extend_from_slice(&record.frames[0].frame_header);
            expected.extend_from_slice(&record.frames[0].page_bytes);
        }
        assert_eq!(fs::read(&wal_path).unwrap(), expected);
        assert!(!PathBuf::from(format!("{}.rebuild.tmp", wal_path.display())).exists());
    }

    #[test]
    fn restored_checkpoint_explicitly_bootstraps_one_missing_generation() {
        let directory = TestDirectory::new("restore-generation");
        let wal_dir = directory.path("wal-service");
        fs::create_dir(&wal_dir).unwrap();
        let log_path = wal_dir.join("commits.log");
        let state_path = wal_dir.join("state");
        let mut first = record(0, 1);
        first.identity = WalIdentityV1 {
            tenant_id: "tenant-default".to_string(),
            db_id: "db-000001".to_string(),
            timeline_id: "main".to_string(),
            storage_shard_id: 1,
            shard_incarnation: 1,
            placement_epoch: 1,
        };
        first.assign_request_identity().unwrap();
        append_command_file(&log_path, &request(&first).command).unwrap();
        let mut state = Runtime::load_state(&state_path).unwrap();
        state.generation = 2;
        Runtime::save_state_path(&state_path, &state).unwrap();

        assert!(Runtime::open(&directory.path)
            .unwrap_err()
            .contains("Region Raft state is missing"));
        let runtime = Runtime::open_restored(&directory.path, 2, [9; 32]).unwrap();
        let view = runtime.region_view().unwrap();
        assert_eq!(view.commit_lsn, 1);
        assert_eq!(view.archived_lsn, 1);
        assert_eq!(view.base_lsn, 1);
        assert_eq!(view.wal_generation, 2);
        drop(runtime);

        let reopened = Runtime::open(&directory.path).unwrap();
        assert_eq!(reopened.region_view().unwrap().wal_generation, 2);
    }

    #[test]
    fn restored_checkpoint_confirms_archive_when_generation_already_matches() {
        let directory = TestDirectory::new("restore-matching-generation");
        let wal_dir = directory.path("wal-service");
        fs::create_dir(&wal_dir).unwrap();
        let mut first = record(0, 1);
        first.identity = WalIdentityV1 {
            tenant_id: "tenant-default".to_string(),
            db_id: "db-000001".to_string(),
            timeline_id: "main".to_string(),
            storage_shard_id: 1,
            shard_incarnation: 1,
            placement_epoch: 1,
        };
        first.assign_request_identity().unwrap();
        append_command_file(&wal_dir.join("commits.log"), &request(&first).command).unwrap();

        let runtime = Runtime::open_restored(&directory.path, 1, [8; 32]).unwrap();
        let view = runtime.region_view().unwrap();
        assert_eq!(view.commit_lsn, 1);
        assert_eq!(view.archived_lsn, 1);
        assert_eq!(view.wal_generation, 1);
        assert_eq!(view.base_lsn, 0);
    }

    #[test]
    fn missing_region_raft_store_never_promotes_local_cache() {
        let directory = TestDirectory::new("missing-region-raft");
        let record = seed_runtime_cache(&directory);
        let region_path = directory.path(&format!(
            "keeper/regions/{}/raft.redb",
            record.identity.storage_shard_id
        ));
        fs::remove_file(&region_path).unwrap();

        let error = Runtime::open(&directory.path).unwrap_err();
        assert!(error.contains("Keeper Raft state is incomplete"), "{error}");
        assert!(directory.path("page-server/main.db").is_file());
        assert!(directory.path("wal-service/commits.log").is_file());
        assert!(!region_path.exists());
    }

    #[test]
    fn missing_page_image_is_replayed_from_local_region_cache() {
        let directory = TestDirectory::new("missing-page-image");
        let record = seed_runtime_cache(&directory);
        fs::remove_file(directory.path("page-server/main.db")).unwrap();

        let runtime = Runtime::open(&directory.path).unwrap();
        assert_eq!(runtime.status().applied_lsn, record.commit_lsn);
        assert_eq!(
            fs::read(directory.path("page-server/main.db")).unwrap(),
            record.frames[0].page_bytes
        );
    }

    #[test]
    fn missing_page_state_and_log_are_fetched_from_region() {
        let directory = TestDirectory::new("missing-pageserver-cache");
        let record = seed_runtime_cache(&directory);
        for path in [
            directory.path("page-server/main.db"),
            directory.path("wal-service/state"),
            directory.path("wal-service/commits.log"),
        ] {
            fs::remove_file(path).unwrap();
        }

        let runtime = Runtime::open(&directory.path).unwrap();
        assert_eq!(runtime.status().writer_epoch, record.writer_epoch);
        assert_eq!(runtime.status().generation, record.wal_generation);
        assert_eq!(runtime.status().applied_lsn, record.commit_lsn);
        assert_eq!(
            fs::read(directory.path("page-server/main.db")).unwrap(),
            record.frames[0].page_bytes
        );
        assert!(directory.path("wal-service/state").is_file());
        assert!(directory.path("wal-service/commits.log").is_file());
    }

    fn prepare_pending_rollover(
        name: &str,
        digest: [u8; 32],
    ) -> (TestDirectory, Runtime, GenerationPending) {
        let directory = TestDirectory::new(name);
        let record = seed_runtime_cache(&directory);
        let runtime = Runtime::open(&directory.path).unwrap();
        let view = runtime.region_view().unwrap();
        runtime
            .confirm_archive(view.commit_lsn, view.commit_digest)
            .unwrap();
        let pending = GenerationPending {
            version: GENERATION_PENDING_VERSION,
            old_generation: record.wal_generation,
            new_generation: record.wal_generation + 1,
            base_lsn: record.commit_lsn,
            base_manifest_digest: digest,
        };
        write_generation_pending(&runtime.generation_pending_path, &pending).unwrap();
        (directory, runtime, pending)
    }

    #[test]
    fn pending_generation_before_seal_is_retried_on_open() {
        let digest = [21; 32];
        let (directory, runtime, pending) = prepare_pending_rollover("pending-before-seal", digest);
        drop(runtime);

        let recovered = Runtime::open(&directory.path).unwrap();
        let view = recovered.region_view().unwrap();
        assert_eq!(recovered.status().generation, pending.new_generation);
        assert_eq!(view.wal_generation, pending.new_generation);
        assert_eq!(view.base_manifest_digest, digest);
        assert!(!recovered.generation_pending_path.exists());
    }

    #[test]
    fn pending_generation_after_seal_finishes_local_state() {
        let digest = [22; 32];
        let (directory, runtime, pending) = prepare_pending_rollover("pending-after-seal", digest);
        runtime
            .seal_generation(pending.new_generation, pending.base_lsn, digest)
            .unwrap();
        drop(runtime);

        let recovered = Runtime::open(&directory.path).unwrap();
        assert_eq!(recovered.status().generation, pending.new_generation);
        assert_eq!(
            recovered.region_view().unwrap().base_manifest_digest,
            digest
        );
        assert!(!recovered.generation_pending_path.exists());
    }

    #[test]
    fn pending_generation_with_advanced_local_state_only_cleans_up() {
        let digest = [23; 32];
        let (directory, runtime, pending) =
            prepare_pending_rollover("pending-after-local-state", digest);
        runtime
            .seal_generation(pending.new_generation, pending.base_lsn, digest)
            .unwrap();
        {
            let mut state = runtime.lock_state();
            state.generation = pending.new_generation;
            state.last_frame = 0;
            state.wal_salt = [0; 8];
            state.checksum_end = [0; 2];
            Runtime::save_state_path(&runtime.state_path, &state).unwrap();
        }
        drop(runtime);

        let recovered = Runtime::open(&directory.path).unwrap();
        assert_eq!(recovered.status().generation, pending.new_generation);
        assert!(!recovered.generation_pending_path.exists());
    }

    #[test]
    fn pending_generation_rejects_a_different_region_manifest() {
        let intended = [24; 32];
        let actual = [25; 32];
        let (directory, runtime, pending) =
            prepare_pending_rollover("pending-digest-mismatch", intended);
        runtime
            .seal_generation(pending.new_generation, pending.base_lsn, actual)
            .unwrap();
        drop(runtime);

        assert!(Runtime::open(&directory.path)
            .unwrap_err()
            .contains("does not match generation.pending"));
        assert!(directory.path("wal-service/generation.pending").is_file());
    }
}
