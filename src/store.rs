use crate::failpoint;
use crate::keeper::{
    AppendCommitRequest, ClusterMap, CommitReceipt, CommitStatus, EmbeddedKeeperTransport,
    KeeperClient, KeeperClientConfig, RpcError,
};
use crate::protocol::{
    command_framed_len, RaftCommandV1, WalIdentityV1, WalTxnRecordV1, ENVELOPE_SIZE,
};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

pub const MAX_WAL_BYTES: usize = 16 * 1024 * 1024;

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
    pub identity: WalIdentityV1,
    state: Mutex<RuntimeState>,
    commit_guard: Mutex<()>,
    keeper: KeeperClient,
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

fn scan_commit_receipts(
    path: &Path,
    identity: &WalIdentityV1,
    tolerate_torn_tail: bool,
) -> Result<(Vec<CommitReceipt>, bool), String> {
    if !path.exists() {
        return Ok((Vec::new(), true));
    }
    let mut log = File::open(path).map_err(|error| error.to_string())?;
    let size = log.metadata().map_err(|error| error.to_string())?.len();
    let mut offset = 0_u64;
    let mut receipts = Vec::new();
    while offset < size {
        if size - offset < ENVELOPE_SIZE as u64 {
            if tolerate_torn_tail {
                return Ok((receipts, false));
            }
            return Err("truncated Keeper command header".to_string());
        }
        let mut header = [0_u8; ENVELOPE_SIZE];
        log.seek(SeekFrom::Start(offset))
            .and_then(|_| log.read_exact(&mut header))
            .map_err(|error| error.to_string())?;
        let total = match command_framed_len(&header) {
            Ok(total) => total,
            Err(_) if tolerate_torn_tail => return Ok((receipts, false)),
            Err(error) => return Err(error),
        };
        if size - offset < total as u64 {
            if tolerate_torn_tail {
                return Ok((receipts, false));
            }
            return Err("truncated Keeper command body".to_string());
        }
        let mut encoded = vec![0_u8; total];
        encoded[..ENVELOPE_SIZE].copy_from_slice(&header);
        log.read_exact(&mut encoded[ENVELOPE_SIZE..])
            .map_err(|error| error.to_string())?;
        let command = match RaftCommandV1::decode(&encoded) {
            Ok(command) => command,
            Err(_) if tolerate_torn_tail => return Ok((receipts, false)),
            Err(error) => return Err(error),
        };
        if let RaftCommandV1::CommitWal(record) = command {
            if &record.identity != identity {
                return Err("Keeper history belongs to a different database stream".to_string());
            }
            if record.request_id != [0; 16] {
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
        }
        offset += total as u64;
    }
    Ok((receipts, true))
}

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
        let mut state = Self::load_state(&state_path)?;
        Self::scan_log_inner(&log_path, &page_path, &identity, &mut state, false)?;
        Self::reconcile_compute_wal(
            &compute_dir,
            &anchor_path,
            &log_path,
            &page_path,
            &state_path,
            &identity,
            &mut state,
        )?;
        state.bootstrapping = file_size(&page_path) == 0;
        let cluster_id = env_id("CLUSTER_ID", "granatum-local")?;
        let endpoint = "embedded://keeper-1".to_string();
        let cluster_map = ClusterMap::single_node(
            cluster_id.clone(),
            1,
            endpoint.clone(),
            identity.storage_shard_id,
            identity.placement_epoch,
        )?;
        let history = scan_commit_receipts(&log_path, &identity, false)?.0;
        let handler_log_path = log_path.clone();
        let status_log_path = log_path.clone();
        let status_identity = identity.clone();
        let transport = EmbeddedKeeperTransport::new_with_history_and_status(
            cluster_map,
            history,
            move |request| {
                append_command_file(&handler_log_path, &request.command)
                    .map_err(RpcError::OutcomeUnknown)
            },
            move |request| local_commit_status(&status_log_path, &status_identity, request),
        )?;
        let keeper = KeeperClient::new(
            KeeperClientConfig {
                cluster_id,
                seed_keepers: vec![endpoint],
                max_route_refreshes: 3,
            },
            std::sync::Arc::new(transport),
        )?;
        Ok(Self {
            compute_dir,
            anchor_path,
            page_path,
            log_path,
            state_path,
            identity,
            state: Mutex::new(state),
            commit_guard: Mutex::new(()),
            keeper,
        })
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
            state.generation += 1;
            state.last_frame = 0;
            state.wal_salt = [0; 8];
            state.checksum_end = [0; 2];
            Self::save_state_path(state_path, state)?;
        }
        if shm_path.exists() {
            fs::remove_file(&shm_path).map_err(|error| error.to_string())?;
        }
        sync_dir(compute_dir)?;
        Ok(())
    }

    pub fn rollover(&self) -> Result<(), String> {
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut state = self.lock_state();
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
        state.generation += 1;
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
        sync_dir(&self.compute_dir)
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
}
