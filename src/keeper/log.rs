#![allow(clippy::result_large_err)]
use crate::keeper::files::LocalStore;

use crate::support::path_safety::reject_symlink_components;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::vote::RaftLeaderId;
use openraft::{BasicNode, ErrorSubject, ErrorVerb};
use std::fmt::{self, Debug};
use std::io;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;

pub type NodeId = u64;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct RaftCommand(bytes::Bytes);

impl fmt::Display for RaftCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} bytes", self.0.len())
    }
}

impl std::ops::Deref for RaftCommand {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0
    }
}

impl From<bytes::Bytes> for RaftCommand {
    fn from(bytes: bytes::Bytes) -> Self {
        Self(bytes)
    }
}

#[cfg(test)]
impl From<Vec<u8>> for RaftCommand {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes.into())
    }
}

openraft::declare_raft_types!(
    pub RaftTypeConfig:
        D = RaftCommand,
        R = Vec<u8>,
        NodeId = NodeId,
        Node = BasicNode,
);

pub(crate) type Entry = openraft::type_config::alias::EntryOf<RaftTypeConfig>;
pub(crate) type LogId = openraft::type_config::alias::LogIdOf<RaftTypeConfig>;
pub(crate) type Vote = openraft::type_config::alias::VoteOf<RaftTypeConfig>;
pub(crate) type CommittedLeaderId =
    openraft::type_config::alias::CommittedLeaderIdOf<RaftTypeConfig>;

mod durable;
mod shared_wal;
use durable::DurableLog;
pub(crate) use shared_wal::SharedWal;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;

#[derive(Clone)]
pub struct FileLogStore {
    database: Arc<LocalStore>,
    log: Arc<Mutex<DurableLog>>,
    write_slot: Arc<tokio::sync::Semaphore>,
    durable_index: Arc<AtomicU64>,
    poisoned: Arc<AtomicBool>,
    parallel_append: bool,
}
impl Debug for FileLogStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FileLogStore")
            .finish_non_exhaustive()
    }
}
impl FileLogStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        reject_symlink_components(parent, "Raft store parent", false)?;
        reject_symlink_components(path, "Raft store", true)?;
        if !std::fs::metadata(parent)
            .map_err(|e| e.to_string())?
            .is_dir()
        {
            return Err("Raft store parent must be a directory".into());
        }
        if path.exists()
            && !std::fs::metadata(path)
                .map_err(|e| e.to_string())?
                .is_file()
        {
            return Err("Raft store must be a regular file".into());
        }
        // Create and flush the canonical log before publishing its state database.
        let log = DurableLog::open(path.with_extension("raft"), path.exists())?;
        Self::finish_open(path, parent, log)
    }

    pub(crate) fn open_shared(
        path: impl AsRef<Path>,
        shared_wal: Arc<SharedWal>,
        group_id: u64,
    ) -> Result<Self, String> {
        let path = path.as_ref();
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        reject_symlink_components(parent, "Raft store parent", false)?;
        reject_symlink_components(path, "Raft store", true)?;
        if !std::fs::metadata(parent)
            .map_err(|e| e.to_string())?
            .is_dir()
        {
            return Err("Raft store parent must be a directory".into());
        }
        if path.exists()
            && !std::fs::metadata(path)
                .map_err(|e| e.to_string())?
                .is_file()
        {
            return Err("Raft store must be a regular file".into());
        }
        let log = DurableLog::open_shared(shared_wal, group_id, path.exists())?;
        Self::finish_open(path, parent, log)
    }

    fn finish_open(path: &Path, parent: &Path, log: DurableLog) -> Result<Self, String> {
        let database = LocalStore::open(path)?;
        // The metadata filename must survive before any durable Raft state can
        // be acknowledged; syncing database contents alone does not publish it.
        std::fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|e| format!("sync Raft store directory: {e}"))?;
        let initial_durable = log.state().last_log_id.map_or(0, |id| id.index);
        Ok(Self {
            database: Arc::new(database),
            log: Arc::new(Mutex::new(log)),
            write_slot: Arc::new(tokio::sync::Semaphore::new(1)),
            durable_index: Arc::new(AtomicU64::new(initial_durable)),
            poisoned: Arc::new(AtomicBool::new(false)),
            parallel_append: std::env::var("GRANATUM_RAFT_PARALLEL_APPEND").as_deref() != Ok("0"),
        })
    }
    #[cfg(feature = "benchmarks")]
    pub(crate) fn set_commit_trace_region(&self, region: crate::support::commit_trace::Region) {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .trace_region = Some(region);
    }

    pub(crate) fn database(&self) -> Arc<LocalStore> {
        self.database.clone()
    }
    #[cfg(test)]
    fn append_transaction(&self, entries: &[Entry]) -> Result<(), String> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::RaftAppend);
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .append_entries(entries)
    }
}

impl RaftLogReader<RaftTypeConfig> for FileLogStore {
    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> Result<Vec<Entry>, io::Error> {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .read_limited(start, end)
            .map_err(io::Error::other)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self.log.lock().unwrap_or_else(|e| e.into_inner()).vote())
    }

    async fn try_get_log_entries<RB>(&mut self, range: RB) -> Result<Vec<Entry>, io::Error>
    where
        RB: RangeBounds<u64> + Clone + Debug + openraft::OptionalSend,
    {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .read(range)
            .map_err(|e| storage_error(ErrorSubject::Logs, ErrorVerb::Read, e))
    }
}
impl RaftLogStorage<RaftTypeConfig> for FileLogStore {
    type LogReader = Self;
    async fn get_log_state(&mut self) -> Result<LogState<RaftTypeConfig>, io::Error> {
        Ok(self.log.lock().unwrap_or_else(|e| e.into_inner()).state())
    }
    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }
    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        let _slot = self.write_slot.acquire().await.map_err(io::Error::other)?;
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .save_vote(*vote)
            .map_err(|e| storage_error(ErrorSubject::Vote, ErrorVerb::Write, e))
    }
    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<RaftTypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        #[cfg(feature = "benchmarks")]
        let trace_start = crate::support::commit_trace::now();
        let slot = self
            .write_slot
            .clone()
            .acquire_owned()
            .await
            .map_err(io::Error::other)?;
        #[cfg(feature = "benchmarks")]
        let slot_at = crate::support::commit_trace::now();
        let timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::RaftAppend);
        let batch: Vec<Entry> = entries.into_iter().collect();
        let max_index = batch.last().map(|entry| entry.log_id.index);
        let flush = self
            .log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .prepare_entries(batch)
            .map_err(io::Error::other)?;
        #[cfg(feature = "benchmarks")]
        if let (Some((region, indexes)), Some(start), Some(slot), Some(end)) = (
            flush.trace(),
            trace_start,
            slot_at,
            crate::support::commit_trace::now(),
        ) {
            use crate::support::commit_trace::{self, Phase};
            commit_trace::record(region, Phase::AppendQueue, indexes, start, slot);
            commit_trace::record(region, Phase::Append, indexes, slot, end);
        }
        let log = self.log.clone();
        let durable_index = self.durable_index.clone();
        let poisoned = self.poisoned.clone();
        let worker = tokio::task::spawn_blocking(move || {
            let result = flush.sync();
            let status = match result {
                Ok(outcome) => {
                    log.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .finish_append(outcome);
                    if let Some(index) = max_index {
                        durable_index.fetch_max(index, Ordering::Release);
                    }
                    Ok(())
                }
                Err(error) => {
                    poisoned.store(true, Ordering::Release);
                    Err(error)
                }
            };
            drop(timing);
            callback.io_completed(
                status
                    .as_ref()
                    .map(|_| ())
                    .map_err(|e| io::Error::other(e.clone())),
            );
            drop(slot);
            status.map_err(io::Error::other)
        });
        if !self.parallel_append {
            worker.await.map_err(io::Error::other)??;
        }
        Ok(())
    }

    // The state machine is volatile between durable snapshots. We deliberately
    // omit a per-commit disk marker: after restart only a fresh Raft quorum
    // confirmation may make the suffix visible. All externally observable
    // state reads must pass ensure_linearizable() before inspecting the KV.
    // An appended but uncommitted tail must never be replayed speculatively.
    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        if let Some(id) = committed {
            // Fast path: if this committed index is already durably synced on
            // disk, let apply proceed immediately without blocking behind the
            // next entry's parallel append/fdatasync.
            if !self.poisoned.load(Ordering::Acquire)
                && id.index <= self.durable_index.load(Ordering::Acquire)
            {
                return Ok(());
            }
            // OpenRaft calls this immediately before applying the quorum's
            // commit. The local entry must also be durable before any apply
            // can expose it or answer a client.
            let _slot = self.write_slot.acquire().await.map_err(io::Error::other)?;
            self.log
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .check_durable()
                .map_err(io::Error::other)?;
        }
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> Result<(), io::Error> {
        let _slot = self.write_slot.acquire().await.map_err(io::Error::other)?;
        let res = self
            .log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .truncate(last.map_or(0, |id| id.index.saturating_add(1)))
            .map_err(io::Error::other);
        if res.is_ok() {
            self.durable_index
                .store(last.map_or(0, |id| id.index), Ordering::Release);
        } else {
            self.poisoned.store(true, Ordering::Release);
        }
        res
    }
    async fn purge(&mut self, id: LogId) -> Result<(), io::Error> {
        let _slot = self.write_slot.acquire().await.map_err(io::Error::other)?;
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .purge(id)
            .map_err(|e| storage_error(ErrorSubject::Log(id), ErrorVerb::Delete, e))
    }
}

fn storage_error(
    subject: ErrorSubject<RaftTypeConfig>,
    verb: ErrorVerb,
    error: impl fmt::Display,
) -> io::Error {
    openraft::StorageError::<RaftTypeConfig>::from_io_error(
        subject,
        verb,
        io::Error::other(error.to_string()),
    )
    .into()
}

#[cfg(test)]
mod tests;
