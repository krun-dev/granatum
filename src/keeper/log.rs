#![allow(clippy::result_large_err)]
use crate::keeper::files::LocalStore;

use crate::support::path_safety::reject_symlink_components;
use openraft::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::{BasicNode, Entry, ErrorSubject, ErrorVerb, LogId, StorageError, Vote};
use std::fmt::{self, Debug};
use std::io::{self, Cursor};
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;

pub type NodeId = u64;

openraft::declare_raft_types!(
    pub RaftTypeConfig:
        D = bytes::Bytes,
        R = Vec<u8>,
        NodeId = NodeId,
        Node = BasicNode,
);

mod durable;
use durable::DurableLog;
use std::sync::Mutex;

#[derive(Clone)]
pub struct FileLogStore {
    database: Arc<LocalStore>,
    log: Arc<Mutex<DurableLog>>,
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
        let database = LocalStore::open(path)?;
        // The metadata filename must survive before any durable Raft state can
        // be acknowledged; syncing database contents alone does not publish it.
        std::fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|e| format!("sync Raft store directory: {e}"))?;
        Ok(Self {
            database: Arc::new(database),
            log: Arc::new(Mutex::new(log)),
        })
    }
    pub(crate) fn database(&self) -> Arc<LocalStore> {
        self.database.clone()
    }
    fn append_transaction(&self, entries: &[Entry<RaftTypeConfig>]) -> Result<(), String> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::RaftAppend);
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .append_entries(entries)
    }
}

impl RaftLogReader<RaftTypeConfig> for FileLogStore {
    async fn try_get_log_entries<RB>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<RaftTypeConfig>>, StorageError<NodeId>>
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
    async fn get_log_state(&mut self) -> Result<LogState<RaftTypeConfig>, StorageError<NodeId>> {
        Ok(self.log.lock().unwrap_or_else(|e| e.into_inner()).state())
    }
    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }
    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .save_vote(*vote)
            .map_err(|e| storage_error(ErrorSubject::Vote, ErrorVerb::Write, e))
    }
    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        Ok(self.log.lock().unwrap_or_else(|e| e.into_inner()).vote())
    }
    // The state machine is volatile between durable snapshots. We deliberately
    // omit a per-commit disk marker: after restart only a fresh Raft quorum
    // confirmation may make the suffix visible. All externally observable
    // state reads must pass ensure_linearizable() before inspecting the KV.
    // An appended but uncommitted tail must never be replayed speculatively.
    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<RaftTypeConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<RaftTypeConfig>> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        let entries = entries.into_iter().collect::<Vec<_>>();
        match self.append_transaction(&entries) {
            Ok(()) => {
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(message) => {
                callback.log_io_completed(Err(io::Error::other(message.clone())));
                Err(storage_error(ErrorSubject::Logs, ErrorVerb::Write, message))
            }
        }
    }
    async fn truncate(&mut self, id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .truncate(id)
            .map_err(|e| storage_error(ErrorSubject::Log(id), ErrorVerb::Delete, e))
    }
    async fn purge(&mut self, id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .purge(id)
            .map_err(|e| storage_error(ErrorSubject::Log(id), ErrorVerb::Delete, e))
    }
}

fn storage_error(
    subject: ErrorSubject<NodeId>,
    verb: ErrorVerb,
    error: impl fmt::Display,
) -> StorageError<NodeId> {
    StorageError::from_io_error(subject, verb, io::Error::other(error.to_string()))
}

#[cfg(test)]
mod tests;
