#![allow(clippy::result_large_err)]
use crate::keeper::files::LocalStore;

use crate::support::path_safety::reject_symlink_components;
use openraft::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::{BasicNode, Entry, ErrorSubject, ErrorVerb, LogId, StorageError, Vote};
use redb::{Durability, ReadableTable, TableDefinition};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::fmt::{self, Debug};
use std::io::{self, Cursor};
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;

pub type NodeId = u64;

openraft::declare_raft_types!(
    pub RaftTypeConfig:
        D = Vec<u8>,
        R = Vec<u8>,
        NodeId = NodeId,
        Node = BasicNode,
);

const META_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta_v2");
const LOG_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_log_v2");

const VOTE_KEY: &str = "vote";
const COMMITTED_KEY: &str = "committed";
const LAST_PURGED_KEY: &str = "last_purged";

#[derive(Clone)]
pub struct FileLogStore {
    database: Arc<LocalStore>,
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
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        reject_symlink_components(parent, "Raft store parent", false)?;
        reject_symlink_components(path, "Raft store", true)?;
        let parent_metadata = std::fs::symlink_metadata(parent).map_err(|error| {
            format!(
                "inspect Raft store parent directory {}: {error}",
                parent.display()
            )
        })?;
        if parent_metadata.file_type().is_symlink() || !parent_metadata.is_dir() {
            return Err(format!(
                "Raft store parent {} must be a real directory",
                parent.display()
            ));
        }
        match std::fs::symlink_metadata(path) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_file() {
                    return Err(format!(
                        "Raft store {} must be absent or a regular file",
                        path.display()
                    ));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!("inspect Raft store {}: {error}", path.display()));
            }
        }
        let database = LocalStore::open(path)
            .map_err(|error| format!("open Raft redb {}: {error}", path.display()))?;
        let mut transaction = database
            .begin_write()
            .map_err(|error| format!("begin Raft store initialization: {error}"))?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|error| format!("set Raft store durability: {error}"))?;
        {
            transaction
                .open_table(META_TABLE)
                .map_err(|error| format!("open Raft metadata table: {error}"))?;
            transaction
                .open_table(LOG_TABLE)
                .map_err(|error| format!("open Raft log table: {error}"))?;
        }
        transaction
            .commit()
            .map_err(|error| format!("commit Raft store initialization: {error}"))?;
        Ok(Self {
            database: Arc::new(database),
        })
    }

    pub(crate) fn database(&self) -> Arc<LocalStore> {
        self.database.clone()
    }

    fn read_meta<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, StorageError<NodeId>> {
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(ErrorSubject::Store, ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(META_TABLE)
            .map_err(|error| storage_error(ErrorSubject::Store, ErrorVerb::Read, error))?;
        let encoded = table
            .get(key)
            .map_err(|error| storage_error(ErrorSubject::Store, ErrorVerb::Read, error))?
            .map(|value| value.value().to_vec());
        encoded
            .map(|bytes| {
                bincode::deserialize(&bytes)
                    .map_err(|error| storage_error(ErrorSubject::Store, ErrorVerb::Read, error))
            })
            .transpose()
    }

    fn write_meta<T: Serialize>(
        &self,
        key: &str,
        value: Option<&T>,
        subject: ErrorSubject<NodeId>,
    ) -> Result<(), StorageError<NodeId>> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::RaftMetadata);
        let encoded = value
            .map(bincode::serialize)
            .transpose()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let mut transaction = self
            .database
            .begin_write()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        {
            let mut table = transaction
                .open_table(META_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            match encoded.as_deref() {
                Some(bytes) => {
                    table
                        .insert(key, bytes)
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                }
                None => {
                    table.remove(key).map_err(|error| {
                        storage_error(subject.clone(), ErrorVerb::Delete, error)
                    })?;
                }
            }
        }
        transaction
            .commit()
            .map_err(|error| storage_error(subject, ErrorVerb::Write, error))
    }

    fn append_transaction(&self, entries: &[Entry<RaftTypeConfig>]) -> Result<(), String> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::RaftAppend);
        let encoded = entries
            .iter()
            .map(|entry| {
                bincode::serialize(entry)
                    .map(|bytes| (entry.log_id.index, bytes))
                    .map_err(|error| format!("serialize Raft log {}: {error}", entry.log_id))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let _pin = self.database.files.pin();
        let mut transaction = self
            .database
            .begin_write()
            .map_err(|error| format!("begin Raft log append: {error}"))?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|error| format!("set Raft log durability: {error}"))?;
        {
            let mut files = self.database.files.batch();
            let mut table = transaction
                .open_table(LOG_TABLE)
                .map_err(|error| format!("open Raft log table: {error}"))?;
            for (index, bytes) in &encoded {
                let reference = files.append(bytes, false)?;
                table
                    .insert(index, reference.as_slice())
                    .map_err(|error| format!("insert Raft log {index}: {error}"))?;
            }
            files.sync()?;
        }
        let _metadata =
            crate::support::timing::Timer::start(crate::support::timing::Phase::RaftMetadata);
        transaction
            .commit()
            .map_err(|error| format!("commit Raft log append: {error}"))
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
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(LOG_TABLE)
            .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?;
        let records = table
            .range(range)
            .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?;
        let mut entries = Vec::new();
        for record in records {
            let (_, value) = record
                .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?;
            let bytes = self
                .database
                .files
                .read(value.value())
                .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?;
            let entry = bincode::deserialize(&bytes)
                .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?;
            entries.push(entry);
        }
        Ok(entries)
    }
}

impl RaftLogStorage<RaftTypeConfig> for FileLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<RaftTypeConfig>, StorageError<NodeId>> {
        let last_purged_log_id = self.read_meta(LAST_PURGED_KEY)?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(LOG_TABLE)
            .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?;
        let last_log_id = match table
            .last()
            .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?
        {
            Some((_, value)) => {
                let bytes =
                    self.database.files.read(value.value()).map_err(|error| {
                        storage_error(ErrorSubject::Logs, ErrorVerb::Read, error)
                    })?;
                let entry: Entry<RaftTypeConfig> = bincode::deserialize(&bytes)
                    .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?;
                Some(entry.log_id)
            }
            None => last_purged_log_id,
        };
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        self.write_meta(VOTE_KEY, Some(vote), ErrorSubject::Vote)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        self.read_meta(VOTE_KEY)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        self.write_meta(COMMITTED_KEY, committed.as_ref(), ErrorSubject::Logs)
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        self.read_meta(COMMITTED_KEY)
    }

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

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let subject = ErrorSubject::Log(log_id);
        let mut transaction = self
            .database
            .begin_write()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Delete, error))?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Delete, error))?;
        {
            let mut table = transaction
                .open_table(LOG_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Delete, error))?;
            let keys = table
                .range(log_id.index..)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
                .map(|record| {
                    record
                        .map(|(key, _)| key.value())
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))
                })
                .collect::<Result<Vec<_>, _>>()?;
            for key in keys {
                table
                    .remove(key)
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Delete, error))?;
            }
        }
        transaction
            .commit()
            .map_err(|error| storage_error(subject, ErrorVerb::Delete, error))?;
        self.database.request_file_gc();
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let subject = ErrorSubject::Log(log_id);
        let encoded = bincode::serialize(&log_id)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let mut transaction = self
            .database
            .begin_write()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Delete, error))?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Delete, error))?;
        {
            let mut metadata = transaction
                .open_table(META_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            metadata
                .insert(LAST_PURGED_KEY, encoded.as_slice())
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        }
        {
            let mut table = transaction
                .open_table(LOG_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Delete, error))?;
            let keys = table
                .range(..=log_id.index)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
                .map(|record| {
                    record
                        .map(|(key, _)| key.value())
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))
                })
                .collect::<Result<Vec<_>, _>>()?;
            for key in keys {
                table
                    .remove(key)
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Delete, error))?;
            }
        }
        transaction
            .commit()
            .map_err(|error| storage_error(subject, ErrorVerb::Delete, error))?;
        self.database.request_file_gc();
        Ok(())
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
