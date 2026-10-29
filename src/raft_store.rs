#![allow(clippy::result_large_err)]

use openraft::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::{BasicNode, Entry, ErrorSubject, ErrorVerb, LogId, StorageError, Vote};
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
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

const META_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta_v1");
const LOG_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_log_v1");

const VOTE_KEY: &str = "vote";
const COMMITTED_KEY: &str = "committed";
const LAST_PURGED_KEY: &str = "last_purged";

#[derive(Clone)]
pub struct RedbLogStore {
    database: Arc<Database>,
}

impl Debug for RedbLogStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RedbLogStore")
            .finish_non_exhaustive()
    }
}

impl RedbLogStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| format!("create Raft store directory: {error}"))?;
        }
        let database = Database::create(path)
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

    pub(crate) fn database(&self) -> Arc<Database> {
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
        let encoded = entries
            .iter()
            .map(|entry| {
                bincode::serialize(entry)
                    .map(|bytes| (entry.log_id.index, bytes))
                    .map_err(|error| format!("serialize Raft log {}: {error}", entry.log_id))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut transaction = self
            .database
            .begin_write()
            .map_err(|error| format!("begin Raft log append: {error}"))?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|error| format!("set Raft log durability: {error}"))?;
        {
            let mut table = transaction
                .open_table(LOG_TABLE)
                .map_err(|error| format!("open Raft log table: {error}"))?;
            for (index, bytes) in &encoded {
                table
                    .insert(index, bytes.as_slice())
                    .map_err(|error| format!("insert Raft log {index}: {error}"))?;
            }
        }
        transaction
            .commit()
            .map_err(|error| format!("commit Raft log append: {error}"))
    }
}

impl RaftLogReader<RaftTypeConfig> for RedbLogStore {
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
            let entry = bincode::deserialize(value.value())
                .map_err(|error| storage_error(ErrorSubject::Logs, ErrorVerb::Read, error))?;
            entries.push(entry);
        }
        Ok(entries)
    }
}

impl RaftLogStorage<RaftTypeConfig> for RedbLogStore {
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
                let entry: Entry<RaftTypeConfig> = bincode::deserialize(value.value())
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
            .map_err(|error| storage_error(subject, ErrorVerb::Delete, error))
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
            .map_err(|error| storage_error(subject, ErrorVerb::Delete, error))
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
mod tests {
    use super::*;
    use openraft::{CommittedLeaderId, EntryPayload};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_PATH: AtomicU64 = AtomicU64::new(1);

    fn test_path(label: &str) -> std::path::PathBuf {
        let sequence = NEXT_PATH.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "granatum-raft-log-store-{label}-{}-{sequence}.redb",
            std::process::id()
        ))
    }

    fn log_id(index: u64) -> LogId<NodeId> {
        LogId::new(CommittedLeaderId::new(3, 1), index)
    }

    fn entry(index: u64) -> Entry<RaftTypeConfig> {
        Entry {
            log_id: log_id(index),
            payload: EntryPayload::Normal(vec![index as u8]),
        }
    }

    #[test]
    fn vote_is_durable_across_reopen() {
        let path = test_path("vote");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let vote = Vote::new_committed(7, 1);

        {
            let mut store = RedbLogStore::open(&path).unwrap();
            runtime.block_on(store.save_vote(&vote)).unwrap();
        }
        {
            let mut reopened = RedbLogStore::open(&path).unwrap();
            assert_eq!(runtime.block_on(reopened.read_vote()).unwrap(), Some(vote));
        }

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn logs_committed_truncate_and_purge_are_durable() {
        let path = test_path("logs");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        {
            let mut store = RedbLogStore::open(&path).unwrap();
            store
                .append_transaction(&[entry(1), entry(2), entry(3)])
                .unwrap();
            runtime
                .block_on(store.save_committed(Some(log_id(2))))
                .unwrap();
            runtime.block_on(store.truncate(log_id(3))).unwrap();
        }
        {
            let mut reopened = RedbLogStore::open(&path).unwrap();
            assert_eq!(
                runtime.block_on(reopened.read_committed()).unwrap(),
                Some(log_id(2))
            );
            assert_eq!(
                runtime.block_on(reopened.try_get_log_entries(0..)).unwrap(),
                vec![entry(1), entry(2)]
            );
            runtime.block_on(reopened.purge(log_id(1))).unwrap();
        }
        {
            let mut reopened = RedbLogStore::open(&path).unwrap();
            assert_eq!(
                runtime.block_on(reopened.get_log_state()).unwrap(),
                LogState {
                    last_purged_log_id: Some(log_id(1)),
                    last_log_id: Some(log_id(2)),
                }
            );
            assert_eq!(
                runtime.block_on(reopened.try_get_log_entries(0..)).unwrap(),
                vec![entry(2)]
            );
        }

        let _ = std::fs::remove_file(path);
    }
}
