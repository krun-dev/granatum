//! The Raft log is its own durable append stream; the offset index is rebuildable.
//! A hash detects an incomplete, unsynchronized tail after a process/power crash.
//! It is checked during recovery, not repeatedly on normal log reads.
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

const MAGIC: &[u8] = b"granatum-raft-append-v2\n";
const FRAME_MAGIC: &[u8; 8] = b"GRRAFT02";
const HEADER_BYTES: usize = 20;
const MAX_FRAME: u64 = crate::model::protocol::MAX_RECORD_BYTES as u64 + 1024 * 1024;

fn frame_checksum(data: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&(data.len() as u64).to_le_bytes()), data)
}

#[derive(Serialize, Deserialize)]
enum Mutation {
    Entry(Entry<RaftTypeConfig>),
    Vote(Vote<NodeId>),
    Truncate(u64),
    Purge(LogId<NodeId>),
}
#[derive(Clone, Copy, Debug)]
struct Location {
    offset: u64,
    bytes: u64,
    id: LogId<NodeId>,
}
#[derive(Debug)]
pub(super) struct DurableLog {
    path: PathBuf,
    file: File,
    entries: BTreeMap<u64, Location>,
    vote: Option<Vote<NodeId>>,
    purged: Option<LogId<NodeId>>,
    poisoned: bool,
}
impl Drop for DurableLog {
    fn drop(&mut self) {
        // Ownership belongs to this log, not to a descriptor temporarily
        // inherited by a concurrent fork before exec closes CLOEXEC files.
        // Closing alone leaves flock held until that duplicate also closes.
        let _ = self.file.unlock();
    }
}

impl DurableLog {
    pub fn open(path: PathBuf, metadata_exists: bool) -> Result<Self, String> {
        reject_symlink_components(&path, "Raft append log", true)?;
        let exists = path.exists();
        if metadata_exists && !exists {
            return Err("Raft append log is missing; old local formats are unsupported".into());
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(!exists)
            .open(&path)
            .map_err(|e| format!("open Raft append log: {e}"))?;
        file.try_lock()
            .map_err(|e| format!("lock Raft append log: {e}"))?;
        let length = file.metadata().map_err(|e| e.to_string())?.len();
        if !metadata_exists && length < MAGIC.len() as u64 {
            // No state database has been published yet. A crash while creating
            // the initial header can leave a prefix, but cannot lose Raft state.
            let mut prefix = vec![0; length as usize];
            file.read_exact(&mut prefix).map_err(|e| e.to_string())?;
            if !MAGIC.starts_with(&prefix) {
                return Err("unsupported Raft append log format".into());
            }
            file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
            file.write_all(MAGIC)
                .and_then(|_| file.sync_all())
                .map_err(|e| e.to_string())?;
            sync_parent(&path)?;
        }
        file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
        let mut magic = vec![0; MAGIC.len()];
        file.read_exact(&mut magic)
            .map_err(|e| format!("read Raft log format: {e}"))?;
        if magic != MAGIC {
            return Err("unsupported Raft append log format".into());
        }
        let mut log = Self {
            path,
            file,
            entries: BTreeMap::new(),
            vote: None,
            purged: None,
            poisoned: false,
        };
        let mut offset = MAGIC.len() as u64;
        let length = log.file.metadata().map_err(|e| e.to_string())?.len();
        while offset < length {
            let Some((bytes, mutation)) = log.recover_frame(offset, length)? else {
                break;
            };
            if !metadata_exists {
                return Err("Raft log has state but its metadata database is missing".into());
            }
            log.install(
                mutation,
                Location {
                    offset,
                    bytes,
                    id: LogId::new(openraft::CommittedLeaderId::new(0, 0), 0),
                },
            );
            offset += HEADER_BYTES as u64 + bytes;
        }
        if offset != length {
            // Only an unacknowledged suffix can be incomplete: every successful
            // append/vote/truncate/purge was flushed before returning to Raft.
            log.file
                .set_len(offset)
                .and_then(|_| log.file.sync_all())
                .map_err(|e| e.to_string())?;
        }
        log.file.seek(SeekFrom::End(0)).map_err(|e| e.to_string())?;
        Ok(log)
    }
    fn recover_frame(&mut self, offset: u64, end: u64) -> Result<Option<(u64, Mutation)>, String> {
        if end - offset < HEADER_BYTES as u64 {
            return Ok(None);
        }
        self.file
            .seek(SeekFrom::Start(offset))
            .map_err(|e| e.to_string())?;
        let mut header = [0; HEADER_BYTES];
        self.file
            .read_exact(&mut header)
            .map_err(|e| e.to_string())?;
        let size = u64::from_le_bytes(header[8..16].try_into().unwrap());
        if &header[..8] != FRAME_MAGIC
            || size > MAX_FRAME
            || size > end - offset - HEADER_BYTES as u64
        {
            return Ok(None);
        }
        let mut data = vec![0; size as usize];
        self.file.read_exact(&mut data).map_err(|e| e.to_string())?;
        if frame_checksum(&data).to_le_bytes() != header[16..] {
            return Ok(None);
        }
        let mutation =
            bincode::deserialize(&data).map_err(|e| format!("invalid durable Raft record: {e}"))?;
        Ok(Some((size, mutation)))
    }
    fn install(&mut self, mutation: Mutation, mut location: Location) {
        match mutation {
            Mutation::Entry(entry) => {
                location.id = entry.log_id;
                self.entries.insert(entry.log_id.index, location);
            }
            Mutation::Vote(vote) => self.vote = Some(vote),
            Mutation::Truncate(index) => self.entries.retain(|&i, _| i < index),
            Mutation::Purge(id) => {
                self.entries.retain(|&i, _| i > id.index);
                self.purged = Some(id);
            }
        }
    }
    fn write_frame(file: &mut File, mutation: &Mutation) -> Result<(u64, u64), String> {
        let data = bincode::serialize(mutation).map_err(|e| e.to_string())?;
        if data.len() as u64 > MAX_FRAME {
            return Err("Raft log entry exceeds frame limit".into());
        }
        let offset = file.stream_position().map_err(|e| e.to_string())?;
        file.write_all(FRAME_MAGIC)
            .and_then(|_| file.write_all(&(data.len() as u64).to_le_bytes()))
            .and_then(|_| file.write_all(&frame_checksum(&data).to_le_bytes()))
            .and_then(|_| file.write_all(&data))
            .map_err(|e| e.to_string())?;
        Ok((offset, data.len() as u64))
    }
    fn append(&mut self, mutations: Vec<Mutation>) -> Result<(), String> {
        if self.poisoned {
            return Err("Raft append log requires restart after an uncertain write".into());
        }
        self.poisoned = true;
        self.file
            .seek(SeekFrom::End(0))
            .map_err(|e| e.to_string())?;
        let mut locations = Vec::with_capacity(mutations.len());
        for mutation in &mutations {
            locations.push(Self::write_frame(&mut self.file, mutation)?);
        }
        crate::support::failpoint::crash("raft-log-before-sync");
        {
            let _timer =
                crate::support::timing::Timer::start(crate::support::timing::Phase::PayloadSync);
            self.file
                .sync_all()
                .map_err(|e| format!("sync Raft append log: {e}"))?;
        }
        crate::support::failpoint::crash("raft-log-after-sync");
        for (mutation, (offset, bytes)) in mutations.into_iter().zip(locations) {
            self.install(
                mutation,
                Location {
                    offset,
                    bytes,
                    id: LogId::new(openraft::CommittedLeaderId::new(0, 0), 0),
                },
            );
        }
        self.poisoned = false;
        Ok(())
    }
    pub fn append_entries(&mut self, entries: &[Entry<RaftTypeConfig>]) -> Result<(), String> {
        self.append(entries.iter().cloned().map(Mutation::Entry).collect())
    }
    pub fn save_vote(&mut self, vote: Vote<NodeId>) -> Result<(), String> {
        self.append(vec![Mutation::Vote(vote)])
    }
    pub fn vote(&self) -> Option<Vote<NodeId>> {
        self.vote
    }
    pub fn state(&self) -> LogState<RaftTypeConfig> {
        LogState {
            last_purged_log_id: self.purged,
            last_log_id: self
                .entries
                .last_key_value()
                .map(|(_, l)| l.id)
                .or(self.purged),
        }
    }
    fn read_entry(&mut self, location: Location) -> Result<Entry<RaftTypeConfig>, String> {
        self.file
            .seek(SeekFrom::Start(location.offset + HEADER_BYTES as u64))
            .map_err(|e| e.to_string())?;
        let mut bytes = vec![0; location.bytes as usize];
        self.file
            .read_exact(&mut bytes)
            .map_err(|e| e.to_string())?;
        match bincode::deserialize(&bytes).map_err(|e| e.to_string())? {
            Mutation::Entry(entry) if entry.log_id == location.id => Ok(entry),
            _ => Err("Raft offset index points to a different record".into()),
        }
    }
    pub fn read<R: RangeBounds<u64>>(
        &mut self,
        range: R,
    ) -> Result<Vec<Entry<RaftTypeConfig>>, String> {
        let locations = self
            .entries
            .range(range)
            .map(|(_, &location)| location)
            .collect::<Vec<_>>();
        locations
            .into_iter()
            .map(|location| self.read_entry(location))
            .collect()
    }
    pub fn truncate(&mut self, id: LogId<NodeId>) -> Result<(), String> {
        self.append(vec![Mutation::Truncate(id.index)])
    }
    pub fn purge(&mut self, id: LogId<NodeId>) -> Result<(), String> {
        self.append(vec![Mutation::Purge(id)])?;
        let live: u64 = self
            .entries
            .values()
            .map(|l| l.bytes + HEADER_BYTES as u64)
            .sum();
        let size = self.file.metadata().map_err(|e| e.to_string())?.len();
        if size > 1024 * 1024 && size > live.saturating_mul(2) {
            self.compact()?;
        }
        Ok(())
    }
    fn compact(&mut self) -> Result<(), String> {
        self.poisoned = true;
        let next = self.path.with_extension("raft.next");
        reject_symlink_components(&next, "Raft log replacement", true)?;
        let mut output = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&next)
            .map_err(|e| e.to_string())?;
        output.try_lock().map_err(|e| e.to_string())?;
        output.write_all(MAGIC).map_err(|e| e.to_string())?;
        if let Some(vote) = self.vote {
            Self::write_frame(&mut output, &Mutation::Vote(vote))?;
        }
        if let Some(id) = self.purged {
            Self::write_frame(&mut output, &Mutation::Purge(id))?;
        }
        let mut entries = BTreeMap::new();
        for location in self.entries.values().copied().collect::<Vec<_>>() {
            let entry = self.read_entry(location)?;
            let (offset, bytes) = Self::write_frame(&mut output, &Mutation::Entry(entry))?;
            entries.insert(
                location.id.index,
                Location {
                    offset,
                    bytes,
                    id: location.id,
                },
            );
        }
        output.sync_all().map_err(|e| e.to_string())?;
        crate::support::failpoint::crash("raft-log-before-replace");
        std::fs::rename(&next, &self.path).map_err(|e| e.to_string())?;
        self.file = output;
        self.entries = entries;
        sync_parent(&self.path)?;
        crate::support::failpoint::crash("raft-log-after-replace");
        self.poisoned = false;
        Ok(())
    }
}
fn sync_parent(path: &Path) -> Result<(), String> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests;
