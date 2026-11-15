//! The Raft log is its own durable append stream; the offset index is rebuildable.
//! A hash detects an incomplete, unsynchronized tail after a process/power crash.
//! It is checked during recovery, not repeatedly on normal log reads.
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

mod segments;
use segments::{Segments, SEGMENT_HEADER};
const FRAME_MAGIC: &[u8; 8] = b"GRRAFT03";
const HEADER_BYTES: usize = 32;
const MAX_FRAME: u64 = crate::model::protocol::MAX_RECORD_BYTES as u64 + 1024 * 1024;

fn frame_checksum(data: &[u8]) -> [u8; 16] {
    crate::model::objects::checksum(data)
}

#[derive(Serialize, Deserialize)]
enum Mutation {
    Entry(Entry),
    Vote(Vote),
    Truncate(u64),
    Purge(LogId),
}
#[derive(Clone, Copy, Debug)]
struct Location {
    segment: u64,
    offset: u64,
    bytes: u64,
    id: LogId,
}
#[derive(Debug)]
pub(super) struct DurableLog {
    segments: Segments,
    entries: BTreeMap<u64, Location>,
    vote: Option<Vote>,
    purged: Option<LogId>,
    poisoned: bool,
    #[cfg(feature = "benchmarks")]
    pub(super) trace_region: Option<crate::support::commit_trace::Region>,
}
pub(super) struct PendingFlush {
    file: File,
    #[cfg(feature = "benchmarks")]
    pub(super) trace: Option<(crate::support::commit_trace::Region, (u64, u64))>,
}

impl PendingFlush {
    pub(super) fn sync(self) -> Result<(), String> {
        crate::support::failpoint::crash("raft-log-before-sync");
        {
            let _timer =
                crate::support::timing::Timer::start(crate::support::timing::Phase::PayloadSync);
            #[cfg(feature = "benchmarks")]
            let trace_start = self.trace.and_then(|_| crate::support::commit_trace::now());
            self.file
                .sync_all()
                .map_err(|e| format!("sync Raft append log: {e}"))?;
            #[cfg(feature = "benchmarks")]
            if let (Some((region, indexes)), Some(start)) = (self.trace, trace_start) {
                use crate::support::commit_trace::{self, Phase};
                let end = commit_trace::now().unwrap_or(start);
                commit_trace::record(region, Phase::Sync, indexes, start, end);
            }
        }
        crate::support::failpoint::crash("raft-log-after-sync");
        Ok(())
    }
}

impl DurableLog {
    pub fn open(path: PathBuf, metadata_exists: bool) -> Result<Self, String> {
        let segments = Segments::open(path, metadata_exists)?;
        let (vote, purged) = segments.baseline();
        let mut log = Self {
            segments,
            entries: BTreeMap::new(),
            vote,
            purged,
            poisoned: false,
            #[cfg(feature = "benchmarks")]
            trace_region: None,
        };
        for id in log.segments.ids() {
            let length = log
                .segments
                .file(id)
                .metadata()
                .map_err(|e| e.to_string())?
                .len();
            let mut offset = SEGMENT_HEADER;
            while offset < length {
                let Some((bytes, mutation)) =
                    Self::recover_frame(log.segments.file(id), offset, length)?
                else {
                    break;
                };
                if !metadata_exists {
                    return Err("Raft log has state but its metadata database is missing".into());
                }
                log.install(
                    mutation,
                    Location {
                        segment: id,
                        offset,
                        bytes,
                        id: LogId::new(CommittedLeaderId::new(0, 0), 0),
                    },
                );
                offset += HEADER_BYTES as u64 + bytes;
            }
            if offset != length {
                if id != log.segments.active() {
                    return Err("corrupt sealed Raft segment".into());
                }
                log.segments
                    .file(id)
                    .set_len(offset)
                    .and_then(|_| log.segments.file(id).sync_all())
                    .map_err(|e| e.to_string())?;
            }
            log.segments
                .file(id)
                .seek(SeekFrom::End(0))
                .map_err(|e| e.to_string())?;
        }
        Ok(log)
    }
    fn recover_frame(
        file: &mut File,
        offset: u64,
        end: u64,
    ) -> Result<Option<(u64, Mutation)>, String> {
        if end - offset < HEADER_BYTES as u64 {
            return Ok(None);
        }
        file.seek(SeekFrom::Start(offset))
            .map_err(|e| e.to_string())?;
        let mut header = [0; HEADER_BYTES];
        file.read_exact(&mut header).map_err(|e| e.to_string())?;
        let size = u64::from_le_bytes(header[8..16].try_into().unwrap());
        if &header[..8] != FRAME_MAGIC
            || size > MAX_FRAME
            || size > end - offset - HEADER_BYTES as u64
        {
            return Ok(None);
        }
        let mut data = vec![0; size as usize];
        file.read_exact(&mut data).map_err(|e| e.to_string())?;
        if frame_checksum(&data) != header[16..32] {
            if offset + HEADER_BYTES as u64 + size < end {
                return Err("corrupt Raft frame before the append tail".into());
            }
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
                if self.purged.is_none_or(|id| entry.log_id.index > id.index) {
                    self.entries.insert(entry.log_id.index, location);
                }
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
            .and_then(|_| file.write_all(&frame_checksum(&data)))
            .and_then(|_| file.write_all(&data))
            .map_err(|e| e.to_string())?;
        Ok((offset, data.len() as u64))
    }
    fn append(&mut self, mutations: Vec<Mutation>) -> Result<(), String> {
        let flush = self.prepare_append(mutations)?;
        flush.sync()?;
        self.finish_append();
        Ok(())
    }

    pub(super) fn prepare_entries(&mut self, entries: Vec<Entry>) -> Result<PendingFlush, String> {
        self.prepare_append(entries.into_iter().map(Mutation::Entry).collect())
    }

    fn prepare_append(&mut self, mutations: Vec<Mutation>) -> Result<PendingFlush, String> {
        if self.poisoned {
            return Err("Raft append log requires restart after an uncertain write".into());
        }
        self.poisoned = true;
        let mut locations = Vec::with_capacity(mutations.len());
        for mutation in &mutations {
            self.segments.rotate(self.vote, self.purged)?;
            let id = self.segments.active();
            let file = self.segments.file(id);
            file.seek(SeekFrom::End(0)).map_err(|e| e.to_string())?;
            let (offset, bytes) = Self::write_frame(file, mutation)?;
            locations.push((id, offset, bytes));
        }
        let active = self.segments.active();
        let file = self
            .segments
            .file(active)
            .try_clone()
            .map_err(|e| e.to_string())?;

        #[cfg(feature = "benchmarks")]
        let trace = match (self.trace_region, mutations.first(), mutations.last()) {
            (Some(region), Some(Mutation::Entry(first)), Some(Mutation::Entry(last))) => {
                Some((region, (first.log_id.index, last.log_id.index)))
            }
            _ => None,
        };
        for (mutation, (segment, offset, bytes)) in mutations.into_iter().zip(locations) {
            self.install(
                mutation,
                Location {
                    segment,
                    offset,
                    bytes,
                    id: LogId::new(CommittedLeaderId::new(0, 0), 0),
                },
            );
        }

        Ok(PendingFlush {
            file,
            #[cfg(feature = "benchmarks")]
            trace,
        })
    }

    pub(super) fn finish_append(&mut self) {
        self.poisoned = false;
    }

    pub(super) fn check_durable(&self) -> Result<(), String> {
        if self.poisoned {
            return Err("Raft append log requires restart after an uncertain write".into());
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn append_entries(&mut self, entries: &[Entry]) -> Result<(), String> {
        self.append(entries.iter().cloned().map(Mutation::Entry).collect())
    }
    pub fn save_vote(&mut self, vote: Vote) -> Result<(), String> {
        self.append(vec![Mutation::Vote(vote)])
    }
    pub fn vote(&self) -> Option<Vote> {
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
    fn read_entry(&mut self, location: Location) -> Result<Entry, String> {
        let file = self.segments.file(location.segment);
        file.seek(SeekFrom::Start(location.offset + HEADER_BYTES as u64))
            .map_err(|e| e.to_string())?;
        let mut bytes = vec![0; location.bytes as usize];
        file.read_exact(&mut bytes).map_err(|e| e.to_string())?;
        match bincode::deserialize(&bytes).map_err(|e| e.to_string())? {
            Mutation::Entry(entry) if entry.log_id == location.id => Ok(entry),
            _ => Err("Raft offset index points to a different record".into()),
        }
    }
    pub fn read<R: RangeBounds<u64>>(&mut self, range: R) -> Result<Vec<Entry>, String> {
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
    pub(super) fn read_limited(&mut self, start: u64, end: u64) -> Result<Vec<Entry>, String> {
        // Reserve room for the AppendEntries envelope. The on-disk entry size
        // also includes a mutation tag absent from the wire representation.
        let mut bytes = 0;
        let mut entries = Vec::new();
        for location in self
            .entries
            .range(start..end)
            .map(|(_, &location)| location)
            .collect::<Vec<_>>()
        {
            if !entries.is_empty()
                && bytes + location.bytes > crate::keeper::rpc::MAX_RAFT_APPEND_BYTES
            {
                break;
            }
            bytes += location.bytes;
            entries.push(self.read_entry(location)?);
        }
        Ok(entries)
    }

    pub fn truncate(&mut self, index: u64) -> Result<(), String> {
        self.append(vec![Mutation::Truncate(index)])
    }
    pub fn purge(&mut self, id: LogId) -> Result<(), String> {
        self.append(vec![Mutation::Purge(id)])?;
        let first = self
            .entries
            .values()
            .map(|l| l.segment)
            .min()
            .unwrap_or(self.segments.active());
        self.poisoned = true;
        self.segments.reclaim(first, self.vote, self.purged)?;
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
