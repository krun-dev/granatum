//! The Raft log is its own durable append stream; the offset index is rebuildable.
//! A hash detects an incomplete, unsynchronized tail after a process/power crash.
//! It is checked during recovery, not repeatedly on normal log reads.
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::File;
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use super::shared_wal::{encode_shared_frame, SharedWal};
pub(super) const MAX_FRAME: u64 = crate::model::protocol::MAX_RECORD_BYTES as u64 + 1024 * 1024;
const RECENT_CACHE_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        file.read_exact_at(buf, offset)
    }
    #[cfg(not(unix))]
    {
        let mut cloned = file.try_clone()?;
        cloned.seek(SeekFrom::Start(offset))?;
        cloned.read_exact(buf)
    }
}

pub(super) fn write_all_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        file.write_all_at(buf, offset)
    }
    #[cfg(not(unix))]
    {
        let mut cloned = file.try_clone()?;
        cloned.seek(SeekFrom::Start(offset))?;
        cloned.write_all(buf)
    }
}

fn entry_cache_bytes(entry: &Entry) -> usize {
    let payload = match &entry.payload {
        openraft::EntryPayload::Normal(cmd) => cmd.len(),
        openraft::EntryPayload::Blank | openraft::EntryPayload::Membership(_) => 64,
    };
    payload.saturating_add(96)
}

#[derive(Serialize, Deserialize)]
pub(super) enum Mutation {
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
    wal: Arc<SharedWal>,
    group_id: u64,
    entries: BTreeMap<u64, Location>,
    recent: BTreeMap<u64, (Entry, usize)>,
    recent_bytes: usize,
    vote: Option<Vote>,
    purged: Option<LogId>,
    poisoned: bool,
    #[cfg(feature = "benchmarks")]
    pub(super) trace_region: Option<crate::support::commit_trace::Region>,
}
pub(super) struct SyncOutcome {
    segment: u64,
    base_offset: u64,
    rel_locations: Vec<(u64, u64)>,
}
type GroupBaselineUpdate = (u64, (Option<Vote>, Option<LogId>));

pub(super) struct PendingFlush {
    wal: Arc<SharedWal>,
    bytes: Vec<u8>,
    baseline_update: Option<GroupBaselineUpdate>,
    rel_locations: Vec<(u64, u64)>,
    #[cfg(feature = "benchmarks")]
    trace: Option<(crate::support::commit_trace::Region, (u64, u64))>,
}

impl PendingFlush {
    #[cfg(feature = "benchmarks")]
    pub(super) fn trace(&self) -> Option<(crate::support::commit_trace::Region, (u64, u64))> {
        self.trace
    }

    pub(super) fn sync(self) -> Result<SyncOutcome, String> {
        let (segment, base_offset) = self.wal.commit_batch(
            self.bytes,
            self.baseline_update,
            #[cfg(feature = "benchmarks")]
            self.trace,
        )?;
        Ok(SyncOutcome {
            segment,
            base_offset,
            rel_locations: self.rel_locations,
        })
    }
}

impl DurableLog {
    pub fn open(path: PathBuf, metadata_exists: bool) -> Result<Self, String> {
        let dir = path.with_extension("raft.d");
        if metadata_exists
            && (!dir.exists()
                || !std::fs::read_dir(&dir)
                    .map_err(|e| e.to_string())?
                    .any(|entry| {
                        entry.is_ok_and(|entry| {
                            entry.path().extension().is_some_and(|ext| ext == "swal")
                        })
                    }))
        {
            return Err("Raft WAL is missing".into());
        }
        let wal = SharedWal::open(dir)?;
        Self::open_shared(wal, 0, metadata_exists)
    }

    pub(super) fn open_shared(
        wal: Arc<SharedWal>,
        group_id: u64,
        metadata_exists: bool,
    ) -> Result<Self, String> {
        let (vote, purged, recovered) = wal.take_recovered(group_id);
        if (!recovered.is_empty() || vote.is_some() || purged.is_some()) && !metadata_exists {
            return Err("Raft log has state but its metadata database is missing".into());
        }
        let mut log = Self {
            wal,
            group_id,
            entries: BTreeMap::new(),
            recent: BTreeMap::new(),
            recent_bytes: 0,
            vote,
            purged,
            poisoned: false,
            #[cfg(feature = "benchmarks")]
            trace_region: None,
        };
        for (segment, offset, bytes, mutation) in recovered {
            log.install(
                mutation,
                Location {
                    segment,
                    offset,
                    bytes,
                    id: LogId::new(CommittedLeaderId::new(0, 0), 0),
                },
            );
        }
        let min_segment = log
            .entries
            .values()
            .map(|location| location.segment)
            .min()
            .or(Some(1));
        log.wal.update_group_min_segment(group_id, min_segment);
        Ok(log)
    }

    fn cache_recent_entry(&mut self, entry: Entry) {
        let weight = entry_cache_bytes(&entry);
        let index = entry.log_id.index;
        if let Some((_, old_weight)) = self.recent.insert(index, (entry, weight)) {
            self.recent_bytes = self.recent_bytes.saturating_sub(old_weight);
        }
        self.recent_bytes = self.recent_bytes.saturating_add(weight);
        while self.recent_bytes > RECENT_CACHE_BYTES && self.recent.len() > 1 {
            if let Some((_, (_, evicted_weight))) = self.recent.pop_first() {
                self.recent_bytes = self.recent_bytes.saturating_sub(evicted_weight);
            } else {
                break;
            }
        }
    }
    fn install(&mut self, mutation: Mutation, mut location: Location) {
        match mutation {
            Mutation::Entry(entry) => {
                location.id = entry.log_id;
                if self.purged.is_none_or(|id| entry.log_id.index > id.index) {
                    self.entries.insert(entry.log_id.index, location);
                    self.cache_recent_entry(entry);
                }
            }
            Mutation::Vote(vote) => self.vote = Some(vote),
            Mutation::Truncate(index) => {
                self.entries.retain(|&i, _| i < index);
                let removed = self.recent.split_off(&index);
                for (_, weight) in removed.into_values() {
                    self.recent_bytes = self.recent_bytes.saturating_sub(weight);
                }
            }
            Mutation::Purge(id) => {
                self.entries.retain(|&i, _| i > id.index);
                while let Some(first) = self.recent.first_key_value().map(|(&k, _)| k) {
                    if first <= id.index {
                        if let Some((_, (_, weight))) = self.recent.pop_first() {
                            self.recent_bytes = self.recent_bytes.saturating_sub(weight);
                        }
                    } else {
                        break;
                    }
                }
                self.purged = Some(id);
            }
        }
    }
    fn append(&mut self, mutations: Vec<Mutation>) -> Result<(), String> {
        let flush = self.prepare_append(mutations)?;
        let outcome = flush.sync()?;
        self.finish_append(outcome);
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
        #[cfg(feature = "benchmarks")]
        let trace = match (self.trace_region, mutations.first(), mutations.last()) {
            (Some(region), Some(Mutation::Entry(first)), Some(Mutation::Entry(last))) => {
                Some((region, (first.log_id.index, last.log_id.index)))
            }
            _ => None,
        };
        let wal = Arc::clone(&self.wal);
        let group_id = self.group_id;
        let mut bytes = Vec::with_capacity(mutations.len() * 256);
        let mut rel_locations = Vec::with_capacity(mutations.len());
        let mut baseline_vote = None;
        let mut baseline_purged = None;
        let mut payload_lens = Vec::with_capacity(mutations.len());
        for mutation in &mutations {
            let rel_offset = bytes.len() as u64;
            let payload_len = encode_shared_frame(&mut bytes, group_id, mutation)?;
            payload_lens.push((rel_offset, payload_len));
            match mutation {
                Mutation::Entry(entry) => {
                    rel_locations.push((entry.log_id.index, rel_offset));
                }
                Mutation::Vote(v) => baseline_vote = Some(*v),
                Mutation::Purge(p) => baseline_purged = Some(*p),
                Mutation::Truncate(_) => {}
            }
        }
        for (mutation, (rel_offset, payload_len)) in mutations.into_iter().zip(payload_lens) {
            self.install(
                mutation,
                Location {
                    segment: 0,
                    offset: rel_offset,
                    bytes: payload_len,
                    id: LogId::new(CommittedLeaderId::new(0, 0), 0),
                },
            );
        }
        let baseline_update = if baseline_vote.is_some() || baseline_purged.is_some() {
            Some((group_id, (baseline_vote, baseline_purged)))
        } else {
            None
        };
        Ok(PendingFlush {
            wal,
            bytes,
            baseline_update,
            rel_locations,
            #[cfg(feature = "benchmarks")]
            trace,
        })
    }

    pub(super) fn finish_append(&mut self, outcome: SyncOutcome) {
        let SyncOutcome {
            segment,
            base_offset,
            rel_locations,
        } = outcome;
        for (index, rel_offset) in rel_locations {
            if let Some(loc) = self.entries.get_mut(&index) {
                if loc.segment == 0 {
                    loc.segment = segment;
                    loc.offset = base_offset + rel_offset;
                }
            }
        }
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
        if let Some((entry, _)) = self.recent.get(&location.id.index) {
            if entry.log_id == location.id {
                return Ok(entry.clone());
            }
        }
        let bytes = self
            .wal
            .read_payload(location.segment, location.offset, location.bytes)?;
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
        let min_seg = self
            .entries
            .values()
            .filter(|l| l.segment != 0)
            .map(|l| l.segment)
            .min();
        self.poisoned = true;
        self.wal.update_group_min_segment(self.group_id, min_seg);
        self.wal.reclaim()?;
        self.poisoned = false;
        Ok(())
    }
}
pub(super) fn is_all_zero(file: &File, mut offset: u64, end: u64) -> Result<bool, String> {
    let mut buf = [0u8; 64 * 1024];
    while offset < end {
        let take = ((end - offset) as usize).min(buf.len());
        read_exact_at(file, &mut buf[..take], offset).map_err(|e| e.to_string())?;
        if buf[..take].iter().any(|&b| b != 0) {
            return Ok(false);
        }
        offset += take as u64;
    }
    Ok(true)
}
pub(super) fn sync_parent(path: &Path) -> Result<(), String> {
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
