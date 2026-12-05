//! The Raft log is its own durable append stream; the offset index is rebuildable.
//! A hash detects an incomplete, unsynchronized tail after a process/power crash.
//! It is checked during recovery, not repeatedly on normal log reads.
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

mod segments;
use super::shared_wal::{encode_shared_frame, SharedWal};
use segments::{Segments, SEGMENT_BYTES, SEGMENT_HEADER};
const FRAME_MAGIC: &[u8; 8] = b"GRRAFT03";
const HEADER_BYTES: usize = 32;
pub(super) const MAX_FRAME: u64 = crate::model::protocol::MAX_RECORD_BYTES as u64 + 1024 * 1024;
const RECENT_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_RETAINED_WRITE_BUF: usize = 4 * 1024 * 1024;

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

fn frame_checksum(data: &[u8]) -> [u8; 16] {
    crate::model::objects::checksum(data)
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
enum LogBackend {
    Local(Segments),
    Shared { wal: Arc<SharedWal>, group_id: u64 },
}
#[derive(Debug)]
pub(super) struct DurableLog {
    backend: LogBackend,
    entries: BTreeMap<u64, Location>,
    recent: BTreeMap<u64, (Entry, usize)>,
    recent_bytes: usize,
    write_buf: Vec<u8>,
    vote: Option<Vote>,
    purged: Option<LogId>,
    poisoned: bool,
    #[cfg(feature = "benchmarks")]
    pub(super) trace_region: Option<crate::support::commit_trace::Region>,
}
pub(super) enum SyncOutcome {
    Local,
    Shared {
        segment: u64,
        base_offset: u64,
        rel_locations: Vec<(u64, u64)>,
    },
}
type GroupBaselineUpdate = (u64, (Option<Vote>, Option<LogId>));

pub(super) enum PendingFlush {
    Local {
        file: Arc<File>,
        sync_data_only: bool,
        #[cfg(feature = "benchmarks")]
        trace: Option<(crate::support::commit_trace::Region, (u64, u64))>,
    },
    Shared {
        wal: Arc<SharedWal>,
        bytes: Vec<u8>,
        baseline_update: Option<GroupBaselineUpdate>,
        rel_locations: Vec<(u64, u64)>,
        #[cfg(feature = "benchmarks")]
        trace: Option<(crate::support::commit_trace::Region, (u64, u64))>,
    },
}

impl PendingFlush {
    #[cfg(feature = "benchmarks")]
    pub(super) fn trace(&self) -> Option<(crate::support::commit_trace::Region, (u64, u64))> {
        match self {
            Self::Local { trace, .. } | Self::Shared { trace, .. } => *trace,
        }
    }

    pub(super) fn sync(self) -> Result<SyncOutcome, String> {
        match self {
            Self::Local {
                file,
                sync_data_only,
                #[cfg(feature = "benchmarks")]
                trace,
            } => {
                crate::support::failpoint::crash("raft-log-before-sync");
                {
                    let _timer = crate::support::timing::Timer::start(
                        crate::support::timing::Phase::PayloadSync,
                    );
                    #[cfg(feature = "benchmarks")]
                    let trace_start = trace.and_then(|_| crate::support::commit_trace::now());
                    let result = if sync_data_only {
                        file.sync_data()
                    } else {
                        file.sync_all()
                    };
                    result.map_err(|e| format!("sync Raft append log: {e}"))?;
                    #[cfg(feature = "benchmarks")]
                    if let (Some((region, indexes)), Some(start)) = (trace, trace_start) {
                        use crate::support::commit_trace::{self, Phase};
                        let end = commit_trace::now().unwrap_or(start);
                        commit_trace::record(region, Phase::Sync, indexes, start, end);
                    }
                }
                crate::support::failpoint::crash("raft-log-after-sync");
                Ok(SyncOutcome::Local)
            }
            Self::Shared {
                wal,
                bytes,
                baseline_update,
                rel_locations,
                #[cfg(feature = "benchmarks")]
                trace,
            } => {
                let (segment, base_offset) = wal.commit_batch(
                    bytes,
                    baseline_update,
                    #[cfg(feature = "benchmarks")]
                    trace,
                )?;
                Ok(SyncOutcome::Shared {
                    segment,
                    base_offset,
                    rel_locations,
                })
            }
        }
    }
}

impl DurableLog {
    pub fn open(path: PathBuf, metadata_exists: bool) -> Result<Self, String> {
        let segments = Segments::open(path, metadata_exists)?;
        Self::open_from_segments(segments, metadata_exists)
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
            backend: LogBackend::Shared { wal, group_id },
            entries: BTreeMap::new(),
            recent: BTreeMap::new(),
            recent_bytes: 0,
            write_buf: Vec::with_capacity(64 * 1024),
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
        Ok(log)
    }

    #[cfg(test)]
    fn segments(&self) -> &Segments {
        match &self.backend {
            LogBackend::Local(segments) => segments,
            LogBackend::Shared { .. } => panic!("shared WAL has no local segments"),
        }
    }

    #[cfg(test)]
    pub(super) fn open_with_preallocate(
        path: PathBuf,
        metadata_exists: bool,
        preallocate: bool,
    ) -> Result<Self, String> {
        let segments = Segments::open_with_options(path, metadata_exists, preallocate)?;
        Self::open_from_segments(segments, metadata_exists)
    }

    fn open_from_segments(mut segments: Segments, metadata_exists: bool) -> Result<Self, String> {
        let (vote, purged) = segments.baseline();
        let active = segments.active();
        let ids = segments.ids();
        let preallocated = segments.is_preallocated();
        let mut recovered = Vec::new();
        for id in ids {
            let file = Arc::clone(segments.file(id));
            let length = file.metadata().map_err(|e| e.to_string())?.len();
            let mut offset = SEGMENT_HEADER;
            while offset < length {
                let Some((bytes, mutation)) = Self::recover_frame(&file, offset, length)? else {
                    break;
                };
                if !metadata_exists {
                    return Err("Raft log has state but its metadata database is missing".into());
                }
                recovered.push((id, offset, bytes, mutation));
                offset += HEADER_BYTES as u64 + bytes;
            }
            if offset != length {
                if id != active {
                    return Err("corrupt sealed Raft segment".into());
                }
                if preallocated && is_all_zero(&file, offset, length)? {
                    segments.set_active_bounds(offset, length);
                } else {
                    file.set_len(offset)
                        .and_then(|_| file.sync_all())
                        .map_err(|e| e.to_string())?;
                    segments.set_active_bounds(offset, offset);
                }
            } else if id == active {
                segments.set_active_bounds(offset, length);
            }
        }
        let mut log = Self {
            backend: LogBackend::Local(segments),
            entries: BTreeMap::new(),
            recent: BTreeMap::new(),
            recent_bytes: 0,
            write_buf: Vec::with_capacity(64 * 1024),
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
        Ok(log)
    }

    fn recover_frame(
        file: &File,
        offset: u64,
        end: u64,
    ) -> Result<Option<(u64, Mutation)>, String> {
        if end - offset < HEADER_BYTES as u64 {
            return Ok(None);
        }
        let mut header = [0; HEADER_BYTES];
        read_exact_at(file, &mut header, offset).map_err(|e| e.to_string())?;
        let size = u64::from_le_bytes(header[8..16].try_into().unwrap());
        if &header[..8] != FRAME_MAGIC
            || size > MAX_FRAME
            || size > end - offset - HEADER_BYTES as u64
        {
            return Ok(None);
        }
        let mut data = vec![0; size as usize];
        read_exact_at(file, &mut data, offset + HEADER_BYTES as u64).map_err(|e| e.to_string())?;
        if frame_checksum(&data) != header[16..32] {
            let after = offset + HEADER_BYTES as u64 + size;
            if after < end && !is_all_zero(file, after, end)? {
                return Err("corrupt Raft frame before the append tail".into());
            }
            return Ok(None);
        }
        let mutation =
            bincode::deserialize(&data).map_err(|e| format!("invalid durable Raft record: {e}"))?;
        Ok(Some((size, mutation)))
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
    #[cfg(test)]
    fn write_frame(file: &mut File, mutation: &Mutation) -> Result<(u64, u64), String> {
        let mut buf = Vec::new();
        let payload_len = Self::encode_frame_into(&mut buf, mutation)?;
        let offset = file.stream_position().map_err(|e| e.to_string())?;
        file.write_all(&buf).map_err(|e| e.to_string())?;
        Ok((offset, payload_len))
    }
    fn encode_frame_into(buf: &mut Vec<u8>, mutation: &Mutation) -> Result<u64, String> {
        let header_start = buf.len();
        buf.extend_from_slice(&[0u8; HEADER_BYTES]);
        let payload_start = buf.len();
        bincode::serialize_into(&mut *buf, mutation).map_err(|e| e.to_string())?;
        let payload_len = buf.len() - payload_start;
        if payload_len as u64 > MAX_FRAME {
            buf.truncate(header_start);
            return Err("Raft log entry exceeds frame limit".into());
        }
        let checksum = frame_checksum(&buf[payload_start..]);
        buf[header_start..header_start + 8].copy_from_slice(FRAME_MAGIC);
        buf[header_start + 8..header_start + 16]
            .copy_from_slice(&(payload_len as u64).to_le_bytes());
        buf[header_start + 16..header_start + 32].copy_from_slice(&checksum);
        Ok(payload_len as u64)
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

    fn flush_write_buf(&mut self, start_offset: u64) -> Result<(), String> {
        if self.write_buf.is_empty() {
            return Ok(());
        }
        let LogBackend::Local(segments) = &mut self.backend else {
            unreachable!("flush_write_buf is only used for local segments");
        };
        let active = segments.active();
        let file = segments.file(active);
        write_all_at(file, &self.write_buf, start_offset).map_err(|e| e.to_string())?;
        segments.advance_active_offset(self.write_buf.len() as u64);
        segments.preallocate_if_needed()?;
        self.write_buf.clear();
        if self.write_buf.capacity() > MAX_RETAINED_WRITE_BUF {
            self.write_buf.shrink_to(64 * 1024);
        }
        Ok(())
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
        match &self.backend {
            LogBackend::Shared { wal, group_id } => {
                let wal = Arc::clone(wal);
                let group_id = *group_id;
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
                for (mutation, (rel_offset, payload_len)) in mutations.into_iter().zip(payload_lens)
                {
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
                Ok(PendingFlush::Shared {
                    wal,
                    bytes,
                    baseline_update,
                    rel_locations,
                    #[cfg(feature = "benchmarks")]
                    trace,
                })
            }
            LogBackend::Local(_) => {
                self.write_buf.clear();
                let mut locations = Vec::with_capacity(mutations.len());
                let mut batch_start = match &self.backend {
                    LogBackend::Local(segments) => segments.active_offset(),
                    LogBackend::Shared { .. } => unreachable!(),
                };
                for mutation in &mutations {
                    let pending_end = batch_start + self.write_buf.len() as u64;
                    if pending_end >= SEGMENT_BYTES {
                        self.flush_write_buf(batch_start)?;
                        if let LogBackend::Local(segments) = &mut self.backend {
                            segments.rotate(self.vote, self.purged)?;
                            batch_start = segments.active_offset();
                        }
                    }
                    let id = match &self.backend {
                        LogBackend::Local(segments) => segments.active(),
                        LogBackend::Shared { .. } => unreachable!(),
                    };
                    let offset = batch_start + self.write_buf.len() as u64;
                    let bytes = Self::encode_frame_into(&mut self.write_buf, mutation)?;
                    locations.push((id, offset, bytes));
                }
                self.flush_write_buf(batch_start)?;
                let (file, sync_data_only) = match &self.backend {
                    LogBackend::Local(segments) => {
                        let active = segments.active();
                        (
                            Arc::clone(segments.file(active)),
                            segments.active_offset() <= segments.active_allocated(),
                        )
                    }
                    LogBackend::Shared { .. } => unreachable!(),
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

                Ok(PendingFlush::Local {
                    file,
                    sync_data_only,
                    #[cfg(feature = "benchmarks")]
                    trace,
                })
            }
        }
    }

    pub(super) fn finish_append(&mut self, outcome: SyncOutcome) {
        if let SyncOutcome::Shared {
            segment,
            base_offset,
            rel_locations,
        } = outcome
        {
            for (index, rel_offset) in rel_locations {
                if let Some(loc) = self.entries.get_mut(&index) {
                    if loc.segment == 0 {
                        loc.segment = segment;
                        loc.offset = base_offset + rel_offset;
                    }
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
        let bytes = match &self.backend {
            LogBackend::Local(segments) => {
                let file = segments.file(location.segment);
                let mut bytes = vec![0; location.bytes as usize];
                read_exact_at(file, &mut bytes, location.offset + HEADER_BYTES as u64)
                    .map_err(|e| e.to_string())?;
                bytes
            }
            LogBackend::Shared { wal, .. } => {
                wal.read_payload(location.segment, location.offset, location.bytes)?
            }
        };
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
        match &mut self.backend {
            LogBackend::Local(segments) => {
                let first = min_seg.unwrap_or(segments.active());
                segments.reclaim(first, self.vote, self.purged)?;
            }
            LogBackend::Shared { wal, group_id } => {
                wal.update_group_min_segment(*group_id, min_seg);
                wal.reclaim()?;
            }
        }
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
