//! Node-wide shared group-commit Raft WAL across all hosted Regions.
//!
//! Instead of N Regions independently hammering the same NVMe with N uncoordinated
//! `fdatasync` calls per wave, all Regions serialize their frames in parallel and
//! coalesce onto one contiguous `pwrite` + one `fdatasync` using a leader-follower
//! group-commit queue.
use super::durable::{is_all_zero, read_exact_at, sync_parent, write_all_at, Mutation, MAX_FRAME};
use super::{LogId, Vote};
use crate::support::path_safety::reject_symlink_components;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock};

const SHARED_WAL_MAGIC: &[u8; 8] = b"GRSWAL01";
const SHARED_FRAME_MAGIC: &[u8; 8] = b"GRSWF001";
pub(super) const SHARED_FRAME_HEADER: usize = 40;
const SHARED_SEGMENT_HEADER: u64 = 8;
#[cfg(not(test))]
const SHARED_SEGMENT_BYTES: u64 = 128 * 1024 * 1024;
#[cfg(test)]
const SHARED_SEGMENT_BYTES: u64 = 128 * 1024;
const LAZY_PREALLOCATE_THRESHOLD: u64 = 64 * 1024;
const BASELINE_GROUP_ID: u64 = u64::MAX;
const MAX_WAVE_BYTES: usize = 16 * 1024 * 1024;
const MAX_RETAINED_FLUSH_BUF: usize = 4 * 1024 * 1024;

type RecoveredEntry = (u64, u64, u64, Mutation);
type GroupBaseline = (Option<Vote>, Option<LogId>);

pub(super) fn shared_frame_checksum(group_id: u64, payload: &[u8]) -> [u8; 16] {
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    hasher.update(&group_id.to_le_bytes());
    hasher.update(payload);
    hasher.digest128().to_le_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keeper::log::{CommittedLeaderId, Entry};
    use openraft::vote::RaftLeaderId;
    use openraft::EntryPayload;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn pending_limits_reject_and_recover_after_flush() {
        let mut bytes = Vec::new();
        let entry = Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), 1),
            payload: EntryPayload::Normal(vec![1; 16].into()),
        };
        encode_shared_frame(&mut bytes, 41, &Mutation::Entry(entry)).unwrap();
        // Isolate each bound. A single oversized entry can lead an empty queue.
        for (count, budget) in [
            (1, usize::MAX),
            (2, 2 * bytes.len() - 1),
            (2, bytes.len() - 1),
        ] {
            let dir = std::env::temp_dir()
                .join(format!("granatum-wal-limit-{}-{count}", std::process::id()));
            let wal = SharedWal::open_with_limits(dir.clone(), count, budget).unwrap();
            let first = Arc::new(Waiter {
                bytes: bytes.clone(),
                baseline_update: None,
                #[cfg(feature = "benchmarks")]
                trace: None,
                result: Mutex::default(),
                ready: Condvar::new(),
            });
            // Pause the elected leader before it takes its first wave.
            assert!(wal.enqueue(&first).unwrap());
            let commit = || {
                wal.commit_batch(
                    bytes.clone(),
                    None,
                    #[cfg(feature = "benchmarks")]
                    None,
                )
            };
            assert_eq!(
                wal.enqueue(&first).unwrap_err(),
                "shared Raft WAL pending queue limit exceeded"
            );
            wal.run_leader_loop();
            assert!(first.result.lock().unwrap().as_ref().unwrap().is_ok());
            assert_eq!(wal.queue.lock().unwrap().pending_bytes, 0);
            assert!(commit().is_ok());
            drop(wal);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn unopened_recovered_group_blocks_reclamation() {
        use crate::keeper::log::durable::DurableLog;
        let dir = std::env::temp_dir().join(format!("granatum-wal-groups-{}", std::process::id()));
        let wal = SharedWal::open_with_options(dir.clone(), false).unwrap();
        let mut first = DurableLog::open_shared(Arc::clone(&wal), 1, false).unwrap();
        let mut second = DurableLog::open_shared(Arc::clone(&wal), 2, false).unwrap();
        let make_entry = |index| Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(vec![index as u8; 64 * 1024].into()),
        };
        second.append_entries(&[make_entry(1)]).unwrap();
        for i in 1..=5 {
            first.append_entries(&[make_entry(i)]).unwrap();
        }
        drop(first);
        drop(second);
        drop(wal);
        let wal = SharedWal::open_with_options(dir.clone(), false).unwrap();
        let mut first = DurableLog::open_shared(Arc::clone(&wal), 1, true).unwrap();
        first.purge(make_entry(5).log_id).unwrap();
        drop(first);
        drop(wal);
        let wal = SharedWal::open_with_options(dir.clone(), false).unwrap();
        let mut second = DurableLog::open_shared(Arc::clone(&wal), 2, true).unwrap();
        assert_eq!(second.read(..).unwrap(), vec![make_entry(1)]);
        drop(second);
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn preallocated_torn_tail_is_discarded_before_reappend() {
        let dir = std::env::temp_dir().join(format!("granatum-wal-torn-{}", std::process::id()));
        let wal = SharedWal::open_with_options(dir.clone(), true).unwrap();
        let first = Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), 1),
            payload: EntryPayload::Normal(vec![1; 64 * 1024].into()),
        };
        let mut frame = Vec::new();
        encode_shared_frame(&mut frame, 0, &Mutation::Entry(first.clone())).unwrap();
        wal.commit_batch(
            frame,
            None,
            #[cfg(feature = "benchmarks")]
            None,
        )
        .unwrap();
        let end = wal.io.lock().unwrap().active_offset;
        let file = Arc::clone(wal.files.read().unwrap().get(&1).unwrap());
        assert_eq!(file.metadata().unwrap().len(), SHARED_SEGMENT_BYTES);
        let mut torn = Vec::new();
        encode_shared_frame(&mut torn, 0, &Mutation::Entry(first)).unwrap();
        *torn.last_mut().unwrap() ^= 1;
        write_all_at(&file, &torn, end).unwrap();
        drop(file);
        drop(wal);
        let wal = SharedWal::open_with_options(dir.clone(), true).unwrap();
        assert_eq!(wal.take_recovered(0).2.len(), 1);
        assert_eq!(wal.io.lock().unwrap().active_offset, end);
        assert_eq!(std::fs::metadata(segment_path(&dir, 1)).unwrap().len(), end);
        drop(wal);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn shared_wal_lazy_preallocation_and_recovery() {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        for enabled in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "granatum-shared-wal-lazy-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let wal = SharedWal::open_with_options(dir.clone(), enabled).unwrap();
            let path = segment_path(&dir, 1);
            let make_entry = |index, size| Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
                payload: EntryPayload::Normal(vec![index as u8; size].into()),
            };
            let write_entry = |wal: &SharedWal, entry: Entry| {
                let mut bytes = Vec::new();
                encode_shared_frame(&mut bytes, 41, &Mutation::Entry(entry)).unwrap();
                wal.commit_batch(
                    bytes,
                    None,
                    #[cfg(feature = "benchmarks")]
                    None,
                )
                .unwrap();
            };
            let first = make_entry(1, 16);
            write_entry(&wal, first.clone());
            assert!(std::fs::metadata(&path).unwrap().len() < LAZY_PREALLOCATE_THRESHOLD);
            drop(wal);
            let wal = SharedWal::open_with_options(dir.clone(), enabled).unwrap();
            let (_, _, recovered) = wal.take_recovered(41);
            assert!(
                matches!(&recovered[..], [(_, _, _, Mutation::Entry(entry))] if *entry == first)
            );
            let second = make_entry(2, LAZY_PREALLOCATE_THRESHOLD as usize);
            write_entry(&wal, second.clone());
            let len = std::fs::metadata(&path).unwrap().len();
            assert_eq!(len == SHARED_SEGMENT_BYTES, enabled);
            drop(wal);
            let wal = SharedWal::open_with_options(dir.clone(), enabled).unwrap();
            let (_, _, recovered) = wal.take_recovered(41);
            assert!(
                matches!(&recovered[..], [(_, _, _, Mutation::Entry(a)), (_, _, _, Mutation::Entry(b))] if *a == first && *b == second)
            );
            drop(wal);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }
}

pub(super) fn encode_shared_frame(
    buf: &mut Vec<u8>,
    group_id: u64,
    mutation: &Mutation,
) -> Result<u64, String> {
    let header_start = buf.len();
    buf.extend_from_slice(&[0u8; SHARED_FRAME_HEADER]);
    let payload_start = buf.len();
    bincode::serialize_into(&mut *buf, mutation).map_err(|e| e.to_string())?;
    let payload_len = buf.len() - payload_start;
    if payload_len as u64 > MAX_FRAME {
        buf.truncate(header_start);
        return Err("Raft log entry exceeds frame limit".into());
    }
    let checksum = shared_frame_checksum(group_id, &buf[payload_start..]);
    buf[header_start..header_start + 8].copy_from_slice(SHARED_FRAME_MAGIC);
    buf[header_start + 8..header_start + 16].copy_from_slice(&group_id.to_le_bytes());
    buf[header_start + 16..header_start + 24].copy_from_slice(&(payload_len as u64).to_le_bytes());
    buf[header_start + 24..header_start + 40].copy_from_slice(&checksum);
    Ok(payload_len as u64)
}

fn encode_baseline_frame(
    buf: &mut Vec<u8>,
    baselines: &HashMap<u64, GroupBaseline>,
) -> Result<(), String> {
    let entries: Vec<(u64, Option<Vote>, Option<LogId>)> = baselines
        .iter()
        .map(|(&gid, &(vote, purged))| (gid, vote, purged))
        .collect();
    let header_start = buf.len();
    buf.extend_from_slice(&[0u8; SHARED_FRAME_HEADER]);
    let payload_start = buf.len();
    bincode::serialize_into(&mut *buf, &entries).map_err(|e| e.to_string())?;
    let payload_len = buf.len() - payload_start;
    let checksum = shared_frame_checksum(BASELINE_GROUP_ID, &buf[payload_start..]);
    buf[header_start..header_start + 8].copy_from_slice(SHARED_FRAME_MAGIC);
    buf[header_start + 8..header_start + 16].copy_from_slice(&BASELINE_GROUP_ID.to_le_bytes());
    buf[header_start + 16..header_start + 24].copy_from_slice(&(payload_len as u64).to_le_bytes());
    buf[header_start + 24..header_start + 40].copy_from_slice(&checksum);
    Ok(())
}

fn preallocate_enabled() -> bool {
    match std::env::var("GRANATUM_RAFT_PREALLOCATE_SEGMENTS").as_deref() {
        Ok("0") | Ok("false") => false,
        Ok("1") | Ok("true") => true,
        _ => cfg!(not(test)),
    }
}

fn preallocate_file(file: &File, target_len: u64) -> Result<u64, String> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let rc = unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, target_len as libc::off_t) };
        if rc == 0 {
            return Ok(target_len);
        }
    }
    file.set_len(target_len)
        .map_err(|e| format!("preallocate shared Raft WAL segment: {e}"))?;
    Ok(target_len)
}

fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.swal"))
}

fn create_segment(
    dir: &Path,
    id: u64,
    preallocate: bool,
    baselines: &HashMap<u64, GroupBaseline>,
) -> Result<(Arc<File>, u64, u64), String> {
    let path = segment_path(dir, id);
    reject_symlink_components(&path, "shared Raft WAL segment", true)?;
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|e| format!("create shared Raft WAL segment: {e}"))?;
    let mut header = Vec::with_capacity(256);
    header.extend_from_slice(SHARED_WAL_MAGIC);
    if !baselines.is_empty() {
        encode_baseline_frame(&mut header, baselines)?;
    }
    file.write_all(&header)
        .map_err(|e| format!("write shared Raft WAL header: {e}"))?;
    let allocated = if preallocate && id > 1 {
        preallocate_file(&file, SHARED_SEGMENT_BYTES)?
    } else {
        header.len() as u64
    };
    file.sync_all()
        .map_err(|e| format!("sync shared Raft WAL segment: {e}"))?;
    sync_parent(&path)?;
    Ok((Arc::new(file), header.len() as u64, allocated))
}

struct Waiter {
    bytes: Vec<u8>,
    baseline_update: Option<(u64, GroupBaseline)>,
    #[cfg(feature = "benchmarks")]
    trace: Option<(crate::support::commit_trace::Region, (u64, u64))>,
    result: Mutex<Option<Result<(u64, u64), String>>>,
    ready: Condvar,
}

#[derive(Default)]
struct QueueState {
    pending: VecDeque<Arc<Waiter>>,
    pending_bytes: usize,
    flushing: bool,
}

struct WalIo {
    active: u64,
    active_offset: u64,
    active_allocated: u64,
    flush_buf: Vec<u8>,
}

pub(crate) struct SharedWal {
    dir: PathBuf,
    owner: File,
    preallocate: bool,
    queue: Mutex<QueueState>,
    max_pending_waiters: usize,
    max_pending_bytes: usize,
    io: Mutex<WalIo>,
    files: RwLock<BTreeMap<u64, Arc<File>>>,
    recovered: Mutex<HashMap<u64, Vec<RecoveredEntry>>>,
    group_baselines: Mutex<HashMap<u64, GroupBaseline>>,
    group_min_segment: Mutex<HashMap<u64, Option<u64>>>,
}

impl Drop for SharedWal {
    fn drop(&mut self) {
        let _ = self.owner.unlock();
    }
}

impl std::fmt::Debug for SharedWal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedWal")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

impl SharedWal {
    pub(crate) fn open(dir: PathBuf) -> Result<Arc<Self>, String> {
        Self::open_with_options(dir, preallocate_enabled())
    }

    pub(crate) fn open_with_options(dir: PathBuf, preallocate: bool) -> Result<Arc<Self>, String> {
        reject_symlink_components(&dir, "shared Raft WAL directory", true)?;
        let created = !dir.exists();
        std::fs::create_dir_all(&dir).map_err(|e| format!("create shared Raft WAL dir: {e}"))?;
        if created {
            sync_parent(&dir)?;
        }
        reject_symlink_components(&dir, "shared Raft WAL directory", false)?;

        let lock_path = dir.join("owner.lock");
        reject_symlink_components(&lock_path, "shared Raft WAL lock", true)?;
        let owner = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(|e| format!("open shared Raft WAL lock: {e}"))?;
        owner
            .try_lock()
            .map_err(|e| format!("lock shared Raft WAL: {e}"))?;

        let mut ids = Vec::new();
        for entry in std::fs::read_dir(&dir).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| "invalid shared Raft WAL filename")?;
            let Some(stem) = name.strip_suffix(".swal") else {
                if name.ends_with(".segment") {
                    return Err("legacy Raft WAL segments are not supported".into());
                }
                continue;
            };
            let id = stem
                .parse::<u64>()
                .map_err(|_| "invalid shared Raft WAL segment id")?;
            ids.push(id);
        }
        ids.sort_unstable();
        if ids
            .windows(2)
            .any(|pair| pair[0].checked_add(1) != Some(pair[1]))
        {
            return Err("invalid shared Raft WAL segment sequence".into());
        }

        let mut files = BTreeMap::new();
        let mut recovered: HashMap<u64, Vec<RecoveredEntry>> = HashMap::new();
        let mut baselines: HashMap<u64, GroupBaseline> = HashMap::new();

        let (active, active_offset, active_allocated) = if ids.is_empty() {
            let (file, offset, allocated) = create_segment(&dir, 1, preallocate, &baselines)?;
            files.insert(1, file);
            (1, offset, allocated)
        } else {
            let last_id = *ids.last().unwrap();
            let mut active_offset = SHARED_SEGMENT_HEADER;
            let mut active_allocated = SHARED_SEGMENT_HEADER;
            for &id in &ids {
                let path = segment_path(&dir, id);
                reject_symlink_components(&path, "shared Raft WAL segment", false)?;
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)
                    .map_err(|e| format!("open shared Raft WAL segment: {e}"))?;
                let length = file.metadata().map_err(|e| e.to_string())?.len();
                if length < SHARED_SEGMENT_HEADER {
                    return Err("truncated shared Raft WAL segment header".into());
                }
                let mut magic = [0u8; 8];
                read_exact_at(&file, &mut magic, 0).map_err(|e| e.to_string())?;
                if &magic != SHARED_WAL_MAGIC {
                    return Err("unsupported shared Raft WAL segment magic".into());
                }
                let mut offset = SHARED_SEGMENT_HEADER;
                while offset < length {
                    let Some((group_id, payload_len, payload)) =
                        Self::recover_frame(&file, offset, length)?
                    else {
                        break;
                    };
                    if group_id == BASELINE_GROUP_ID {
                        let entries: Vec<(u64, Option<Vote>, Option<LogId>)> =
                            bincode::deserialize(&payload).map_err(|e| {
                                format!("invalid shared Raft WAL baseline record: {e}")
                            })?;
                        for (gid, vote, purged) in entries {
                            let slot = baselines.entry(gid).or_insert((None, None));
                            if vote.is_some() {
                                slot.0 = vote;
                            }
                            if purged.is_some() {
                                slot.1 = purged;
                            }
                        }
                    } else {
                        let mutation: Mutation = bincode::deserialize(&payload)
                            .map_err(|e| format!("invalid durable shared Raft WAL record: {e}"))?;
                        match &mutation {
                            Mutation::Vote(v) => {
                                baselines.entry(group_id).or_insert((None, None)).0 = Some(*v);
                            }
                            Mutation::Purge(p) => {
                                baselines.entry(group_id).or_insert((None, None)).1 = Some(*p);
                            }
                            _ => {}
                        }
                        recovered.entry(group_id).or_default().push((
                            id,
                            offset,
                            payload_len,
                            mutation,
                        ));
                    }
                    offset += SHARED_FRAME_HEADER as u64 + payload_len;
                }
                if offset != length {
                    if id != last_id {
                        return Err("corrupt sealed shared Raft WAL segment".into());
                    }
                    if preallocate && is_all_zero(&file, offset, length)? {
                        active_offset = offset;
                        active_allocated = length;
                    } else {
                        file.set_len(offset)
                            .and_then(|_| file.sync_all())
                            .map_err(|e| e.to_string())?;
                        active_offset = offset;
                        active_allocated = offset;
                    }
                } else if id == last_id {
                    active_offset = offset;
                    active_allocated = length;
                }
                files.insert(id, Arc::new(file));
            }
            (last_id, active_offset, active_allocated)
        };

        let group_min_segment = recovered
            .iter()
            .map(|(&group, records)| (group, records.first().map(|record| record.0)))
            .collect();
        Ok(Arc::new(Self {
            dir,
            owner,
            preallocate,
            max_pending_waiters: crate::keeper::queue_limit(
                "GRANATUM_SHARED_WAL_MAX_PENDING_WAITERS",
                4096,
            ),
            max_pending_bytes: crate::keeper::queue_limit(
                "GRANATUM_SHARED_WAL_MAX_PENDING_BYTES",
                128 * 1024 * 1024,
            ),
            queue: Mutex::default(),
            io: Mutex::new(WalIo {
                active,
                active_offset,
                active_allocated,
                flush_buf: Vec::with_capacity(256 * 1024),
            }),
            files: RwLock::new(files),
            recovered: Mutex::new(recovered),
            group_baselines: Mutex::new(baselines),
            group_min_segment: Mutex::new(group_min_segment),
        }))
    }

    #[cfg(test)]
    fn open_with_limits(
        dir: PathBuf,
        max_pending_waiters: usize,
        max_pending_bytes: usize,
    ) -> Result<Arc<Self>, String> {
        let mut wal = Self::open_with_options(dir, false)?;
        let inner = Arc::get_mut(&mut wal).expect("new WAL has a single owner");
        inner.max_pending_waiters = max_pending_waiters;
        inner.max_pending_bytes = max_pending_bytes;
        Ok(wal)
    }

    fn recover_frame(
        file: &File,
        offset: u64,
        end: u64,
    ) -> Result<Option<(u64, u64, Vec<u8>)>, String> {
        if end - offset < SHARED_FRAME_HEADER as u64 {
            return Ok(None);
        }
        let mut header = [0u8; SHARED_FRAME_HEADER];
        read_exact_at(file, &mut header, offset).map_err(|e| e.to_string())?;
        let group_id = u64::from_le_bytes(header[8..16].try_into().unwrap());
        let size = u64::from_le_bytes(header[16..24].try_into().unwrap());
        if &header[..8] != SHARED_FRAME_MAGIC
            || size > MAX_FRAME
            || size > end - offset - SHARED_FRAME_HEADER as u64
        {
            return Ok(None);
        }
        let mut data = vec![0u8; size as usize];
        read_exact_at(file, &mut data, offset + SHARED_FRAME_HEADER as u64)
            .map_err(|e| e.to_string())?;
        if shared_frame_checksum(group_id, &data) != header[24..40] {
            let after = offset + SHARED_FRAME_HEADER as u64 + size;
            if after < end && !is_all_zero(file, after, end)? {
                return Err("corrupt shared Raft WAL frame before append tail".into());
            }
            return Ok(None);
        }
        Ok(Some((group_id, size, data)))
    }

    pub(super) fn take_recovered(
        &self,
        group_id: u64,
    ) -> (Option<Vote>, Option<LogId>, Vec<RecoveredEntry>) {
        let entries = self
            .recovered
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&group_id)
            .unwrap_or_default();
        let (vote, purged) = self
            .group_baselines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&group_id)
            .copied()
            .unwrap_or((None, None));
        let min_seg = entries.iter().map(|(seg, _, _, _)| *seg).min();
        self.group_min_segment
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(group_id, min_seg);
        (vote, purged, entries)
    }

    pub(super) fn read_payload(
        &self,
        segment: u64,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>, String> {
        let file = {
            let files = self.files.read().unwrap_or_else(|e| e.into_inner());
            files
                .get(&segment)
                .cloned()
                .ok_or_else(|| format!("missing shared Raft WAL segment {segment}"))?
        };
        let mut bytes = vec![0u8; len as usize];
        read_exact_at(&file, &mut bytes, offset + SHARED_FRAME_HEADER as u64)
            .map_err(|e| e.to_string())?;
        Ok(bytes)
    }

    pub(super) fn commit_batch(
        &self,
        bytes: Vec<u8>,
        baseline_update: Option<(u64, GroupBaseline)>,
        #[cfg(feature = "benchmarks")] trace: Option<(
            crate::support::commit_trace::Region,
            (u64, u64),
        )>,
    ) -> Result<(u64, u64), String> {
        let waiter = Arc::new(Waiter {
            bytes,
            baseline_update,
            #[cfg(feature = "benchmarks")]
            trace,
            result: Mutex::new(None),
            ready: Condvar::new(),
        });
        if self.enqueue(&waiter)? {
            self.run_leader_loop();
        }
        let mut guard = waiter.result.lock().unwrap_or_else(|e| e.into_inner());
        while guard.is_none() {
            guard = waiter.ready.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
        guard.take().unwrap()
    }

    fn enqueue(&self, waiter: &Arc<Waiter>) -> Result<bool, String> {
        let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        let entry_bytes = waiter.bytes.len();
        if q.pending.len() >= self.max_pending_waiters
            || (!q.pending.is_empty()
                && q.pending_bytes.saturating_add(entry_bytes) > self.max_pending_bytes)
        {
            return Err("shared Raft WAL pending queue limit exceeded".into());
        }
        q.pending_bytes += entry_bytes;
        q.pending.push_back(Arc::clone(waiter));
        Ok(!std::mem::replace(&mut q.flushing, true))
    }

    fn run_leader_loop(&self) {
        loop {
            let wave = {
                let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
                if q.pending.is_empty() {
                    q.flushing = false;
                    return;
                }
                let mut wave = Vec::with_capacity(q.pending.len().min(64));
                let mut wave_bytes = 0usize;
                while let Some(front) = q.pending.front() {
                    if !wave.is_empty() && wave_bytes + front.bytes.len() > MAX_WAVE_BYTES {
                        break;
                    }
                    let w = q.pending.pop_front().unwrap();
                    wave_bytes += w.bytes.len();
                    wave.push(w);
                }
                q.pending_bytes -= wave_bytes;
                wave
            };
            let outcome = self.flush_wave(&wave);
            match outcome {
                Ok((segment, offsets)) => {
                    for (waiter, offset) in wave.into_iter().zip(offsets) {
                        let mut guard = waiter.result.lock().unwrap_or_else(|e| e.into_inner());
                        *guard = Some(Ok((segment, offset)));
                        waiter.ready.notify_one();
                    }
                }
                Err(error) => {
                    for waiter in wave {
                        let mut guard = waiter.result.lock().unwrap_or_else(|e| e.into_inner());
                        *guard = Some(Err(error.clone()));
                        waiter.ready.notify_one();
                    }
                }
            }
        }
    }

    fn flush_wave(&self, wave: &[Arc<Waiter>]) -> Result<(u64, Vec<u64>), String> {
        let total_bytes: usize = wave.iter().map(|w| w.bytes.len()).sum();
        let mut io = self.io.lock().unwrap_or_else(|e| e.into_inner());
        if io.active_offset > SHARED_SEGMENT_HEADER
            && io.active_offset.saturating_add(total_bytes as u64) > SHARED_SEGMENT_BYTES
        {
            self.rotate_locked(&mut io)?;
        }
        let segment = io.active;
        let base_offset = io.active_offset;
        io.flush_buf.clear();
        io.flush_buf.reserve(total_bytes);
        let mut offsets = Vec::with_capacity(wave.len());
        for waiter in wave {
            offsets.push(base_offset + io.flush_buf.len() as u64);
            io.flush_buf.extend_from_slice(&waiter.bytes);
        }
        let active_file = {
            let files = self.files.read().unwrap_or_else(|e| e.into_inner());
            Arc::clone(files.get(&segment).expect("active shared WAL segment"))
        };
        write_all_at(&active_file, &io.flush_buf, base_offset)
            .map_err(|e| format!("write shared Raft WAL: {e}"))?;
        let new_offset = base_offset + io.flush_buf.len() as u64;
        let mut sync_data_only = new_offset <= io.active_allocated;
        if self.preallocate
            && io.active_allocated < SHARED_SEGMENT_BYTES
            && (LAZY_PREALLOCATE_THRESHOLD..=SHARED_SEGMENT_BYTES).contains(&new_offset)
        {
            io.active_allocated = preallocate_file(&active_file, SHARED_SEGMENT_BYTES)?;
            sync_data_only = false;
        }
        crate::support::failpoint::crash("raft-log-before-sync");
        {
            let _timer =
                crate::support::timing::Timer::start(crate::support::timing::Phase::PayloadSync);
            #[cfg(feature = "benchmarks")]
            let trace_start = crate::support::commit_trace::now();
            let res = if sync_data_only {
                active_file.sync_data()
            } else {
                active_file.sync_all()
            };
            res.map_err(|e| format!("sync shared Raft WAL: {e}"))?;
            #[cfg(feature = "benchmarks")]
            if let Some(start) = trace_start {
                if let Some(end) = crate::support::commit_trace::now() {
                    for waiter in wave {
                        if let Some((region, indexes)) = waiter.trace {
                            crate::support::commit_trace::record(
                                region,
                                crate::support::commit_trace::Phase::Sync,
                                indexes,
                                start,
                                end,
                            );
                        }
                    }
                }
            }
        }
        crate::support::failpoint::crash("raft-log-after-sync");
        io.active_offset = new_offset;
        if io.flush_buf.capacity() > MAX_RETAINED_FLUSH_BUF {
            io.flush_buf.shrink_to(256 * 1024);
        }
        let mut baselines = None;
        for waiter in wave {
            if let Some((gid, update)) = waiter.baseline_update {
                let map = baselines.get_or_insert_with(|| {
                    self.group_baselines
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                });
                let slot = map.entry(gid).or_insert((None, None));
                if update.0.is_some() {
                    slot.0 = update.0;
                }
                if update.1.is_some() {
                    slot.1 = update.1;
                }
            }
        }
        Ok((segment, offsets))
    }

    fn rotate_locked(&self, io: &mut WalIo) -> Result<(), String> {
        let old_id = io.active;
        let old_file = {
            let files = self.files.read().unwrap_or_else(|e| e.into_inner());
            Arc::clone(files.get(&old_id).expect("active shared WAL segment"))
        };
        if io.active_offset < io.active_allocated {
            old_file
                .set_len(io.active_offset)
                .map_err(|e| format!("seal shared Raft WAL segment: {e}"))?;
        }
        old_file
            .sync_all()
            .map_err(|e| format!("sync sealed shared Raft WAL segment: {e}"))?;
        let next_id = old_id
            .checked_add(1)
            .ok_or("shared Raft WAL segment overflow")?;
        let baselines = self
            .group_baselines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let (next_file, offset, allocated) =
            create_segment(&self.dir, next_id, self.preallocate, &baselines)?;
        self.files
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(next_id, next_file);
        io.active = next_id;
        io.active_offset = offset;
        io.active_allocated = allocated;
        Ok(())
    }

    pub(super) fn update_group_min_segment(&self, group_id: u64, min_segment: Option<u64>) {
        self.group_min_segment
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(group_id, min_segment);
    }

    pub(super) fn reclaim(&self) -> Result<(), String> {
        let active = self.io.lock().unwrap_or_else(|e| e.into_inner()).active;
        let floor = {
            let mins = self
                .group_min_segment
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            mins.values()
                .map(|m| m.unwrap_or(active))
                .min()
                .unwrap_or(active)
                .min(active)
        };
        let to_remove: Vec<u64> = {
            let files = self.files.read().unwrap_or_else(|e| e.into_inner());
            files.keys().copied().take_while(|&id| id < floor).collect()
        };
        if to_remove.is_empty() {
            return Ok(());
        }
        let _timer =
            crate::support::timing::Timer::start(crate::support::timing::Phase::RaftReclaim);
        crate::support::failpoint::crash("raft-log-before-replace");
        {
            let mut files = self.files.write().unwrap_or_else(|e| e.into_inner());
            for &id in &to_remove {
                files.remove(&id);
            }
        }
        for id in to_remove {
            let path = segment_path(&self.dir, id);
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("remove old shared Raft WAL segment: {e}")),
            }
        }
        File::open(&self.dir)
            .and_then(|d| d.sync_all())
            .map_err(|e| format!("sync shared Raft WAL directory: {e}"))?;
        crate::support::failpoint::crash("raft-log-after-replace");
        Ok(())
    }
}
