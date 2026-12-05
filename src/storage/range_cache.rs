//! Bounded physical ranges for foreground reads and task-scoped compaction.
//! Both policies share immutable identities, reservations, wakeups and eviction.
use super::{object_cache::ObjectCache, objects::ObjectStore};
use crate::model::objects::ObjectRef;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};

const CACHE_BYTES: u64 = 32 * 1024 * 1024;
const CACHE_ENTRIES: usize = 512;
const MAX_IN_FLIGHT: usize = 16;
const MAX_RANGE: u64 = 1024 * 1024;
const SCAN_WINDOW: u64 = 256 * 1024;
const SMALL_SEGMENT_PROMOTE_BYTES: u64 = 2 * 1024 * 1024;
const MULTI_MISS_PROMOTE_THRESHOLD: u32 = 2;

#[derive(Default)]
pub(super) struct RangeStats {
    pub requests: AtomicU64,
    pub bytes: AtomicU64,
}
impl RangeStats {
    pub fn read(
        &self,
        store: &dyn ObjectStore,
        key: &str,
        size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        let bytes = store.read_range(key, size, offset, length)?;
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        if bytes.len() as u64 != length {
            return Err("short archive range response".into());
        }
        Ok(bytes)
    }
}

const COMPACTION_WINDOW_BYTES: u64 = 2 * 1024 * 1024;
const COMPACTION_WINDOWS: usize = 16;

struct Policy {
    bytes: u64,
    entries: usize,
    in_flight: usize,
    window: u64,
    aligned: bool,
}
#[derive(Default)]
struct State {
    entries: VecDeque<Entry>,
    misses: HashMap<[u8; 32], u32>,
    stopped: bool,
}

#[derive(Clone)]
struct Range {
    object: ObjectRef,
    offset: u64,
    length: u64,
}
impl Range {
    fn covers(&self, other: &Self) -> bool {
        self.object == other.object
            && self.offset <= other.offset
            && self.offset + self.length >= other.offset + other.length
    }
}
struct Entry {
    range: Range,
    bytes: Option<Arc<Vec<u8>>>,
}
struct Shared {
    store: Arc<dyn ObjectStore>,
    disk: Option<Arc<ObjectCache>>,
    stats: Arc<RangeStats>,
    state: Mutex<State>,
    policy: Policy,
    changed: Condvar,
}
impl Shared {
    fn fetch(
        &self,
        mut range: Range,
        speculative: bool,
        scan: bool,
    ) -> Result<(Range, Arc<Vec<u8>>), String> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if state.stopped {
                return Err("range loading stopped".into());
            }
            let entries = &mut state.entries;
            if let Some(i) = entries.iter().position(|e| e.range.covers(&range)) {
                if let Some(bytes) = entries[i].bytes.clone() {
                    let entry = entries.remove(i).unwrap();
                    let actual = entry.range.clone();
                    entries.push_back(entry);
                    return Ok((actual, bytes));
                }
                if speculative {
                    return Err("range already loading".into());
                }
            } else {
                let loading = entries.iter().filter(|e| e.bytes.is_none()).count();
                // Speculation must leave room for demand and never queue behind
                // demand I/O or evict an in-flight reservation.
                if loading
                    < if speculative {
                        self.policy.in_flight - 1
                    } else {
                        self.policy.in_flight
                    }
                {
                    if scan {
                        range.length = range
                            .length
                            .max(self.policy.window)
                            .min(range.object.size - range.offset);
                    }
                    while entries.len() >= self.policy.entries
                        || entries.iter().map(|e| e.range.length).sum::<u64>() + range.length
                            > self.policy.bytes
                    {
                        if let Some(i) = entries.iter().position(|e| e.bytes.is_some()) {
                            entries.remove(i);
                        } else {
                            break;
                        }
                    }
                    entries.push_back(Entry {
                        range: range.clone(),
                        bytes: None,
                    });
                    break;
                }
                if speculative {
                    return Err("foreground range budget busy".into());
                }
            }
            state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        let promote_segment = if self
            .disk
            .as_ref()
            .is_some_and(|disk| disk.accepts(&range.object))
        {
            if range.object.size <= SMALL_SEGMENT_PROMOTE_BYTES {
                true
            } else {
                if state.misses.len() >= 1024 {
                    state.misses.clear();
                }
                let count = state.misses.entry(range.object.digest).or_insert(0);
                *count = count.saturating_add(1);
                *count >= MULTI_MISS_PROMOTE_THRESHOLD
            }
        } else {
            false
        };
        drop(state);
        let result = self
            .disk
            .as_ref()
            .and_then(|cache| {
                cache
                    .lookup(&range.object, range.offset, range.length)
                    .ok()
                    .flatten()
            })
            .map_or_else(
                || {
                    if promote_segment {
                        if let Some(disk) = &self.disk {
                            if disk.accepts(&range.object) {
                                match disk.read(
                                    self.store.clone(),
                                    &range.object,
                                    range.offset,
                                    range.length,
                                    None,
                                ) {
                                    Ok(bytes) => return Ok(bytes),
                                    Err(_) if !disk.accepts(&range.object) => {}
                                    Err(error) => return Err(error),
                                }
                            }
                        }
                    }
                    self.stats.read(
                        self.store.as_ref(),
                        &range.object.key,
                        range.object.size,
                        range.offset,
                        range.length,
                    )
                },
                Ok,
            )
            .map(Arc::new);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let entries = &mut state.entries;
        let i = entries
            .iter()
            .position(|e| {
                e.range.object == range.object
                    && e.range.offset == range.offset
                    && e.range.length == range.length
                    && e.bytes.is_none()
            })
            .expect("reserved range exists");
        match &result {
            Ok(bytes) => entries[i].bytes = Some(bytes.clone()),
            Err(_) => {
                entries.remove(i);
            }
        }
        self.changed.notify_all();
        result.map(|bytes| (range, bytes))
    }
}
struct Worker {
    sender: mpsc::SyncSender<Range>,
    handle: std::thread::JoinHandle<()>,
}
pub(super) struct RangeCache {
    shared: Arc<Shared>,
    worker: Mutex<Option<Worker>>,
}
impl RangeCache {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        stats: Arc<RangeStats>,
        disk: Option<Arc<ObjectCache>>,
    ) -> Self {
        Self::with_policy(
            store,
            stats,
            disk,
            Policy {
                bytes: CACHE_BYTES,
                entries: CACHE_ENTRIES,
                in_flight: MAX_IN_FLIGHT,
                window: SCAN_WINDOW,
                aligned: false,
            },
        )
    }
    pub fn compaction(
        store: Arc<dyn ObjectStore>,
        stats: Arc<RangeStats>,
        disk: Option<Arc<ObjectCache>>,
    ) -> Self {
        Self::with_policy(
            store,
            stats,
            disk,
            Policy {
                bytes: COMPACTION_WINDOW_BYTES * COMPACTION_WINDOWS as u64,
                entries: COMPACTION_WINDOWS,
                in_flight: COMPACTION_WINDOWS,
                window: COMPACTION_WINDOW_BYTES,
                aligned: true,
            },
        )
    }
    fn with_policy(
        store: Arc<dyn ObjectStore>,
        stats: Arc<RangeStats>,
        disk: Option<Arc<ObjectCache>>,
        policy: Policy,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                store,
                disk,
                stats,
                state: Mutex::default(),
                changed: Condvar::new(),
                policy,
            }),
            worker: Mutex::new(None),
        }
    }
    /// Random reads fetch exactly the requested range. A caller must establish
    /// a sequential logical batch before enabling bounded physical read-ahead.
    pub fn read(
        &self,
        object: &ObjectRef,
        offset: u64,
        length: u64,
        scan: bool,
    ) -> Result<Vec<u8>, String> {
        let policy = &self.shared.policy;
        let scan = scan || policy.aligned;
        let end = offset
            .checked_add(length)
            .filter(|&end| end <= object.size)
            .ok_or("invalid foreground range")?;
        if length == 0 {
            return Ok(Vec::new());
        }
        let mut output =
            Vec::with_capacity(usize::try_from(length).map_err(|_| "range too large")?);
        let mut position = offset;
        while position < end {
            let (offset, length) = if policy.aligned {
                let offset = position / policy.window * policy.window;
                (offset, policy.window.min(object.size - offset))
            } else {
                (position, (end - position).min(MAX_RANGE))
            };
            let range = Range {
                object: object.clone(),
                offset,
                length,
            };
            let (actual, bytes) = self.shared.fetch(range, false, scan)?;
            let take = (end - position).min(actual.offset + actual.length - position);
            let start = (position - actual.offset) as usize;
            output.extend_from_slice(&bytes[start..start + take as usize]);
            position += take;
            let next = actual.offset + actual.length;
            if scan && position >= next.saturating_sub(policy.window / 4) && next < object.size {
                self.prefetch(Range {
                    object: object.clone(),
                    offset: next,
                    length: policy.window.min(object.size - next),
                });
            }
        }
        Ok(output)
    }
    fn prefetch(&self, range: Range) {
        let mut worker = self.worker.lock().unwrap_or_else(|e| e.into_inner());
        if worker.is_none() {
            // Lazy, one worker per Keeper reader, shared by every database.
            let (sender, receiver) = mpsc::sync_channel(1);
            let shared = self.shared.clone();
            let Ok(handle) = std::thread::Builder::new()
                .name("range-prefetch".into())
                .spawn(move || {
                    while let Ok(range) = receiver.recv() {
                        let _ = shared.fetch(range, true, false);
                    }
                })
            else {
                return;
            };
            *worker = Some(Worker { sender, handle });
        }
        let _ = worker.as_ref().unwrap().sender.try_send(range);
    }
}
impl Drop for RangeCache {
    fn drop(&mut self) {
        // Change the wait predicate while holding its mutex: a notification
        // between checking cancellation and waiting must never be lost.
        self.shared
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stopped = true;
        self.shared.changed.notify_all();
        if let Some(Worker { sender, handle }) = self
            .worker
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            drop(sender);
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod compaction_tests;
