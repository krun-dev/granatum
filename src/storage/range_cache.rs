//! Node-owned foreground ranges. Bytes are immutable; logical versions and
//! truncation fences are resolved by ArchiveReader before using this cache.
use super::objects::ObjectStore;
use super::prefetch::RangeStats;
use crate::model::objects::ObjectRef;
use std::collections::VecDeque;
use std::sync::{mpsc, Arc, Condvar, Mutex};

const CACHE_BYTES: u64 = 8 * 1024 * 1024;
const CACHE_ENTRIES: usize = 128;
const MAX_IN_FLIGHT: usize = 4;
const MAX_RANGE: u64 = 1024 * 1024;
const SCAN_WINDOW: u64 = 256 * 1024;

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
    stats: Arc<RangeStats>,
    entries: Mutex<VecDeque<Entry>>,
    changed: Condvar,
}
impl Shared {
    fn fetch(
        &self,
        mut range: Range,
        speculative: bool,
        scan: bool,
    ) -> Result<(Range, Arc<Vec<u8>>), String> {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        loop {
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
                        MAX_IN_FLIGHT - 1
                    } else {
                        MAX_IN_FLIGHT
                    }
                {
                    if scan {
                        range.length = range
                            .length
                            .max(SCAN_WINDOW)
                            .min(range.object.size - range.offset);
                    }
                    while entries.len() >= CACHE_ENTRIES
                        || entries.iter().map(|e| e.range.length).sum::<u64>() + range.length
                            > CACHE_BYTES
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
            entries = self
                .changed
                .wait(entries)
                .unwrap_or_else(|e| e.into_inner());
        }
        drop(entries);
        let result = self
            .stats
            .read(
                self.store.as_ref(),
                &range.object.key,
                range.object.size,
                range.offset,
                range.length,
            )
            .map(Arc::new);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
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
    pub fn new(store: Arc<dyn ObjectStore>, stats: Arc<RangeStats>) -> Self {
        Self {
            shared: Arc::new(Shared {
                store,
                stats,
                entries: Mutex::default(),
                changed: Condvar::new(),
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
            let length = (end - position).min(MAX_RANGE);
            let range = Range {
                object: object.clone(),
                offset: position,
                length,
            };
            let (actual, bytes) = self.shared.fetch(range, false, scan)?;
            let take = (end - position).min(actual.offset + actual.length - position);
            let start = (position - actual.offset) as usize;
            output.extend_from_slice(&bytes[start..start + take as usize]);
            position += take;
            let next = actual.offset + actual.length;
            if scan && position >= next.saturating_sub(SCAN_WINDOW / 4) && next < object.size {
                self.prefetch(Range {
                    object: object.clone(),
                    offset: next,
                    length: SCAN_WINDOW.min(object.size - next),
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
