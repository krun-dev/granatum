//! Compaction-only physical read windows, shared across logical page batches.
use crate::storage::objects::ObjectStore;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};

const WINDOW_BYTES: u64 = 2 * 1024 * 1024;
const CACHE_WINDOWS: usize = 16;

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

#[derive(Clone, PartialEq, Eq)]
struct Window {
    key: String,
    size: u64,
    offset: u64,
}
struct Entry {
    window: Window,
    // None reserves an in-flight window and coalesces concurrent misses.
    bytes: Option<Arc<Vec<u8>>>,
}
struct Shared {
    store: Arc<dyn ObjectStore>,
    stats: Arc<RangeStats>,
    entries: Mutex<VecDeque<Entry>>,
    changed: Condvar,
    stopped: AtomicBool,
}
impl Shared {
    fn fetch(&self, window: Window) -> Result<Arc<Vec<u8>>, String> {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if self.stopped.load(Ordering::Acquire) {
                return Err("compaction prefetch stopped".into());
            }
            if let Some(i) = entries.iter().position(|e| e.window == window) {
                if let Some(bytes) = entries[i].bytes.clone() {
                    let entry = entries.remove(i).expect("window exists");
                    entries.push_back(entry);
                    return Ok(bytes);
                }
            } else if entries.len() < CACHE_WINDOWS {
                entries.push_back(Entry {
                    window: window.clone(),
                    bytes: None,
                });
                break;
            } else if let Some(i) = entries.iter().position(|e| e.bytes.is_some()) {
                entries.remove(i);
                continue;
            }
            entries = self
                .changed
                .wait(entries)
                .unwrap_or_else(|e| e.into_inner());
        }
        drop(entries);
        let length = WINDOW_BYTES.min(window.size - window.offset);
        let result = self
            .stats
            .read(
                self.store.as_ref(),
                &window.key,
                window.size,
                window.offset,
                length,
            )
            .map(Arc::new);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let i = entries
            .iter()
            .position(|e| e.window == window)
            .expect("reserved window exists");
        match &result {
            Ok(bytes) => entries[i].bytes = Some(bytes.clone()),
            Err(_) => {
                entries.remove(i);
            }
        }
        self.changed.notify_all();
        result
    }
}

pub(super) struct RangePrefetch {
    shared: Arc<Shared>,
    sender: Option<mpsc::SyncSender<Window>>,
    worker: Option<std::thread::JoinHandle<()>>,
}
impl RangePrefetch {
    pub fn new(store: Arc<dyn ObjectStore>, stats: Arc<RangeStats>) -> Self {
        let shared = Arc::new(Shared {
            store,
            stats,
            entries: Mutex::new(VecDeque::new()),
            changed: Condvar::new(),
            stopped: AtomicBool::new(false),
        });
        // One speculative window in flight and at most one queued descriptor.
        let (sender, receiver) = mpsc::sync_channel(1);
        let background = shared.clone();
        let worker = std::thread::spawn(move || {
            while let Ok(window) = receiver.recv() {
                if background.stopped.load(Ordering::Acquire) {
                    break;
                }
                // Speculation is best effort. A demand read retries failures.
                let _ = background.fetch(window);
            }
        });
        Self {
            shared,
            sender: Some(sender),
            worker: Some(worker),
        }
    }
    pub fn read(&self, key: &str, size: u64, offset: u64, length: u64) -> Result<Vec<u8>, String> {
        let end = offset
            .checked_add(length)
            .filter(|&end| end <= size)
            .ok_or("invalid compaction range")?;
        let mut result =
            Vec::with_capacity(usize::try_from(length).map_err(|_| "range too large")?);
        let mut position = offset;
        while position < end {
            let start = position / WINDOW_BYTES * WINDOW_BYTES;
            let bytes = self.shared.fetch(Window {
                key: key.into(),
                size,
                offset: start,
            })?;
            let take = (end - position).min(bytes.len() as u64 - (position - start));
            result.extend_from_slice(
                &bytes[(position - start) as usize..(position - start + take) as usize],
            );
            position += take;
            // Start the next physical window only near the end of this one.
            // The queue never makes the current read wait for speculation.
            if position >= start + WINDOW_BYTES * 3 / 4 && start + WINDOW_BYTES < size {
                if let Some(sender) = &self.sender {
                    let _ = sender.try_send(Window {
                        key: key.into(),
                        size,
                        offset: start + WINDOW_BYTES,
                    });
                }
            }
        }
        Ok(result)
    }
}
impl Drop for RangePrefetch {
    fn drop(&mut self) {
        self.shared.stopped.store(true, Ordering::Release);
        self.shared.changed.notify_all();
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests;
