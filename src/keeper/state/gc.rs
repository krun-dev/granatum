//! Restartable bounded local garbage collection over MemStore.
use super::*;
use crate::keeper::files::{EXTENT_BYTES, JOURNAL_ROW_BYTES, RECEIPT_BYTES, RECORD_BYTES};
impl PersistentStateMachine {
    pub fn resume_journal_pruning(&self) -> Result<(), String> {
        if self.database.read().journal_gc_through.is_some() {
            self.schedule_gc();
        }
        Ok(())
    }

    pub fn journal_local_bytes(&self) -> Result<u64, String> {
        Ok(self.database.read().journal_local_bytes)
    }

    pub(super) fn journal_gc_pending_on(
        database: &LocalStore,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        Ok(database.read().journal_gc_through.is_some())
    }

    /// Reclaim confirmed Journal events and their derived record entries atomically.
    pub(super) fn prune_journal_batch_on(
        database: &LocalStore,
        retained: &AtomicU64,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        let subject = ErrorSubject::StateMachine;
        let dropped = {
            let mut store = database.write();
            let Some(through) = store.journal_gc_through else {
                return Ok(true);
            };
            if through == 0 {
                return Err(storage_error(
                    subject.clone(),
                    ErrorVerb::Write,
                    "invalid journal prune marker",
                ));
            }
            let mut keys = Vec::new();
            let mut bytes = 0u64;
            let mut exhausted = true;
            for (&seq, blob) in store.journal.range(..=through) {
                let len = blob.bytes.len() as u64;
                if !keys.is_empty()
                    && (keys.len() >= max_rows || bytes.saturating_add(len) > max_bytes as u64)
                {
                    exhausted = false;
                    break;
                }
                bytes = bytes.checked_add(len).ok_or_else(|| {
                    storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "journal prune byte count overflow",
                    )
                })?;
                keys.push(seq);
            }
            let remaining = store
                .journal_local_bytes
                .checked_sub(bytes)
                .ok_or_else(|| {
                    storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "journal local byte accounting underflow",
                    )
                })?;
            let mut dropped = Vec::with_capacity(keys.len());
            let mut released = 0;
            for seq in keys {
                if let Some(blob) = store.journal.remove(&seq) {
                    if let Some((stream, lsn, _)) = &blob.record {
                        if let Some(records) = store.records.get_mut(stream) {
                            if records.remove(lsn).is_some() {
                                released += RECORD_BYTES;
                            }
                        }
                    }
                    released += JOURNAL_ROW_BYTES;
                    // Anchors and older views can still hold this allocation.
                    if Arc::strong_count(&blob.bytes) == 1 {
                        released += blob.bytes.capacity();
                    }
                    dropped.push(blob);
                }
            }
            retained.fetch_sub(released as u64, Ordering::Relaxed);
            store.journal_local_bytes = remaining;
            if exhausted {
                store.journal_gc_through = None;
            }
            dropped
        };
        // Drop Arc payloads outside the write lock.
        drop(dropped);
        crate::support::failpoint::crash("journal-after-local-prune-batch");
        Ok(true)
    }

    pub(super) fn gc_pass_on(
        database: &LocalStore,
        retained: &AtomicU64,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        if max_records == 0 || max_bytes == 0 {
            return Err(storage_error(
                ErrorSubject::StateMachine,
                ErrorVerb::Write,
                "GC batch limits must be positive",
            ));
        }
        let mut work = false;
        for _ in 0..8 {
            let mut metadata = false;
            if Self::journal_gc_pending_on(database)? {
                metadata |=
                    Self::prune_journal_batch_on(database, retained, max_records, max_bytes)?;
            }
            let next_history = {
                let store = database.read();
                store
                    .gc_history_through
                    .iter()
                    .next()
                    .map(|(s, &f)| (s.clone(), f))
            };
            if let Some((stream, floor)) = next_history {
                metadata |= Self::gc_history_batch_on(
                    database,
                    retained,
                    stream,
                    floor,
                    max_records,
                    max_bytes,
                )?;
            }
            metadata |= Self::gc_receipts_batch_on(database, retained, max_records)?;
            metadata |= Self::prune_anchors_on(database, retained, max_records)
                .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Delete, e))?;
            if !metadata {
                break;
            }
            work = true;
            std::thread::yield_now();
        }
        Ok(work)
    }

    fn gc_receipts_batch_on(
        database: &LocalStore,
        retained: &AtomicU64,
        max_records: usize,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        let mut store = database.write();
        let Some((stream, through)) = store
            .gc_receipts_through
            .iter()
            .next()
            .map(|(s, &t)| (s.clone(), t))
        else {
            return Ok(false);
        };
        let mut exhausted = true;
        if let Some(map) = store.receipts.get_mut(&stream) {
            let mut removed = 0usize;
            while let Some(first) = map.first_key_value().map(|(&k, _)| k) {
                if first > through {
                    break;
                }
                if removed >= max_records {
                    exhausted = false;
                    break;
                }
                map.pop_first();
                removed += 1;
            }
            retained.fetch_sub((removed * RECEIPT_BYTES) as u64, Ordering::Relaxed);
        }
        if exhausted {
            store.gc_receipts_through.remove(&stream);
        }
        Ok(true)
    }

    fn gc_history_batch_on(
        database: &LocalStore,
        retained: &AtomicU64,
        stream: StreamKeyV1,
        floor: u64,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        let mut store = database.write();
        if store.gc_history_through.get(&stream).copied() != Some(floor) {
            return Ok(true);
        }
        let mut complete = true;
        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;
        let mut released = 0usize;
        if let Some(bases) = store.page_bases.get_mut(&stream) {
            let mut remove = Vec::new();
            for (&lsn, entry) in bases.range(..floor) {
                let sz = entry.installed.bytes.len();
                if total_rows >= max_rows
                    || (total_rows > 0 && total_bytes.saturating_add(sz) > max_bytes)
                {
                    complete = false;
                    break;
                }
                total_rows += 1;
                total_bytes += sz;
                remove.push(lsn);
            }
            for lsn in remove {
                released += bases.remove(&lsn).expect("selected base").memory_bytes();
            }
        }
        if complete {
            if let Some(extents) = store.archive_extents.get_mut(&stream) {
                let mut remove = Vec::new();
                for (&first_lsn, ext) in extents.range(..=floor) {
                    if ext.last_lsn > floor {
                        continue;
                    }
                    let sz = 256usize;
                    if total_rows >= max_rows
                        || (total_rows > 0 && total_bytes.saturating_add(sz) > max_bytes)
                    {
                        complete = false;
                        break;
                    }
                    total_rows += 1;
                    total_bytes += sz;
                    remove.push(first_lsn);
                }
                for lsn in remove {
                    extents.remove(&lsn);
                    released += EXTENT_BYTES;
                }
            }
        }
        retained.fetch_sub(released as u64, Ordering::Relaxed);
        if complete {
            store.gc_history_through.remove(&stream);
        }
        Ok(true)
    }

    pub(super) fn schedule_gc(&self) {
        self.gc
            .schedule(self.database.clone(), self.retained_memory_bytes.clone());
    }
}

impl GcController {
    fn schedule(&self, database: Arc<LocalStore>, retained: Arc<AtomicU64>) {
        let mut worker_slot = self
            .worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.signals.requested.store(true, Ordering::Release);
        if self.signals.running.load(Ordering::Acquire) {
            return;
        }
        if let Some(previous) = worker_slot.take() {
            let _ = previous.join();
        }
        if self.signals.cancelled.load(Ordering::Acquire) {
            return;
        }
        self.signals.running.store(true, Ordering::Release);

        let signals = self.signals.clone();
        let worker = std::thread::spawn(move || {
            let _running = GcRunGuard {
                signals: signals.clone(),
            };
            'drain: loop {
                signals.requested.store(false, Ordering::Release);
                if signals.cancelled.load(Ordering::Acquire) {
                    return;
                }
                match PersistentStateMachine::gc_pass_on(&database, &retained, 256, 4 * 1024 * 1024)
                {
                    Ok(true) => {}
                    Ok(false) => {
                        signals.running.store(false, Ordering::Release);
                        if signals.requested.swap(false, Ordering::AcqRel) {
                            signals.running.store(true, Ordering::Release);
                            continue 'drain;
                        }
                        return;
                    }
                    Err(_) => return,
                }
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        });
        *worker_slot = Some(worker);
    }
}
