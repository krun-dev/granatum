//! Restartable bounded local garbage collection.
use super::*;
impl PersistentStateMachine {
    pub fn resume_journal_pruning(&self) -> Result<(), String> {
        if Self::journal_gc_pending_on(&self.database).map_err(|error| error.to_string())? {
            self.schedule_gc();
        }
        Ok(())
    }

    pub fn journal_local_bytes(&self) -> Result<u64, String> {
        let tx = self
            .database
            .begin_read()
            .map_err(|error| error.to_string())?;
        let table = tx
            .open_table(STATE_TABLE)
            .map_err(|error| error.to_string())?;
        let value = table
            .get(JOURNAL_LOCAL_BYTES_KEY)
            .map_err(|error| error.to_string())?
            .ok_or("journal local accounting is missing")?;
        decode_journal_counter(value.value())
    }

    pub(super) fn journal_gc_pending_on(
        database: &LocalStore,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        let subject = ErrorSubject::StateMachine;
        let tx = database
            .begin_read()
            .map_err(|e| storage_error(subject.clone(), ErrorVerb::Read, e))?;
        let table = tx
            .open_table(STATE_TABLE)
            .map_err(|e| storage_error(subject.clone(), ErrorVerb::Read, e))?;
        let pending = table
            .get(JOURNAL_GC_KEY)
            .map_err(|e| storage_error(subject, ErrorVerb::Read, e))?
            .is_some();
        Ok(pending)
    }

    /// Deletes only the Journal copy adopted by a confirmed ArchiveCommit. Page-read WAL,
    /// request receipts and the Raft log have independent retention and are untouched.
    pub(super) fn prune_journal_batch_on(
        database: &LocalStore,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        let subject = ErrorSubject::StateMachine;
        macro_rules! w {
            ($expr:expr) => {
                $expr.map_err(|e| storage_error(subject.clone(), ErrorVerb::Write, e))?
            };
        }
        let mut tx = w!(database.begin_write());
        w!(tx.set_durability(Durability::Immediate));
        // Re-read intent under the write transaction: snapshot installation may have
        // replaced the Region since the worker's read-only pending check.
        let (through, local_bytes) = {
            let table = w!(tx.open_table(STATE_TABLE));
            let Some(value) = w!(table.get(JOURNAL_GC_KEY)) else {
                return Ok(true);
            };
            let through = w!(decode_journal_counter(value.value()));
            let local_bytes = w!(table.get(JOURNAL_LOCAL_BYTES_KEY)).ok_or_else(|| {
                storage_error(
                    subject.clone(),
                    ErrorVerb::Write,
                    "journal local accounting missing",
                )
            })?;
            let local_bytes = w!(decode_journal_counter(local_bytes.value()));
            let state = w!(table.get(STATE_KEY)).ok_or_else(|| {
                storage_error(subject.clone(), ErrorVerb::Write, "Raft state missing")
            })?;
            let state = w!(decode_persistent_state(state.value()));
            let GroupState::Region(region) = state.group else {
                return Err(storage_error(
                    subject.clone(),
                    ErrorVerb::Write,
                    "Meta group has a journal prune intent",
                ));
            };
            if through == 0 || through > region.journal.archived_seq {
                return Err(storage_error(
                    subject.clone(),
                    ErrorVerb::Write,
                    "journal prune intent exceeds confirmed archive cursor",
                ));
            }
            (through, local_bytes)
        };
        let (keys, deleted_bytes, exhausted) = {
            let table = w!(tx.open_table(JOURNAL_TABLE));
            let last = through.to_be_bytes();
            let mut keys = Vec::new();
            let mut bytes = 0u64;
            let mut exhausted = true;
            for row in w!(table.range(..=last.as_slice())) {
                let (key, value) = w!(row);
                if !keys.is_empty()
                    && (keys.len() >= max_rows
                        || bytes.saturating_add(w!(FileRef::decode(value.value())).length)
                            > max_bytes as u64)
                {
                    exhausted = false;
                    break;
                }
                bytes = bytes
                    .checked_add(w!(FileRef::decode(value.value())).length)
                    .ok_or_else(|| {
                        storage_error(
                            subject.clone(),
                            ErrorVerb::Write,
                            "journal prune byte count overflow",
                        )
                    })?;
                keys.push(key.value().to_vec());
            }
            (keys, bytes, exhausted)
        };
        let remaining = local_bytes.checked_sub(deleted_bytes).ok_or_else(|| {
            storage_error(
                subject.clone(),
                ErrorVerb::Write,
                "journal local byte accounting underflow",
            )
        })?;
        {
            let mut table = w!(tx.open_table(JOURNAL_TABLE));
            for key in &keys {
                w!(table.remove(key.as_slice()));
            }
        }
        {
            let mut table = w!(tx.open_table(STATE_TABLE));
            w!(table.insert(JOURNAL_LOCAL_BYTES_KEY, remaining.to_be_bytes().as_slice()));
            if exhausted {
                w!(table.remove(JOURNAL_GC_KEY));
            }
        }
        w!(tx.commit());
        database.files.request_gc();
        crate::support::failpoint::crash("journal-after-local-prune-batch");
        Ok(true)
    }

    pub(super) fn next_gc_marker(
        &self,
        definition: TableDefinition<&[u8], u64>,
    ) -> Result<Option<GcMarker>, StorageError<RaftTypeConfig>> {
        Self::next_gc_marker_on(&self.database, definition)
    }

    pub(super) fn next_gc_marker_on(
        database: &LocalStore,
        definition: TableDefinition<&[u8], u64>,
    ) -> Result<Option<GcMarker>, StorageError<RaftTypeConfig>> {
        let subject = ErrorSubject::StateMachine;
        let transaction = database
            .begin_read()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(definition)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let Some(row) = table
            .iter()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
            .next()
        else {
            return Ok(None);
        };
        let (key, through) =
            row.map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let key = key.value().to_vec();
        let stream = decode_stream_key(&key)
            .map_err(|error| storage_error(subject, ErrorVerb::Read, error))?;
        Ok(Some((stream, key, through.value())))
    }

    /// Delete at most one bounded batch. Logical visibility is governed by
    /// the per-stream head/floor; these deletes are only space reclamation.
    pub(super) fn gc_marker_is_current(
        transaction: &redb::WriteTransaction,
        definition: TableDefinition<&[u8], u64>,
        key: &[u8],
        through: u64,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        let table = transaction
            .open_table(definition)
            .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
        let current = table
            .get(key)
            .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
        Ok(current.is_some_and(|value| value.value() == through))
    }

    pub(super) fn gc_record_batch_on(
        database: &LocalStore,
        marker: GcMarker,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        let (stream, marker_key, through) = marker;
        let subject = ErrorSubject::StateMachine;
        let (first, last) = stream_key_range(&stream, 0, through)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let mut transaction = database
            .begin_write()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        if !Self::gc_marker_is_current(&transaction, DB_RECORD_GC_TABLE, &marker_key, through)? {
            return Ok(true);
        }
        let (keys, exhausted) = {
            let records = transaction
                .open_table(REGION_RECORD_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            let iterator = records
                .range(first.as_slice()..=last.as_slice())
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            let mut keys = Vec::new();
            let mut bytes = 0usize;
            let mut exhausted = true;
            for row in iterator {
                let (key, value) =
                    row.map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                let next_bytes = bytes.saturating_add(
                    FileRef::decode(value.value())
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
                        .length as usize,
                );
                if !keys.is_empty() && (keys.len() >= max_records || next_bytes > max_bytes) {
                    exhausted = false;
                    break;
                }
                bytes = next_bytes;
                keys.push(key.value().to_vec());
            }
            (keys, exhausted)
        };
        {
            let mut records = transaction
                .open_table(REGION_RECORD_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            for key in &keys {
                records
                    .remove(key.as_slice())
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            }
        }
        if exhausted {
            transaction
                .open_table(DB_RECORD_GC_TABLE)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?
                .remove(marker_key.as_slice())
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        }
        transaction
            .commit()
            .map_err(|error| storage_error(subject, ErrorVerb::Write, error))?;
        database.files.request_gc();
        Ok(true)
    }

    pub(super) fn gc_one_batch_on(
        database: &LocalStore,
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
        if Self::journal_gc_pending_on(database)?
            && Self::prune_journal_batch_on(database, max_records, max_bytes)?
        {
            return Ok(true);
        }
        if let Some(marker) = Self::next_gc_marker_on(database, DB_HISTORY_GC_TABLE)? {
            return Self::gc_history_batch_on(database, marker, max_records, max_bytes);
        }
        if let Some(marker) = Self::next_gc_marker_on(database, DB_RECORD_GC_TABLE)? {
            return Self::gc_record_batch_on(database, marker, max_records, max_bytes);
        }
        if let Some((stream, marker_key, through)) =
            Self::next_gc_marker_on(database, DB_RECEIPT_GC_TABLE)?
        {
            let subject = ErrorSubject::StateMachine;
            let (first, last) = stream_key_range(&stream, 0, through)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            let mut transaction = database
                .begin_write()
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            transaction
                .set_durability(Durability::Immediate)
                .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            if !Self::gc_marker_is_current(&transaction, DB_RECEIPT_GC_TABLE, &marker_key, through)?
            {
                return Ok(true);
            }
            let (rows, exhausted) = {
                let receipts = transaction
                    .open_table(REGION_RECEIPT_TABLE)
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                let iterator = receipts
                    .range(first.as_slice()..=last.as_slice())
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                let mut rows = Vec::new();
                let mut bytes = 0usize;
                let mut exhausted = true;
                for row in iterator {
                    let (key, value) = row
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                    let next_bytes = bytes.saturating_add(value.value().len());
                    if !rows.is_empty() && (rows.len() >= max_records || next_bytes > max_bytes) {
                        exhausted = false;
                        break;
                    }
                    let receipt: CommitReceipt = bincode::deserialize(value.value())
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                    bytes = next_bytes;
                    rows.push((key.value().to_vec(), receipt.request_id));
                }
                (rows, exhausted)
            };
            {
                let mut receipts = transaction
                    .open_table(REGION_RECEIPT_TABLE)
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                for (key, _) in &rows {
                    receipts
                        .remove(key.as_slice())
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                }
            }
            {
                let mut requests = transaction
                    .open_table(REGION_REQUEST_TABLE)
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                for (_, request_id) in &rows {
                    let key = stream_request_key(&stream, *request_id)
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                    requests
                        .remove(key.as_slice())
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
                }
            }
            if exhausted {
                transaction
                    .open_table(DB_RECEIPT_GC_TABLE)
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?
                    .remove(marker_key.as_slice())
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
            }
            transaction
                .commit()
                .map_err(|error| storage_error(subject, ErrorVerb::Write, error))?;
            return Ok(true);
        }
        database
            .gc_files()
            .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Delete, e))
    }

    fn gc_history_batch_on(
        database: &LocalStore,
        marker: GcMarker,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        let (stream, key, floor) = marker;
        let subject = ErrorSubject::StateMachine;
        macro_rules! w {
            ($e:expr) => {
                $e.map_err(|e| storage_error(subject.clone(), ErrorVerb::Write, e))?
            };
        }
        let mut tx = w!(database.begin_write());
        w!(tx.set_durability(Durability::Immediate));
        if !Self::gc_marker_is_current(&tx, DB_HISTORY_GC_TABLE, &key, floor)? {
            return Ok(true);
        }
        let (first, last) = w!(stream_key_range(&stream, 0, floor));
        let mut complete = true;
        let mut total_rows = 0;
        let mut total_bytes = 0usize;
        for (definition, is_extent) in [(PAGE_BASE_TABLE, false), (ARCHIVE_EXTENT_TABLE, true)] {
            let keys = {
                let table = w!(tx.open_table(definition));
                let mut keys = Vec::new();
                for row in w!(table.range(first.as_slice()..=last.as_slice())) {
                    let (key, value) = w!(row);
                    let obsolete = if is_extent {
                        w!(bincode::deserialize::<journal::ArchiveExtent>(
                            value.value()
                        ))
                        .last_lsn
                            <= floor
                    } else {
                        w!(record_key_lsn(&stream, key.value())) < floor
                    };
                    if !obsolete {
                        continue;
                    }
                    if total_rows >= max_rows
                        || (total_rows > 0
                            && total_bytes.saturating_add(value.value().len()) > max_bytes)
                    {
                        complete = false;
                        break;
                    }
                    total_rows += 1;
                    total_bytes += value.value().len();
                    keys.push(key.value().to_vec());
                }
                keys
            };
            let mut table = w!(tx.open_table(definition));
            for key in keys {
                w!(table.remove(key.as_slice()));
            }
        }
        if complete {
            w!(tx.open_table(DB_HISTORY_GC_TABLE))
                .remove(key.as_slice())
                .map_err(|e| storage_error(subject.clone(), ErrorVerb::Write, e))?;
        }
        w!(tx.commit());
        Ok(true)
    }

    pub(super) fn schedule_gc(&self) {
        self.gc.schedule(self.database.clone());
    }
}

impl GcController {
    pub(crate) fn schedule(&self, database: Arc<LocalStore>) {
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
                for _ in 0..8 {
                    if signals.cancelled.load(Ordering::Acquire) {
                        return;
                    }
                    match PersistentStateMachine::gc_one_batch_on(&database, 256, 4 * 1024 * 1024) {
                        Ok(true) => std::thread::yield_now(),
                        Ok(false) => {
                            // Publish idle before checking requests so an enqueue racing
                            // with the final empty scan either keeps this worker alive
                            // or joins it and starts its successor.
                            signals.running.store(false, Ordering::Release);
                            if signals.requested.swap(false, Ordering::AcqRel) {
                                signals.running.store(true, Ordering::Release);
                                continue 'drain;
                            }
                            return;
                        }
                        // A local I/O/corruption error stops this run instead
                        // of turning a durable marker into a hot retry loop.
                        Err(_) => return,
                    }
                }
                // Bound redb single-writer pressure while keeping one owned,
                // joinable worker for the whole durable marker backlog.
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        });
        *worker_slot = Some(worker);
    }
}
