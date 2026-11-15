//! Immutable Segment upload and Decide/Confirm publication.
use super::*;
use crate::formats::journal::{self, ArchiveCommit, ArchiveResult, JournalState};
use crate::support::archive_trace as trace;

struct Segment {
    commit: ArchiveCommit,
    bytes: Vec<u8>,
    events: Vec<Vec<u8>>,
    prepared: Option<journal::PreparedArchive>,
}

impl Segment {
    fn build(
        namespace: &journal::Namespace,
        previous: &JournalState,
        events: Vec<Vec<u8>>,
    ) -> Result<Self, String> {
        let start = trace::now();
        let _build =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ArchiveBuild);
        let (bytes, prepared) = journal::prepare_archive(namespace, previous, &events)?;
        trace::record(
            "build",
            namespace.region_id,
            prepared.commit.revision,
            start,
            prepared.event_bytes,
            prepared.commit.last_seq,
        );
        Ok(Self {
            commit: prepared.commit.clone(),
            bytes,
            events,
            prepared: Some(prepared),
        })
    }

    fn successor_cursor(&self, mut cursor: JournalState) -> Result<JournalState, String> {
        cursor.archived_seq = self.commit.last_seq;
        cursor.archived_event_digest = self.commit.last_event_digest;
        cursor.archive_revision = self.commit.revision;
        cursor.archive_commit_digest = crate::model::objects::digest(&self.commit.encode()?);
        cursor.segment_digest = self.commit.segment.digest;
        Ok(cursor)
    }

    fn upload(self, store: &dyn crate::storage::objects::ObjectStore) -> Result<Self, String> {
        let start = trace::now();
        let _upload =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ArchiveUpload);
        store.put_immutable(&self.commit.segment.key, &self.bytes)?;
        crate::support::timing::bytes(
            crate::support::timing::Phase::ArchiveUpload,
            self.bytes.len(),
        );
        trace::record(
            "segment_put",
            self.commit.namespace.region_id,
            self.commit.revision,
            start,
            self.bytes.len() as u64,
            self.commit.last_seq,
        );
        crate::support::failpoint::crash("journal-after-segment");
        Ok(self)
    }
}

#[derive(Clone, Copy)]
pub(super) enum ArchiveMode {
    One,
    Pipeline,
}

pub(super) fn archive_region(
    service: &KeeperService,
    handle: &Handle,
    namespace: crate::formats::journal::Namespace,
    store: &dyn crate::storage::objects::ObjectStore,
    mode: ArchiveMode,
) -> Result<Option<ArchiveResult>, String> {
    let _timing = crate::support::timing::Timer::start(crate::support::timing::Phase::Archive);
    let region = service
        .region(namespace.region_id)
        .map_err(|e| e.to_string())?;
    if namespace.cluster_id != service.cluster_id || namespace.incarnation != region.incarnation {
        return Err("archive namespace does not belong to this Keeper".into());
    }
    region.region_state.resume_journal_pruning()?;
    let _archive = region
        .archive_lock
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let batch_bytes = region.journal_maintenance.batch_bytes;
    // A background turn stages two uploads. Divide the batch budget
    // between them so a restart does not consume a full batch in its head.
    // Manual one-shot archival continues selecting one full batch.
    let target = match mode {
        ArchiveMode::One => batch_bytes,
        ArchiveMode::Pipeline => batch_bytes.div_ceil(2),
    };
    let start = trace::now();
    let batch = handle
        .block_on(async {
            region.linearizable_region().await?;
            region.region_state.journal_batch_with_target(target).await
        })
        .map_err(|error| error.to_string())?;
    trace::record(
        "head_scan",
        namespace.region_id,
        batch.state.archive_revision + 1,
        start,
        batch.state.unarchived_bytes,
        batch.state.region_seq,
    );
    if let Some(pending) = batch.state.pending {
        let commit = ArchiveCommit::decode(&pending.bytes)?;
        if commit.namespace != namespace {
            return Err("pending archive namespace mismatch".into());
        }
        let segment = store
            .read_optional(&commit.segment.key, journal::MAX_SEGMENT_BYTES)?
            .ok_or("pending archive Segment is missing")?;
        let events = journal::decode_segment(&segment, &commit)?;
        let segment = Segment {
            commit,
            bytes: segment,
            events,
            prepared: None,
        };
        return publish(
            service,
            &region,
            handle,
            store,
            segment,
            Some(pending.bytes),
            mode,
        )
        .map(Some);
    }
    if batch.events.is_empty() {
        return Ok(None);
    }
    let batch_bytes = batch.events.iter().map(Vec::len).sum::<usize>();
    let first = Segment::build(&namespace, &batch.state, batch.events)?;
    if matches!(mode, ArchiveMode::One) || (batch_bytes < target && batch.exhausted) {
        return publish(
            service,
            &region,
            handle,
            store,
            first.upload(store)?,
            None,
            mode,
        )
        .map(Some);
    }

    // Keep one successor in flight. Once the current segment is confirmed,
    // its successor can overlap its own upload with preparation of another.
    // Yield periodically so one busy Region cannot monopolize the node.
    const SEGMENTS_PER_TURN: usize = 8;
    std::thread::scope(|scope| {
        let start_upload = |segment: Segment, previous: JournalState| {
            let bytes = segment.prepared.as_ref().expect("new segment").event_bytes;
            let cursor = segment.successor_cursor(previous)?;
            let upload = scope.spawn(move || segment.upload(store));
            Ok::<_, String>((bytes, cursor, upload))
        };
        let mut current = start_upload(first, batch.state)?;
        for _ in 1..SEGMENTS_PER_TURN {
            let (current_bytes, cursor, upload) = current;
            let (publishing, finished) = std::sync::mpsc::channel::<bool>();
            let region = region.as_ref();
            let namespace = &namespace;
            let successor = scope.spawn(move || {
                let mut confirmed = false;
                loop {
                    let state = handle.block_on(region.region_state.journal_state())?;
                    if state.archived_seq > cursor.archived_seq {
                        break;
                    }
                    let published = state.archived_seq == cursor.archived_seq;
                    let available = if published {
                        state.unarchived_bytes
                    } else {
                        state.unarchived_bytes.saturating_sub(current_bytes)
                    };
                    // Wait on the replicated byte counters before copying
                    // and inspecting a successor. Each selected event remains
                    // whole even if it alone exceeds the target.
                    if available >= target as u64 {
                        let start = trace::now();
                        let input = handle
                            .block_on(
                                region
                                    .region_state
                                    .journal_batch_after(target, Some(cursor.archived_seq)),
                            )
                            .map_err(|e| e.to_string())?;
                        let bytes: usize = input.events.iter().map(Vec::len).sum();
                        trace::record(
                            "successor_scan",
                            namespace.region_id,
                            cursor.archive_revision + 1,
                            start,
                            bytes as u64,
                            input.state.region_seq,
                        );
                        if !input.events.is_empty() {
                            let segment = Segment::build(namespace, &cursor, input.events)?;
                            return start_upload(segment, cursor.clone()).map(Some);
                        }
                    }
                    if published || confirmed {
                        break;
                    }
                    // Confirm can release capacity just as the successor
                    // becomes eligible. Recheck the new cursor before yielding.
                    match finished.recv_timeout(region.journal_maintenance.admission_poll) {
                        Ok(true) => confirmed = true,
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                        Ok(false) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
                Ok(None)
            });
            let published = upload
                .join()
                .map_err(|_| "archive upload panicked".to_string())
                .and_then(|result| result)
                .and_then(|segment| publish(service, region, handle, store, segment, None, mode));
            let _ = publishing.send(published.is_ok());
            let next = successor
                .join()
                .map_err(|_| "archive preparation panicked")?;
            let published = published?;
            let Some(next) = next? else {
                return Ok(Some(published));
            };
            current = next;
        }
        let segment = current.2.join().map_err(|_| "archive upload panicked")??;
        publish(service, &region, handle, store, segment, None, mode).map(Some)
    })
}

fn publish(
    service: &KeeperService,
    region: &RegionService,
    runtime: &Handle,
    store: &dyn crate::storage::objects::ObjectStore,
    segment: Segment,
    pending: Option<Vec<u8>>,
    mode: ArchiveMode,
) -> Result<ArchiveResult, String> {
    let Segment {
        commit,
        bytes: segment,
        events: archived_events,
        prepared,
    } = segment;
    let region_id = commit.namespace.region_id;
    let revision = commit.revision;
    let seq = commit.last_seq;
    let commit_bytes = if let Some(bytes) = pending {
        bytes
    } else {
        let bytes = commit.encode()?;
        if let Some(prepared) = prepared {
            region.region_state.stage_archive(prepared);
        }
        let start = trace::now();
        let _decide =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ArchiveDecide);
        let response = runtime
            .block_on(region.write_region(RaftAppRequest::DecideArchive {
                commit_bytes: bytes.clone(),
            }))
            .map_err(|error| error.to_string())?;
        match response {
            RaftAppResponse::ArchiveDecision(Ok(hash))
                if hash == crate::model::objects::digest(&bytes) => {}
            RaftAppResponse::ArchiveDecision(Err(error)) => return Err(error.to_string()),
            _ => return Err("unexpected Region archive decision response".into()),
        }
        trace::record(
            "decide",
            region_id,
            revision,
            start,
            bytes.len() as u64,
            seq,
        );
        crate::support::failpoint::crash("journal-after-decide");
        bytes
    };
    let namespace = &commit.namespace;
    // Make the local copy available before ConfirmArchiveCommit switches
    // reads to this segment. The archive directory remains authoritative.
    let start = trace::now();
    let reader = service
        .archive_reader
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    if let Some(reader) = reader {
        reader.retain_journal_segment(store, &commit.segment, &segment);
    }
    trace::record(
        "cache_retain",
        region_id,
        revision,
        start,
        segment.len() as u64,
        seq,
    );
    drop(segment);
    let key = namespace.commit_key(commit.revision)?;
    let start = trace::now();
    store.put_immutable(&key, &commit_bytes)?;
    trace::record(
        "commit_put",
        region_id,
        revision,
        start,
        commit_bytes.len() as u64,
        seq,
    );
    let start = trace::now();
    if store
        .read_optional(&key, journal::MAX_COMMIT_BYTES)?
        .as_deref()
        != Some(commit_bytes.as_slice())
    {
        return Err("published ArchiveCommit bytes disagree with Raft decision".into());
    }
    trace::record(
        "commit_readback",
        region_id,
        revision,
        start,
        commit_bytes.len() as u64,
        seq,
    );
    crate::support::failpoint::crash("journal-after-commit");
    let hash = crate::model::objects::digest(&commit_bytes);
    let start = trace::now();
    let confirm_timer =
        crate::support::timing::Timer::start(crate::support::timing::Phase::ArchiveConfirm);
    let guard = region
        .archive_publish_lock
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    trace::record("confirm_lock", region_id, revision, start, 0, seq);
    let start = trace::now();
    let response = runtime
        .block_on(region.write_region(RaftAppRequest::ConfirmArchiveCommit {
            decision_digest: hash,
        }))
        .map_err(|error| error.to_string())?;
    match response {
        RaftAppResponse::ArchiveConfirmed(Ok(confirmed)) if confirmed == hash => {}
        RaftAppResponse::ArchiveConfirmed(Err(error)) => return Err(error.to_string()),
        _ => return Err("unexpected Region archive confirmation response".into()),
    }
    trace::record("confirm_raft", region_id, revision, start, 0, seq);
    drop(confirm_timer);
    drop(guard);
    if matches!(mode, ArchiveMode::Pipeline) {
        region
            .archive_status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .completed_batches += 1;
    }
    if crate::support::failpoint::active("journal-after-local-prune-batch") {
        // Keep the test process alive until the owned asynchronous worker reaches the crash boundary.
        let until = Instant::now() + Duration::from_secs(10);
        while Instant::now() < until {
            std::thread::sleep(Duration::from_millis(1));
        }
        return Err("local journal prune crash boundary was not reached".into());
    }
    crate::support::failpoint::crash("journal-after-confirm");
    // Ownership handoff only: no recovery I/O, replay or publication on the archiver.
    region
        .recovery_queue
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .offer(
            commit.clone(),
            archived_events,
            region.journal_maintenance.recovery_queue_bytes,
        );
    Ok(ArchiveResult {
        revision: commit.revision,
        archived_region_seq: commit.last_seq,
        commit_digest: hash,
        segment: commit.segment,
    })
}
