//! Immutable Segment upload and Decide/Confirm publication.
use super::*;
use crate::formats::journal::{self, ArchiveCommit, ArchiveResult, JournalState};

struct Segment {
    commit: ArchiveCommit,
    bytes: Vec<u8>,
    events: Vec<Vec<u8>>,
    prepared: Option<journal::PreparedArchive>,
    anchors: journal::AnchorMap,
}

impl Segment {
    fn build(
        namespace: &journal::Namespace,
        previous: &JournalState,
        events: Vec<Vec<u8>>,
        anchors: journal::AnchorMap,
    ) -> Result<Self, String> {
        let _build =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ArchiveBuild);
        let (bytes, prepared) =
            journal::prepare_archive_with_anchors(namespace, previous, &events, &anchors)?;
        Ok(Self {
            commit: prepared.commit.clone(),
            bytes,
            events,
            prepared: Some(prepared),
            anchors,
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
        let _upload =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ArchiveUpload);
        store.put_immutable(&self.commit.segment.key, &self.bytes)?;
        crate::support::timing::bytes(
            crate::support::timing::Phase::ArchiveUpload,
            self.bytes.len(),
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
    let batch = handle
        .block_on(async {
            region.linearizable_region().await?;
            region
                .region_state
                .journal_batch_with_target(region.journal_maintenance.batch_bytes)
                .await
        })
        .map_err(|error| error.to_string())?;
    if let Some(pending) = batch.state.pending {
        let commit = ArchiveCommit::decode(&pending.bytes)?;
        if commit.namespace != namespace {
            return Err("pending archive namespace mismatch".into());
        }
        let segment = store
            .read_optional(&commit.segment.key, journal::MAX_SEGMENT_BYTES)?
            .ok_or("pending archive Segment is missing")?;
        let events = journal::decode_segment(&segment, &commit)?;
        let anchors = journal::segment_anchors(&segment, &commit)?;
        let segment = Segment {
            anchors,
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
    let first = Segment::build(&namespace, &batch.state, batch.events, batch.anchors)?;
    let minimum = region.journal_maintenance.batch_bytes / 2;
    // Admission charges decoded work. A small encoded segment can release a
    // large backlog, or end early because its independent dictionaries are full.
    // Neither case may disable overlap with the next segment.
    let work = first.prepared.as_ref().expect("new segment").event_bytes;
    let exhausted = first.commit.last_seq == batch.state.region_seq;
    if matches!(mode, ArchiveMode::One) || (exhausted && work < minimum as u64) {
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
                    if available >= minimum as u64 {
                        let input = handle
                            .block_on(region.region_state.journal_batch_after(
                                region.journal_maintenance.batch_bytes,
                                Some(cursor.archived_seq),
                            ))
                            .map_err(|e| e.to_string())?;
                        if !input.events.is_empty() {
                            let segment =
                                Segment::build(namespace, &cursor, input.events, input.anchors)?;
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
        anchors,
    } = segment;
    let commit_bytes = if let Some(bytes) = pending {
        bytes
    } else {
        let bytes = commit.encode()?;
        if let Some(prepared) = prepared {
            region.region_state.stage_archive(prepared);
        }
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
        crate::support::failpoint::crash("journal-after-decide");
        bytes
    };
    let namespace = &commit.namespace;
    // Make the local copy available before ConfirmArchiveCommit switches
    // reads to this segment. The archive directory remains authoritative.
    let reader = service
        .archive_reader
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    if let Some(reader) = reader {
        reader.retain_journal_segment(store, &commit.segment, &segment);
    }
    drop(segment);
    let key = namespace.commit_key(commit.revision)?;
    store.put_immutable(&key, &commit_bytes)?;
    if store
        .read_optional(&key, journal::MAX_COMMIT_BYTES)?
        .as_deref()
        != Some(commit_bytes.as_slice())
    {
        return Err("published ArchiveCommit bytes disagree with Raft decision".into());
    }
    crate::support::failpoint::crash("journal-after-commit");
    let hash = crate::model::objects::digest(&commit_bytes);
    let confirm_timer =
        crate::support::timing::Timer::start(crate::support::timing::Phase::ArchiveConfirm);
    let guard = region
        .archive_publish_lock
        .lock()
        .unwrap_or_else(|e| e.into_inner());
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
            anchors,
            region.journal_maintenance.recovery_queue_bytes,
        );
    Ok(ArchiveResult {
        revision: commit.revision,
        archived_region_seq: commit.last_seq,
        commit_digest: hash,
        segment: commit.segment,
    })
}
