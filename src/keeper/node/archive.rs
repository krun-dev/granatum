//! Immutable Segment upload and Decide/Confirm publication.
use super::*;
use crate::formats::journal::{self, ArchiveCommit, ArchiveResult, JournalState};

struct Segment {
    commit: ArchiveCommit,
    bytes: Vec<u8>,
    events: Vec<Vec<u8>>,
}

impl Segment {
    fn build(
        namespace: &journal::Namespace,
        previous: &JournalState,
        events: Vec<Vec<u8>>,
    ) -> Result<Self, String> {
        let _build =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ArchiveBuild);
        if events.is_empty() {
            return Err("cannot build an empty archive Segment".into());
        }
        let first_seq = previous
            .archived_seq
            .checked_add(1)
            .ok_or("archive sequence overflow")?;
        let last_seq = first_seq
            .checked_add(events.len() as u64 - 1)
            .ok_or("archive sequence overflow")?;
        let (bytes, (event_range_digest, last_event_digest, watermarks)) =
            journal::build_segment_with_summary(namespace, previous.segment_digest, &events)?;
        let digest = crate::model::objects::digest(&bytes);
        let commit = ArchiveCommit {
            namespace: namespace.clone(),
            revision: previous
                .archive_revision
                .checked_add(1)
                .ok_or("archive revision overflow")?,
            previous_commit_digest: previous.archive_commit_digest,
            previous_segment_digest: previous.segment_digest,
            first_seq,
            last_seq,
            first_previous_event_digest: previous.archived_event_digest,
            last_event_digest,
            event_range_digest,
            stream_summary_digest: journal::summary_digest(&watermarks),
            segment: crate::model::objects::ObjectRef {
                key: namespace.segment_key(first_seq, last_seq, digest)?,
                size: bytes.len() as u64,
                digest,
            },
        };
        Ok(Self {
            commit,
            bytes,
            events,
        })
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
        let segment = Segment {
            commit,
            bytes: segment,
            events,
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
    let minimum = region.journal_maintenance.batch_bytes / 2;
    if matches!(mode, ArchiveMode::One) || batch_bytes < minimum {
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

    // A Segment includes its predecessor's digest. Assemble the next one
    // against the immutable predecessor while its upload is in flight.
    let mut cursor = batch.state;
    cursor.archived_seq = first.commit.last_seq;
    cursor.archived_event_digest = first.commit.last_event_digest;
    cursor.archive_revision = first.commit.revision;
    cursor.archive_commit_digest = crate::model::objects::digest(&first.commit.encode()?);
    cursor.segment_digest = first.commit.segment.digest;
    std::thread::scope(|scope| {
        let (publishing, first_finished) = std::sync::mpsc::channel::<()>();
        let region = region.as_ref();
        let namespace = &namespace;
        let next = scope.spawn(move || -> Result<Option<Segment>, String> {
            loop {
                let state = handle.block_on(region.region_state.journal_state())?;
                if state.archived_seq >= cursor.archived_seq {
                    break;
                }
                if state.unarchived_bytes.saturating_sub(batch_bytes as u64) >= minimum as u64 {
                    let input = handle
                        .block_on(region.region_state.journal_batch_after(
                            region.journal_maintenance.batch_bytes,
                            Some(cursor.archived_seq),
                        ))
                        .map_err(|error| error.to_string())?;
                    if !input.events.is_empty() {
                        return Segment::build(namespace, &cursor, input.events)?
                            .upload(store)
                            .map(Some);
                    }
                }
                if !matches!(
                    first_finished.recv_timeout(region.journal_maintenance.admission_poll),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                ) {
                    break;
                }
            }
            Ok(None)
        });
        let published = first
            .upload(store)
            .and_then(|first| publish(service, region, handle, store, first, None, mode));
        drop(publishing);
        // A failed first publication cannot authorize a successor. Joining also
        // bounds the lifetime of any immutable upload already in flight.
        let staged = next.join().map_err(|_| "archive upload panicked");
        let published = published?;
        match staged?? {
            Some(next) => publish(service, region, handle, store, next, None, mode).map(Some),
            None => Ok(Some(published)),
        }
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
    } = segment;
    let commit_bytes = if let Some(bytes) = pending {
        bytes
    } else {
        let bytes = commit.encode()?;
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
            region.journal_maintenance.recovery_queue_bytes,
        );
    Ok(ArchiveResult {
        revision: commit.revision,
        archived_region_seq: commit.last_seq,
        commit_digest: hash,
        segment: commit.segment,
    })
}
