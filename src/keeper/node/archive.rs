//! Immutable Segment upload and Decide/Confirm publication.
use super::*;
pub(super) fn archive_region(
    service: &KeeperService,
    handle: &Handle,
    namespace: crate::formats::journal::Namespace,
    store: &dyn crate::storage::objects::ObjectStore,
) -> Result<Option<crate::formats::journal::ArchiveResult>, String> {
    use crate::formats::journal::{self, ArchiveCommit, ArchiveResult};
    let _timing = crate::support::timing::Timer::start(crate::support::timing::Phase::Archive);
    let region = service
        .region(namespace.region_id)
        .map_err(|e| e.to_string())?;
    if namespace.cluster_id != service.cluster_id || namespace.incarnation != region.incarnation {
        return Err("archive namespace does not belong to this Keeper".into());
    }
    region.region_state.resume_journal_pruning()?;
    let runtime = handle;
    let _archive = region
        .archive_lock
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let batch = runtime
        .block_on(async {
            region.linearizable_region().await?;
            region
                .region_state
                .journal_batch_with_target(region.journal_maintenance.batch_bytes)
                .await
        })
        .map_err(|error| error.to_string())?;
    let (commit_bytes, archived_events, segment) = if let Some(pending) = batch.state.pending {
        let commit = ArchiveCommit::decode(&pending.bytes)?;
        if commit.namespace != namespace {
            return Err("pending archive namespace mismatch".into());
        }
        let segment = store
            .read_optional(&commit.segment.key, journal::MAX_SEGMENT_BYTES)?
            .ok_or("pending archive Segment is missing")?;
        let events = journal::decode_segment(&segment, &commit)?;
        (pending.bytes, events, segment)
    } else {
        if batch.events.is_empty() {
            return Ok(None);
        }
        let first_seq = batch
            .state
            .archived_seq
            .checked_add(1)
            .ok_or("archive sequence overflow")?;
        let last_seq = first_seq
            .checked_add(batch.events.len() as u64 - 1)
            .ok_or("archive sequence overflow")?;
        let build_timer =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ArchiveBuild);
        let (segment, (event_range_digest, last_event_digest, watermarks)) =
            journal::build_segment_with_summary(
                &namespace,
                batch.state.segment_digest,
                &batch.events,
            )?;
        let segment_digest = crate::model::objects::digest(&segment);
        let commit = ArchiveCommit {
            namespace: namespace.clone(),
            revision: batch
                .state
                .archive_revision
                .checked_add(1)
                .ok_or("archive revision overflow")?,
            previous_commit_digest: batch.state.archive_commit_digest,
            previous_segment_digest: batch.state.segment_digest,
            first_seq,
            last_seq,
            first_previous_event_digest: batch.state.archived_event_digest,
            last_event_digest,
            event_range_digest,
            stream_summary_digest: journal::summary_digest(&watermarks),
            segment: crate::model::objects::ObjectRef {
                key: namespace.segment_key(first_seq, last_seq, segment_digest)?,
                size: segment.len() as u64,
                digest: segment_digest,
            },
        };
        let bytes = commit.encode()?;
        drop(build_timer);
        {
            let _upload =
                crate::support::timing::Timer::start(crate::support::timing::Phase::ArchiveUpload);
            store.put_immutable(&commit.segment.key, &segment)?;
            crate::support::timing::bytes(
                crate::support::timing::Phase::ArchiveUpload,
                segment.len(),
            );
        }
        crate::support::failpoint::crash("journal-after-segment");
        let decide_timer =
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
        drop(decide_timer);
        crate::support::failpoint::crash("journal-after-decide");
        (bytes, batch.events, segment)
    };
    let commit = ArchiveCommit::decode(&commit_bytes)?;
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
    Ok(Some(ArchiveResult {
        revision: commit.revision,
        archived_region_seq: commit.last_seq,
        commit_digest: hash,
        segment: commit.segment,
    }))
}
