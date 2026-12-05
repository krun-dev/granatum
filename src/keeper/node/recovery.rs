//! Independent recovery projection; archive publication pauses only for the Raft prepare boundary.
use super::*;
use crate::formats::recovery::{RecoveryRoot, RecoveryState};
use crate::storage::recovery as remote;

/// Disposable handoff cache. Queue pressure never delays archive confirmation.
/// The worker owns at most one additional batch outside this byte budget.
#[derive(Default)]
pub(super) struct RecoveryQueue {
    batches: std::collections::VecDeque<(
        crate::formats::journal::ArchiveCommit,
        Vec<Vec<u8>>,
        crate::formats::journal::AnchorMap,
    )>,
    bytes: usize,
}
impl RecoveryQueue {
    pub(super) fn offer(
        &mut self,
        commit: crate::formats::journal::ArchiveCommit,
        events: Vec<Vec<u8>>,
        anchors: crate::formats::journal::AnchorMap,
        limit: usize,
    ) {
        let bytes: usize = events.iter().map(Vec::len).sum::<usize>()
            + anchors.values().map(|(_, b)| b.len()).sum::<usize>();
        if bytes > limit || self.bytes.saturating_add(bytes) > limit {
            return;
        }
        self.bytes += bytes;
        self.batches.push_back((commit, events, anchors));
    }
    fn take(
        &mut self,
        revision: u64,
    ) -> Option<(
        crate::formats::journal::ArchiveCommit,
        Vec<Vec<u8>>,
        crate::formats::journal::AnchorMap,
    )> {
        while self
            .batches
            .front()
            .is_some_and(|(c, _, _)| c.revision < revision)
        {
            let (_, events, anchors) = self.batches.pop_front().unwrap();
            self.bytes -= events.iter().map(Vec::len).sum::<usize>()
                + anchors.values().map(|(_, b)| b.len()).sum::<usize>();
        }
        if self
            .batches
            .front()
            .is_some_and(|(c, _, _)| c.revision == revision)
        {
            let batch = self.batches.pop_front().unwrap();
            self.bytes -= batch.1.iter().map(Vec::len).sum::<usize>()
                + batch.2.values().map(|(_, b)| b.len()).sum::<usize>();
            Some(batch)
        } else {
            None
        }
    }
}

pub(super) fn update_recovery_root(
    region: &RegionService,
    handle: &Handle,
    store: &dyn crate::storage::objects::ObjectStore,
    namespace: &crate::formats::journal::Namespace,
    force: bool,
) -> Result<Option<RecoveryRoot>, String> {
    let _serial = region
        .recovery_lock
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _timing = crate::support::timing::Timer::start(crate::support::timing::Phase::Recovery);
    handle
        .block_on(region.linearizable_region())
        .map_err(|e| e.to_string())?;
    let mut publication = handle.block_on(region.region_state.recovery_publication())?;
    if let Some(bytes) = publication.pending.clone() {
        let root = RecoveryRoot::decode(&bytes)?;
        let previous = publication
            .current
            .as_ref()
            .map(|b| RecoveryRoot::decode(b))
            .transpose()?;
        remote::publish_root(store, &root, previous.as_ref())?;
        confirm(region, handle, &bytes)?;
        publication = handle.block_on(region.region_state.recovery_publication())?;
    }
    let journal = handle.block_on(region.region_state.journal_state())?;
    if journal.archived_seq == 0 {
        return Ok(None);
    }
    let previous = publication
        .current
        .as_ref()
        .map(|b| RecoveryRoot::decode(b))
        .transpose()?;
    let mut cache = region
        .recovery_cache
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let mut state = match cache.take() {
        Some(state) => state,
        None => match &previous {
            Some(root) => remote::checkpoint(store, root)?,
            None => RecoveryState::empty(namespace.clone()),
        },
    };
    let remote_budget = if force {
        usize::MAX
    } else {
        region.journal_maintenance.recovery_catchup_batches
    };
    let queued_budget = if force { usize::MAX } else { 64 };
    let mut remote_used = 0usize;
    let mut queued_used = 0usize;
    while state.cursor.revision < journal.archive_revision {
        let next = state.cursor.revision + 1;
        let batch = region
            .recovery_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take(next);
        // Only confirmed archive batches enter the queue. A dropped/missing batch
        // is reconstructed through immutable S3 history, including after restart.
        if let Some((commit, events, anchors)) = batch {
            state.apply_archive_with_anchors(&commit, &events, &anchors)?;
            queued_used += 1;
            if queued_used >= queued_budget {
                break;
            }
        } else {
            if remote_used >= remote_budget {
                break;
            }
            remote::advance_to_bounded(store, &mut state, Some(next), 1)?;
            remote_used += 1;
        }
    }
    if state.cursor.revision < journal.archive_revision {
        // Retain bounded progress for the next recovery turn. A partially
        // caught-up projection is never published; no archive lock is held.
        *cache = Some(state);
        return Ok(previous);
    }
    if state.cursor.seq != journal.archived_seq
        || state.cursor.commit_digest != journal.archive_commit_digest
    {
        return Err("RecoveryRoot projection is not at confirmed cursor".into());
    }
    let due = force
        || previous.as_ref().is_none_or(|r| {
            state.cursor.time.saturating_sub(r.cursor.time)
                >= region
                    .journal_maintenance
                    .recovery_checkpoint_interval
                    .as_micros() as i64
        });
    if !due || previous.as_ref().is_some_and(|r| r.cursor == state.cursor) {
        *cache = Some(state);
        return Ok(previous);
    }
    let checkpoint = remote::write_checkpoint(store, &state)?;
    crate::support::failpoint::crash("recovery-after-checkpoint");
    let root = RecoveryRoot {
        namespace: namespace.clone(),
        generation: previous.as_ref().map_or(1, |r| r.generation + 1),
        checkpoint,
        cursor: state.cursor.clone(),
        previous: previous.as_ref().map(RecoveryRoot::reference).transpose()?,
    };
    let bytes = root.encode()?;
    // Protect the exact-cut recheck and Raft prepare against archive confirmation.
    let archive_guard = region
        .archive_publish_lock
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let current = handle.block_on(region.region_state.journal_state())?;
    if current.archive_revision != state.cursor.revision {
        *cache = Some(state);
        if force {
            return Err("archive advanced during recovery checkpoint; retry for a new cut".into());
        }
        return Ok(previous);
    }
    let response = handle
        .block_on(region.write_region(RaftAppRequest::PrepareRecoveryRoot {
            bytes: bytes.clone(),
        }))
        .map_err(|e| e.to_string())?;
    match response {
        RaftAppResponse::RecoveryRoot(Ok(hash))
            if hash == crate::model::objects::digest(&bytes) => {}
        RaftAppResponse::RecoveryRoot(Err(e)) => return Err(e.to_string()),
        _ => return Err("unexpected RecoveryRoot prepare response".into()),
    }
    drop(archive_guard);
    crate::support::failpoint::crash("recovery-after-prepare");
    remote::publish_root(store, &root, previous.as_ref())?;
    confirm(region, handle, &bytes)?;
    *cache = Some(state);
    Ok(Some(root))
}
fn confirm(region: &RegionService, handle: &Handle, bytes: &[u8]) -> Result<(), String> {
    let digest = crate::model::objects::digest(bytes);
    match handle
        .block_on(region.write_region(RaftAppRequest::ConfirmRecoveryRoot { digest }))
        .map_err(|e| e.to_string())?
    {
        RaftAppResponse::RecoveryRoot(Ok(hash)) if hash == digest => {}
        RaftAppResponse::RecoveryRoot(Err(e)) => return Err(e.to_string()),
        _ => return Err("unexpected RecoveryRoot confirm response".into()),
    }
    crate::support::failpoint::crash("recovery-after-confirm");
    Ok(())
}
