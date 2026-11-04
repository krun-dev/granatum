//! Archive lock serializes root publication; SQL commits continue while S3 objects are built.
use super::*;
use crate::formats::recovery::{RecoveryRoot, RecoveryState};
use crate::storage::recovery as remote;

pub(super) fn update_recovery_root(
    region: &RegionService,
    handle: &Handle,
    store: &dyn crate::storage::objects::ObjectStore,
    namespace: &crate::formats::journal::Namespace,
    force: bool,
    batch: Option<(&crate::formats::journal::ArchiveCommit, &[Vec<u8>])>,
) -> Result<Option<RecoveryRoot>, String> {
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
    if let Some((commit, events)) = batch {
        if state.cursor.revision + 1 == commit.revision {
            state.apply_archive(commit, events)?;
        }
    }
    remote::advance_to_bounded(
        store,
        &mut state,
        Some(journal.archive_revision),
        if force {
            usize::MAX
        } else {
            region.journal_maintenance.recovery_catchup_batches
        },
    )?;
    if state.cursor.revision < journal.archive_revision {
        // Do not make the next archive wait for the entire historical replay.
        // Keep bounded progress, release the archive lock, and finish on later
        // turns. A partially caught-up projection is never published.
        *cache = Some(state);
        return Ok(previous);
    }
    if state.cursor.seq != journal.archived_seq
        || state.cursor.commit_digest != journal.archive_commit_digest
    {
        return Err("RecoveryRoot projection is not at confirmed cursor".into());
    }
    let due = force
        || previous
            .as_ref()
            .is_none_or(|r| state.cursor.time.saturating_sub(r.cursor.time) >= 60_000_000);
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
