//! 只通过已知对象键恢复，不依赖本地文件、LIST 或未确认的 Segment。
use crate::formats::journal::{self, ArchiveCommit, Namespace, RegionEvent};
use crate::formats::recovery::*;
use crate::model::objects::{digest, ObjectRef};
use crate::storage::objects::ObjectStore;

pub fn read_reference(
    store: &dyn ObjectStore,
    reference: &ObjectRef,
    limit: usize,
) -> Result<Vec<u8>, String> {
    if reference.size > limit as u64 {
        return Err("recovery object exceeds limit".into());
    }
    let bytes = store
        .read_optional(&reference.key, limit)?
        .ok_or("RecoveryRoot dependency is missing")?;
    if bytes.len() as u64 != reference.size || digest(&bytes) != reference.digest {
        return Err("recovery object reference mismatch".into());
    }
    Ok(bytes)
}
pub fn read_root(store: &dyn ObjectStore, reference: &ObjectRef) -> Result<RecoveryRoot, String> {
    let root = RecoveryRoot::decode(&read_reference(store, reference, MAX_ROOT)?)?;
    if root.reference()? != *reference {
        return Err("RecoveryRoot key/reference mismatch".into());
    }
    Ok(root)
}
pub fn current_root(
    store: &dyn ObjectStore,
    namespace: &Namespace,
) -> Result<Option<RecoveryRoot>, String> {
    let Some(bytes) = store.read_optional(&pointer_key(namespace)?, MAX_ROOT)? else {
        return Ok(None);
    };
    let root = read_root(store, &decode_pointer(&bytes)?)?;
    if root.namespace != *namespace {
        return Err("RecoveryRoot namespace mismatch".into());
    }
    Ok(Some(root))
}
pub fn checkpoint(store: &dyn ObjectStore, root: &RecoveryRoot) -> Result<RecoveryState, String> {
    let _timing = crate::support::timing::Timer::start(crate::support::timing::Phase::RecoveryLoad);
    let state = RecoveryState::decode(&read_reference(store, &root.checkpoint, MAX_CHECKPOINT)?)?;
    if state.namespace != root.namespace || state.cursor != root.cursor {
        return Err("checkpoint and RecoveryRoot cuts disagree".into());
    }
    Ok(state)
}
pub fn write_checkpoint(
    store: &dyn ObjectStore,
    state: &RecoveryState,
) -> Result<ObjectRef, String> {
    let _timing =
        crate::support::timing::Timer::start(crate::support::timing::Phase::RecoveryPublish);
    let bytes = state.encode()?;
    let reference = checkpoint_reference(state, &bytes)?;
    store.put_immutable(&reference.key, &bytes)?;
    Ok(reference)
}
pub fn publish_root(
    store: &dyn ObjectStore,
    root: &RecoveryRoot,
    expected: Option<&RecoveryRoot>,
) -> Result<(), String> {
    let _timing =
        crate::support::timing::Timer::start(crate::support::timing::Phase::RecoveryPublish);
    let bytes = root.encode()?;
    let reference = root.reference()?;
    store.put_immutable(&reference.key, &bytes)?;
    crate::support::failpoint::crash("recovery-after-root-object");
    let expected = expected
        .map(|r| encode_pointer(&r.reference()?))
        .transpose()?;
    let pointer = encode_pointer(&reference)?;
    let key = pointer_key(&root.namespace)?;
    if !store.compare_and_swap(&key, expected.as_deref(), &pointer)?
        && store.read_optional(&key, MAX_ROOT)?.as_deref() != Some(pointer.as_slice())
    {
        return Err("RecoveryRoot CAS conflict; a different publisher advanced the pointer".into());
    }
    crate::support::failpoint::crash("recovery-after-root-cas");
    Ok(())
}
type ArchivedBatch = (ArchiveCommit, Vec<Vec<u8>>, journal::AnchorMap);
fn read_next(
    store: &dyn ObjectStore,
    state: &RecoveryState,
) -> Result<Option<ArchivedBatch>, String> {
    let _timing = crate::support::timing::Timer::start(crate::support::timing::Phase::RecoveryLoad);
    let key = state.namespace.commit_key(
        state
            .cursor
            .revision
            .checked_add(1)
            .ok_or("archive revision overflow")?,
    )?;
    let Some(bytes) = store.read_optional(&key, journal::MAX_COMMIT_BYTES)? else {
        return Ok(None);
    };
    let commit = ArchiveCommit::decode(&bytes)?;
    state.check_next(&commit)?;
    let segment = read_reference(store, &commit.segment, journal::MAX_SEGMENT_BYTES)?;
    let events = journal::decode_segment(&segment, &commit)?;
    let anchors = journal::segment_anchors(&segment, &commit)?;
    Ok(Some((commit, events, anchors)))
}
pub fn advance_to(
    store: &dyn ObjectStore,
    state: &mut RecoveryState,
    revision: Option<u64>,
) -> Result<(), String> {
    advance_to_bounded(store, state, revision, usize::MAX).map(|_| ())
}

/// Advance at most this many archived segments. The caller retains the state
/// between turns; the target cut must be reached before publishing a new root.
pub fn advance_to_bounded(
    store: &dyn ObjectStore,
    state: &mut RecoveryState,
    revision: Option<u64>,
    max_batches: usize,
) -> Result<usize, String> {
    if revision.is_some_and(|r| r < state.cursor.revision) {
        return Err("recovery cursor is ahead of confirmed archive".into());
    }
    let mut batches = 0;
    while batches < max_batches && revision.is_none_or(|r| state.cursor.revision < r) {
        let Some((commit, events, anchors)) = read_next(store, state)? else {
            if revision.is_some() {
                return Err("confirmed archive revision is missing".into());
            }
            break;
        };
        state.apply_archive_with_anchors(&commit, &events, &anchors)?;
        batches += 1;
    }
    Ok(batches)
}
pub fn retention_secs_from_env() -> Result<u64, String> {
    let seconds = match std::env::var("GRANATUM_PITR_RETENTION_SECS") {
        Ok(s) => s.parse().map_err(|_| "invalid PITR retention")?,
        Err(std::env::VarError::NotPresent) => DEFAULT_RETENTION_SECS,
        Err(_) => return Err("invalid PITR retention".into()),
    };
    if !(60..=DEFAULT_RETENTION_SECS).contains(&seconds) {
        return Err("PITR retention must be between 60 seconds and 30 days".into());
    }
    Ok(seconds)
}
/// 历史恢复只接纳已经归档的完整事务；每个 Region 使用单调提交时间。
/// target_cluster 必须是全新的命名空间。原集群不受影响，路由切换由调用方控制。
pub fn prepare_restore(
    store: &dyn ObjectStore,
    source: &Namespace,
    target_cluster: &str,
    target_time: Option<i64>,
    now: i64,
    retention_secs: u64,
) -> Result<(RecoveryState, RecoveryRoot), String> {
    let restore_started = std::time::Instant::now();
    if !(60..=DEFAULT_RETENTION_SECS).contains(&retention_secs) {
        return Err("invalid PITR retention".into());
    }
    if target_time
        .is_some_and(|t| t > now || t < now.saturating_sub((retention_secs * 1_000_000) as i64))
    {
        return Err("PitrOutsideRetentionWindow".into());
    }
    let target = Namespace {
        cluster_id: target_cluster.to_owned(),
        ..source.clone()
    };
    target.prefix()?;
    if target == *source
        || current_root(store, &target)?.is_some()
        || store
            .read_optional(&target.commit_key(1)?, journal::MAX_COMMIT_BYTES)?
            .is_some()
    {
        return Err("restore requires a fresh target cluster namespace".into());
    }
    let _borrow_guard =
        super::history_gc::begin_borrow(store, source, &target, now, retention_secs)?;
    let latest = match current_root(store, source)? {
        Some(root) => root,
        None => {
            // Offline bootstrap before the first pointer publication. Keep an
            // immutable source anchor so a restored cluster retains its PITR lineage.
            let mut state = RecoveryState::empty(source.clone());
            advance_to(store, &mut state, None)?;
            if state.cursor.seq == 0 {
                return Err("source has no adopted archive history".into());
            }
            let root = RecoveryRoot {
                namespace: source.clone(),
                generation: 1,
                checkpoint: write_checkpoint(store, &state)?,
                cursor: state.cursor,
                previous: None,
            };
            let reference = root.reference()?;
            store.put_immutable(&reference.key, &root.encode()?)?;
            root
        }
    };
    let source_floors = checkpoint(store, &latest)?
        .streams
        .into_iter()
        .map(|(key, stream)| (key, stream.head.retention.gc_floor))
        .collect::<std::collections::BTreeMap<_, _>>();
    let lineage = Some(latest.reference()?);
    let generation = latest
        .generation
        .checked_add(1)
        .ok_or("RecoveryRoot generation overflow")?;
    let mut selected = latest;
    let mut state = loop {
        let root = selected;
        if target_time.is_none_or(|t| root.cursor.time <= t) {
            break checkpoint(store, &root)?;
        }
        match &root.previous {
            Some(reference) => {
                let parent = read_root(store, reference)?;
                if parent.generation >= root.generation
                    || (parent.namespace == root.namespace && parent.cursor.time > root.cursor.time)
                {
                    return Err("RecoveryRoot lineage regressed".into());
                }
                selected = parent;
            }
            None => break RecoveryState::empty(root.namespace.clone()),
        }
    };
    while let Some((commit, events, anchors)) = read_next(store, &state)? {
        let take = events
            .iter()
            .take_while(|bytes| {
                target_time.is_none_or(|t| {
                    RegionEvent::decode(bytes).is_ok_and(|e| e.committed_at_micros <= t)
                })
            })
            .count();
        if take == events.len() {
            state.apply_archive_with_anchors(&commit, &events, &anchors)?;
            continue;
        }
        if take > 0 {
            let events = &events[..take];
            let segment = journal::build_segment_with_anchors(
                &target,
                state.cursor.segment_digest,
                events,
                &anchors,
            )?;
            let (event_range_digest, last_event_digest, watermarks) =
                journal::summarize(events, state.cursor.seq + 1, state.cursor.event_digest)?;
            let partial = ArchiveCommit {
                namespace: target.clone(),
                revision: state.cursor.revision + 1,
                previous_commit_digest: state.cursor.commit_digest,
                previous_segment_digest: state.cursor.segment_digest,
                first_seq: state.cursor.seq + 1,
                last_seq: state.cursor.seq + take as u64,
                first_previous_event_digest: state.cursor.event_digest,
                last_event_digest,
                event_range_digest,
                stream_summary_digest: journal::summary_digest(&watermarks),
                segment: ObjectRef {
                    key: target.segment_key(
                        state.cursor.seq + 1,
                        state.cursor.seq + take as u64,
                        digest(&segment),
                    )?,
                    size: segment.len() as u64,
                    digest: digest(&segment),
                },
            };
            // Segment headers bind Region/incarnation, not the cluster prefix.
            journal::decode_segment(&segment, &partial)?;
            store.put_immutable(&partial.segment.key, &segment)?;
            state.namespace = target.clone();
            state.apply_archive_with_anchors(&partial, events, &anchors)?;
        }
        break;
    }
    if state.streams.is_empty() || state.cursor.seq == 0 {
        return Err("PitrBeforeDatabaseCreation".into());
    }
    state.namespace = target;
    for (key, stream) in &mut state.streams {
        // Recovery starts a new authority domain. Historical session tokens
        // are not live clients; the source GC floor remains a physical fact.
        stream.head.writer_owner = [0; 32];
        stream.head.retention.views.clear();
        stream.head.retention.gc_floor = stream
            .head
            .retention
            .gc_floor
            .max(*source_floors.get(key).unwrap_or(&0));
        if stream.head.retention.gc_floor > stream.head.commit_lsn {
            return Err("PITR cut precedes collected history".into());
        }
        stream
            .head
            .rotate_wal_session(stream.head.commit_lsn, stream.head.commit_digest)?;
        stream.head.wal_generation = stream
            .head
            .wal_generation
            .checked_add(1)
            .ok_or("WAL generation overflow")?;
        stream.head.validate()?;
    }
    let reference = write_checkpoint(store, &state)?;
    let root = RecoveryRoot {
        namespace: state.namespace.clone(),
        generation,
        checkpoint: reference,
        cursor: state.cursor.clone(),
        previous: lineage,
    };
    let finished_at = now
        .saturating_add(i64::try_from(restore_started.elapsed().as_micros()).unwrap_or(i64::MAX));
    super::history_gc::finish_borrow(store, source, &root, finished_at, &_borrow_guard)?;
    publish_root(store, &root, None)?;
    Ok((state, root))
}

#[cfg(test)]
mod tests;
