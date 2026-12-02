//! Region journal batching and archive decisions.
use super::*;
impl PersistentStateMachine {
    #[cfg(test)]
    pub(crate) async fn set_journal_backlog_for_test(&self, bytes: u64) {
        let mut state = self.state.write().await;
        let GroupState::Region(region) = &mut state.group else {
            panic!("not a Region")
        };
        region.journal.unarchived_bytes = bytes;
    }
    pub async fn journal_state(&self) -> Result<JournalState, String> {
        let state = self.state.read().await;
        match &state.group {
            GroupState::Region(region) => Ok(region.journal.clone()),
            GroupState::Meta { .. } => Err("Meta group has no Region journal".into()),
        }
    }

    pub async fn journal_batch(&self) -> Result<JournalBatch, RpcError> {
        self.journal_batch_with_target(journal::TARGET_SEGMENT_BYTES)
            .await
    }

    pub(crate) async fn journal_batch_with_target(
        &self,
        target: usize,
    ) -> Result<JournalBatch, RpcError> {
        self.journal_batch_after(target, None).await
    }

    /// Read the next contiguous batch after a staged or confirmed sequence.
    /// Publication always checks the actual Raft cursor before advancing it.
    pub(crate) async fn journal_batch_after(
        &self,
        target: usize,
        after: Option<u64>,
    ) -> Result<JournalBatch, RpcError> {
        if target == 0 || target > journal::TARGET_SEGMENT_BYTES {
            return Err(RpcError::Protocol("invalid archive batch target".into()));
        }
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err(RpcError::Protocol(
                "Meta group has no Region journal".into(),
            ));
        };
        let journal_state = region.journal.clone();
        if after
            .is_some_and(|seq| seq < journal_state.archived_seq || seq > journal_state.region_seq)
        {
            return Err(RpcError::Protocol(
                "archive batch starts outside the live journal".into(),
            ));
        }
        if after.is_none() && journal_state.pending.is_some() {
            return Ok(JournalBatch {
                anchors: BTreeMap::new(),
                state: journal_state,
                events: Vec::new(),
                exhausted: true,
            });
        }
        let tx = self
            .database
            .begin_read()
            .map_err(|e| RpcError::Protocol(e.to_string()))?;
        // The read transaction pins both the table roots and their payloads.
        // Let apply proceed while we scan and copy the immutable prefix.
        drop(state);
        let table = tx
            .open_table(JOURNAL_TABLE)
            .map_err(|e| RpcError::Protocol(e.to_string()))?;
        let first = after
            .unwrap_or(journal_state.archived_seq)
            .checked_add(1)
            .ok_or_else(|| RpcError::Protocol("journal sequence overflow".into()))?;
        let mut events = Vec::new();
        let mut budget = journal::SegmentBudget::new();
        let mut exhausted = true;
        let mut anchors = journal::AnchorMap::new();
        let mut anchor_bytes = 0;
        if first <= journal_state.region_seq {
            let lower = first.to_be_bytes();
            let upper = journal_state.region_seq.to_be_bytes();
            let mut rows = table
                .range(lower.as_slice()..=upper.as_slice())
                .map_err(|e| RpcError::Protocol(e.to_string()))?;
            for seq in first..=journal_state.region_seq {
                let (key, value) = rows
                    .next()
                    .ok_or_else(|| RpcError::Protocol("Region journal has a hole".into()))?
                    .map_err(|e| RpcError::Protocol(e.to_string()))?;
                if key.value() != seq.to_be_bytes() {
                    return Err(RpcError::Protocol("Region journal has a hole".into()));
                }
                let length = FileRef::decode(value.value())
                    .map_err(RpcError::Protocol)?
                    .length as usize;
                if !events.is_empty() && budget.event_bytes.saturating_add(length) > target {
                    exhausted = false;
                    break;
                }
                let event = self
                    .database
                    .files
                    .read(value.value())
                    .map_err(RpcError::Protocol)?;
                let extra = self
                    .archive_anchors_on(&tx, std::slice::from_ref(&event))
                    .map_err(RpcError::Protocol)?;
                let mut added = 0;
                let mut footer = 0;
                for (key, (_, bytes)) in &extra {
                    if !anchors.contains_key(key) {
                        added += bytes.len();
                        footer += 16 + bytes.len();
                    }
                }
                if anchor_bytes + added > journal::MAX_ARCHIVE_ANCHOR_BYTES
                    || !budget
                        .push_with_anchors(&event, footer)
                        .map_err(RpcError::Protocol)?
                {
                    if events.is_empty() {
                        return Err(RpcError::Protocol(
                            "single event exceeds Segment format limits".into(),
                        ));
                    }
                    exhausted = false;
                    break;
                }
                anchor_bytes += added;
                anchors.extend(extra);
                events.push(event);
            }
        }
        Ok(JournalBatch {
            anchors,
            state: journal_state,
            events,
            exhausted,
        })
    }

    /// A leader can reuse the projection computed while building the immutable
    /// segment. Other replicas and restart replay derive it from the journal.
    pub(crate) fn stage_archive(&self, archive: journal::PreparedArchive) {
        *self
            .staged_archive
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(archive);
    }

    pub(super) fn decide_archive_for_apply(
        &self,
        region: &mut RegionState,
        changes: &mut StateChanges,
        log_id: LogId,
        bytes: Vec<u8>,
    ) -> ApplyResult<[u8; 32]> {
        let commit = ArchiveCommit::decode(&bytes).map_err(RpcError::Protocol)?;
        let hash = crate::model::objects::digest(&bytes);
        if commit.namespace.region_id != region.region_id
            || commit.namespace.incarnation != region.shard_incarnation
        {
            return Err(RpcError::Rejected("archive Region identity mismatch".into()).into());
        }
        if commit.revision == region.journal.archive_revision
            && hash == region.journal.archive_commit_digest
        {
            return Ok(hash);
        }
        if let Some(pending) = &region.journal.pending {
            return if pending.bytes == bytes {
                Ok(hash)
            } else {
                Err(
                    RpcError::Rejected("another exact archive decision is already pending".into())
                        .into(),
                )
            };
        }
        if commit.revision
            != region
                .journal
                .archive_revision
                .checked_add(1)
                .ok_or_else(|| RpcError::Rejected("archive revision overflow".into()))?
            || commit.first_seq
                != region
                    .journal
                    .archived_seq
                    .checked_add(1)
                    .ok_or_else(|| RpcError::Rejected("archive sequence overflow".into()))?
            || commit.last_seq > region.journal.region_seq
            || commit.previous_commit_digest != region.journal.archive_commit_digest
            || commit.previous_segment_digest != region.journal.segment_digest
            || commit.first_previous_event_digest != region.journal.archived_event_digest
        {
            return Err(RpcError::Rejected(
                "archive decision does not extend the continuous journal prefix".into(),
            )
            .into());
        }
        let tx = self
            .database
            .begin_read()
            .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?;
        let table = tx
            .open_table(JOURNAL_TABLE)
            .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?;
        let read_event = |seq: u64| -> ApplyResult<Vec<u8>> {
            if let Some(event) = changes.events.get(&seq) {
                return Ok(event.bytes.to_vec());
            }
            let key = seq.to_be_bytes();
            let row = table
                .get(key.as_slice())
                .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?
                .ok_or_else(|| {
                    storage_error(
                        ErrorSubject::Apply(log_id),
                        ErrorVerb::Read,
                        "journal event missing",
                    )
                })?;
            self.database
                .files
                .read(row.value())
                .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e).into())
        };
        let staged = {
            let mut archive = self
                .staged_archive
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if archive
                .as_ref()
                .is_some_and(|archive| archive.commit == commit)
            {
                archive.take()
            } else {
                None
            }
        };
        let (projection, event_bytes) = match staged {
            // The last event digest binds the preceding immutable event chain.
            // Check the actual local prefix in case a snapshot replaced it
            // between preparation and application.
            Some(archive)
                if crate::model::objects::digest(&read_event(commit.last_seq)?)
                    == commit.last_event_digest =>
            {
                (archive.projection, archive.event_bytes)
            }
            _ => {
                let events = (commit.first_seq..=commit.last_seq)
                    .map(read_event)
                    .collect::<ApplyResult<Vec<_>>>()?;
                let (extents, (range, last, watermarks)) = journal::analyze_segment_with_anchors(
                    &commit,
                    &events,
                    &self
                        .archive_anchors_on(&tx, &events)
                        .map_err(RpcError::Protocol)?,
                )
                .map_err(RpcError::Protocol)?;
                if range != commit.event_range_digest
                    || last != commit.last_event_digest
                    || journal::summary_digest(&watermarks) != commit.stream_summary_digest
                {
                    return Err(RpcError::Rejected(
                        "archive event range or stream summary mismatch".into(),
                    )
                    .into());
                }
                let bytes = events.iter().map(|e| e.len() as u64).sum();
                (
                    journal::ArchiveProjection {
                        watermarks,
                        extents,
                    },
                    bytes,
                )
            }
        };
        changes.archive_projection = Some(projection);
        region.journal.pending = Some(PendingArchive { bytes, event_bytes });
        Ok(hash)
    }

    pub(super) fn confirm_archive_for_apply(
        &self,
        region: &mut RegionState,
        changes: &mut StateChanges,
        log_id: LogId,
        decision_digest: [u8; 32],
    ) -> ApplyResult<[u8; 32]> {
        if decision_digest != [0; 32] && decision_digest == region.journal.archive_commit_digest {
            return Ok(decision_digest);
        }
        let pending = region
            .journal
            .pending
            .clone()
            .ok_or_else(|| RpcError::Rejected("archive decision is not pending".into()))?;
        if decision_digest != crate::model::objects::digest(&pending.bytes) {
            return Err(RpcError::Rejected("archive confirmation digest mismatch".into()).into());
        }
        let commit = ArchiveCommit::decode(&pending.bytes).map_err(RpcError::Protocol)?;
        let projection = match &changes.archive_projection {
            Some(projection) => projection.clone(),
            None => {
                let tx = self
                    .database
                    .begin_read()
                    .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?;
                let table = tx
                    .open_table(STATE_TABLE)
                    .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?;
                let value = table
                    .get(ARCHIVE_PROJECTION_KEY)
                    .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?
                    .ok_or_else(|| {
                        storage_error(
                            ErrorSubject::Apply(log_id),
                            ErrorVerb::Read,
                            "pending archive projection missing",
                        )
                    })?;
                let bytes =
                    self.database.files.read(value.value()).map_err(|e| {
                        storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e)
                    })?;
                bincode::deserialize(&bytes)
                    .map_err(|e| storage_error(ErrorSubject::Apply(log_id), ErrorVerb::Read, e))?
            }
        };
        if journal::summary_digest(&projection.watermarks) != commit.stream_summary_digest {
            return Err(
                RpcError::Protocol("pending archive projection digest mismatch".into()).into(),
            );
        }
        let mut heads = Vec::new();
        for (stream, (lsn, digest)) in &projection.watermarks {
            let mut head = self.current_head_for_apply(changes, stream, log_id)?;
            if *lsn < head.archived_lsn || *lsn > head.commit_lsn {
                return Err(RpcError::Rejected(
                    "archive watermark conflicts with stream state".into(),
                )
                .into());
            }
            match projection.extents.get(stream) {
                Some(extent)
                    if extent.first_lsn == head.archived_lsn + 1 && extent.last_lsn == *lsn => {}
                None if *lsn == head.archived_lsn => {}
                _ => {
                    return Err(RpcError::Protocol(
                        "archive directory does not extend the stream cursor".into(),
                    )
                    .into())
                }
            }
            head.archived_lsn = *lsn;
            head.archived_commit_digest = *digest;
            head.validate().map_err(RpcError::Protocol)?;
            heads.push((stream.clone(), head));
        }
        let unarchived_bytes = region
            .journal
            .unarchived_bytes
            .checked_sub(pending.event_bytes)
            .ok_or_else(|| {
                RpcError::Protocol("archive event bytes exceed unarchived journal backlog".into())
            })?;
        for (stream, head) in heads {
            changes.heads.insert(stream, head);
        }
        changes.archive_extents.extend(projection.extents);
        region.journal.unarchived_bytes = unarchived_bytes;
        changes.gc_journal_through = Some(commit.last_seq);
        region.journal.archived_seq = commit.last_seq;
        region.journal.archived_event_digest = commit.last_event_digest;
        region.journal.archive_revision = commit.revision;
        region.journal.archive_commit_digest = decision_digest;
        region.journal.segment_digest = commit.segment.digest;
        region.journal.pending = None;
        changes.archive_projection = None;
        changes.clear_archive_projection = true;
        Ok(decision_digest)
    }
}
