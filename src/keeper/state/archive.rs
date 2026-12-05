//! Region journal batching and archive decisions.
use super::*;
impl PersistentStateMachine {
    pub fn unarchived_bytes_fast(&self) -> u64 {
        self.unarchived_bytes.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) async fn set_journal_backlog_for_test(&self, bytes: u64) {
        let mut state = self.state.write().await;
        let GroupState::Region(region) = &mut state.group else {
            panic!("not a Region")
        };
        region.journal.unarchived_bytes = bytes;
        self.unarchived_bytes.store(bytes, Ordering::Release);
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
        let first = after
            .unwrap_or(journal_state.archived_seq)
            .checked_add(1)
            .ok_or_else(|| RpcError::Protocol("journal sequence overflow".into()))?;
        // Capture lightweight Arc references under MemStore::read(), then drop
        // all locks before copying/analyzing events and anchors.
        let (raw_events, anchor_lookup) = {
            let store = self.database.read();
            drop(state);
            let mut raw = Vec::new();
            let mut sum_bytes = 0usize;
            if first <= journal_state.region_seq {
                for seq in first..=journal_state.region_seq {
                    let Some(blob) = store.journal.get(&seq) else {
                        return Err(RpcError::Protocol("Region journal has a hole".into()));
                    };
                    let length = blob.bytes.len();
                    if !raw.is_empty() && sum_bytes.saturating_add(length) > target {
                        break;
                    }
                    sum_bytes = sum_bytes.saturating_add(length);
                    raw.push(Arc::clone(&blob.bytes));
                }
            }
            // Collect anchors needed by any delta in raw_events while holding read lock.
            let mut anchor_map =
                BTreeMap::<(u64, u32), ([u8; 32], Arc<Vec<u8>>, usize, usize)>::new();
            for ev in &raw {
                if let Some(range) =
                    RegionEvent::encoded_wal_range(ev).map_err(RpcError::Protocol)?
                {
                    let record = WalTxnRecordV1::inspect(&ev[range]).map_err(RpcError::Protocol)?;
                    let stream = StreamKeyV1::from(&record.identity).digest();
                    for frame in &record.frames {
                        let block = crate::model::page_codec::PageBlock::parse(frame.page_bytes)
                            .map_err(RpcError::Protocol)?;
                        if block.base_seq != 0 {
                            let k = (block.base_seq, frame.page_no);
                            if let std::collections::btree_map::Entry::Vacant(slot) =
                                anchor_map.entry(k)
                            {
                                let anchor = store.anchors.get(&k).ok_or_else(|| {
                                    RpcError::Protocol(
                                        crate::model::page_codec::BASE_EXPIRED.into(),
                                    )
                                })?;
                                if anchor.stream != stream {
                                    return Err(RpcError::Protocol(
                                        "page delta base belongs to another stream".into(),
                                    ));
                                }
                                slot.insert((
                                    stream,
                                    Arc::clone(&anchor.event),
                                    anchor.offset,
                                    anchor.len,
                                ));
                            }
                        }
                    }
                }
            }
            (raw, anchor_map)
        };

        let mut events = Vec::new();
        let mut budget = journal::SegmentBudget::new();
        let mut exhausted = first > journal_state.region_seq
            || raw_events.len() as u64 == journal_state.region_seq - first + 1;
        let mut anchors = journal::AnchorMap::new();
        let mut anchor_bytes = 0;
        for ev in raw_events {
            let length = ev.len();
            if !events.is_empty() && budget.event_bytes.saturating_add(length) > target {
                exhausted = false;
                break;
            }
            let mut extra = journal::AnchorMap::new();
            if let Some(range) = RegionEvent::encoded_wal_range(&ev).map_err(RpcError::Protocol)? {
                let record = WalTxnRecordV1::inspect(&ev[range]).map_err(RpcError::Protocol)?;
                for frame in &record.frames {
                    let block = crate::model::page_codec::PageBlock::parse(frame.page_bytes)
                        .map_err(RpcError::Protocol)?;
                    if block.base_seq != 0 {
                        let k = (block.base_seq, frame.page_no);
                        if !anchors.contains_key(&k) && !extra.contains_key(&k) {
                            let (stream, arc, off, len) =
                                anchor_lookup.get(&k).ok_or_else(|| {
                                    RpcError::Protocol(
                                        crate::model::page_codec::BASE_EXPIRED.into(),
                                    )
                                })?;
                            extra.insert(k, (*stream, arc[*off..*off + *len].to_vec()));
                        }
                    }
                }
            }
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
                    .push_with_anchors(&ev, footer)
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
            events.push(ev.as_ref().clone());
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
        store: &MemStore,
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
        let read_event = |seq: u64| -> ApplyResult<&[u8]> {
            if let Some(event) = changes.events.get(&seq) {
                return Ok(event.bytes.as_slice());
            }
            let blob = store.journal.get(&seq).ok_or_else(|| {
                storage_error(
                    ErrorSubject::Apply(log_id),
                    ErrorVerb::Read,
                    "journal event missing",
                )
            })?;
            Ok(blob.bytes.as_slice())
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
            Some(archive)
                if crate::model::objects::digest(read_event(commit.last_seq)?)
                    == commit.last_event_digest =>
            {
                (archive.projection, archive.event_bytes)
            }
            _ => {
                let events = (commit.first_seq..=commit.last_seq)
                    .map(|seq| read_event(seq).map(|s| s.to_vec()))
                    .collect::<ApplyResult<Vec<_>>>()?;
                let (extents, (range, last, watermarks)) = journal::analyze_segment_with_anchors(
                    &commit,
                    &events,
                    &Self::archive_anchors_on(store, &events).map_err(RpcError::Protocol)?,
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
        changes.archive_projection = Some(Arc::new(projection));
        region.journal.pending = Some(PendingArchive { bytes, event_bytes });
        Ok(hash)
    }

    pub(super) fn confirm_archive_for_apply(
        &self,
        store: &MemStore,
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
        let projection = changes
            .archive_projection
            .clone()
            .or_else(|| store.archive_projection.clone())
            .ok_or_else(|| {
                storage_error(
                    ErrorSubject::Apply(log_id),
                    ErrorVerb::Read,
                    "pending archive projection missing",
                )
            })?;
        if journal::summary_digest(&projection.watermarks) != commit.stream_summary_digest {
            return Err(
                RpcError::Protocol("pending archive projection digest mismatch".into()).into(),
            );
        }
        let mut heads = Vec::new();
        for (stream, (lsn, digest)) in &projection.watermarks {
            let mut head = self.current_head_for_apply(store, changes, stream)?;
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
        changes.archive_extents.extend(
            projection
                .extents
                .iter()
                .map(|(k, v)| (k.clone(), v.clone())),
        );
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
