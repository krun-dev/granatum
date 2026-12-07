//! Atomic command application and in-memory state publication.
use super::*;
use crate::keeper::files::{EXTENT_BYTES, RECEIPT_BYTES, RECORD_BYTES};

impl PersistentStateMachine {
    pub(super) fn persist_state_and_changes(
        &self,
        state: &PersistentState,
        changes: &StateChanges,
    ) -> Result<(), StorageError<RaftTypeConfig>> {
        let subject = ErrorSubject::StateMachine;
        macro_rules! w {
            ($expression:expr) => {
                $expression
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?
            };
        }
        let _timing = crate::support::timing::Timer::start(crate::support::timing::Phase::Apply);
        #[cfg(feature = "benchmarks")]
        let trace = match (
            &state.group,
            state.last_applied_log,
            crate::support::commit_trace::now(),
        ) {
            (GroupState::Region(region), Some(id), Some(start)) => Some((
                (region.region_id, region.shard_incarnation),
                (id.index, id.index),
                start,
            )),
            _ => None,
        };

        if !changes.commits.is_empty() {
            crate::support::failpoint::crash("state-before-commit");
        }

        // Pre-validate archive extent conflicts before mutating MemStore so a
        // failure leaves the in-memory store untouched.
        let mut store = self.database.write();
        let _meta_timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ApplyMetadata);
        #[cfg(feature = "benchmarks")]
        let ready_at = crate::support::commit_trace::now();

        if !changes.archive_extents.is_empty() {
            for (stream, extent) in &changes.archive_extents {
                if let Some(existing) = store
                    .archive_extents
                    .get(stream)
                    .and_then(|map| map.get(&extent.first_lsn))
                {
                    if existing.as_ref() != extent {
                        return Err(storage_error(
                            subject.clone(),
                            ErrorVerb::Write,
                            "archive extent key reused with different contents",
                        ));
                    }
                }
            }
        }

        let added_journal_bytes = if !changes.events.is_empty() {
            let added = changes.events.values().try_fold(0u64, |total, event| {
                total.checked_add(event.bytes.len() as u64).ok_or_else(|| {
                    storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "journal local byte count overflow",
                    )
                })
            })?;
            Some(
                store
                    .journal_local_bytes
                    .checked_add(added)
                    .ok_or_else(|| {
                        storage_error(
                            subject.clone(),
                            ErrorVerb::Write,
                            "journal local byte count overflow",
                        )
                    })?,
            )
        } else {
            None
        };

        // Account only changed rows. Journal blobs shared by records and anchors
        // are charged once, at their allocated capacity.
        let flat_before = store.flat_metadata_bytes();
        let mut added = 0usize;
        let mut removed = 0usize;
        if !changes.client_receipts.is_empty() {
            for (key, value) in &changes.client_receipts {
                if let Some(value) = value {
                    added += value.len();
                    if let Some(old) = store.client_receipts.insert(key.clone(), value.clone()) {
                        removed += old.capacity();
                    } else {
                        added += key.len() + 64;
                    }
                } else if let Some((key, old)) = store.client_receipts.remove_entry(key) {
                    removed += key.capacity() + old.capacity() + 64;
                }
            }
        }
        if !changes.events.is_empty() {
            for (&seq, event) in &changes.events {
                added += event.bytes.capacity();
                if let Some((stream, lsn, offset)) = &event.record {
                    let slice = w!(RecordSlice::new(
                        Arc::clone(&event.bytes),
                        *offset,
                        event.bytes.len() - *offset,
                    ));
                    let old = store
                        .records
                        .entry(stream.clone())
                        .or_default()
                        .insert(*lsn, slice);
                    if old.is_none() {
                        added += RECORD_BYTES;
                    }
                }
                store.journal.insert(
                    seq,
                    EventBlob {
                        bytes: Arc::clone(&event.bytes),
                        record: event.record.clone(),
                    },
                );
            }
        }
        if !changes.anchors.is_empty() {
            for (&k, change) in &changes.anchors {
                let event = changes
                    .events
                    .get(&change.seq)
                    .expect("published base event");
                let anchor = w!(AnchorValue::new(
                    change.stream,
                    Arc::clone(&event.bytes),
                    change.offset,
                    change.length,
                ));
                store.anchors.insert(k, anchor);
            }
        }
        if !changes.archive_extents.is_empty() {
            for (stream, extent) in &changes.archive_extents {
                let old = store
                    .archive_extents
                    .entry(stream.clone())
                    .or_default()
                    .insert(extent.first_lsn, Arc::new(extent.clone()));
                if old.is_none() {
                    added += EXTENT_BYTES;
                }
            }
        }
        if !changes.page_bases.is_empty() {
            for (stream, lsn, base) in &changes.page_bases {
                added += base.memory_bytes();
                let old = store
                    .page_bases
                    .entry(stream.clone())
                    .or_default()
                    .insert(*lsn, Arc::clone(base));
                if let Some(old) = old {
                    removed += old.memory_bytes();
                }
            }
        }
        if !changes.compaction_plans.is_empty() {
            for (stream, plan) in &changes.compaction_plans {
                if let Some(plan) = plan {
                    store.compaction_plans.insert(stream.clone(), plan.clone());
                } else {
                    store.compaction_plans.remove(stream);
                }
            }
        }
        if !changes.heads.is_empty() {
            for (stream, head) in &changes.heads {
                store.heads.insert(stream.clone(), head.clone());
            }
        }
        if !changes.commits.is_empty() {
            for ((stream, lsn), effect) in &changes.commits {
                let old = store
                    .receipts
                    .entry(stream.clone())
                    .or_default()
                    .insert(*lsn, effect.clone());
                if old.is_none() {
                    added += RECEIPT_BYTES;
                }
            }
        }
        if !changes.receipt_floors.is_empty() {
            for (stream, &floor) in &changes.receipt_floors {
                store.receipt_floors.insert(stream.clone(), floor);
                // Prune expired receipts inline in O(log N) to keep memory strictly
                // bounded with zero background GC write-lock contention.
                if let Some(map) = store.receipts.get_mut(stream) {
                    while let Some(first) = map.first_key_value().map(|(&k, _)| k) {
                        if first <= floor {
                            map.pop_first();
                            removed += RECEIPT_BYTES;
                        } else {
                            break;
                        }
                    }
                }
            }
        }
        if !changes.gc_history_through.is_empty() {
            for (stream, &through) in &changes.gc_history_through {
                let entry = store.gc_history_through.entry(stream.clone()).or_insert(0);
                if through > *entry {
                    *entry = through;
                }
            }
        }
        if let GroupState::Region(region) = &state.group {
            store.anchor_watermark = region.journal.archived_seq;
        }
        if let Some(total) = added_journal_bytes {
            store.journal_local_bytes = total;
        }
        if let Some(through) = changes.gc_journal_through {
            let previous = store.journal_gc_through.unwrap_or(0);
            store.journal_gc_through = Some(through.max(previous));
        }
        if changes.clear_archive_projection {
            store.archive_projection = None;
        }
        if let Some(projection) = &changes.archive_projection {
            store.archive_projection = Some(Arc::clone(projection));
        }

        // All other mutations of the estimate also hold a MemStore guard.
        // The exclusive writer can publish the delta without an atomic RMW.
        let retained = self.retained_memory_bytes_fast()
            + (added + store.flat_metadata_bytes()) as u64
            - (removed + flat_before) as u64;
        self.retained_memory_bytes
            .store(retained, Ordering::Relaxed);
        #[cfg(feature = "benchmarks")]
        let commit_at = crate::support::commit_trace::now();
        drop(store);
        #[cfg(feature = "benchmarks")]
        if let (Some((region, indexes, start)), Some(ready), Some(commit), Some(end)) = (
            trace,
            ready_at,
            commit_at,
            crate::support::commit_trace::now(),
        ) {
            use crate::support::commit_trace::{self, Phase};
            commit_trace::record(region, Phase::MetadataWait, indexes, start, ready);
            commit_trace::record(region, Phase::MetadataUpdate, indexes, ready, commit);
            commit_trace::record(region, Phase::MetadataCommit, indexes, commit, end);
        }
        if !changes.commits.is_empty() {
            crate::support::failpoint::crash("state-after-commit");
        }
        crate::support::failpoint::crash("state-after-apply");
        Ok(())
    }

    pub(super) fn current_head_for_apply(
        &self,
        store: &MemStore,
        changes: &StateChanges,
        stream: &StreamKeyV1,
    ) -> ApplyResult<ShardStateV1> {
        changes
            .heads
            .get(stream)
            .or_else(|| store.heads.get(stream))
            .cloned()
            .ok_or(ApplyFailure::Business(RpcError::StreamNotFound))
    }

    pub(super) fn apply_region_commit(
        &self,
        store: &MemStore,
        region: &mut RegionState,
        request: AppendCommitRequest,
        log_id: LogId,
        changes: &mut StateChanges,
    ) -> ApplyResult<CommitReceipt> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ApplyCommand);
        let validated = request.validated_command().map_err(RpcError::Protocol)?;
        let record = validated.record();
        let stream = Self::validate_region_identity(region, &record.identity)?;
        let mut head = self.current_head_for_apply(store, changes, &stream)?;
        validate_stream_placement(&head, &record.identity)?;
        if request.commit_lsn <= head.commit_lsn {
            let key = (stream.clone(), request.commit_lsn);
            let receipt = changes
                .commits
                .get(&key)
                .or_else(|| {
                    store
                        .receipts
                        .get(&stream)
                        .and_then(|m| m.get(&request.commit_lsn))
                })
                .cloned();
            if let Some(receipt) =
                receipt.filter(|receipt| receipt.request_id == request.request_id)
            {
                return if receipt.request_digest == request.request_digest {
                    Ok(receipt)
                } else {
                    Err(RpcError::RequestConflict.into())
                };
            }
        }
        if request.writer_epoch != head.writer_epoch {
            return Err(RpcError::Fenced {
                current_writer_epoch: head.writer_epoch,
            }
            .into());
        }
        if let Some(token) = &record.client_request {
            self.check_client_request(
                store,
                region,
                changes,
                &stream,
                token,
                record.commit_timestamp_micros,
                false,
            )
            .map_err(RpcError::Rejected)?;
        }
        let seq = region
            .journal
            .region_seq
            .checked_add(1)
            .ok_or_else(|| RpcError::Protocol("Region sequence overflow".into()))?;
        self.validate_commit_pages(store, &validated, seq, changes)?;
        head.apply_validated_commit(&validated)
            .map_err(RpcError::Rejected)?;
        let receipt = CommitReceipt {
            region_seq: seq,
            region_id: request.region_id,
            commit_lsn: request.commit_lsn,
            request_id: request.request_id,
            request_digest: request.request_digest,
            leader_id: log_id.leader_id.node_id,
            term: log_id.leader_id.term.max(1),
        };
        let old_floor = changes
            .receipt_floors
            .get(&stream)
            .or_else(|| store.receipt_floors.get(&stream))
            .copied()
            .unwrap_or(0);
        let new_floor = request.commit_lsn.saturating_sub(RECEIPT_RETENTION_LSNS);
        append_journal_commit(region, changes, &validated, &stream)?;
        Self::stage_commit_anchors(&validated, seq, changes)?;
        crate::support::timing::bytes(
            crate::support::timing::Phase::WalWire,
            validated.encoded().len(),
        );
        crate::support::timing::bytes(
            crate::support::timing::Phase::WalLogical,
            record.frames.len() * record.page_size as usize,
        );
        if let Some(token) = &record.client_request {
            let receipt = crate::model::request::receipt_for(
                &record.identity,
                token.clone(),
                region.journal.region_seq,
                head.commit_lsn,
                head.commit_digest,
                head.writer_epoch,
                true,
            );
            Self::insert_client_receipt(region, changes, receipt).map_err(RpcError::Rejected)?;
        }
        changes.heads.insert(stream.clone(), head);
        changes
            .commits
            .insert((stream.clone(), request.commit_lsn), receipt.clone());
        if new_floor > old_floor {
            changes.receipt_floors.insert(stream, new_floor);
        }
        Ok(receipt)
    }

    pub(super) fn apply_request(
        &self,
        store: &MemStore,
        state: &mut PersistentState,
        request: RaftAppRequest,
        log_id: LogId,
        changes: &mut StateChanges,
    ) -> Result<RaftAppResponse, StorageError<RaftTypeConfig>> {
        Ok(match (&mut state.group, request) {
            (GroupState::Region(region), RaftAppRequest::PrepareRecoveryRoot { bytes }) => {
                RaftAppResponse::RecoveryRoot(Self::prepare_recovery_root(region, bytes))
            }
            (GroupState::Region(region), RaftAppRequest::ConfirmRecoveryRoot { digest }) => {
                RaftAppResponse::RecoveryRoot(Self::confirm_recovery_root(region, digest))
            }
            (
                GroupState::Region(region),
                RaftAppRequest::CompleteRequest {
                    identity,
                    token,
                    now,
                    error,
                },
            ) => RaftAppResponse::ClientRequest(finish_apply_result(
                self.complete_client_request(store, region, changes, &identity, token, now, error),
            )?),
            (GroupState::Region(region), RaftAppRequest::ExpireRequests { identity, cutoff }) => {
                RaftAppResponse::ClientRequest(finish_apply_result(
                    self.expire_client_requests(store, region, changes, &identity, cutoff),
                )?)
            }
            (GroupState::Region(region), RaftAppRequest::DecideArchive { commit_bytes }) => {
                let result =
                    self.decide_archive_for_apply(store, region, changes, log_id, commit_bytes);
                RaftAppResponse::ArchiveDecision(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::ConfirmArchiveCommit { decision_digest },
            ) => {
                let result =
                    self.confirm_archive_for_apply(store, region, changes, log_id, decision_digest);
                RaftAppResponse::ArchiveConfirmed(finish_apply_result(result)?)
            }
            (
                GroupState::Meta {
                    cluster_map,
                    regions,
                },
                RaftAppRequest::RegisterRegion { identity, map },
            ) => {
                let result = (|| -> Result<u64, String> {
                    identity.validate()?;
                    map.validate()?;
                    if regions.get(&identity.storage_shard_id) == Some(&identity)
                        && cluster_map.as_ref() == Some(&map)
                    {
                        return Ok(map.meta_revision);
                    }
                    if let Some(current) = cluster_map.as_ref() {
                        if map.cluster_id != current.cluster_id
                            || map.meta_revision
                                != current
                                    .meta_revision
                                    .checked_add(1)
                                    .ok_or("Meta revision overflow")?
                        {
                            return Err(
                                "Region registration conflicts with Meta revision or cluster"
                                    .into(),
                            );
                        }
                    } else if map.meta_revision != 1 {
                        return Err("first Region registration must use Meta revision 1".into());
                    }
                    if regions
                        .get(&identity.storage_shard_id)
                        .is_some_and(|seed| seed != &identity)
                    {
                        return Err(
                            "Region registration identity conflicts with existing Region".into(),
                        );
                    }
                    if !regions.contains_key(&identity.storage_shard_id)
                        && regions.len() >= crate::keeper::client::MAX_HOSTED_REGIONS
                    {
                        return Err("Region registry exceeds hosted Region limit".into());
                    }
                    let mut expected: std::collections::BTreeSet<_> =
                        regions.keys().copied().collect();
                    expected.insert(identity.storage_shard_id);
                    let actual: std::collections::BTreeSet<_> =
                        map.regions.iter().map(|route| route.region_id).collect();
                    if actual != expected {
                        return Err(
                            "Region registration must preserve all registered routes".into()
                        );
                    }
                    let revision = map.meta_revision;
                    regions.insert(identity.storage_shard_id, identity);
                    *cluster_map = Some(map);
                    Ok(revision)
                })();
                RaftAppResponse::MetaRevision(result.map_err(RpcError::Rejected))
            }
            (
                GroupState::Meta {
                    cluster_map,
                    regions,
                },
                RaftAppRequest::SetClusterMap { map },
            ) => {
                let result = map
                    .validate()
                    .and_then(|_| validate_region_registry(Some(&map), regions))
                    .and_then(|_| match cluster_map {
                        Some(current) if map.cluster_id != current.cluster_id => {
                            Err("ClusterMap belongs to another cluster".into())
                        }
                        Some(current) if map.meta_revision < current.meta_revision => {
                            Err("ClusterMap revision moved backwards".to_string())
                        }
                        Some(current)
                            if map.meta_revision == current.meta_revision && &map != current =>
                        {
                            Err("ClusterMap revision was reused with different content".to_string())
                        }
                        _ => {
                            let revision = map.meta_revision;
                            *cluster_map = Some(map);
                            Ok(revision)
                        }
                    });
                RaftAppResponse::MetaRevision(result.map_err(RpcError::Rejected))
            }
            (GroupState::Region(region), RaftAppRequest::AdvanceGc { identity, floor }) => {
                let result = (|| -> ApplyResult<()> {
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let mut head = self.current_head_for_apply(store, changes, &stream)?;
                    validate_stream_placement(&head, &identity)?;
                    let advances = floor > head.retention.gc_floor;
                    head.advance_gc(floor.max(head.retention.gc_floor))
                        .map_err(RpcError::Rejected)?;
                    if advances {
                        append_journal_event(
                            region,
                            changes,
                            EventPayload::GcAdvanced {
                                identity,
                                head_lsn: head.commit_lsn,
                                head_digest: head.commit_digest,
                                floor,
                            },
                        )?;
                        changes.gc_history_through.insert(stream.clone(), floor);
                        changes.heads.insert(stream, head);
                    }
                    Ok(())
                })();
                RaftAppResponse::ReadView(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::RetainView {
                    identity,
                    token,
                    owner,
                    floor,
                },
            ) => {
                let result = (|| -> ApplyResult<()> {
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let mut head = self.current_head_for_apply(store, changes, &stream)?;
                    validate_stream_placement(&head, &identity)?;
                    if floor.is_some() && owner != [0; 32] && head.writer_owner != owner {
                        return Err(RpcError::Fenced {
                            current_writer_epoch: head.writer_epoch,
                        }
                        .into());
                    }
                    head.change_read_view(token, owner, floor)
                        .map_err(RpcError::Rejected)?;
                    append_journal_event(
                        region,
                        changes,
                        EventPayload::ReadViewChanged {
                            identity,
                            head_lsn: head.commit_lsn,
                            head_digest: head.commit_digest,
                            token,
                            owner,
                            floor,
                        },
                    )?;
                    changes.heads.insert(stream, head);
                    Ok(())
                })();
                RaftAppResponse::ReadView(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::ChangeWriter {
                    identity,
                    expected_epoch,
                    owner,
                },
            ) => {
                let result = (|| -> ApplyResult<u64> {
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let mut head = self.current_head_for_apply(store, changes, &stream)?;
                    validate_stream_placement(&head, &identity)?;
                    let changed = head.writer_owner != owner;
                    let epoch = head
                        .change_writer(expected_epoch, owner)
                        .map_err(RpcError::Rejected)?;
                    if changed {
                        changes.compaction_plans.insert(stream.clone(), None);
                        append_journal_event(
                            region,
                            changes,
                            EventPayload::WriterChanged {
                                identity,
                                head_lsn: head.commit_lsn,
                                head_digest: head.commit_digest,
                                expected_epoch,
                                owner,
                            },
                        )?;
                    }
                    changes.heads.insert(stream, head);
                    Ok(epoch)
                })();
                RaftAppResponse::WriterChanged(finish_apply_result(result)?)
            }
            (GroupState::Region(region), RaftAppRequest::Commit { request }) => {
                RaftAppResponse::Commit(finish_apply_result(
                    self.apply_region_commit(store, region, request, log_id, changes),
                )?)
            }
            (GroupState::Region(region), RaftAppRequest::CommitBatch { requests }) => {
                let mut receipts = Vec::with_capacity(requests.len());
                for request in requests {
                    receipts.push(finish_apply_result(
                        self.apply_region_commit(store, region, request, log_id, changes),
                    )?);
                }
                RaftAppResponse::CommitBatch(receipts)
            }
            (GroupState::Region(region), RaftAppRequest::PlanCompaction { plan }) => {
                RaftAppResponse::Compaction(finish_apply_result(
                    self.plan_for_apply(store, region, changes, plan),
                )?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::InstallBase {
                    request,
                    manifest_bytes,
                },
            ) => RaftAppResponse::Compaction(finish_apply_result(self.install_for_apply(
                store,
                region,
                changes,
                request,
                manifest_bytes,
            ))?),
            (
                GroupState::Region(region),
                RaftAppRequest::RotateWalSession {
                    identity,
                    expected_writer_epoch,
                    expected_head_lsn,
                    expected_head_commit_digest,
                },
            ) => {
                let result = (|| -> ApplyResult<u64> {
                    if expected_head_lsn == 0 || expected_head_commit_digest == [0; 32] {
                        return Err(RpcError::Protocol("WAL session head is empty".into()).into());
                    }
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let mut head = self.current_head_for_apply(store, changes, &stream)?;
                    validate_stream_placement(&head, &identity)?;
                    if expected_writer_epoch != head.writer_epoch {
                        return Err(RpcError::Fenced {
                            current_writer_epoch: head.writer_epoch,
                        }
                        .into());
                    }
                    let changes_session = head.generation_start_lsn != expected_head_lsn;
                    let generation = head
                        .rotate_wal_session(expected_head_lsn, expected_head_commit_digest)
                        .map_err(RpcError::Rejected)?;
                    if changes_session {
                        append_journal_event(
                            region,
                            changes,
                            EventPayload::WalSessionRotated {
                                identity: identity.clone(),
                                head_lsn: expected_head_lsn,
                                head_digest: expected_head_commit_digest,
                            },
                        )?;
                    }
                    changes.heads.insert(stream, head);
                    Ok(generation)
                })();
                RaftAppResponse::WalSessionRotated(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::InitializeBase {
                    created_at_micros,
                    identity,
                    page_size,
                },
            ) => {
                let result = (|| -> ApplyResult<[u8; 32]> {
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let mut head = match changes
                        .heads
                        .get(&stream)
                        .or_else(|| store.heads.get(&stream))
                        .cloned()
                    {
                        Some(head) => head,
                        None => ShardStateV1::new(identity.clone()).map_err(RpcError::Protocol)?,
                    };
                    validate_stream_placement(&head, &identity)?;
                    let new_stream = head.base_manifest_digest == [0; 32];
                    let manifest_digest = crate::model::sqlite_image::empty_base_digest(&identity);
                    head.initialize_base(manifest_digest, page_size, 1)
                        .map_err(RpcError::Rejected)?;
                    if new_stream {
                        append_journal_event(
                            region,
                            changes,
                            EventPayload::StreamCreated {
                                created_at_micros,
                                identity,
                                manifest_digest,
                            },
                        )?;
                        changes.heads.insert(stream, head);
                    }
                    Ok(manifest_digest)
                })();
                RaftAppResponse::Base(finish_apply_result(result)?)
            }

            _ => RaftAppResponse::Commit(Err(RpcError::Protocol(
                "Raft command was sent to the wrong group".to_string(),
            ))),
        })
    }
}
