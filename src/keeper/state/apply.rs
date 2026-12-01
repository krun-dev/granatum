//! Atomic command application and persistence.
use super::*;

// redb retains bookkeeping for each in-memory commit until the next
// Immediate commit. Bound the run even with no archival or GC activity.
const METADATA_COMMIT_INTERVAL: u64 = 128;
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
        let _pin = self.database.files.pin();
        let mut transaction = w!(self.database.begin_write());
        // Raft has already flushed this entry. The redb image lives only in
        // memory; recovery uses the separately published snapshot and Raft log.
        if !changes.commits.is_empty()
            && state
                .last_applied_log
                .is_some_and(|id| !id.index.is_multiple_of(METADATA_COMMIT_INTERVAL))
        {
            w!(transaction.set_durability(Durability::None));
        }
        let mut files = self.database.files.batch();
        #[cfg(feature = "benchmarks")]
        let ready_at = crate::support::commit_trace::now();
        if !changes.client_receipts.is_empty() {
            let mut table = w!(transaction.open_table(CLIENT_RECEIPT_TABLE));
            for (key, value) in &changes.client_receipts {
                if let Some(value) = value {
                    w!(table.insert(key.as_slice(), value.as_slice()));
                } else {
                    w!(table.remove(key.as_slice()));
                }
            }
        }
        let mut event_refs = BTreeMap::new();
        if !changes.events.is_empty() {
            let mut journal = w!(transaction.open_table(JOURNAL_TABLE));
            let mut records = w!(transaction.open_table(REGION_RECORD_TABLE));
            for (seq, event) in &changes.events {
                let key = seq.to_be_bytes();
                let reference = w!(files.append_shared(event.bytes.clone()));
                event_refs.insert(*seq, reference);
                if let Some((record_key, offset)) = &event.record {
                    let shared = w!(w!(FileRef::decode(&reference))
                        .slice(*offset as u64, (event.bytes.len() - offset) as u64));
                    w!(records.insert(record_key.as_slice(), shared.as_slice()));
                }
                w!(journal.insert(key.as_slice(), reference.as_slice()));
            }
        }
        if !changes.anchors.is_empty() {
            let mut table = w!(transaction.open_table(PAGE_ANCHOR_TABLE));
            for (key, change) in &changes.anchors {
                let event = event_refs.get(&change.seq).expect("published base event");
                let reference = w!(w!(FileRef::decode(event)).slice(change.offset, change.length));
                let row = anchors::Anchor {
                    stream: change.stream,
                    reference: reference.to_vec(),
                };
                let bytes = w!(bincode::serialize(&row));
                w!(table.insert(key.as_slice(), bytes.as_slice()));
            }
        }
        if !changes.archive_extents.is_empty() {
            let mut table = w!(transaction.open_table(ARCHIVE_EXTENT_TABLE));
            for (stream, extent) in &changes.archive_extents {
                let key = w!(stream_record_key(stream, extent.first_lsn));
                let bytes = w!(bincode::serialize(extent));
                if w!(table.get(key.as_slice()))
                    .is_some_and(|existing| existing.value() != bytes.as_slice())
                {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "archive extent key reused with different contents",
                    ));
                }
                w!(table.insert(key.as_slice(), bytes.as_slice()));
            }
        }
        if !changes.page_bases.is_empty() {
            let mut table = w!(transaction.open_table(PAGE_BASE_TABLE));
            for (stream, lsn, base) in &changes.page_bases {
                let key = w!(stream_record_key(stream, *lsn));
                let bytes = w!(bincode::serialize(base));
                w!(table.insert(key.as_slice(), bytes.as_slice()));
            }
        }
        if !changes.compaction_plans.is_empty() {
            let mut table = w!(transaction.open_table(COMPACTION_PLAN_TABLE));
            for (stream, plan) in &changes.compaction_plans {
                let key = w!(encode_stream_key(stream));
                if let Some(plan) = plan {
                    let bytes = w!(bincode::serialize(plan));
                    w!(table.insert(key.as_slice(), bytes.as_slice()));
                } else {
                    w!(table.remove(key.as_slice()));
                }
            }
        }
        if !changes.heads.is_empty() {
            let mut heads = w!(transaction.open_table(DB_HEAD_TABLE));
            for (stream, head) in &changes.heads {
                let key = w!(encode_stream_key(stream));
                let value = w!(bincode::serialize(head));
                w!(heads.insert(key.as_slice(), value.as_slice()));
            }
        }
        if !changes.receipt_floors.is_empty() {
            let mut floors = w!(transaction.open_table(DB_RECEIPT_FLOOR_TABLE));
            for (stream, floor) in &changes.receipt_floors {
                let key = w!(encode_stream_key(stream));
                w!(floors.insert(key.as_slice(), *floor));
            }
        }
        if !changes.commits.is_empty() {
            let mut receipts = w!(transaction.open_table(REGION_RECEIPT_TABLE));
            for ((stream, lsn), effect) in &changes.commits {
                let key = w!(stream_record_key(stream, *lsn));
                let value = w!(bincode::serialize(&effect));
                w!(receipts.insert(key.as_slice(), value.as_slice()));
            }
        }
        // Sealing and receipt-window advancement only publish logical GC
        // watermarks in the Raft transaction. Physical deletion is performed
        // later in bounded batches, so apply latency is independent of tail
        // length and one stream cannot stall the entire Region group.
        if !changes.gc_history_through.is_empty() {
            let mut gc = w!(transaction.open_table(DB_HISTORY_GC_TABLE));
            for (stream, through) in &changes.gc_history_through {
                let key = w!(encode_stream_key(stream));
                let current = w!(gc.get(key.as_slice())).map_or(0, |v| v.value());
                if *through > current {
                    w!(gc.insert(key.as_slice(), *through));
                }
            }
        }
        if !changes.gc_receipts_through.is_empty() {
            let mut gc = w!(transaction.open_table(DB_RECEIPT_GC_TABLE));
            for (stream, through) in &changes.gc_receipts_through {
                let key = w!(encode_stream_key(stream));
                let current = w!(gc.get(key.as_slice())).map_or(0, |value| value.value());
                if *through > current {
                    w!(gc.insert(key.as_slice(), *through));
                }
            }
        }
        {
            let mut table = w!(transaction.open_table(STATE_TABLE));
            if let GroupState::Region(region) = &state.group {
                let watermark = region.journal.archived_seq.to_be_bytes();
                w!(table.insert(ANCHOR_WATERMARK_KEY, watermark.as_slice()));
            }

            if !changes.events.is_empty() {
                let current = {
                    let value = w!(table.get(JOURNAL_LOCAL_BYTES_KEY)).ok_or_else(|| {
                        storage_error(
                            subject.clone(),
                            ErrorVerb::Write,
                            "journal local accounting missing",
                        )
                    })?;
                    w!(decode_journal_counter(value.value()))
                };
                let added = changes.events.values().try_fold(0u64, |total, event| {
                    total.checked_add(event.bytes.len() as u64).ok_or_else(|| {
                        storage_error(
                            subject.clone(),
                            ErrorVerb::Write,
                            "journal local byte count overflow",
                        )
                    })
                })?;
                let total = current.checked_add(added).ok_or_else(|| {
                    storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "journal local byte count overflow",
                    )
                })?;
                w!(table.insert(JOURNAL_LOCAL_BYTES_KEY, total.to_be_bytes().as_slice()));
            }
            if let Some(through) = changes.gc_journal_through {
                let previous = w!(table.get(JOURNAL_GC_KEY))
                    .map(|value| decode_journal_counter(value.value()))
                    .transpose()
                    .map_err(|e| storage_error(subject.clone(), ErrorVerb::Write, e))?
                    .unwrap_or(0);
                w!(table.insert(
                    JOURNAL_GC_KEY,
                    through.max(previous).to_be_bytes().as_slice()
                ));
            }
            if changes.clear_archive_projection {
                w!(table.remove(ARCHIVE_PROJECTION_KEY));
            }
            if let Some(projection) = &changes.archive_projection {
                let bytes = w!(bincode::serialize(projection));
                let reference = w!(files.append(&bytes));
                w!(table.insert(ARCHIVE_PROJECTION_KEY, reference.as_slice()));
            }
        }
        drop(files);
        if !changes.commits.is_empty() {
            crate::support::failpoint::crash("state-before-commit");
        }
        #[cfg(feature = "benchmarks")]
        let commit_at = crate::support::commit_trace::now();
        {
            let _metadata =
                crate::support::timing::Timer::start(crate::support::timing::Phase::ApplyMetadata);
            w!(transaction.commit());
        }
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

    pub(super) fn load_head_for_apply(
        &self,
        stream: &StreamKeyV1,
        log_id: LogId,
    ) -> Result<Option<ShardStateV1>, StorageError<RaftTypeConfig>> {
        let subject = ErrorSubject::Apply(log_id);
        let key = encode_stream_key(stream)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(DB_HEAD_TABLE)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let value = table
            .get(key.as_slice())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let Some(value) = value else {
            return Ok(None);
        };
        let head: ShardStateV1 = bincode::deserialize(value.value())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        head.validate()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        if StreamKeyV1::from(&head.identity) != *stream {
            return Err(storage_error(
                subject,
                ErrorVerb::Read,
                "database head key disagrees with encoded identity",
            ));
        }
        Ok(Some(head))
    }

    pub(super) fn load_receipt_floor_for_apply(
        &self,
        stream: &StreamKeyV1,
        log_id: LogId,
    ) -> Result<u64, StorageError<RaftTypeConfig>> {
        let subject = ErrorSubject::Apply(log_id);
        let key = encode_stream_key(stream)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(DB_RECEIPT_FLOOR_TABLE)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        Ok(table
            .get(key.as_slice())
            .map_err(|error| storage_error(subject, ErrorVerb::Read, error))?
            .map_or(0, |value| value.value()))
    }

    pub(super) fn receipt_at(
        transaction: &redb::ReadTransaction,
        stream: &StreamKeyV1,
        commit_lsn: u64,
    ) -> Result<Option<CommitReceipt>, String> {
        let key = stream_record_key(stream, commit_lsn)?;
        let table = transaction
            .open_table(REGION_RECEIPT_TABLE)
            .map_err(|e| e.to_string())?;
        let Some(value) = table.get(key.as_slice()).map_err(|e| e.to_string())? else {
            return Ok(None);
        };
        let receipt: CommitReceipt =
            bincode::deserialize(value.value()).map_err(|e| format!("decode receipt: {e}"))?;
        if receipt.commit_lsn != commit_lsn {
            return Err("receipt LSN disagrees with its key".into());
        }
        Ok(Some(receipt))
    }

    pub(super) fn current_head_for_apply(
        &self,
        changes: &StateChanges,
        stream: &StreamKeyV1,
        log_id: LogId,
    ) -> ApplyResult<ShardStateV1> {
        changes
            .heads
            .get(stream)
            .cloned()
            .map_or_else(
                || self.load_head_for_apply(stream, log_id),
                |head| Ok(Some(head)),
            )?
            .ok_or(ApplyFailure::Business(RpcError::StreamNotFound))
    }

    pub(super) fn apply_region_commit(
        &self,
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
        let mut head = self.current_head_for_apply(changes, &stream, log_id)?;
        validate_stream_placement(&head, &record.identity)?;
        // The WAL validator binds the request ID to this stream and LSN.
        // Read receipts only for already-applied positions and check the ID:
        // a different writer or WAL session can have proposed the same LSN.
        if request.commit_lsn <= head.commit_lsn {
            let key = (stream.clone(), request.commit_lsn);
            let receipt = match changes.commits.get(&key) {
                Some(receipt) => Some(receipt.clone()),
                None => {
                    let subject = ErrorSubject::Apply(log_id);
                    let transaction = self
                        .database
                        .begin_read()
                        .map_err(|e| storage_error(subject.clone(), ErrorVerb::Read, e))?;
                    Self::receipt_at(&transaction, &stream, request.commit_lsn)
                        .map_err(|e| storage_error(subject, ErrorVerb::Read, e))?
                }
            };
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
        self.validate_commit_pages(&validated, seq, changes)?;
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
        let old_floor = match changes.receipt_floors.get(&stream) {
            Some(floor) => *floor,
            None => self.load_receipt_floor_for_apply(&stream, log_id)?,
        };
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
            changes.receipt_floors.insert(stream.clone(), new_floor);
            changes.gc_receipts_through.insert(stream, new_floor);
        }
        Ok(receipt)
    }

    pub(super) fn apply_request(
        &self,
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
                self.complete_client_request(region, changes, &identity, token, now, error, log_id),
            )?),
            (GroupState::Region(region), RaftAppRequest::ExpireRequests { identity, cutoff }) => {
                RaftAppResponse::ClientRequest(finish_apply_result(
                    self.expire_client_requests(region, changes, &identity, cutoff),
                )?)
            }
            (GroupState::Region(region), RaftAppRequest::DecideArchive { commit_bytes }) => {
                let result = self.decide_archive_for_apply(region, changes, log_id, commit_bytes);
                RaftAppResponse::ArchiveDecision(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::ConfirmArchiveCommit { decision_digest },
            ) => {
                let result =
                    self.confirm_archive_for_apply(region, changes, log_id, decision_digest);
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
                    let mut head = self.current_head_for_apply(changes, &stream, log_id)?;
                    validate_stream_placement(&head, &identity)?;
                    let advances = floor > head.retention.gc_floor;
                    // Lower/equal client requests are idempotent; journal events
                    // describe only advances and replay remains monotonic.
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
                    let mut head = self.current_head_for_apply(changes, &stream, log_id)?;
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
                    let mut head = self.current_head_for_apply(changes, &stream, log_id)?;
                    validate_stream_placement(&head, &identity)?;
                    let changed = head.writer_owner != owner;
                    let epoch = head
                        .change_writer(expected_epoch, owner)
                        .map_err(RpcError::Rejected)?;
                    if changed {
                        // A persisted plan binds the old writer epoch. A
                        // takeover must allow the new owner to plan again;
                        // any in-flight old InstallBase remains fenced.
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
                    self.apply_region_commit(region, request, log_id, changes),
                )?)
            }
            (GroupState::Region(region), RaftAppRequest::CommitBatch { requests }) => {
                let mut receipts = Vec::with_capacity(requests.len());
                for request in requests {
                    receipts.push(finish_apply_result(
                        self.apply_region_commit(region, request, log_id, changes),
                    )?);
                }
                RaftAppResponse::CommitBatch(receipts)
            }
            (GroupState::Region(region), RaftAppRequest::PlanCompaction { plan }) => {
                RaftAppResponse::Compaction(finish_apply_result(
                    self.plan_for_apply(region, changes, log_id, plan),
                )?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::InstallBase {
                    request,
                    manifest_bytes,
                },
            ) => RaftAppResponse::Compaction(finish_apply_result(self.install_for_apply(
                region,
                changes,
                log_id,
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
                    let mut head = self.current_head_for_apply(changes, &stream, log_id)?;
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
                    let mut head = match changes.heads.get(&stream).cloned() {
                        Some(head) => head,
                        None => self.load_head_for_apply(&stream, log_id)?.unwrap_or(
                            ShardStateV1::new(identity.clone()).map_err(RpcError::Protocol)?,
                        ),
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
