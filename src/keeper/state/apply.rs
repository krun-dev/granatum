//! Atomic command application and persistence.
use super::*;
impl PersistentStateMachine {
    pub(super) fn persist_state_and_changes(
        &self,
        state: &PersistentState,
        changes: &StateChanges,
    ) -> Result<(), StorageError<NodeId>> {
        let subject = ErrorSubject::StateMachine;
        macro_rules! w {
            ($expression:expr) => {
                $expression
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?
            };
        }
        let state_bytes = w!(bincode::serialize(state));
        let _timing = crate::support::timing::Timer::start(crate::support::timing::Phase::Apply);
        let _pin = self.database.files.pin();
        let mut transaction = w!(self.database.begin_write());
        w!(transaction.set_durability(Durability::Immediate));
        let mut files = self.database.files.batch();
        {
            let mut table = w!(transaction.open_table(CLIENT_RECEIPT_TABLE));
            for (key, value) in &changes.client_receipts {
                if let Some(value) = value {
                    w!(table.insert(key.as_slice(), value.as_slice()));
                } else {
                    w!(table.remove(key.as_slice()));
                }
            }
        }
        let mut journal_commands = BTreeMap::new();
        {
            let mut journal = w!(transaction.open_table(JOURNAL_TABLE));
            for (seq, event) in &changes.events {
                let key = seq.to_be_bytes();
                let reference = w!(files.append_shared(event.clone()));
                if let Some(range) = w!(RegionEvent::encoded_wal_range(event)) {
                    let command = &event[range.clone()];
                    let identity = w!(WalTxnRecordV1::encoded_identity(command));
                    let lsn = w!(WalTxnRecordV1::encoded_lsn(command));
                    let record_key = w!(stream_record_key(&StreamKeyV1::from(&identity), lsn));
                    let shared = w!(w!(FileRef::decode(&reference))
                        .slice(range.start as u64, range.len() as u64));
                    journal_commands.insert(record_key, (shared, command));
                }
                w!(journal.insert(key.as_slice(), reference.as_slice()));
            }
        }
        {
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
        {
            let mut table = w!(transaction.open_table(PAGE_BASE_TABLE));
            for (stream, lsn, base) in &changes.page_bases {
                let key = w!(stream_record_key(stream, *lsn));
                let bytes = w!(bincode::serialize(base));
                w!(table.insert(key.as_slice(), bytes.as_slice()));
            }
        }
        {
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
        {
            let mut heads = w!(transaction.open_table(DB_HEAD_TABLE));
            for (stream, head) in &changes.heads {
                let key = w!(encode_stream_key(stream));
                let value = w!(bincode::serialize(head));
                w!(heads.insert(key.as_slice(), value.as_slice()));
            }
        }
        {
            let mut catalog = w!(transaction.open_table(DB_CATALOG_TABLE));
            for (stream, catalog_state) in &changes.catalogs {
                let key = w!(encode_stream_key(stream));
                let value = w!(bincode::serialize(catalog_state));
                w!(catalog.insert(key.as_slice(), value.as_slice()));
            }
        }
        {
            let mut floors = w!(transaction.open_table(DB_RECEIPT_FLOOR_TABLE));
            for (stream, floor) in &changes.receipt_floors {
                let key = w!(encode_stream_key(stream));
                w!(floors.insert(key.as_slice(), *floor));
            }
        }
        {
            let mut records = w!(transaction.open_table(REGION_RECORD_TABLE));
            for ((stream, request_id), effect) in &changes.commits {
                if request_id != &effect.receipt.request_id {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "Region commit effect key mismatch",
                    ));
                }
                let key = w!(stream_record_key(stream, effect.receipt.commit_lsn));
                let reference = match journal_commands.get(&key) {
                    Some((reference, command)) if *command == effect.command.as_slice() => {
                        *reference
                    }
                    Some(_) => {
                        return Err(storage_error(
                            subject.clone(),
                            ErrorVerb::Write,
                            "journal and Region command disagree",
                        ))
                    }
                    None => w!(files.append(&effect.command)),
                };
                w!(records.insert(key.as_slice(), reference.as_slice()));
            }
        }
        {
            let mut receipts = w!(transaction.open_table(REGION_RECEIPT_TABLE));
            for ((stream, _), effect) in &changes.commits {
                let key = w!(stream_record_key(stream, effect.receipt.commit_lsn));
                let value = w!(bincode::serialize(&effect.receipt));
                w!(receipts.insert(key.as_slice(), value.as_slice()));
            }
        }
        {
            let mut requests = w!(transaction.open_table(REGION_REQUEST_TABLE));
            for ((stream, request_id), effect) in &changes.commits {
                let key = w!(stream_request_key(stream, *request_id));
                w!(requests.insert(key.as_slice(), effect.receipt.commit_lsn));
            }
        }
        // Sealing and receipt-window advancement only publish logical GC
        // watermarks in the Raft transaction. Physical deletion is performed
        // later in bounded batches, so apply latency is independent of tail
        // length and one stream cannot stall the entire Region group.
        {
            let mut gc = w!(transaction.open_table(DB_HISTORY_GC_TABLE));
            for (stream, through) in &changes.gc_history_through {
                let key = w!(encode_stream_key(stream));
                let current = w!(gc.get(key.as_slice())).map_or(0, |v| v.value());
                if *through > current {
                    w!(gc.insert(key.as_slice(), *through));
                }
            }
        }
        {
            let mut gc = w!(transaction.open_table(DB_RECORD_GC_TABLE));
            for (stream, through) in &changes.gc_records_through {
                let key = w!(encode_stream_key(stream));
                let current = w!(gc.get(key.as_slice())).map_or(0, |value| value.value());
                if *through > current {
                    w!(gc.insert(key.as_slice(), *through));
                }
            }
        }
        {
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
                    total.checked_add(event.len() as u64).ok_or_else(|| {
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
            w!(table.insert(STATE_KEY, state_bytes.as_slice()));
        }
        drop(files);
        if !changes.commits.is_empty() {
            crate::support::failpoint::crash("state-before-commit");
        }
        {
            let _metadata =
                crate::support::timing::Timer::start(crate::support::timing::Phase::ApplyMetadata);
            w!(transaction.commit());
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
        log_id: LogId<NodeId>,
    ) -> Result<Option<ShardStateV1>, StorageError<NodeId>> {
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

    pub(super) fn load_catalog_for_apply(
        &self,
        stream: &StreamKeyV1,
        head: &ShardStateV1,
        log_id: LogId<NodeId>,
    ) -> Result<Option<CatalogStateV1>, StorageError<NodeId>> {
        let subject = ErrorSubject::Apply(log_id);
        let key = encode_stream_key(stream)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let table = transaction
            .open_table(DB_CATALOG_TABLE)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let value = table
            .get(key.as_slice())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let Some(value) = value else {
            return Ok(None);
        };
        let catalog: CatalogStateV1 = bincode::deserialize(value.value())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        validate_catalog_state(head, &catalog)
            .map_err(|error| storage_error(subject, ErrorVerb::Read, error))?;
        Ok(Some(catalog))
    }

    pub(super) fn load_receipt_floor_for_apply(
        &self,
        stream: &StreamKeyV1,
        log_id: LogId<NodeId>,
    ) -> Result<u64, StorageError<NodeId>> {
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

    pub(super) fn lookup_receipt_for_apply(
        &self,
        stream: &StreamKeyV1,
        request_id: RequestId,
        log_id: LogId<NodeId>,
    ) -> Result<Option<CommitReceipt>, StorageError<NodeId>> {
        let subject = ErrorSubject::Apply(log_id);
        let request_key = stream_request_key(stream, request_id)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let requests = transaction
            .open_table(REGION_REQUEST_TABLE)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let Some(commit_lsn) = requests
            .get(request_key.as_slice())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
            .map(|value| value.value())
        else {
            return Ok(None);
        };
        let receipts = transaction
            .open_table(REGION_RECEIPT_TABLE)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let receipt_key = stream_record_key(stream, commit_lsn)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        let bytes = receipts
            .get(receipt_key.as_slice())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
            .ok_or_else(|| {
                storage_error(
                    subject.clone(),
                    ErrorVerb::Read,
                    format!("request index references missing receipt LSN {commit_lsn}"),
                )
            })?;
        let receipt: CommitReceipt = bincode::deserialize(bytes.value())
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        if receipt.request_id != request_id || receipt.commit_lsn != commit_lsn {
            return Err(storage_error(
                subject,
                ErrorVerb::Read,
                "request index disagrees with receipt",
            ));
        }
        Ok(Some(receipt))
    }

    pub(super) fn current_head_for_apply(
        &self,
        changes: &StateChanges,
        stream: &StreamKeyV1,
        log_id: LogId<NodeId>,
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

    pub(super) fn current_catalog_for_apply(
        &self,
        changes: &StateChanges,
        stream: &StreamKeyV1,
        head: &ShardStateV1,
        log_id: LogId<NodeId>,
    ) -> ApplyResult<Option<CatalogStateV1>> {
        match changes.catalogs.get(stream) {
            Some(catalog_state) => Ok(Some(catalog_state.clone())),
            None => Ok(self.load_catalog_for_apply(stream, head, log_id)?),
        }
    }

    pub(super) fn apply_region_commit(
        &self,
        region: &mut RegionState,
        request: AppendCommitRequest,
        log_id: LogId<NodeId>,
        changes: &mut StateChanges,
    ) -> ApplyResult<CommitReceipt> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ApplyCommand);
        let validated = request.validated_command().map_err(RpcError::Protocol)?;
        let record = validated.record();
        let stream = Self::validate_region_identity(region, &record.identity)?;
        let mut head = self.current_head_for_apply(changes, &stream, log_id)?;
        validate_stream_placement(&head, &record.identity)?;
        if let Some(effect) = changes.commits.get(&(stream.clone(), request.request_id)) {
            return if effect.receipt.request_digest == request.request_digest {
                Ok(effect.receipt.clone())
            } else {
                Err(RpcError::RequestConflict.into())
            };
        }
        if let Some(receipt) = self.lookup_receipt_for_apply(&stream, request.request_id, log_id)? {
            return if receipt.request_digest == request.request_digest {
                Ok(receipt)
            } else {
                Err(RpcError::RequestConflict.into())
            };
        }
        if head.base_manifest_digest != [0; 32] {
            let catalog = self
                .current_catalog_for_apply(changes, &stream, &head, log_id)?
                .ok_or_else(|| {
                    ApplyFailure::Storage(storage_error(
                        ErrorSubject::Apply(log_id),
                        ErrorVerb::Read,
                        "initialized database head has no catalog state",
                    ))
                })?;
            if catalog.pending_decision.is_some() && head.frozen_generation.is_none() {
                return Err(RpcError::Rejected(
                    "checkpoint publication decision is still pending".into(),
                )
                .into());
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
        head.apply_validated_commit(&validated)
            .map_err(RpcError::Rejected)?;
        let receipt = CommitReceipt {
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
        append_journal_commit(region, changes, &validated)?;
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
        changes.commits.insert(
            (stream.clone(), request.request_id),
            CommitEffect {
                command: request.command,
                receipt: receipt.clone(),
            },
        );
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
        log_id: LogId<NodeId>,
        changes: &mut StateChanges,
    ) -> Result<RaftAppResponse, StorageError<NodeId>> {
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
                    if floor > head.base_lsn
                        || head
                            .frozen_generation
                            .as_ref()
                            .is_some_and(|f| floor > f.start_lsn)
                    {
                        return Err(RpcError::Rejected(
                            "GC floor has no retained materialized base".into(),
                        )
                        .into());
                    }
                    if floor > head.retention.gc_floor {
                        head.retention
                            .advance_gc(floor, head.commit_lsn)
                            .map_err(RpcError::Rejected)?;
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
                    if let Some(floor) = floor {
                        if owner != [0; 32] && head.writer_owner != owner {
                            return Err(RpcError::Fenced {
                                current_writer_epoch: head.writer_epoch,
                            }
                            .into());
                        }
                        head.retention
                            .pin(token, owner, floor, head.commit_lsn)
                            .map_err(RpcError::Rejected)?;
                    } else {
                        head.retention
                            .release(token, owner)
                            .map_err(RpcError::Rejected)?;
                    }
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
                    receipts.push(finish_apply_result(self.apply_region_commit(
                        region, request, log_id, changes,
                    ))?);
                }
                RaftAppResponse::CommitBatch(receipts)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::FreezeGeneration {
                    identity,
                    expected_writer_epoch,
                    expected_head_lsn,
                    expected_head_commit_digest,
                    new_generation,
                },
            ) => {
                let result = (|| -> ApplyResult<FrozenGenerationV1> {
                    if expected_head_lsn == 0 || expected_head_commit_digest == [0; 32] {
                        return Err(
                            RpcError::Protocol("frozen generation head is empty".into()).into()
                        );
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
                    let idempotent = head.frozen_generation.as_ref().is_some_and(|frozen| {
                        frozen.end_lsn == expected_head_lsn
                            && frozen.end_commit_digest == expected_head_commit_digest
                            && head.wal_generation == new_generation
                    });
                    if !idempotent {
                        let catalog = self
                            .current_catalog_for_apply(changes, &stream, &head, log_id)?
                            .ok_or_else(|| {
                                ApplyFailure::Business(RpcError::Rejected(
                                    "database has no catalog state".into(),
                                ))
                            })?;
                        if catalog.pending_decision.is_some() {
                            return Err(RpcError::Rejected(
                                "checkpoint publication must finish before freezing again".into(),
                            )
                            .into());
                        }
                    }
                    if region.journal.archive_revision != 0 || region.journal.pending.is_some() {
                        return Err(RpcError::Rejected("Region journal archiving is independent of frozen checkpoints; use the compaction interface".into()).into());
                    }
                    let frozen = head
                        .freeze_generation(
                            expected_head_lsn,
                            expected_head_commit_digest,
                            new_generation,
                        )
                        .map_err(RpcError::Rejected)?;
                    region.journal.checkpoint_used = true;
                    changes.heads.insert(stream, head);
                    Ok(frozen)
                })();
                RaftAppResponse::GenerationFrozen(finish_apply_result(result)?)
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
                    changes
                        .gc_records_through
                        .insert(stream.clone(), head.retained_floor_lsn());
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
                    decision_id,
                    catalog_commit_bytes,
                    manifest_digest,
                    page_size,
                    logical_page_count,
                },
            ) => {
                let result = (|| -> ApplyResult<[u8; 32]> {
                    if decision_id == [0; 32] {
                        return Err(RpcError::Protocol(
                            "EmptyBase catalog decision id is empty".into(),
                        )
                        .into());
                    }
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let mut head = match changes.heads.get(&stream).cloned() {
                        Some(head) => head,
                        None => self.load_head_for_apply(&stream, log_id)?.unwrap_or(
                            ShardStateV1::new(identity.clone()).map_err(RpcError::Protocol)?,
                        ),
                    };
                    validate_stream_placement(&head, &identity)?;
                    head.initialize_base(manifest_digest, page_size, logical_page_count)
                        .map_err(RpcError::Rejected)?;
                    let initialized_digest = head.base_manifest_digest;
                    let creation_epoch = self
                        .current_catalog_for_apply(changes, &stream, &head, log_id)?
                        .map_or(head.writer_epoch, |c| c.sealed.writer_epoch);
                    let sealed = CheckpointDecisionV1 {
                        decision_id,
                        catalog_commit_bytes,
                        revision: 1,
                        previous_catalog_commit_digest: [0; 32],
                        base_lsn: 0,
                        base_manifest_digest: manifest_digest,
                        head_lsn: 0,
                        head_commit_digest: [0; 32],
                        writer_epoch: creation_epoch,
                        wal_generation: 0,
                        page_size,
                        logical_page_count,
                        manifest_digest,
                    };
                    sealed.validate().map_err(RpcError::Protocol)?;
                    sealed
                        .validate_catalog_bytes(&identity)
                        .map_err(RpcError::Protocol)?;
                    let catalog_state = CatalogStateV1 {
                        sealed,
                        pending_decision: None,
                    };
                    match self.current_catalog_for_apply(changes, &stream, &head, log_id)? {
                        Some(current) if current != catalog_state => {
                            return Err(RpcError::Rejected(
                                "EmptyBase catalog state conflict".into(),
                            )
                            .into())
                        }
                        Some(_) => {}
                        None => {
                            append_journal_event(
                                region,
                                changes,
                                EventPayload::StreamCreated {
                                    created_at_micros,
                                    identity: identity.clone(),
                                    manifest_digest,
                                },
                            )?;
                            changes.catalogs.insert(stream.clone(), catalog_state);
                        }
                    }
                    changes.heads.insert(stream, head);
                    Ok(initialized_digest)
                })();
                RaftAppResponse::Base(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::DecideCheckpoint {
                    identity,
                    decision_id,
                    catalog_commit_bytes,
                    revision,
                    head_lsn,
                    head_commit_digest,
                    manifest_digest,
                },
            ) => {
                let result = (|| -> ApplyResult<[u8; 32]> {
                    if decision_id == [0; 32]
                        || revision == 0
                        || head_lsn == 0
                        || head_commit_digest == [0; 32]
                        || manifest_digest == [0; 32]
                    {
                        return Err(RpcError::Protocol(
                            "checkpoint decision metadata is empty".into(),
                        )
                        .into());
                    }
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let head = self.current_head_for_apply(changes, &stream, log_id)?;
                    validate_stream_placement(&head, &identity)?;
                    let mut catalog = self
                        .current_catalog_for_apply(changes, &stream, &head, log_id)?
                        .ok_or_else(|| {
                            ApplyFailure::Business(RpcError::Rejected(
                                "database has no catalog state".into(),
                            ))
                        })?;
                    let matches_request = |decision: &CheckpointDecisionV1| {
                        decision.decision_id == decision_id
                            && decision.catalog_commit_bytes == catalog_commit_bytes
                            && decision.revision == revision
                            && decision.head_lsn == head_lsn
                            && decision.head_commit_digest == head_commit_digest
                            && decision.manifest_digest == manifest_digest
                    };
                    if let Some(existing) = &catalog.pending_decision {
                        return if matches_request(existing) {
                            Ok(decision_id)
                        } else {
                            Err(RpcError::Rejected(
                                "another checkpoint decision is awaiting publication".into(),
                            )
                            .into())
                        };
                    }
                    if matches_request(&catalog.sealed) {
                        return Ok(decision_id);
                    }
                    let (
                        checkpoint_generation,
                        checkpoint_writer_epoch,
                        checkpoint_page_size,
                        checkpoint_page_count,
                    ) = match &head.frozen_generation {
                        Some(frozen)
                            if frozen.end_lsn == head_lsn
                                && frozen.end_commit_digest == head_commit_digest =>
                        {
                            (
                                frozen.wal_generation,
                                frozen.writer_epoch,
                                frozen.page_size,
                                frozen.logical_page_count,
                            )
                        }
                        _ => {
                            return Err(RpcError::Rejected(
                                "checkpoint decision does not bind the frozen generation head"
                                    .into(),
                            )
                            .into())
                        }
                    };
                    if head_lsn <= head.archived_lsn {
                        return Err(RpcError::Rejected(
                            "checkpoint decision does not advance the archived head".into(),
                        )
                        .into());
                    }
                    if revision != catalog.sealed.revision.saturating_add(1) {
                        return Err(RpcError::Rejected(
                            "checkpoint catalog revision is not contiguous".into(),
                        )
                        .into());
                    }
                    let decision = CheckpointDecisionV1 {
                        decision_id,
                        catalog_commit_bytes,
                        revision,
                        previous_catalog_commit_digest: catalog.sealed.decision_id,
                        base_lsn: head.base_lsn,
                        base_manifest_digest: head.base_manifest_digest,
                        head_lsn,
                        head_commit_digest,
                        writer_epoch: checkpoint_writer_epoch,
                        wal_generation: checkpoint_generation,
                        page_size: checkpoint_page_size,
                        logical_page_count: checkpoint_page_count,
                        manifest_digest,
                    };
                    decision.validate().map_err(RpcError::Protocol)?;
                    decision
                        .validate_catalog_bytes(&identity)
                        .map_err(RpcError::Protocol)?;
                    catalog.pending_decision = Some(decision);
                    changes.catalogs.insert(stream, catalog);
                    Ok(decision_id)
                })();
                RaftAppResponse::Decision(finish_apply_result(result)?)
            }
            (
                GroupState::Region(region),
                RaftAppRequest::ConfirmPublished {
                    identity,
                    decision_id,
                },
            ) => {
                let result = (|| -> ApplyResult<[u8; 32]> {
                    if decision_id == [0; 32] {
                        return Err(
                            RpcError::Protocol("checkpoint decision id is empty".into()).into()
                        );
                    }
                    let stream = Self::validate_region_identity(region, &identity)?;
                    let head_for_catalog = self.current_head_for_apply(changes, &stream, log_id)?;
                    validate_stream_placement(&head_for_catalog, &identity)?;
                    let mut catalog = self
                        .current_catalog_for_apply(changes, &stream, &head_for_catalog, log_id)?
                        .ok_or_else(|| {
                            ApplyFailure::Business(RpcError::Rejected(
                                "database has no catalog state".into(),
                            ))
                        })?;
                    if catalog.sealed.decision_id == decision_id {
                        return Ok(decision_id);
                    }
                    let decision = catalog.pending_decision.clone().ok_or_else(|| {
                        RpcError::Rejected("checkpoint decision does not exist".into())
                    })?;
                    if decision.decision_id != decision_id {
                        return Err(RpcError::Rejected(
                            "checkpoint decision id does not match pending publication".into(),
                        )
                        .into());
                    }
                    let mut head = head_for_catalog;
                    let confirms_frozen = head.frozen_generation.as_ref().is_some_and(|frozen| {
                        frozen.wal_generation == decision.wal_generation
                            && frozen.start_lsn == decision.base_lsn
                            && frozen.end_lsn == decision.head_lsn
                            && frozen.end_commit_digest == decision.head_commit_digest
                            && frozen.writer_epoch == decision.writer_epoch
                            && frozen.page_size == decision.page_size
                            && frozen.logical_page_count == decision.logical_page_count
                    });
                    if !confirms_frozen {
                        return Err(RpcError::Rejected(
                            "checkpoint decision does not match the frozen generation".into(),
                        )
                        .into());
                    }
                    let frozen = head
                        .install_frozen_checkpoint(decision.manifest_digest)
                        .map_err(RpcError::Rejected)?;
                    catalog.sealed = decision;
                    catalog.pending_decision = None;
                    changes
                        .gc_records_through
                        .insert(stream.clone(), frozen.end_lsn);
                    validate_catalog_state(&head, &catalog).map_err(RpcError::Protocol)?;
                    changes.heads.insert(stream.clone(), head);
                    changes.catalogs.insert(stream, catalog);
                    Ok(decision_id)
                })();
                RaftAppResponse::Published(finish_apply_result(result)?)
            }
            _ => RaftAppResponse::Commit(Err(RpcError::Protocol(
                "Raft command was sent to the wrong group".to_string(),
            ))),
        })
    }
}
