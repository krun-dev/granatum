//! RecoveryRoot 的 Raft 发布决定，以及全新 Region 的归档状态导入。
use super::*;
use crate::formats::recovery::{RecoveryRoot, RecoveryState};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RecoveryPublication {
    pub current: Option<Vec<u8>>,
    pub pending: Option<Vec<u8>>,
}
impl PersistentStateMachine {
    pub async fn recovery_needs_work(&self, seq: u64, time: i64, interval_micros: i64) -> bool {
        let state = self.state.read().await;
        let GroupState::Region(r) = &state.group else {
            return false;
        };
        r.recovery.pending.is_some()
            || (seq > 0
                && r.recovery.current.as_ref().is_none_or(|b| {
                    RecoveryRoot::decode(b)
                        .is_ok_and(|root| time.saturating_sub(root.cursor.time) >= interval_micros)
                }))
    }
    pub async fn recovery_publication(&self) -> Result<RecoveryPublication, String> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err("Meta has no RecoveryRoot".into());
        };
        Ok(region.recovery.clone())
    }
    pub(super) fn prepare_recovery_root(
        region: &mut RegionState,
        bytes: Vec<u8>,
    ) -> Result<[u8; 32], RpcError> {
        let root = RecoveryRoot::decode(&bytes).map_err(RpcError::Protocol)?;
        let cursor = &root.cursor;
        let journal = &region.journal;
        if root.namespace.region_id != region.region_id
            || root.namespace.incarnation != region.shard_incarnation
            || cursor.revision != journal.archive_revision
            || cursor.seq != journal.archived_seq
            || cursor.commit_digest != journal.archive_commit_digest
            || cursor.segment_digest != journal.segment_digest
            || cursor.event_digest != journal.archived_event_digest
        {
            return Err(RpcError::Rejected(
                "RecoveryRoot is not at the confirmed archive cut".into(),
            ));
        }
        let previous = region
            .recovery
            .current
            .as_ref()
            .map(|b| RecoveryRoot::decode(b))
            .transpose()
            .map_err(RpcError::Protocol)?;
        if root.previous
            != previous
                .as_ref()
                .map(RecoveryRoot::reference)
                .transpose()
                .map_err(RpcError::Protocol)?
            || root.generation != previous.as_ref().map_or(1, |r| r.generation + 1)
            || previous
                .as_ref()
                .is_some_and(|r| r.namespace != root.namespace || r.cursor.seq > root.cursor.seq)
        {
            return Err(RpcError::Rejected(
                "RecoveryRoot parent/generation conflict".into(),
            ));
        }
        if region
            .recovery
            .pending
            .as_ref()
            .is_some_and(|p| p != &bytes)
        {
            return Err(RpcError::Rejected(
                "another RecoveryRoot publication is pending".into(),
            ));
        }
        let hash = crate::model::objects::digest(&bytes);
        region.recovery.pending = Some(bytes);
        Ok(hash)
    }
    pub(super) fn confirm_recovery_root(
        region: &mut RegionState,
        hash: [u8; 32],
    ) -> Result<[u8; 32], RpcError> {
        if region
            .recovery
            .current
            .as_ref()
            .is_some_and(|b| crate::model::objects::digest(b) == hash)
        {
            return Ok(hash);
        }
        let bytes =
            region.recovery.pending.as_ref().ok_or_else(|| {
                RpcError::Rejected("RecoveryRoot publication is not pending".into())
            })?;
        if crate::model::objects::digest(bytes) != hash {
            return Err(RpcError::Rejected(
                "RecoveryRoot confirmation mismatch".into(),
            ));
        }
        region.recovery.current = region.recovery.pending.take();
        Ok(hash)
    }
    pub fn create_recovered(
        database: Arc<LocalStore>,
        node_id: NodeId,
        recovered: &RecoveryState,
        root: &RecoveryRoot,
    ) -> Result<Self, String> {
        if recovered.cursor != root.cursor
            || recovered.namespace != root.namespace
            || recovered.streams.is_empty()
        {
            return Err("recovered Region and RecoveryRoot disagree".into());
        }
        let bytes = recovered.encode()?;
        if crate::model::objects::digest(&bytes) != root.checkpoint.digest
            || bytes.len() as u64 != root.checkpoint.size
        {
            return Err("recovery import does not match checkpoint bytes".into());
        }
        let mut streams = BTreeMap::new();
        let mut catalogs = BTreeMap::new();
        let mut requests = ReceiptState {
            expiry_cutoff: recovered.expiry_cutoff,
            ..Default::default()
        };
        for (stream, state) in &recovered.streams {
            let head = &state.head;
            if head.identity.storage_shard_id != recovered.namespace.region_id
                || head.identity.shard_incarnation != recovered.namespace.incarnation
                || head.generation_start_lsn != head.commit_lsn
                || head.archived_lsn != head.commit_lsn
                || head.last_frame != 0
            {
                return Err(
                    "recovered stream must have a fresh WAL session at archived head".into(),
                );
            }
            let empty = crate::storage::checkpoint::canonical_empty_base_metadata(
                &head.identity,
                &crate::model::sqlite_image::empty_sqlite_page(),
            )?;
            if empty.manifest_digest != state.empty_digest {
                return Err("recovered EmptyBase mismatch".into());
            }
            let catalog = CatalogStateV1 {
                sealed: CheckpointDecisionV1 {
                    decision_id: empty.decision_id,
                    catalog_commit_bytes: empty.catalog_commit_bytes,
                    revision: 1,
                    previous_catalog_commit_digest: [0; 32],
                    base_lsn: 0,
                    base_manifest_digest: state.empty_digest,
                    head_lsn: 0,
                    head_commit_digest: [0; 32],
                    writer_epoch: head.writer_epoch,
                    wal_generation: 0,
                    page_size: head.page_size,
                    logical_page_count: 1,
                    manifest_digest: state.empty_digest,
                },
                pending_decision: None,
            };
            validate_catalog_state(head, &catalog)?;
            streams.insert(stream.clone(), head.clone());
            catalogs.insert(stream.clone(), catalog);
        }
        for receipt in recovered.receipts.values() {
            requests.count += 1;
            requests.bytes += receipt.encode()?.len() as u64;
        }
        let cursor = &recovered.cursor;
        let group = GroupState::Region(Box::new(RegionState {
            region_id: recovered.namespace.region_id,
            shard_incarnation: recovered.namespace.incarnation,
            streams,
            catalogs,
            requests,
            recovery: RecoveryPublication {
                current: Some(root.encode()?),
                pending: None,
            },
            journal: JournalState {
                committed_at_micros: cursor.time,
                region_seq: cursor.seq,
                event_digest: cursor.event_digest,
                archived_seq: cursor.seq,
                archived_event_digest: cursor.event_digest,
                archive_revision: cursor.revision,
                archive_commit_digest: cursor.commit_digest,
                segment_digest: cursor.segment_digest,
                ..Default::default()
            },
        }));
        Self::open_inner(database, node_id, Some(group), Some(recovered))
    }
    pub(super) fn seed_recovery_tables(
        txn: &redb::WriteTransaction,
        state: &RecoveryState,
    ) -> Result<(), String> {
        let mut extents = txn
            .open_table(ARCHIVE_EXTENT_TABLE)
            .map_err(|e| e.to_string())?;
        let mut bases = txn.open_table(PAGE_BASE_TABLE).map_err(|e| e.to_string())?;
        let mut receipts = txn
            .open_table(CLIENT_RECEIPT_TABLE)
            .map_err(|e| e.to_string())?;
        for (stream, state) in &state.streams {
            for extent in &state.extents {
                let key = stream_record_key(stream, extent.first_lsn)?;
                let bytes = bincode::serialize(extent).map_err(|e| e.to_string())?;
                extents
                    .insert(key.as_slice(), bytes.as_slice())
                    .map_err(|e| e.to_string())?;
            }
            for base in &state.bases {
                let key = stream_record_key(stream, base.manifest()?.position.lsn)?;
                let bytes = bincode::serialize(base).map_err(|e| e.to_string())?;
                bases
                    .insert(key.as_slice(), bytes.as_slice())
                    .map_err(|e| e.to_string())?;
            }
        }
        for receipt in state.receipts.values() {
            let key = stream_request_key(&receipt.stream, receipt.token.id)?;
            let bytes = receipt.encode()?;
            receipts
                .insert(key.as_slice(), bytes.as_slice())
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}
