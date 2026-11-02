//! Authoritative compaction plans and atomic base installation.
use super::*;
impl PersistentStateMachine {
    pub(super) fn base_at(
        transaction: &redb::ReadTransaction,
        stream: &StreamKeyV1,
        lsn: u64,
    ) -> Result<Option<InstalledBase>, String> {
        let table = transaction
            .open_table(PAGE_BASE_TABLE)
            .map_err(|e| e.to_string())?;
        let (first, last) = stream_key_range(stream, 0, lsn)?;
        let result = table
            .range(first.as_slice()..=last.as_slice())
            .map_err(|e| e.to_string())?
            .next_back()
            .map(|row| {
                let (_, value) = row.map_err(|e| e.to_string())?;
                bincode::deserialize(value.value()).map_err(|e| e.to_string())
            })
            .transpose()?;
        Ok(result)
    }

    pub(super) fn saved_plan(
        &self,
        stream: &StreamKeyV1,
    ) -> Result<Option<CompactionPlan>, String> {
        let tx = self.database.begin_read().map_err(|e| e.to_string())?;
        let table = tx
            .open_table(COMPACTION_PLAN_TABLE)
            .map_err(|e| e.to_string())?;
        let key = encode_stream_key(stream)?;
        let value = table.get(key.as_slice()).map_err(|e| e.to_string())?;
        value
            .map(|v| bincode::deserialize(v.value()).map_err(|e| e.to_string()))
            .transpose()
    }

    pub async fn compaction_candidate(
        &self,
        after: Option<&WalIdentityV1>,
    ) -> Result<Option<WalIdentityV1>, String> {
        let _guard = self.state.read().await;
        let tx = self.database.begin_read().map_err(|e| e.to_string())?;
        let table = tx.open_table(DB_HEAD_TABLE).map_err(|e| e.to_string())?;
        let after = after
            .map(|id| encode_stream_key(&StreamKeyV1::from(id)))
            .transpose()?;
        let mut wrap = None;
        for row in table.iter().map_err(|e| e.to_string())? {
            let (key, value) = row.map_err(|e| e.to_string())?;
            let head: ShardStateV1 =
                bincode::deserialize(value.value()).map_err(|e| e.to_string())?;
            if head.archived_lsn > head.base_lsn && head.frozen_generation.is_none() {
                if after
                    .as_ref()
                    .is_none_or(|after| key.value() > after.as_slice())
                {
                    return Ok(Some(head.identity));
                }
                if wrap.is_none() {
                    wrap = Some(head.identity);
                }
            }
        }
        Ok(wrap)
    }

    pub async fn compaction_context(
        &self,
        identity: &WalIdentityV1,
    ) -> Result<CompactionContext, String> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err("Meta has no page compaction".into());
        };
        if region.journal.checkpoint_used {
            return Err("compaction requires current Journal history".into());
        }
        let stream = Self::validate_region_identity(region, identity).map_err(|e| e.to_string())?;
        let head = self
            .load_head(&stream)
            .map_err(|e| e.to_string())?
            .ok_or("database not found")?;
        validate_stream_placement(&head, identity).map_err(|e| e.to_string())?;
        let tx = self.database.begin_read().map_err(|e| e.to_string())?;
        let previous = Self::base_at(&tx, &stream, head.base_lsn)?;
        let pending = self.saved_plan(&stream)?;
        let table = tx
            .open_table(ARCHIVE_EXTENT_TABLE)
            .map_err(|e| e.to_string())?;
        let (first, last) = stream_key_range(&stream, 0, head.archived_lsn)?;
        let extent = table
            .range(first.as_slice()..=last.as_slice())
            .map_err(|e| e.to_string())?
            .next_back()
            .map(|row| {
                let (_, value) = row.map_err(|e| e.to_string())?;
                bincode::deserialize::<journal::ArchiveExtent>(value.value())
                    .map_err(|e| e.to_string())
            })
            .transpose()?;
        let logical_page_count = extent.map_or(head.logical_page_count, |e| e.logical_page_count);
        Ok(CompactionContext {
            expected_base: BaseVersion {
                lsn: head.base_lsn,
                manifest_digest: head.base_manifest_digest,
            },
            target: Position {
                lsn: head.archived_lsn,
                digest: head.archived_commit_digest,
            },
            logical_page_count,
            journal: region.journal.clone(),
            previous,
            pending,
        })
    }

    pub(super) fn plan_for_apply(
        &self,
        region: &RegionState,
        changes: &mut StateChanges,
        log_id: LogId<NodeId>,
        plan: CompactionPlan,
    ) -> ApplyResult<[u8; 32]> {
        plan.validate().map_err(RpcError::Rejected)?;
        let stream = Self::validate_region_identity(region, &plan.identity)?;
        let head = self.current_head_for_apply(changes, &stream, log_id)?;
        if let Some(existing) = changes
            .compaction_plans
            .get(&stream)
            .cloned()
            .unwrap_or(self.saved_plan(&stream).map_err(RpcError::Protocol)?)
        {
            if existing == plan {
                return Ok(plan.input_root().map_err(RpcError::Protocol)?);
            }
            return Err(RpcError::Rejected("a compaction plan is already pending".into()).into());
        }
        if head.frozen_generation.is_some()
            || region.journal.checkpoint_used
            || plan.identity != head.identity
            || plan.timeline_epoch != head.writer_epoch
            || plan.expected_base
                != (BaseVersion {
                    lsn: head.base_lsn,
                    manifest_digest: head.base_manifest_digest,
                })
            || plan.target.lsn != head.archived_lsn
            || plan.target.digest != head.archived_commit_digest
            || plan.archive_revision != region.journal.archive_revision
            || plan.archive_commit_digest != region.journal.archive_commit_digest
        {
            return Err(RpcError::Rejected(
                "compaction plan has a stale input cut/base/epoch".into(),
            )
            .into());
        }
        let tx = self
            .database
            .begin_read()
            .map_err(|e| RpcError::Protocol(e.to_string()))?;
        let table = tx
            .open_table(ARCHIVE_EXTENT_TABLE)
            .map_err(|e| RpcError::Protocol(e.to_string()))?;
        let (first, last) =
            stream_key_range(&stream, 0, head.archived_lsn).map_err(RpcError::Protocol)?;
        let (_, value) = table
            .range(first.as_slice()..=last.as_slice())
            .map_err(|e| RpcError::Protocol(e.to_string()))?
            .next_back()
            .ok_or_else(|| RpcError::Rejected("compaction target is not archived".into()))?
            .map_err(|e| RpcError::Protocol(e.to_string()))?;
        let extent: journal::ArchiveExtent =
            bincode::deserialize(value.value()).map_err(|e| RpcError::Protocol(e.to_string()))?;
        if extent.last_lsn != plan.target.lsn
            || extent.logical_page_count != plan.logical_page_count
        {
            return Err(RpcError::Rejected(
                "compaction target geometry differs from archived commit".into(),
            )
            .into());
        }
        let root = plan.input_root().map_err(RpcError::Protocol)?;
        changes.compaction_plans.insert(stream, Some(plan));
        Ok(root)
    }

    pub(super) fn install_for_apply(
        &self,
        region: &mut RegionState,
        changes: &mut StateChanges,
        log_id: LogId<NodeId>,
        request: InstallBaseRequest,
        manifest_bytes: Vec<u8>,
    ) -> ApplyResult<[u8; 32]> {
        let stream = Self::validate_region_identity(region, &request.identity)?;
        let mut head = self.current_head_for_apply(changes, &stream, log_id)?;
        let installed = InstalledBase {
            reference: request.manifest.clone(),
            bytes: manifest_bytes.clone(),
        };
        let manifest = installed.manifest().map_err(RpcError::Rejected)?;
        if request.manifest.key
            != format!(
                "{}manifest-{}",
                crate::formats::page_base::output_prefix(&request.identity, request.plan_id),
                hex::encode(request.manifest.digest)
            )
        {
            return Err(RpcError::Rejected("BaseManifest is outside plan namespace".into()).into());
        }
        if head.identity != request.identity
            || manifest.identity != request.identity
            || manifest.timeline_epoch != head.writer_epoch
            || manifest.position != request.target
            || manifest.logical_page_count != request.logical_page_count
            || manifest.plan_id != request.plan_id
            || manifest.indexes.len() != request.outputs.len()
            || !manifest
                .indexes
                .iter()
                .zip(&request.outputs)
                .all(|(i, o)| i.pages == o.pages && i.object == o.page_index)
        {
            return Err(RpcError::Rejected("InstallBase manifest/identity mismatch".into()).into());
        }
        if head.base_lsn == request.target.lsn
            && head.base_manifest_digest == request.manifest.digest
        {
            return Ok(head.base_manifest_digest);
        }
        let plan = changes
            .compaction_plans
            .get(&stream)
            .cloned()
            .unwrap_or(self.saved_plan(&stream).map_err(RpcError::Protocol)?)
            .ok_or_else(|| RpcError::Rejected("no authoritative compaction plan".into()))?;
        request
            .validate(
                &plan,
                BaseVersion {
                    lsn: head.base_lsn,
                    manifest_digest: head.base_manifest_digest,
                },
                head.archived_lsn,
            )
            .map_err(RpcError::Rejected)?;
        if request.timeline_epoch != head.writer_epoch {
            return Err(RpcError::Rejected("compaction writer epoch changed".into()).into());
        }
        append_journal_event(
            region,
            changes,
            EventPayload::BaseInstalled {
                identity: head.identity.clone(),
                head_lsn: head.commit_lsn,
                head_digest: head.commit_digest,
                reference: request.manifest.clone(),
                manifest_bytes,
            },
        )?;
        head.base_lsn = request.target.lsn;
        head.base_manifest_digest = request.manifest.digest;
        head.validate().map_err(RpcError::Rejected)?;
        changes
            .page_bases
            .push((stream.clone(), head.base_lsn, installed));
        changes.compaction_plans.insert(stream.clone(), None);
        changes.heads.insert(stream, head);
        Ok(request.manifest.digest)
    }
}
