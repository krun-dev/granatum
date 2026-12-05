//! Authoritative compaction plans and atomic base installation.
use super::*;
impl PersistentStateMachine {
    pub(super) fn base_at(
        store: &MemStore,
        stream: &StreamKeyV1,
        lsn: u64,
    ) -> Option<Arc<BaseEntry>> {
        store
            .page_bases
            .get(stream)?
            .range(..=lsn)
            .next_back()
            .map(|(_, entry)| Arc::clone(entry))
    }

    pub async fn compaction_candidate(
        &self,
        after: Option<&WalIdentityV1>,
    ) -> Result<Option<WalIdentityV1>, String> {
        let _guard = self.state.read().await;
        let store = self.database.read();
        let after = after
            .map(|id| encode_stream_key(&StreamKeyV1::from(id)))
            .transpose()?;
        let mut ordered = BTreeMap::new();
        for (stream, head) in &store.heads {
            if head.archived_lsn > head.base_lsn {
                ordered.insert(encode_stream_key(stream)?, head.identity.clone());
            }
        }
        let mut wrap = None;
        for (key, identity) in ordered {
            if after.as_ref().is_none_or(|after| key > *after) {
                return Ok(Some(identity));
            }
            if wrap.is_none() {
                wrap = Some(identity);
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
        let stream = Self::validate_region_identity(region, identity).map_err(|e| e.to_string())?;
        let store = self.database.read();
        let head = store
            .heads
            .get(&stream)
            .cloned()
            .ok_or("database not found")?;
        validate_stream_placement(&head, identity).map_err(|e| e.to_string())?;
        let previous = Self::base_at(&store, &stream, head.base_lsn).map(|b| b.installed.clone());
        let pending = store.compaction_plans.get(&stream).cloned();
        let extent = store
            .archive_extents
            .get(&stream)
            .and_then(|map| map.range(..=head.archived_lsn).next_back())
            .map(|(_, e)| e.as_ref());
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
        store: &MemStore,
        region: &RegionState,
        changes: &mut StateChanges,
        plan: CompactionPlan,
    ) -> ApplyResult<[u8; 32]> {
        plan.validate().map_err(RpcError::Rejected)?;
        let stream = Self::validate_region_identity(region, &plan.identity)?;
        let head = self.current_head_for_apply(store, changes, &stream)?;
        if let Some(existing) = changes
            .compaction_plans
            .get(&stream)
            .cloned()
            .unwrap_or_else(|| store.compaction_plans.get(&stream).cloned())
        {
            if existing == plan {
                return Ok(plan.input_root().map_err(RpcError::Protocol)?);
            }
            return Err(RpcError::Rejected("a compaction plan is already pending".into()).into());
        }
        if plan.identity != head.identity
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
            return Err(RpcError::StaleCompactionPlan.into());
        }
        let extent = store
            .archive_extents
            .get(&stream)
            .and_then(|map| map.range(..=head.archived_lsn).next_back())
            .map(|(_, e)| e.as_ref())
            .ok_or_else(|| RpcError::Rejected("compaction target is not archived".into()))?;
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
        store: &MemStore,
        region: &mut RegionState,
        changes: &mut StateChanges,
        request: InstallBaseRequest,
        manifest_bytes: Vec<u8>,
    ) -> ApplyResult<[u8; 32]> {
        let stream = Self::validate_region_identity(region, &request.identity)?;
        let mut head = self.current_head_for_apply(store, changes, &stream)?;
        let installed = InstalledBase {
            reference: request.manifest.clone(),
            bytes: manifest_bytes.clone(),
        };
        let entry = Arc::new(BaseEntry::new(installed).map_err(RpcError::Rejected)?);
        let manifest = &entry.manifest;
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
            .unwrap_or_else(|| store.compaction_plans.get(&stream).cloned())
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
        head.install_base(
            request.target.lsn,
            request.manifest.digest,
            request.timeline_epoch,
        )
        .map_err(RpcError::Rejected)?;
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
        changes
            .page_bases
            .push((stream.clone(), head.base_lsn, entry));
        changes.compaction_plans.insert(stream.clone(), None);
        changes.heads.insert(stream, head);
        Ok(request.manifest.digest)
    }
}
