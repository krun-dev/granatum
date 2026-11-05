//! The independent frozen-generation checkpoint tool.
use super::*;
struct RegionCheckpointReader<'a> {
    runtime: &'a Runtime,
    base_lsn: u64,
    head_lsn: u64,
}

impl crate::storage::checkpoint::CheckpointReader for RegionCheckpointReader<'_> {
    fn for_each_record(
        &self,
        visitor: &mut dyn FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut after_lsn = self.base_lsn;
        while after_lsn < self.head_lsn {
            let page = self
                .runtime
                .keeper_rpc
                .fetch_region_records_page(
                    &self.runtime.keeper_endpoint,
                    &self.runtime.identity,
                    after_lsn,
                )
                .map_err(|error| format!("fetch checkpoint WAL page: {error}"))?;
            if page.compacted_lsn > self.base_lsn || page.records.is_empty() {
                return Err("checkpoint WAL pagination crossed compacted history".to_string());
            }
            for record in page.records {
                if record.commit_lsn > self.head_lsn && after_lsn == self.head_lsn {
                    // FetchRegionRecords is intentionally a generic Region
                    // tail API and may return records from the new active
                    // generation in the same page. The frozen descriptor is
                    // the checkpoint fence; never consume bytes past it.
                    return Ok(());
                }
                if record.commit_lsn != after_lsn.saturating_add(1)
                    || record.commit_lsn > self.head_lsn
                {
                    return Err("checkpoint WAL pagination has an LSN gap".to_string());
                }
                visitor(&record.command)?;
                after_lsn = record.commit_lsn;
            }
            if after_lsn == self.head_lsn {
                return Ok(());
            }
            if page.next_lsn != after_lsn || !page.has_more || after_lsn >= self.head_lsn {
                return Err("checkpoint WAL pagination metadata is inconsistent".to_string());
            }
        }
        Ok(())
    }
}

impl Runtime {
    pub(super) fn freeze_generation_for_checkpoint(
        &self,
    ) -> Result<Option<FrozenGenerationV1>, String> {
        self.check_session()?;
        let initial = self.region_view()?;
        if let Some(frozen) = initial.frozen_generation {
            return Ok(Some(frozen));
        }
        if initial.commit_lsn == initial.base_lsn {
            return Ok(None);
        }

        // Block new main handles, let existing HTTP transactions drain, then
        // take the short commit latch. This order prevents a deadlock with an
        // existing handle that still needs xSync to finish and close.
        let _main_transition = self.begin_main_transition();
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let view = self.region_view()?;
        if let Some(frozen) = view.frozen_generation {
            return Ok(Some(frozen));
        }
        if view.commit_lsn == view.base_lsn {
            return Ok(None);
        }
        {
            let state = self.lock_state();
            if state.poisoned
                || state.commit_lsn != view.commit_lsn
                || state.applied_lsn != view.commit_lsn
                || state.generation != view.wal_generation
                || state.writer_epoch != view.writer_epoch
            {
                return Err("local WAL is not synchronized with the Region freeze head".into());
            }
        }
        let new_generation = view
            .wal_generation
            .checked_add(1)
            .ok_or_else(|| "WAL generation overflow".to_string())?;
        let frozen = match self.keeper_rpc.freeze_generation(
            &self.keeper_endpoint,
            &self.identity,
            view.writer_epoch,
            view.commit_lsn,
            view.commit_digest,
            new_generation,
        ) {
            Ok(frozen) => frozen,
            Err(error) => {
                let observed = self.region_view()?;
                observed
                    .frozen_generation
                    .filter(|frozen| {
                        observed.writer_epoch == view.writer_epoch
                            && frozen.end_lsn == view.commit_lsn
                            && frozen.end_commit_digest == view.commit_digest
                            && observed.wal_generation == new_generation
                    })
                    .ok_or_else(|| format!("freeze WAL generation: {error}"))?
            }
        };
        failpoint::crash("freeze-after-region");

        let base = self
            .base_snapshot()
            .ok_or_else(|| "checkpoint freeze requires an installed S3 base".to_string())?;
        if base.manifest().head_lsn != frozen.start_lsn
            || base.manifest_digest() != view.base_manifest_digest
            || base.manifest().page_size != frozen.page_size
        {
            return Err("frozen generation does not continue the installed S3 base".to_string());
        }
        // PageKey includes the immutable LSN; transitions retain bounded old views.
        *self
            .base
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = BaseImage::RegionOverlay {
            base: Some(base),
            base_lsn: frozen.start_lsn,
            head_lsn: frozen.end_lsn,
            page_size: frozen.page_size,
            logical_page_count: frozen.logical_page_count,
        };
        self.reset_main(self.base.read().unwrap_or_else(|e| e.into_inner()).clone())?;
        {
            let mut state = self.lock_state();
            state.generation = new_generation;
            state.last_frame = 0;
            state.checkpointed_frame = 0;
            state.wal_salt = [0; 8];
            state.checksum_end = [0; 2];
            state.generation_command_bytes = 0;
        }
        for suffix in ["-wal", "-shm"] {
            let path = PathBuf::from(format!("{}{}", self.anchor_path.display(), suffix));
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(format!(
                        "remove frozen compute file {}: {error}",
                        path.display()
                    ))
                }
            }
        }
        // Disposable file deletion need not survive power loss: every open
        // rebuilds the local session from the committed Region before SQLite opens.
        failpoint::crash("freeze-after-local-reset");
        Ok(Some(frozen))
    }

    pub fn publish_checkpoint(&self) -> Result<Option<PublishResult>, String> {
        if self.storage_policy == StoragePolicy::UnsafeLocal {
            return Err(
                "checkpoint publication is unavailable under the explicit UnsafeLocal storage policy"
                    .to_string(),
            );
        }
        // Serialize maintenance for this database without holding the writer
        // latch across any S3 operation. The frozen generation is immutable;
        // the next generation continues to accept commits during upload.
        let _maintenance_guard = self
            .maintenance_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(frozen) = self.freeze_generation_for_checkpoint()? else {
            return Ok(None);
        };
        let view = self.region_view()?;
        if view.frozen_generation.as_ref() != Some(&frozen)
            || view.wal_generation != frozen.wal_generation.saturating_add(1)
            || view.generation_start_lsn < frozen.end_lsn
            || view.commit_lsn < frozen.end_lsn
        {
            return Err("Region no longer exposes the selected frozen generation".to_string());
        }
        let base = self.base_snapshot();
        if base.as_ref().map(RemoteSnapshot::manifest_digest) != Some(view.base_manifest_digest)
            || base.as_ref().map(|snapshot| snapshot.manifest().head_lsn) != Some(frozen.start_lsn)
        {
            return Err("Region base is not installed as the active S3 snapshot".to_string());
        }
        let frozen_base = base
            .as_ref()
            .cloned()
            .ok_or_else(|| "frozen generation has no installed S3 base".to_string())?;
        let pending = view.catalog.pending_decision.clone();
        if pending.as_ref().is_some_and(|decision| {
            decision.wal_generation != frozen.wal_generation
                || decision.writer_epoch != frozen.writer_epoch
                || decision.base_lsn != frozen.start_lsn
                || decision.base_manifest_digest != view.base_manifest_digest
                || decision.head_lsn != frozen.end_lsn
                || decision.head_commit_digest != frozen.end_commit_digest
                || decision.page_size != frozen.page_size
                || decision.logical_page_count != frozen.logical_page_count
        }) {
            return Err("pending checkpoint decision is outside the frozen generation".into());
        }
        let reader = RegionCheckpointReader {
            runtime: self,
            base_lsn: frozen.start_lsn,
            head_lsn: frozen.end_lsn,
        };
        let source = CheckpointSource {
            identity: self.identity.clone(),
            frozen: frozen.clone(),
            checkpoint_generation: frozen.wal_generation,
            writer_epoch: frozen.writer_epoch,
            base_lsn: frozen.start_lsn,
            base_manifest_digest: view.base_manifest_digest,
            head_lsn: frozen.end_lsn,
            head_commit_digest: frozen.end_commit_digest,
            page_size: frozen.page_size,
            logical_page_count: frozen.logical_page_count,
            base,
            reader: &reader,
        };
        // Immutable content is safe to upload before consensus. The catalog
        // commit and CURRENT remain invisible until Region Raft accepts the
        // exact commit-byte digest as its checkpoint decision.
        let prepared = snapshot::prepare_next_checkpoint(&source)?;
        if let Some(decision) = &pending {
            if prepared.decision_id != decision.decision_id
                || prepared.catalog_commit_bytes != decision.catalog_commit_bytes
                || prepared.revision != decision.revision
                || prepared.head_lsn != decision.head_lsn
                || prepared.head_commit_digest != decision.head_commit_digest
                || prepared.manifest_digest != decision.manifest_digest
            {
                return Err(
                    "reconstructed catalog bytes disagree with the replicated decision".into(),
                );
            }
        }
        let observed = self.region_view()?;
        if observed.frozen_generation.as_ref() != Some(&frozen)
            || observed.base_lsn != frozen.start_lsn
            || observed.base_manifest_digest != view.base_manifest_digest
            || observed.wal_generation != frozen.wal_generation.saturating_add(1)
            || observed.commit_lsn < frozen.end_lsn
            || pending.as_ref().is_some_and(|decision| {
                observed.catalog.pending_decision.as_ref() != Some(decision)
            })
        {
            return Err("frozen generation changed while checkpoint was being published".into());
        }
        self.keeper_rpc
            .decide_checkpoint(
                &self.keeper_endpoint,
                &self.identity,
                prepared.decision_id,
                prepared.catalog_commit_bytes.clone(),
                prepared.revision,
                prepared.head_lsn,
                prepared.head_commit_digest,
                prepared.manifest_digest,
            )
            .map_err(|error| format!("decide checkpoint publication: {error}"))?;
        let result = snapshot::publish_prepared_checkpoint(prepared)?;

        // No S3 work is performed under this barrier. Install the completed
        // immutable image before Region drops the frozen WAL prefix, so every
        // main-page read always has one authoritative source.
        let _main_transition = self.begin_main_transition();
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let before_confirm = self.region_view()?;
        if before_confirm.frozen_generation.as_ref() != Some(&frozen)
            || before_confirm
                .catalog
                .pending_decision
                .as_ref()
                .map(|decision| decision.decision_id)
                != Some(result.decision_id)
        {
            return Err("Region checkpoint decision changed before local base install".into());
        }
        self.install_base(result.snapshot.clone())?;
        let confirmed = match self.keeper_rpc.confirm_published(
            &self.keeper_endpoint,
            &self.identity,
            result.decision_id,
        ) {
            Ok(_) => self.region_view()?,
            Err(confirm_error) => match self.region_view() {
                Ok(observed)
                    if observed.frozen_generation.is_none()
                        && observed.base_lsn == frozen.end_lsn
                        && observed.base_manifest_digest == result.manifest_digest =>
                {
                    observed
                }
                Ok(observed)
                    if observed.frozen_generation.as_ref() == Some(&frozen)
                        && observed.base_lsn == frozen.start_lsn
                        && observed.base_manifest_digest == view.base_manifest_digest =>
                {
                    // Confirm definitely did not take effect. Put the old S3
                    // base and immutable frozen overlay back before allowing
                    // this Runtime to serve or retry the publication.
                    // PageKey includes the immutable LSN; transitions retain bounded old views.
                    *self
                        .base
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                        BaseImage::RegionOverlay {
                            base: Some(frozen_base),
                            base_lsn: frozen.start_lsn,
                            head_lsn: frozen.end_lsn,
                            page_size: frozen.page_size,
                            logical_page_count: frozen.logical_page_count,
                        };
                    return Err(format!("confirm checkpoint publication: {confirm_error}"));
                }
                Ok(_) => {
                    self.lock_state().poisoned = true;
                    return Err(format!(
                        "confirm checkpoint publication returned {confirm_error}; Region moved to an incompatible state"
                    ));
                }
                Err(observe_error) => {
                    // The response may have been lost after Raft applied the
                    // command. Neither the old nor the new base can be chosen
                    // safely without the Region view, so fail closed until a
                    // fresh Runtime reconstructs it from Raft.
                    self.lock_state().poisoned = true;
                    return Err(format!(
                        "confirm checkpoint publication returned {confirm_error}; cannot determine the Raft outcome: {observe_error}"
                    ));
                }
            },
        };
        if confirmed.frozen_generation.is_some()
            || confirmed.base_lsn != frozen.end_lsn
            || confirmed.archived_lsn != frozen.end_lsn
            || confirmed.base_manifest_digest != result.manifest_digest
            || confirmed.wal_generation != frozen.wal_generation.saturating_add(1)
        {
            return Err("confirmed frozen checkpoint did not become the Region base".into());
        }
        Ok(Some(result))
    }

    pub fn rollover(&self, publication: PublishResult) -> Result<(), String> {
        let view = self.region_view()?;
        if view.frozen_generation.is_some()
            || view.base_lsn != publication.archived_lsn
            || view.archived_lsn != publication.archived_lsn
            || view.base_manifest_digest != publication.manifest_digest
            || self
                .base_snapshot()
                .map(|snapshot| snapshot.manifest_digest())
                != Some(publication.manifest_digest)
        {
            return Err("checkpoint publication has not become the installed Region base".into());
        }
        Ok(())
    }
}
