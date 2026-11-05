//! Rebuild the active local WAL session from authoritative Region state.
use super::*;
impl Runtime {
    pub(super) fn fetch_region_tail(
        &self,
        view: &crate::keeper::rpc::RegionView,
        start_lsn: u64,
    ) -> Result<Vec<Vec<u8>>, String> {
        let mut after_lsn = start_lsn;
        let mut commands = Vec::new();
        while after_lsn < view.commit_lsn {
            let page = crate::support::rotation::measure_read(
                crate::support::rotation::Read::RegionTail,
                || {
                    self.keeper_rpc.fetch_region_records_page(
                        &self.keeper_endpoint,
                        &self.identity,
                        after_lsn,
                    )
                },
                |page| page.records.iter().map(|r| r.command.len()).sum(),
            )
            .map_err(|error| format!("fetch committed Region records: {error}"))?;
            if page.compacted_lsn > start_lsn || page.records.is_empty() {
                return Err(
                    "Region tail is compacted past its base or has a pagination gap".into(),
                );
            }
            for committed in page.records {
                if committed.identity != self.identity
                    || committed.commit_lsn != after_lsn.saturating_add(1)
                    || committed.commit_lsn > view.commit_lsn
                {
                    return Err("Keeper returned a non-contiguous Region record".to_string());
                }
                let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&committed.command)?;
                if record.identity != self.identity
                    || record.writer_epoch != view.writer_epoch
                    || record.wal_generation > view.wal_generation
                    || record.commit_lsn != committed.commit_lsn
                    || record.request_id != committed.request_id
                    || record.request_digest != committed.request_digest
                {
                    return Err(
                        "Keeper Region record metadata disagrees with its WAL command".to_string(),
                    );
                }
                after_lsn = committed.commit_lsn;
                commands.push(committed.command);
            }
            if page.next_lsn != after_lsn
                || (page.has_more && after_lsn >= view.commit_lsn)
                || (!page.has_more && after_lsn != view.commit_lsn)
            {
                return Err("Keeper Region pagination metadata is inconsistent".to_string());
            }
        }
        Ok(commands)
    }

    pub(super) fn synchronize_from_region(&self) -> Result<(), String> {
        let view = {
            let _stage = crate::support::rotation::stage(crate::support::rotation::Stage::GetView);
            self.region_view()?
        };
        let install_stage =
            crate::support::rotation::stage(crate::support::rotation::Stage::InstallView);
        if view.identity != self.identity {
            return Err("Keeper returned a Region view for another placement".to_string());
        }
        let compacted = view.base_lsn > view.catalog.sealed.head_lsn;
        let baseline_lsn = if compacted { 0 } else { view.base_lsn };
        let base_source = if compacted {
            // MAIN is pinned at the current WAL session's start, which may be
            // older than the newest compaction. Keeper selects a retained base
            // at/before that exact LSN. The original EmptyBase remains fallback.
            let empty = snapshot::canonical_empty_base_manifest_digest(
                &self.identity,
                &empty_sqlite_page(),
            )?;
            Some(snapshot::load_by_digest(&self.identity, empty)?)
        } else if view.base_manifest_digest == [0; 32] {
            return Err("Region base is not initialized".to_string());
        } else if view.base_lsn == 0 && self.storage_policy == StoragePolicy::UnsafeLocal {
            let expected = snapshot::canonical_empty_base_manifest_digest(
                &self.identity,
                &empty_sqlite_page(),
            )?;
            if view.base_manifest_digest != expected {
                return Err("local development base digest is not canonical".to_string());
            }
            None
        } else {
            let current = self.base_snapshot();
            let snapshot = match current {
                Some(snapshot)
                    if snapshot.manifest_digest() == view.base_manifest_digest
                        && snapshot.manifest().head_lsn == view.base_lsn =>
                {
                    snapshot
                }
                _ => snapshot::load_by_digest(&self.identity, view.base_manifest_digest)?,
            };
            if snapshot.manifest().head_lsn != view.base_lsn
                || snapshot.manifest().page_size != view.page_size
            {
                return Err("Region base metadata disagrees with its S3 manifest".to_string());
            }
            Some(snapshot)
        };
        let base_page_size = base_source
            .as_ref()
            .map_or(SQLITE_PAGE_SIZE as u32, |snapshot| {
                snapshot.manifest().page_size
            });

        if base_page_size as usize != SQLITE_PAGE_SIZE {
            return Err("Granatum currently supports only 4096-byte SQLite pages".to_string());
        }
        let retained = self.fetch_region_tail(&view, view.generation_start_lsn)?;
        let mut expected_lsn = view.generation_start_lsn.saturating_add(1);
        let generation_start_page_count = view.generation_start_page_count;
        let mut commands = Vec::new();
        let mut head_record: Option<WalTxnRecordV1> = None;
        let mut last_record: Option<WalTxnRecordV1> = None;
        for command in retained {
            let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&command)?;
            if record.previous_lsn != expected_lsn.saturating_sub(1)
                || record.commit_lsn != expected_lsn
            {
                return Err("Region WAL tail has an LSN gap".to_string());
            }
            expected_lsn = expected_lsn.saturating_add(1);
            head_record = Some((*record).clone());
            last_record = Some((*record).clone());
            commands.push(command);
        }
        if expected_lsn != view.commit_lsn.saturating_add(1) {
            return Err("Region WAL tail does not reach Region head".to_string());
        }
        if let Some(record) = &head_record {
            if record.digest()? != view.commit_digest
                || record.page_size != view.page_size
                || record.db_size_after_commit != view.logical_page_count
            {
                return Err("Region WAL tail does not match Region head metadata".to_string());
            }
        } else if view.commit_lsn != view.generation_start_lsn {
            return Err("Region head is ahead of base without retained WAL".to_string());
        }

        let base = if view.generation_start_lsn == baseline_lsn {
            match base_source {
                Some(snapshot) => BaseImage::Remote(snapshot),
                None => BaseImage::Empty,
            }
        } else {
            BaseImage::RegionOverlay {
                base: base_source,
                base_lsn: baseline_lsn,
                head_lsn: view.generation_start_lsn,
                page_size: base_page_size,
                logical_page_count: generation_start_page_count,
            }
        };

        self.reset_main(base.clone())?;
        for command in &commands {
            let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(command)?;
            self.register_committed_frames(&record);
        }
        // PageKey includes the immutable LSN; transitions retain bounded old views.
        *self
            .base
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = base;
        let mut state = self.lock_state();
        state.writer_epoch = view.writer_epoch;
        state.generation = view.wal_generation;
        state.generation_command_bytes = view.wal_session_command_bytes;
        state.commit_lsn = view.commit_lsn;
        state.applied_lsn = view.commit_lsn;
        state.checkpointed_frame = 0;
        state.bootstrapping = false;
        state.poisoned = false;
        if let Some(record) = last_record {
            state.last_frame = record.end_frame;
            state.wal_salt = record.wal_salt;
            state.checksum_end = record.checksum_end;
        } else {
            state.last_frame = 0;
            state.wal_salt = [0; 8];
            state.checksum_end = [0; 2];
        }
        drop(install_stage);
        let _stage = crate::support::rotation::stage(crate::support::rotation::Stage::LocalSync);
        failpoint::crash("compute-before-wal-rebuild");
        Self::rebuild_compute_wal_from_commands(
            &self.compute_dir,
            &self.anchor_path,
            &commands,
            &state,
            self.max_compute_wal_bytes,
        )?;
        failpoint::crash("compute-after-wal-rebuild");
        Ok(())
    }
}
