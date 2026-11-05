//! Start at a fixed authoritative head without downloading the active WAL.
use super::*;
impl Runtime {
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
        self.check_session()?;
        if self
            .session
            .as_ref()
            .is_none_or(|s| s.epoch != view.writer_epoch)
            || view.generation_start_lsn != view.commit_lsn
        {
            return Err("head changed during writer acquisition".into());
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
        let generation_start_page_count = view.logical_page_count;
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
        state.last_frame = 0;
        state.wal_salt = [0; 8];
        state.checksum_end = [0; 2];
        drop(state);
        drop(install_stage);
        failpoint::crash("compute-before-wal-rebuild");
        for suffix in ["-wal", "-shm", "-wal.rebuild.tmp"] {
            let path = PathBuf::from(format!("{}{suffix}", self.anchor_path.display()));
            match fs::remove_file(path) {
                Ok(()) => (),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => return Err(format!("discard stale Compute WAL: {e}")),
            }
        }
        failpoint::crash("compute-after-wal-rebuild");
        self.check_session()?;
        Ok(())
    }
}
