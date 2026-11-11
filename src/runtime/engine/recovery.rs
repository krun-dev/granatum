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
        if view.page_size as usize != SQLITE_PAGE_SIZE {
            return Err("Granatum currently supports only 4096-byte SQLite pages".into());
        }
        self.reset_main(BaseImage {
            head_lsn: view.generation_start_lsn,
            logical_page_count: view.logical_page_count,
        })?;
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
