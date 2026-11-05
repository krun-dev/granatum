//! Local WAL session rotation and durable transaction admission.
use super::*;
impl Runtime {
    /// Rotate a bounded local WAL at an idle connection boundary once its
    /// Region command budget reaches the configured threshold. The committed
    /// prefix becomes a fixed remote MAIN view backed by the installed S3 base
    /// plus retained Region records. Small WALs remain reusable across
    /// connections, avoiding needless cold remote reads.
    pub(crate) fn prepare_database_session(&self) -> Result<(), String> {
        self.rotate_wal_session_at(self.wal_session_rotation_bytes)
            .map(|_| ())
    }

    /// The threshold is checked only against committed bytes, never in xWrite.
    pub(crate) fn wal_rotation_due(&self, idle_for: std::time::Duration) -> Option<(u64, bool)> {
        let state = self.lock_state();
        let bytes = if state.last_frame == 0 {
            0
        } else {
            32 + u64::from(state.last_frame) * (4096 + 24)
        };
        if bytes >= self.wal_session_rotation_bytes {
            Some((self.wal_session_rotation_bytes, true))
        } else if bytes >= self.wal_idle_rotation_bytes
            && idle_for >= std::time::Duration::from_millis(self.wal_idle_rotation_ms)
        {
            Some((self.wal_idle_rotation_bytes, false))
        } else {
            None
        }
    }

    pub(crate) fn rotate_wal_session_at(&self, threshold: u64) -> Result<bool, String> {
        let frames = self.lock_state().last_frame;
        if frames == 0 || 32 + u64::from(frames) * (4096 + 24) < threshold {
            return Ok(false);
        }
        let Some(_main_transition) = self.try_begin_idle_main_transition() else {
            // Concurrent connections share the same local WAL/SHM session.
            // The last one to close makes the next open eligible to rotate.
            return Ok(false);
        };
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let view = {
            let _stage = crate::support::rotation::stage(crate::support::rotation::Stage::GetView);
            self.region_view()?
        };
        if view.frozen_generation.is_some()
            || view.commit_lsn == view.generation_start_lsn
            || view.commit_lsn == 0
        {
            return Ok(false);
        }
        {
            let _stage =
                crate::support::rotation::stage(crate::support::rotation::Stage::SwitchRpc);
            if let Err(error) = self.keeper_rpc.rotate_wal_session(
                &self.keeper_endpoint,
                &self.identity,
                view.commit_lsn,
                view.commit_digest,
            ) {
                let observed = self.region_view()?;
                if observed.wal_generation != view.wal_generation
                    || observed.generation_start_lsn != view.commit_lsn
                    || observed.commit_lsn != view.commit_lsn
                    || observed.commit_digest != view.commit_digest
                {
                    return Err(format!("rotate local WAL session: {error}"));
                }
            }
        }
        crate::support::rotation::mark_switched();
        self.synchronize_from_region()?;
        Ok(true)
    }

    pub fn append_record(
        &self,
        start_frame: u32,
        end_frame: u32,
        page_size: u32,
        db_pages: u32,
        payload: &[u8],
    ) -> Result<(), AppendRecordError> {
        let prepare_timer =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ComputePrepare);
        if payload.len() as u64 > self.max_compute_wal_bytes {
            return Err(AppendRecordError::Fatal(format!(
                "WAL payload exceeds GRANATUM_MAX_COMPUTE_WAL_BYTES ({})",
                self.max_compute_wal_bytes
            )));
        }
        let _commit_guard = self
            .commit_guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let state = self.lock_state();
        if (state.last_frame == 0 && start_frame != 1)
            || (state.last_frame > 0 && start_frame != state.last_frame + 1)
        {
            return Err("WAL transaction does not continue the runtime frame chain".into());
        }
        let lsn = state.commit_lsn + 1;
        let checksum_start = if start_frame == 1 {
            if payload.len() < 32 {
                return Err("captured WAL is missing its header".into());
            }
            [
                u32::from_be_bytes(payload[24..28].try_into().unwrap()),
                u32::from_be_bytes(payload[28..32].try_into().unwrap()),
            ]
        } else {
            state.checksum_end
        };
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "system clock is before UNIX epoch".to_string())?
            .as_micros();
        let timestamp = i64::try_from(timestamp)
            .map_err(|_| AppendRecordError::from("commit timestamp does not fit in i64"))?;
        let client_request = self
            .request_context
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .filter(|(owner, _)| *owner == std::thread::current().id())
            .map(|(_, token)| token.clone());
        let prepared = WalTxnRecordV1::prepare_capture(
            self.identity.clone(),
            state.writer_epoch,
            state.generation,
            state.commit_lsn,
            lsn,
            timestamp,
            start_frame,
            end_frame,
            page_size,
            db_pages,
            checksum_start,
            payload,
            client_request,
        )?;
        let (record, encoded) = prepared.into_parts();
        let request_id = record.request_id;
        let attempted_bytes = u64::try_from(encoded.len())
            .map_err(|_| AppendRecordError::from("encoded WAL command size overflow"))?;
        let next_generation_bytes = state
            .generation_command_bytes
            .checked_add(attempted_bytes)
            .ok_or_else(|| AppendRecordError::from("WAL generation byte budget overflow"))?;
        if next_generation_bytes > MAX_CHECKPOINT_GENERATION_BYTES {
            return Err(AppendRecordError::CheckpointRequired {
                current_bytes: state.generation_command_bytes,
                attempted_bytes,
                limit_bytes: MAX_CHECKPOINT_GENERATION_BYTES,
            });
        }
        let request = AppendCommitRequest::new(
            record.identity.storage_shard_id,
            record.identity.placement_epoch,
            record.writer_epoch,
            record.previous_lsn,
            record.commit_lsn,
            request_id,
            record.request_digest,
            encoded,
        )?;
        drop(state);
        drop(prepare_timer);
        let receipt = self
            .keeper
            .append_commit(&request)
            .map_err(|error| AppendRecordError::Fatal(error.to_string()))?;
        if receipt.commit_lsn != lsn {
            return Err("Keeper acknowledged an unexpected commit LSN".into());
        }
        let mut state = self.lock_state();
        if state.commit_lsn != record.previous_lsn
            || state.generation != record.wal_generation
            || state.writer_epoch != record.writer_epoch
        {
            state.poisoned = true;
            return Err("runtime state changed while Keeper commit was in flight".into());
        }
        state.commit_lsn = lsn;
        state.applied_lsn = lsn;
        state.last_frame = end_frame;
        state.wal_salt = record.wal_salt;
        state.checksum_end = record.checksum_end;
        state.generation_command_bytes = next_generation_bytes;
        state.durable_log_appends += 1;
        state.committed_frames += u64::from(end_frame - start_frame + 1);
        Ok(())
    }

    pub(super) fn rebuild_compute_wal_from_commands(
        compute_dir: &Path,
        anchor: &Path,
        commands: &[Vec<u8>],
        state: &RuntimeState,
        max_compute_wal_bytes: u64,
    ) -> Result<(), String> {
        let wal_path = PathBuf::from(format!("{}-wal", anchor.display()));
        let shm_path = PathBuf::from(format!("{}-shm", anchor.display()));
        let temporary = PathBuf::from(format!("{}.rebuild.tmp", wal_path.display()));
        if commands.is_empty() {
            for path in [&wal_path, &shm_path, &temporary] {
                if path.exists() {
                    fs::remove_file(path)
                        .map_err(|error| format!("remove disposable compute file: {error}"))?;
                }
            }
            // Keeper already owns the session cut. If deletion is lost on power
            // failure, startup removes these stale files again before opening SQLite.
            return Ok(());
        }

        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| format!("create rebuilt compute WAL: {error}"))?;
        let mut expected_frame = 1_u32;
        let mut expected_header: Option<[u8; 32]> = None;
        let mut total = 0_u64;
        let mut checksum_end = None;
        for encoded in commands {
            let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(encoded)?;
            record.validate()?;
            if record.writer_epoch != state.writer_epoch
                || record.wal_generation != state.generation
                || record.start_frame != expected_frame
            {
                return Err("Region tail breaks the current WAL frame chain".to_string());
            }
            match expected_header {
                None => {
                    expected_header = Some(record.wal_header);
                    file.write_all(&record.wal_header)
                        .map_err(|error| format!("write rebuilt WAL header: {error}"))?;
                    total = 32;
                }
                Some(header) if header != record.wal_header => {
                    return Err("Region tail contains conflicting WAL headers".to_string());
                }
                Some(_) => {}
            }
            for frame in &record.frames {
                if frame.frame_no != expected_frame {
                    return Err("Region tail has a WAL frame gap".to_string());
                }
                file.write_all(&frame.frame_header)
                    .and_then(|_| file.write_all(&frame.page_bytes))
                    .map_err(|error| format!("write rebuilt WAL frame: {error}"))?;
                total = total
                    .checked_add(24 + frame.page_bytes.len() as u64)
                    .ok_or_else(|| "rebuilt WAL size overflow".to_string())?;
                if total > max_compute_wal_bytes {
                    return Err("rebuilt compute WAL exceeds the configured limit".to_string());
                }
                expected_frame = expected_frame
                    .checked_add(1)
                    .ok_or_else(|| "WAL frame number overflow".to_string())?;
            }
            checksum_end = Some(record.checksum_end);
        }
        if expected_frame.saturating_sub(1) != state.last_frame
            || checksum_end != Some(state.checksum_end)
        {
            return Err("rebuilt WAL does not match Region head".to_string());
        }
        file.sync_all()
            .map_err(|error| format!("sync rebuilt compute WAL: {error}"))?;
        drop(file);
        fs::rename(&temporary, &wal_path)
            .map_err(|error| format!("install rebuilt compute WAL: {error}"))?;
        if shm_path.exists() {
            fs::remove_file(&shm_path)
                .map_err(|error| format!("remove stale compute shm: {error}"))?;
        }
        sync_dir(compute_dir)
    }
}
