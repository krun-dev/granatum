//! Local WAL session rotation and durable transaction admission.
use super::*;
#[cfg(feature = "benchmarks")]
use crate::support::commit_trace::{self, RequestPhase};
impl Runtime {
    /// Only one connection drives optional PASSIVE + reset for this WAL.
    /// A losing opener or maintenance tick can proceed and try again later.
    pub(crate) fn try_wal_maintenance(
        &self,
        run: impl FnOnce() -> Result<bool, String>,
    ) -> Result<bool, String> {
        let _owner = match self.checkpoint_owner.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(false),
            Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
        };
        run()
    }

    /// The local SQLite WAL and the logical bytes charged to this Keeper
    /// generation have independent limits. Leave room for an incoming write
    /// when the background worker is busy with other databases.
    pub(crate) fn wal_headroom_is_low(&self) -> bool {
        let state = self.lock_state();
        self.low_wal_headroom(&state, native_wal_bytes(state.last_frame))
    }

    fn low_wal_headroom(&self, state: &RuntimeState, native_bytes: u64) -> bool {
        native_bytes >= self.max_compute_wal_bytes - self.max_compute_wal_bytes / 4
            || state.generation_command_bytes >= MAX_CHECKPOINT_GENERATION_BYTES * 3 / 4
    }

    /// The threshold is checked only against committed bytes, never in xWrite.
    pub(crate) fn wal_rotation_due(&self, idle_for: std::time::Duration) -> Option<(u64, bool)> {
        let state = self.lock_state();
        let native_bytes = native_wal_bytes(state.last_frame);
        if state.last_frame == 0
            || (state.last_frame <= state.checkpointed_frame
                && !self.low_wal_headroom(&state, native_bytes))
        {
            return None;
        }
        let bytes = native_bytes.max(state.generation_command_bytes);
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

    /// SQLite holds its WAL write/reset locks. Advance the replicated session
    /// before allowing reuse of local frame numbers; MAIN and connections stay live.
    pub(crate) fn begin_native_wal_session(&self) -> Result<(), String> {
        self.check_session()?;
        let _commit = self.commit_guard.lock().unwrap_or_else(|e| e.into_inner());
        if self.lock_state().last_frame == 0 {
            return Ok(());
        }
        let view = self.region_view()?;
        let state = self.lock_state();
        if view.commit_lsn != state.commit_lsn || view.writer_epoch != state.writer_epoch {
            return Err("WAL reset lost writer ownership".into());
        }
        let (salt, last_frame) = (state.wal_salt, state.last_frame);
        drop(state);
        self.checkpoint_progress(salt, last_frame as i32, last_frame as i32);
        crate::support::failpoint::crash("compute-before-native-wal-reset");
        let _stage = crate::support::rotation::stage(crate::support::rotation::Stage::SwitchRpc);
        if let Err(error) = self.keeper_rpc.rotate_wal_session(
            &self.keeper_endpoint,
            &self.identity,
            view.writer_epoch,
            view.commit_lsn,
            view.commit_digest,
        ) {
            let observed = self.region_view()?;
            if observed.writer_epoch != view.writer_epoch
                || observed.generation_start_lsn != view.commit_lsn
                || observed.commit_lsn != view.commit_lsn
                || observed.commit_digest != view.commit_digest
                || observed.wal_generation != view.wal_generation
            {
                self.lock_state().poisoned = true;
                return Err(format!("begin native WAL session: {error}"));
            }
        }
        crate::support::rotation::mark_switched();
        let mut state = self.lock_state();
        state.last_frame = 0;
        state.checkpointed_frame = 0;
        state.wal_salt = [0; 8];
        state.checksum_end = [0; 2];
        state.generation_command_bytes = 0;
        drop(state);
        self.delta_bases
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.frames
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear_frames();
        crate::support::failpoint::crash("compute-after-native-wal-reset");
        Ok(())
    }

    pub fn append_record(
        &self,
        start_frame: u32,
        end_frame: u32,
        page_size: u32,
        db_pages: u32,
        payload: &[u8],
    ) -> Result<(), AppendRecordError> {
        #[cfg(feature = "benchmarks")]
        let trace_start = commit_trace::now();
        self.check_session().map_err(AppendRecordError::Fatal)?;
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
        let mut bases = self.delta_bases.lock().unwrap_or_else(|e| e.into_inner());
        bases.advance(lsn);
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
            bases.pages(),
        )?;
        let (record, encoded) = prepared.into_parts();
        let request_id = record.request_id;
        let attempted_bytes = u64::try_from(record.logical_bytes()?)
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
        let mut request = AppendCommitRequest::new(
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
        #[cfg(feature = "benchmarks")]
        let trace_rpc = {
            let key = (request.region_id, request.request_id);
            commit_trace::sql_request(key);
            let now = commit_trace::now();
            commit_trace::request(key, RequestPhase::ComputePrepare, trace_start, now, None);
            now
        };
        let receipt = match self.keeper.append_commit(&request) {
            Err(crate::keeper::client::ClientError::Rejected(message))
                if message == crate::model::page_codec::BASE_EXPIRED =>
            {
                bases.clear();
                request = AppendCommitRequest::new(
                    record.identity.storage_shard_id,
                    record.identity.placement_epoch,
                    record.writer_epoch,
                    record.previous_lsn,
                    record.commit_lsn,
                    request_id,
                    record.request_digest,
                    record.encode_with_bases(bases.pages())?,
                )?;
                self.keeper.append_commit(&request)
            }
            result => result,
        }
        .map_err(|error| AppendRecordError::Fatal(error.to_string()))?;
        #[cfg(feature = "benchmarks")]
        let trace_publish = {
            let now = commit_trace::now();
            commit_trace::request(
                (request.region_id, request.request_id),
                RequestPhase::ComputeRpc,
                trace_rpc,
                now,
                None,
            );
            now
        };
        if receipt.commit_lsn != lsn {
            return Err("Keeper acknowledged an unexpected commit LSN".into());
        }
        if bases
            .admit(&record, &request.command, receipt.region_seq)
            .is_err()
        {
            bases.clear();
        }
        drop(bases);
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
        drop(state);
        let _publish_timer =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ComputePublish);
        self.register_committed_frames(&record);
        #[cfg(feature = "benchmarks")]
        commit_trace::request(
            (request.region_id, request.request_id),
            RequestPhase::ComputePublish,
            trace_publish,
            commit_trace::now(),
            None,
        );
        Ok(())
    }
}

fn native_wal_bytes(last_frame: u32) -> u64 {
    if last_frame == 0 {
        0
    } else {
        32 + u64::from(last_frame) * (4096 + 24)
    }
}
