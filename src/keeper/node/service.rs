//! RPC routing, linearizable reads and Region command dispatch.
use super::*;
use crate::keeper::client::{AppendCommitRequest, CommitReceipt, CommitStatus};
use crate::model::protocol::WalTxnRecordV1;
impl KeeperService {
    pub(super) fn region(&self, region_id: u64) -> Result<Arc<RegionService>, RpcError> {
        self.regions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&region_id)
            .filter(|region| region.ready.load(Ordering::Acquire))
            .cloned()
            .ok_or_else(|| {
                if self.distributed {
                    RpcError::Unavailable(format!("Region {region_id} is not ready"))
                } else {
                    RpcError::Rejected(format!("unknown Region {region_id}"))
                }
            })
    }

    pub(super) async fn dispatch(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        let request = match request {
            RpcRequest::Hello { .. } | RpcRequest::Authenticate { .. } => {
                return Err(RpcError::Rejected(
                    "RPC authentication must be handled by transport".into(),
                ))
            }
            RpcRequest::RaftPeer {
                cluster_id,
                target,
                group,
                payload,
            } => return self.peer(cluster_id, target, group, payload).await,
            RpcRequest::RaftAdmin {
                cluster_id,
                group,
                action,
            } => return self.admin(cluster_id, group, action).await,
            request => request,
        };
        if let RpcRequest::GetClusterMap { cluster_id } = &request {
            if cluster_id != &self.cluster_id {
                return Err(RpcError::Protocol("cluster id mismatch".into()));
            }
            tokio::time::timeout(
                Duration::from_secs(3),
                self.meta_raft.ensure_linearizable(ReadPolicy::ReadIndex),
            )
            .await
            .map_err(|_| RpcError::Unavailable("Meta quorum read deadline exceeded".into()))?
            .map_err(map_read_error)?;
            let map = self
                .meta_state
                .cluster_map()
                .await
                .map_err(RpcError::Protocol)?
                .ok_or_else(|| RpcError::Unavailable("ClusterMap is not initialized".into()))?;
            return Ok(RpcResponse::ClusterMap(map));
        }
        let region_id = match &request {
            RpcRequest::Hello { .. }
            | RpcRequest::Authenticate { .. }
            | RpcRequest::GetClusterMap { .. }
            | RpcRequest::RaftPeer { .. }
            | RpcRequest::Diagnostic { .. }
            | RpcRequest::RaftAdmin { .. } => unreachable!(),
            RpcRequest::AppendCommit { request, .. }
            | RpcRequest::GetCommitStatus { request, .. } => request.region_id,
            RpcRequest::RenewWriterSessions { region_id, .. } => *region_id,
            RpcRequest::CheckRequest { identity, .. }
            | RpcRequest::CompleteRequest { identity, .. }
            | RpcRequest::ExpireRequests { identity }
            | RpcRequest::ReadPages { identity, .. }
            | RpcRequest::RetainView { identity, .. }
            | RpcRequest::WriterSession { identity, .. }
            | RpcRequest::RegionView { identity }
            | RpcRequest::RotateWalSession { identity, .. }
            | RpcRequest::InitializeBase { identity, .. }
            | RpcRequest::Metrics { identity } => identity.storage_shard_id,
        };
        let region = self.region(region_id)?;
        region.rpc_requests.fetch_add(1, Ordering::Relaxed);
        if let RpcRequest::AppendCommit { request, .. } = request {
            return region.commit_through_gateway(request).await;
        }
        region.dispatch(request).await
    }
}

#[derive(Default)]
pub(super) struct ReadIndexBarrier {
    state: Arc<Mutex<ReadIndexState>>,
}

#[derive(Default)]
struct ReadIndexState {
    in_flight: bool,
    pending: Option<Arc<ReadIndexWave>>,
}

struct ReadIndexWave {
    done: tokio::sync::Notify,
    result: Mutex<Option<Result<(), RpcError>>>,
}

impl ReadIndexBarrier {
    /// Strict-linearizable ReadIndex coalescer: callers arriving while a wave
    /// is already running join the *next* wave so their quorum check starts
    /// strictly after arrival, collapsing concurrent ReadIndex storms into one
    /// Raft quorum round-trip per wave without cancellation hazards.
    pub(super) async fn ensure(&self, raft: &AppRaft) -> Result<(), RpcError> {
        let wave = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if !state.in_flight {
                state.in_flight = true;
                let wave = Arc::new(ReadIndexWave {
                    done: tokio::sync::Notify::new(),
                    result: Mutex::new(None),
                });
                drop(state);
                Self::spawn_wave(self.state.clone(), raft.clone(), wave.clone());
                wave
            } else {
                state
                    .pending
                    .get_or_insert_with(|| {
                        Arc::new(ReadIndexWave {
                            done: tokio::sync::Notify::new(),
                            result: Mutex::new(None),
                        })
                    })
                    .clone()
            }
        };
        loop {
            let notified = wave.done.notified();
            if let Some(result) = wave
                .result
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
            {
                return result;
            }
            notified.await;
        }
    }

    fn spawn_wave(
        state_arc: Arc<Mutex<ReadIndexState>>,
        raft: AppRaft,
        mut wave: Arc<ReadIndexWave>,
    ) {
        tokio::spawn(async move {
            loop {
                let res = tokio::time::timeout(
                    Duration::from_secs(3),
                    raft.ensure_linearizable(ReadPolicy::ReadIndex),
                )
                .await
                .map_err(|_| RpcError::Unavailable("Region quorum read deadline exceeded".into()))
                .and_then(|r| r.map(|_| ()).map_err(map_read_error));
                *wave.result.lock().unwrap_or_else(|e| e.into_inner()) = Some(res);
                wave.done.notify_waiters();
                let next = {
                    let mut state = state_arc.lock().unwrap_or_else(|e| e.into_inner());
                    match state.pending.take() {
                        Some(next_wave) => Some(next_wave),
                        None => {
                            state.in_flight = false;
                            None
                        }
                    }
                };
                match next {
                    Some(next_wave) => wave = next_wave,
                    None => break,
                }
            }
        });
    }
}

impl RegionService {
    pub(super) fn check_region(&self, region_id: u64) -> Result<(), RpcError> {
        if region_id != self.region_id {
            return Err(RpcError::Rejected(format!(
                "unknown Region {region_id}; this Keeper hosts {}",
                self.region_id
            )));
        }
        Ok(())
    }

    pub(super) async fn linearizable_region(&self) -> Result<(), RpcError> {
        self.read_index_barrier.ensure(&self.region_raft).await
    }

    pub(super) async fn write_region(
        &self,
        request: RaftAppRequest,
    ) -> Result<RaftAppResponse, RpcError> {
        self.write_region_until(
            request,
            tokio::time::Instant::now() + self.journal_maintenance.admission_wait,
        )
        .await
    }

    pub(super) async fn write_region_until(
        &self,
        request: RaftAppRequest,
        deadline: tokio::time::Instant,
    ) -> Result<RaftAppResponse, RpcError> {
        let required = match &request {
            RaftAppRequest::Commit { request } => request.command.len() as u64 + 1024,
            RaftAppRequest::CommitBatch { requests } => {
                requests.iter().map(|r| r.command.len() as u64 + 1024).sum()
            }
            _ => 0,
        };
        self.write_region_with_required(request, required, deadline)
            .await
    }
    async fn receipt_during_admission(
        &self,
        request: &AppendCommitRequest,
        term: u64,
    ) -> Result<Option<CommitReceipt>, RpcError> {
        let identity =
            WalTxnRecordV1::encoded_identity(&request.command).map_err(RpcError::Protocol)?;
        match self
            .region_state
            .commit_status(request, &identity, term)
            .await?
        {
            CommitStatus::Committed(mut receipt) => {
                receipt.leader_id = self.node_id;
                receipt.term = term.max(1);
                Ok(Some(receipt))
            }
            CommitStatus::Absent { .. } => Ok(None),
            CommitStatus::Expired { .. } | CommitStatus::Unknown => Err(RpcError::OutcomeUnknown(
                "cannot establish original commit outcome during archive admission".into(),
            )),
        }
    }

    async fn write_region_with_required(
        &self,
        request: RaftAppRequest,
        mut required: u64,
        deadline: tokio::time::Instant,
    ) -> Result<RaftAppResponse, RpcError> {
        loop {
            if required > 0 {
                let mut waiting = None;
                let mut checked_status = false;
                loop {
                    let limit = self.journal_maintenance.backlog_bytes;
                    if self
                        .region_state
                        .unarchived_bytes_fast()
                        .saturating_add(required)
                        <= limit
                    {
                        break;
                    }
                    let journal = self
                        .region_state
                        .journal_state()
                        .await
                        .map_err(RpcError::Protocol)?;
                    if journal.unarchived_bytes.saturating_add(required) <= limit {
                        break;
                    }
                    waiting.get_or_insert_with(|| {
                        crate::support::timing::Timer::start(
                            crate::support::timing::Phase::AdmissionWait,
                        )
                    });
                    // Never make a follower wait on local capacity, nor hold an
                    // apply/log/archive lock while the archiver releases capacity.
                    let metrics = self.region_raft.metrics().borrow_watched().clone();
                    if metrics.current_leader != Some(self.node_id) {
                        return Err(RpcError::NotLeader {
                            leader_hint: metrics.current_leader,
                            term: metrics.current_term,
                        });
                    }
                    // Status validation reads the WAL payload. Do it on entry and
                    // before timeout, not on every capacity poll.
                    if !checked_status || tokio::time::Instant::now() >= deadline {
                        self.linearizable_region().await?;
                        let term = self.region_raft.metrics().borrow_watched().current_term;
                        match &request {
                            RaftAppRequest::Commit { request } => {
                                if let Some(receipt) =
                                    self.receipt_during_admission(request, term).await?
                                {
                                    return Ok(RaftAppResponse::Commit(Ok(receipt)));
                                }
                            }
                            RaftAppRequest::CommitBatch { requests } => {
                                // A retried request may share this new FIFO batch with fresh writes.
                                // Preserve each known outcome; the flush loop can retry absent entries.
                                let mut resolved = false;
                                let mut replies = Vec::with_capacity(requests.len());
                                for request in requests {
                                    let reply =
                                        match self.receipt_during_admission(request, term).await {
                                            Ok(None) => Err(RpcError::ArchiveBackpressure {
                                                unarchived_bytes: journal.unarchived_bytes,
                                                attempted_bytes: request.command.len() as u64
                                                    + 1024,
                                                limit_bytes: limit,
                                            }),
                                            Ok(Some(receipt)) => {
                                                resolved = true;
                                                Ok(receipt)
                                            }
                                            Err(error) => {
                                                resolved = true;
                                                Err(error)
                                            }
                                        };
                                    replies.push(reply);
                                }
                                if resolved {
                                    return Ok(RaftAppResponse::CommitBatch(replies));
                                }
                            }
                            _ => {}
                        }
                        checked_status = true
                    }
                    if required > limit || tokio::time::Instant::now() >= deadline {
                        return Err(RpcError::ArchiveBackpressure {
                            unarchived_bytes: journal.unarchived_bytes,
                            attempted_bytes: required,
                            limit_bytes: limit,
                        });
                    }
                    tokio::time::sleep_until(
                        (tokio::time::Instant::now() + self.journal_maintenance.admission_poll)
                            .min(deadline),
                    )
                    .await;
                }
                let limit = self.journal_maintenance.max_region_memory_bytes;
                if self
                    .region_state
                    .retained_memory_bytes_fast()
                    .saturating_add(required)
                    > limit
                {
                    let (metadata, payload, pages) = self.region_state.memory_usage();
                    if metadata
                        .saturating_add(payload)
                        .saturating_add(pages)
                        .saturating_add(required)
                        > limit
                    {
                        return Err(RpcError::Rejected("region memory limit exceeded".into()));
                    }
                }
            }
            let bytes = encode_request(&request).map_err(RpcError::Protocol)?;
            let timing =
                crate::support::timing::Timer::start(crate::support::timing::Phase::RaftWait);
            let response = tokio::time::timeout(
            crate::keeper::rpc::DEFAULT_RPC_TIMEOUT,
            self.region_raft.client_write(bytes.into()),
        ).await.map_err(|_| RpcError::OutcomeUnknown(
            "Region quorum write deadline exceeded; resolve the original request before retrying".into()
        ))?.map_err(map_write_error)?;
            self.client_writes.fetch_add(1, Ordering::Relaxed);
            let mut result = decode_response(&response.data).map_err(RpcError::Protocol)?;
            drop(timing);
            if let Some((pending, attempted, limit)) = result.archive_backpressure() {
                if matches!(&result, RaftAppResponse::CommitBatch(results) if results.iter().any(|r| !matches!(r, Err(RpcError::ArchiveBackpressure { .. }))))
                {
                    // A concurrent batch can consume the remaining capacity. Preserve
                    // resolved receipts and retry only the entries rejected for space.
                    return Ok(result);
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(RpcError::ArchiveBackpressure {
                        unarchived_bytes: pending,
                        attempted_bytes: attempted,
                        limit_bytes: limit,
                    });
                }
                // Concurrent proposals can consume capacity after our precheck.
                // Only this typed, atomically rejected outcome is safe to retry;
                // keep the original command bytes, LSN and request identity.
                required = required.max(attempted);
                continue;
            }
            if let RaftAppResponse::Commit(Ok(receipt)) = &mut result {
                receipt.leader_id = self.node_id;
                receipt.term = self
                    .region_raft
                    .metrics()
                    .borrow_watched()
                    .current_term
                    .max(1);
            }
            return Ok(result);
        }
    }

    pub(super) async fn dispatch(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        match request {
            RpcRequest::Hello { .. } | RpcRequest::Authenticate { .. } => Err(RpcError::Rejected(
                "RPC authentication must be handled by transport".into(),
            )),
            RpcRequest::RetainView {
                identity,
                token,
                owner,
                floor,
            } => {
                match self
                    .write_region(RaftAppRequest::RetainView {
                        identity,
                        token,
                        owner,
                        floor,
                    })
                    .await?
                {
                    RaftAppResponse::ReadView(result) => {
                        result.map(|()| RpcResponse::ReadViewRetained { token })
                    }
                    response => Err(unexpected_raft_response("RetainView", response)),
                }
            }
            RpcRequest::WriterSession {
                identity,
                owner,
                release,
                expected_epoch,
            } => {
                self.writer_session(identity, owner, release, expected_epoch)
                    .await
            }
            RpcRequest::RenewWriterSessions {
                region_id,
                incarnation,
                sessions,
            } => {
                self.renew_writer_sessions(region_id, incarnation, sessions)
                    .await
            }
            RpcRequest::CheckRequest { identity, token } => {
                self.linearizable_region().await?;
                let now = crate::model::request::now_micros().map_err(RpcError::Protocol)?;
                token.validate_at(now, 0).map_err(RpcError::Rejected)?;
                if self.region_state.request_expiry_due(&identity, now).await? {
                    match self
                        .write_region(RaftAppRequest::ExpireRequests {
                            identity: identity.clone(),
                            cutoff: now,
                        })
                        .await?
                    {
                        RaftAppResponse::ClientRequest(r) => {
                            r?;
                        }
                        r => return Err(unexpected_raft_response("ExpireRequests", r)),
                    }
                }
                self.region_state
                    .check_request(&identity, &token, now)
                    .await
                    .map(RpcResponse::ClientRequest)
            }
            RpcRequest::CompleteRequest {
                identity,
                token,
                error,
            } => {
                let now = crate::model::request::now_micros().map_err(RpcError::Protocol)?;
                token.validate_at(now, 0).map_err(RpcError::Rejected)?;
                match self
                    .write_region(RaftAppRequest::CompleteRequest {
                        identity,
                        token,
                        now,
                        error,
                    })
                    .await?
                {
                    RaftAppResponse::ClientRequest(r) => r.map(RpcResponse::ClientRequest),
                    r => Err(unexpected_raft_response("CompleteRequest", r)),
                }
            }
            RpcRequest::ExpireRequests { identity } => {
                let cutoff = crate::model::request::now_micros().map_err(RpcError::Protocol)?;
                match self
                    .write_region(RaftAppRequest::ExpireRequests { identity, cutoff })
                    .await?
                {
                    RaftAppResponse::ClientRequest(r) => r.map(RpcResponse::ClientRequest),
                    r => Err(unexpected_raft_response("ExpireRequests", r)),
                }
            }
            RpcRequest::GetClusterMap { .. }
            | RpcRequest::RaftPeer { .. }
            | RpcRequest::RaftAdmin { .. }
            | RpcRequest::Diagnostic { .. } => Err(RpcError::Protocol(
                "metadata request routed to a Region".into(),
            )),
            RpcRequest::AppendCommit { identity, request } => {
                let validation_timer = crate::support::timing::Timer::start(
                    crate::support::timing::Phase::KeeperValidate,
                );
                self.check_region(request.region_id)?;
                let record = request.inspect_command().map_err(RpcError::Protocol)?;
                if record.identity != identity {
                    return Err(RpcError::Protocol(
                        "AppendCommit stream identity disagrees with its command".to_string(),
                    ));
                }
                if let Some(token) = &record.client_request {
                    let now = crate::model::request::now_micros().map_err(RpcError::Protocol)?;
                    token.validate_at(now, 0).map_err(RpcError::Rejected)?;
                    if record.commit_timestamp_micros.abs_diff(now) > 5_000_000 {
                        return Err(RpcError::Rejected("commit clock skew".into()));
                    }
                }
                drop(record);
                drop(validation_timer);
                match self
                    .write_region(RaftAppRequest::Commit { request })
                    .await?
                {
                    RaftAppResponse::Commit(result) => result.map(RpcResponse::CommitReceipt),
                    response => Err(unexpected_raft_response("Commit", response)),
                }
            }
            RpcRequest::GetCommitStatus { identity, request } => {
                self.check_region(request.region_id)?;
                self.linearizable_region().await?;
                let term = self.region_raft.metrics().borrow_watched().current_term;
                let status = self
                    .region_state
                    .commit_status(&request, &identity, term)
                    .await?;
                let mut status = status;
                if let CommitStatus::Committed(receipt) = &mut status {
                    receipt.leader_id = self.node_id;
                    receipt.term = term.max(1);
                }
                Ok(RpcResponse::CommitStatus(status))
            }
            RpcRequest::ReadPages { .. } => Err(RpcError::Protocol(
                "page reads must use the synchronous resolver".into(),
            )),
            RpcRequest::RegionView { identity } => {
                self.check_region(identity.storage_shard_id)?;
                self.linearizable_region().await?;
                let state = self.region_state.region_view(&identity).await?;
                let metrics = self.region_raft.metrics().borrow_watched().clone();
                Ok(RpcResponse::RegionView(Box::new(RegionView {
                    identity: state.identity.clone(),
                    leader_id: metrics.current_leader.unwrap_or(self.node_id),
                    term: metrics.current_term.max(1),
                    base_lsn: state.base_lsn,
                    base_manifest_digest: state.base_manifest_digest,
                    archived_lsn: state.archived_lsn,
                    commit_lsn: state.commit_lsn,
                    writer_epoch: state.writer_epoch,
                    writer_owner: state.writer_owner,
                    wal_generation: state.wal_generation,
                    generation_start_lsn: state.generation_start_lsn,
                    generation_start_page_count: state.generation_start_page_count,
                    wal_session_command_bytes: state.wal_session_command_bytes,
                    page_size: state.page_size,
                    logical_page_count: state.logical_page_count,
                    commit_digest: state.commit_digest,
                })))
            }
            RpcRequest::RotateWalSession {
                identity,
                expected_writer_epoch,
                expected_head_lsn,
                expected_head_commit_digest,
            } => {
                self.check_region(identity.storage_shard_id)?;
                match self
                    .write_region(RaftAppRequest::RotateWalSession {
                        identity: identity.clone(),
                        expected_writer_epoch,
                        expected_head_lsn,
                        expected_head_commit_digest,
                    })
                    .await?
                {
                    RaftAppResponse::WalSessionRotated(result) => {
                        result.map(|session_start_lsn| RpcResponse::WalSessionRotated {
                            identity: identity.clone(),
                            session_start_lsn,
                        })
                    }
                    response => Err(unexpected_raft_response("RotateWalSession", response)),
                }
            }
            RpcRequest::InitializeBase { identity } => {
                self.check_region(identity.storage_shard_id)?;
                match self
                    .write_region(RaftAppRequest::InitializeBase {
                        page_size: 4096,
                        created_at_micros: crate::model::request::now_micros()
                            .map_err(RpcError::Protocol)?,
                        identity: identity.clone(),
                    })
                    .await?
                {
                    RaftAppResponse::Base(result) => {
                        result.map(|manifest_digest| RpcResponse::BaseInitialized {
                            identity,
                            manifest_digest,
                        })
                    }
                    response => Err(unexpected_raft_response("InitializeBase", response)),
                }
            }
            RpcRequest::Metrics { identity } => {
                self.check_region(identity.storage_shard_id)?;
                let region = self.region_raft.metrics().borrow_watched().clone();
                let meta_applied = self.meta_state.last_applied_index().await;
                let committed = self
                    .region_raft
                    .with_raft_state(|state| state.local_committed().copied())
                    .await
                    .map_err(|error| RpcError::Unavailable(format!("read Raft commit: {error}")))?;
                let storage = self.region_state.storage_stats(&identity).await?;
                let (metadata_image_bytes, payload_memory_bytes, page_index_bytes) =
                    self.region_state.memory_usage();
                Ok(RpcResponse::Metrics(KeeperMetrics {
                    identity,
                    node_id: self.node_id,
                    current_leader: region.current_leader,
                    term: region.current_term,
                    last_log_index: region.last_log_index,
                    committed_index: committed.map(|log_id| log_id.index),
                    applied_index: region.last_applied.map(|log_id| log_id.index),
                    meta_applied_index: (meta_applied != 0).then_some(meta_applied),
                    client_writes: self.client_writes.load(Ordering::Relaxed),
                    rpc_requests: self.rpc_requests.load(Ordering::Relaxed),
                    page_read_requests: self.page_read_requests.load(Ordering::Relaxed),
                    metadata_image_bytes,
                    payload_memory_bytes,
                    page_index_bytes,
                    compacted_lsn: storage.compacted_lsn,
                    retained_records: storage.retained_records,
                    retained_bytes: storage.retained_bytes,
                    oldest_retained_lsn: storage.oldest_lsn,
                }))
            }
        }
    }
}

#[cfg(feature = "benchmarks")]
impl KeeperService {
    fn benchmark_operation(
        &self,
        cluster: &str,
        group: RaftGroup,
        operation: &str,
    ) -> Result<RpcResponse, RpcError> {
        if cluster != self.cluster_id {
            return Err(RpcError::Protocol("benchmark cluster mismatch".into()));
        }
        let RaftGroup::Region {
            region_id,
            incarnation,
        } = group
        else {
            return Err(RpcError::Rejected("benchmark requires a Region".into()));
        };
        let region = self.region(region_id)?;
        if incarnation != region.incarnation {
            return Err(RpcError::Rejected("benchmark incarnation mismatch".into()));
        }
        let identity = WalIdentityV1 {
            tenant_id: "benchmark".into(),
            db_id: "kv".into(),
            timeline_id: "main".into(),
            storage_shard_id: region_id,
            shard_incarnation: incarnation,
            placement_epoch: 1,
        };
        let payload = match operation {
            "journal" => serde_json::to_value(
                self.handle
                    .block_on(region.region_state.journal_state())
                    .map_err(RpcError::Protocol)?,
            )
            .map_err(|e| RpcError::Protocol(e.to_string()))?,
            "stats" => {
                let metrics = region.region_raft.metrics().borrow_watched().clone();
                let reader = self
                    .archive_reader
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                serde_json::json!({"node_id":self.node_id,"leader":metrics.current_leader,"term":metrics.current_term,"applied_index":metrics.last_applied.map(|l|l.index),"process_usage":crate::support::timing::process_usage(),"timing":crate::support::timing::snapshot(),
                    "state_memory_bytes":region.region_state.memory_usage(),
                    "s3_http":crate::storage::s3::S3Store::benchmark_http_stats(),
                    "archive_reads":reader.as_ref().map(|r|r.stats()),
                    "journal":self.handle.block_on(region.region_state.journal_state()).map_err(RpcError::Protocol)?,
                    "journal_local_bytes":region.region_state.journal_local_bytes().map_err(RpcError::Protocol)?,
                    "archiver":region.archive_status.lock().unwrap_or_else(|e|e.into_inner()).clone(),
                    "compactor":region.compaction_status.lock().unwrap_or_else(|e|e.into_inner()).clone()})
            }
            "archive" => {
                let reader = self
                    .archive_reader
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                    .ok_or_else(|| RpcError::Rejected("benchmark requires S3".into()))?;
                let namespace = crate::formats::journal::Namespace {
                    cluster_id: self.cluster_id.clone(),
                    region_id,
                    incarnation,
                };
                let mut batches = 0;
                while archive_region(
                    self,
                    &self.handle,
                    namespace.clone(),
                    reader.object_store().as_ref(),
                    archive::ArchiveMode::One,
                )
                .map_err(RpcError::OutcomeUnknown)?
                .is_some()
                {
                    batches += 1;
                }
                serde_json::json!({"batches":batches})
            }
            "gc" => {
                let reader = self
                    .archive_reader
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                    .ok_or_else(|| RpcError::Rejected("GC requires S3".into()))?;
                let namespace = crate::formats::journal::Namespace {
                    cluster_id: self.cluster_id.clone(),
                    region_id,
                    incarnation,
                };
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(|e| RpcError::Protocol(e.to_string()))?
                    .as_micros() as i64;
                let (deleted, complete) = history_gc::collect_history(
                    self,
                    &self.handle,
                    &namespace,
                    reader.object_store().as_ref(),
                    now,
                    crate::storage::recovery::retention_secs_from_env()
                        .map_err(RpcError::Protocol)?,
                )
                .map_err(RpcError::OutcomeUnknown)?;
                serde_json::json!({"deleted":deleted,"complete":complete})
            }
            "compact" => {
                let reader = self
                    .archive_reader
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                    .ok_or_else(|| RpcError::Rejected("benchmark requires S3".into()))?;
                serde_json::to_value(
                    compact_database(self, &self.handle, &identity, reader.object_store(), None)
                        .map_err(RpcError::OutcomeUnknown)?,
                )
                .map_err(|e| RpcError::Protocol(e.to_string()))?
            }
            _ => return Err(RpcError::Rejected("unknown benchmark operation".into())),
        };
        Ok(RpcResponse::Diagnostic(
            serde_json::to_string(&payload).map_err(|e| RpcError::Protocol(e.to_string()))?,
        ))
    }
}

#[cfg(not(feature = "benchmarks"))]
impl KeeperService {
    fn benchmark_operation(&self, _: &str, _: RaftGroup, _: &str) -> Result<RpcResponse, RpcError> {
        Err(RpcError::Rejected(
            "diagnostics disabled in this build".into(),
        ))
    }
}

impl RpcHandler for KeeperService {
    fn handle_async(
        self: Arc<Self>,
        request: RpcRequest,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<RpcResponse, RpcError>> + Send>>
    {
        match request {
            RpcRequest::ReadPages { .. } | RpcRequest::Diagnostic { .. } => Box::pin(async move {
                tokio::task::spawn_blocking(move || self.handle(request))
                    .await
                    .map_err(|e| RpcError::Unavailable(format!("RPC handler panicked: {e}")))?
            }),
            request => Box::pin(async move {
                tokio::time::timeout(
                    crate::keeper::rpc::DEFAULT_RPC_TIMEOUT,
                    self.dispatch(request),
                )
                .await
                .map_err(|_| {
                    RpcError::OutcomeUnknown(
                        "Keeper operation deadline exceeded; resolve the original request before retrying"
                            .into(),
                    )
                })?
            }),
        }
    }

    fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        if let RpcRequest::Diagnostic {
            cluster_id,
            group,
            operation,
        } = &request
        {
            return self.benchmark_operation(cluster_id, *group, operation);
        }
        let (identity, page_nos, base_lsn, at_lsn, retention_token) = match request {
            RpcRequest::ReadPages {
                retention_token,
                identity,
                page_nos,
                base_lsn,
                at_lsn,
            } => (identity, page_nos, base_lsn, at_lsn, retention_token),
            request => return self.handle.block_on(async {
                tokio::time::timeout(crate::keeper::rpc::DEFAULT_RPC_TIMEOUT, self.dispatch(request))
                    .await.map_err(|_| RpcError::OutcomeUnknown("Keeper operation deadline exceeded; resolve the original request before retrying".into()))?
            }),
        };
        let region = self.region(identity.storage_shard_id)?;
        region.rpc_requests.fetch_add(1, Ordering::Relaxed);
        region.page_read_requests.fetch_add(1, Ordering::Relaxed);
        // ReadPages is an explicit immutable cut, not a latest-state read.
        // page_read_plan rejects cuts beyond this node's committed/applied head.
        // The caller obtains its cut through RegionView's quorum barrier or a
        // durable commit receipt. Repeating a quorum read for every batch adds
        // latency without strengthening the visibility of that fixed cut.
        let plan = self.handle.block_on(async {
            // A lagging or removed replica can be missing a retained view that
            // already exists on the leader. Only an up-to-date leader can turn
            // that local miss into a definitive rejection.
            match region
                .region_state
                .validate_read_view(&identity, &retention_token, at_lsn)
                .await
            {
                Err(RpcError::StreamNotFound | RpcError::Rejected(_)) => {
                    region.linearizable_region().await?;
                    region
                        .region_state
                        .validate_read_view(&identity, &retention_token, at_lsn)
                        .await?;
                }
                result => result?,
            }

            region
                .region_state
                .page_read_plan(&identity, &page_nos, base_lsn, at_lsn)
                .await
        })?;
        let reader = self
            .archive_reader
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let results =
            if plan.extents.is_empty() && plan.archive_cursor.is_none() && plan.page_base.is_none()
            {
                plan.local
                    .into_iter()
                    .map(|page| page.unwrap_or(PageLookup::NotInTail))
                    .collect::<Vec<_>>()
            } else {
                reader
                    .ok_or_else(|| {
                        RpcError::Unavailable("archived page reader is not configured".into())
                    })?
                    .resolve(plan)
                    .map_err(RpcError::Unavailable)?
            };
        let convert = |result| match result {
            PageLookup::Found { page, source_lsn } => ReadPageResult::Found { page, source_lsn },
            PageLookup::PageAbsent => ReadPageResult::PageAbsent,
            PageLookup::NotInTail => ReadPageResult::NotInTail,
        };
        Ok(RpcResponse::Pages(
            page_nos
                .into_iter()
                .zip(results)
                .map(|(page_no, result)| ReadPageEntry {
                    page_no,
                    result: convert(result),
                })
                .collect(),
        ))
    }
}

pub(super) fn unexpected_raft_response(expected: &str, response: RaftAppResponse) -> RpcError {
    RpcError::Protocol(format!(
        "expected {expected} Raft state-machine response, got {response:?}"
    ))
}

pub(super) fn map_read_error<E>(error: openraft::errors::RaftError<RaftTypeConfig, E>) -> RpcError
where
    E: fmt::Debug + openraft::TryAsRef<openraft::errors::ForwardToLeader<RaftTypeConfig>>,
{
    if let Some(forward) = error.forward_to_leader() {
        return RpcError::NotLeader {
            leader_hint: forward.leader_id,
            term: 0,
        };
    }
    RpcError::Unavailable(format!("Raft linearizable read failed: {error:?}"))
}

pub(super) fn map_write_error<E>(error: openraft::errors::RaftError<RaftTypeConfig, E>) -> RpcError
where
    E: fmt::Debug + openraft::TryAsRef<openraft::errors::ForwardToLeader<RaftTypeConfig>>,
{
    if let Some(forward) = error.forward_to_leader() {
        return RpcError::NotLeader {
            leader_hint: forward.leader_id,
            term: 0,
        };
    }
    // Once client_write has been submitted, a fatal/channel error cannot prove that it did not
    // commit. The caller must resolve the request id before retrying.
    RpcError::OutcomeUnknown(format!("Region Raft client_write failed: {error:?}"))
}

impl RegionService {
    async fn flush_commit_batch(
        &self,
        requests: Vec<AppendCommitRequest>,
    ) -> Vec<Result<crate::keeper::client::CommitReceipt, RpcError>> {
        let deadline = tokio::time::Instant::now() + self.journal_maintenance.admission_wait;
        let mut pending: Vec<_> = requests.into_iter().enumerate().collect();
        let mut results = vec![None; pending.len()];
        loop {
            let batch = RaftAppRequest::CommitBatch {
                requests: pending.iter().map(|(_, request)| request.clone()).collect(),
            };
            let response = self.write_region_until(batch, deadline).await;
            let retry_partial = response.is_ok() && tokio::time::Instant::now() < deadline;
            let replies = match response {
                Ok(RaftAppResponse::CommitBatch(replies)) if replies.len() == pending.len() => {
                    replies
                }
                Ok(_) => {
                    let error = RpcError::OutcomeUnknown("invalid CommitBatch response".into());
                    vec![Err(error); pending.len()]
                }
                Err(error) => vec![Err(error); pending.len()],
            };
            let mut retry = Vec::new();
            for ((index, request), reply) in pending.into_iter().zip(replies) {
                if retry_partial && matches!(reply, Err(RpcError::ArchiveBackpressure { .. })) {
                    retry.push((index, request));
                } else {
                    results[index] = Some(reply);
                }
            }
            if retry.is_empty() {
                return results
                    .into_iter()
                    .map(|r| r.expect("resolved commit"))
                    .collect();
            }
            pending = retry;
        }
    }

    /// Validate the request envelope and share one Raft proposal with other
    /// requests in the batch. The gateway awaits this request's apply result.
    pub(super) async fn commit_through_gateway(
        self: &Arc<Self>,
        request: AppendCommitRequest,
    ) -> Result<RpcResponse, RpcError> {
        self.check_region(request.region_id)?;
        let record = request.inspect_command().map_err(RpcError::Protocol)?;
        if let Some(token) = &record.client_request {
            let now = crate::model::request::now_micros().map_err(RpcError::Protocol)?;
            token.validate_at(now, 0).map_err(RpcError::Rejected)?;
            if record.commit_timestamp_micros.abs_diff(now) > 5_000_000 {
                return Err(RpcError::Rejected("commit clock skew".into()));
            }
        }
        let stream = crate::model::protocol::StreamKeyV1::from(&record.identity);
        let region = self.clone();
        let flush: crate::keeper::node::gateway::FlushFn = Arc::new(move |requests| {
            let region = region.clone();
            Box::pin(async move { region.flush_commit_batch(requests).await })
        });
        let receipt = self.commit_gateway.submit(stream, request, flush).await?;
        Ok(RpcResponse::CommitReceipt(receipt))
    }
}
