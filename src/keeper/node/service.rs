//! RPC routing, linearizable reads and Region command dispatch.
use super::*;
use crate::keeper::client::{AppendCommitRequest, CommitStatus};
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
            tokio::time::timeout(Duration::from_secs(3), self.meta_raft.ensure_linearizable())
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
            RpcRequest::GetClusterMap { .. }
            | RpcRequest::RaftPeer { .. }
            | RpcRequest::RaftAdmin { .. } => unreachable!(),
            RpcRequest::AppendCommit { request, .. }
            | RpcRequest::GetCommitStatus { request, .. } => request.region_id,
            RpcRequest::CheckRequest { identity, .. }
            | RpcRequest::CompleteRequest { identity, .. }
            | RpcRequest::ExpireRequests { identity }
            | RpcRequest::FetchRegionRecords { identity, .. }
            | RpcRequest::ReadPage { identity, .. }
            | RpcRequest::ReadPages { identity, .. }
            | RpcRequest::RetainView { identity, .. }
            | RpcRequest::WriterSession { identity, .. }
            | RpcRequest::RegionView { identity }
            | RpcRequest::FreezeGeneration { identity, .. }
            | RpcRequest::RotateWalSession { identity, .. }
            | RpcRequest::DecideCheckpoint { identity, .. }
            | RpcRequest::ConfirmPublished { identity, .. }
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
        tokio::time::timeout(
            Duration::from_secs(3),
            self.region_raft.ensure_linearizable(),
        )
        .await
        .map_err(|_| RpcError::Unavailable("Region quorum read deadline exceeded".into()))?
        .map(|_| ())
        .map_err(map_read_error)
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
        self.write_region_with_required(request, required, deadline).await
    }
    /// Batch variant: `required` is the batch's total envelope so the
    /// admission precheck judges the whole batch before replication.
    pub(super) async fn write_batch_until(
        &self,
        request: RaftAppRequest,
        required: u64,
        deadline: tokio::time::Instant,
    ) -> Result<RaftAppResponse, RpcError> {
        self.write_region_with_required(request, required, deadline).await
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
                    let journal = self
                        .region_state
                        .journal_state()
                        .await
                        .map_err(RpcError::Protocol)?;
                    let limit = self.journal_maintenance.backlog_bytes;
                    if journal.checkpoint_used
                        || journal.unarchived_bytes.saturating_add(required) <= limit
                    {
                        break;
                    }
                    waiting.get_or_insert_with(|| {
                        crate::support::timing::Timer::start(
                            crate::support::timing::Phase::AdmissionWait,
                        )
                    });
                    // Never make a follower wait on local capacity, nor hold an
                    // apply/log/archive lock while the archiver releases capacity.
                    let metrics = self.region_raft.metrics().borrow().clone();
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
                        let term = self.region_raft.metrics().borrow().current_term;
                        match &request {
                            RaftAppRequest::Commit { request } => {
                                let identity = WalTxnRecordV1::encoded_identity(&request.command)
                                    .map_err(RpcError::Protocol)?;
                                match self.region_state.commit_status(request, &identity, term).await? {
                                    CommitStatus::Committed(mut receipt) => {
                                        receipt.leader_id = self.node_id;
                                        receipt.term = term.max(1);
                                        return Ok(RaftAppResponse::Commit(Ok(receipt)));
                                    }
                                    CommitStatus::Expired { .. } | CommitStatus::Unknown => return Err(RpcError::OutcomeUnknown(
                                        "cannot establish original commit outcome during archive admission".into())),
                                    CommitStatus::Absent { .. } => {}
                                }
                            }
                            // A batch under admission pressure resolves per request:
                            // an already-committed entry returns its receipt;
                            // absent entries keep waiting with the batch.
                            RaftAppRequest::CommitBatch { requests } if requests.len() == 1 => {
                                let request = &requests[0];
                                let identity = WalTxnRecordV1::encoded_identity(&request.command)
                                    .map_err(RpcError::Protocol)?;
                                match self.region_state.commit_status(request, &identity, term).await? {
                                    CommitStatus::Committed(mut receipt) => {
                                        receipt.leader_id = self.node_id;
                                        receipt.term = term.max(1);
                                        return Ok(RaftAppResponse::CommitBatch(vec![Ok(receipt)]));
                                    }
                                    CommitStatus::Expired { .. } | CommitStatus::Unknown => return Err(RpcError::OutcomeUnknown(
                                        "cannot establish original commit outcome during archive admission".into())),
                                    CommitStatus::Absent { .. } => {}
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
            }
            let bytes = encode_request(&request).map_err(RpcError::Protocol)?;
            let timing =
                crate::support::timing::Timer::start(crate::support::timing::Phase::RaftWait);
            let response = tokio::time::timeout(
            crate::keeper::rpc::DEFAULT_RPC_TIMEOUT,
            self.region_raft.client_write(bytes),
        ).await.map_err(|_| RpcError::OutcomeUnknown(
            "Region quorum write deadline exceeded; resolve the original request before retrying".into()
        ))?.map_err(map_write_error)?;
            self.client_writes.fetch_add(1, Ordering::Relaxed);
            let mut result = decode_response(&response.data).map_err(RpcError::Protocol)?;
            drop(timing);
            if let Some((pending, attempted, limit)) = result.archive_backpressure() {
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
                required = attempted;
                continue;
            }
            if let RaftAppResponse::Commit(Ok(receipt)) = &mut result {
                receipt.leader_id = self.node_id;
                receipt.term = self.region_raft.metrics().borrow().current_term.max(1);
            }
            return Ok(result);
        }
    }

    pub(super) async fn dispatch(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        match request {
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
            RpcRequest::CheckRequest { identity, token } => {
                self.linearizable_region().await?;
                let now = crate::model::request::now_micros().map_err(RpcError::Protocol)?;
                token.validate_at(now, 0).map_err(RpcError::Rejected)?;
                if self.region_state.request_expiry_due(now).await {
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
            | RpcRequest::RaftAdmin { .. } => Err(RpcError::Protocol(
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
                let term = self.region_raft.metrics().borrow().current_term;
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
            RpcRequest::FetchRegionRecords {
                identity,
                after_lsn,
                max_records,
                max_bytes,
            } => {
                self.check_region(identity.storage_shard_id)?;
                if max_records == 0
                    || max_records > MAX_REGION_FETCH_RECORDS
                    || max_bytes == 0
                    || max_bytes > MAX_REGION_FETCH_BYTES
                {
                    return Err(RpcError::Protocol(format!(
                        "Region fetch limits exceed server bounds ({MAX_REGION_FETCH_RECORDS} records, {MAX_REGION_FETCH_BYTES} bytes)"
                    )));
                }
                self.linearizable_region().await?;
                self.fetch_rpc_requests.fetch_add(1, Ordering::Relaxed);
                let page = self
                    .region_state
                    .records_page(
                        &identity,
                        after_lsn,
                        max_records as usize,
                        max_bytes as usize,
                    )
                    .await?;
                let mut records = Vec::with_capacity(page.commands.len());
                for command in page.commands {
                    let decoded = RaftCommandV1::decode(&command).map_err(RpcError::Protocol)?;
                    let RaftCommandV1::CommitWal(record) = decoded;
                    records.push(CommittedRegionRecord {
                        identity: record.identity.clone(),
                        commit_lsn: record.commit_lsn,
                        request_id: record.request_id,
                        request_digest: record.request_digest,
                        command,
                    });
                }
                Ok(RpcResponse::RegionRecords(RpcRegionRecordsPage {
                    records,
                    next_lsn: page.next_lsn,
                    has_more: page.has_more,
                    compacted_lsn: page.compacted_lsn,
                }))
            }
            RpcRequest::ReadPage { .. } | RpcRequest::ReadPages { .. } => Err(RpcError::Protocol(
                "page reads must use the synchronous resolver".into(),
            )),
            RpcRequest::RegionView { identity } => {
                self.check_region(identity.storage_shard_id)?;
                self.linearizable_region().await?;
                let state = self.region_state.region_view(&identity).await?;
                let metrics = self.region_raft.metrics().borrow().clone();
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
                    generation_command_bytes: state.generation_command_bytes,
                    frozen_generation: state.frozen_generation,
                    page_size: state.page_size,
                    logical_page_count: state.logical_page_count,
                    commit_digest: state.commit_digest,
                    catalog: state.catalog,
                })))
            }
            RpcRequest::FreezeGeneration {
                identity,
                expected_writer_epoch,
                expected_head_lsn,
                expected_head_commit_digest,
                new_generation,
            } => {
                self.check_region(identity.storage_shard_id)?;
                match self
                    .write_region(RaftAppRequest::FreezeGeneration {
                        identity: identity.clone(),
                        expected_writer_epoch,
                        expected_head_lsn,
                        expected_head_commit_digest,
                        new_generation,
                    })
                    .await?
                {
                    RaftAppResponse::GenerationFrozen(result) => {
                        result.map(|frozen| RpcResponse::GenerationFrozen {
                            identity: identity.clone(),
                            frozen,
                        })
                    }
                    response => Err(unexpected_raft_response("FreezeGeneration", response)),
                }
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
            RpcRequest::DecideCheckpoint {
                identity,
                decision_id,
                catalog_commit_bytes,
                revision,
                head_lsn,
                head_commit_digest,
                manifest_digest,
            } => {
                self.check_region(identity.storage_shard_id)?;
                match self
                    .write_region(RaftAppRequest::DecideCheckpoint {
                        identity: identity.clone(),
                        decision_id,
                        catalog_commit_bytes,
                        revision,
                        head_lsn,
                        head_commit_digest,
                        manifest_digest,
                    })
                    .await?
                {
                    RaftAppResponse::Decision(result) => {
                        result.map(|decided_id| RpcResponse::CheckpointDecided {
                            identity: identity.clone(),
                            decision_id: decided_id,
                        })
                    }
                    response => Err(unexpected_raft_response("DecideCheckpoint", response)),
                }
            }
            RpcRequest::ConfirmPublished {
                identity,
                decision_id,
            } => {
                self.check_region(identity.storage_shard_id)?;
                match self
                    .write_region(RaftAppRequest::ConfirmPublished {
                        identity: identity.clone(),
                        decision_id,
                    })
                    .await?
                {
                    RaftAppResponse::Published(result) => {
                        result.map(|confirmed_id| RpcResponse::CheckpointConfirmed {
                            identity: identity.clone(),
                            decision_id: confirmed_id,
                        })
                    }
                    response => Err(unexpected_raft_response("ConfirmPublished", response)),
                }
            }
            RpcRequest::InitializeBase {
                identity,
                decision_id,
                catalog_commit_bytes,
                manifest_digest,
                page_size,
                logical_page_count,
            } => {
                self.check_region(identity.storage_shard_id)?;
                if page_size != 4096
                    || logical_page_count != 1
                    || decision_id == [0; 32]
                    || manifest_digest == [0; 32]
                {
                    return Err(RpcError::Protocol(
                        "canonical EmptyBase must be one 4096-byte SQLite page".to_string(),
                    ));
                }
                match self
                    .write_region(RaftAppRequest::InitializeBase {
                        created_at_micros: crate::model::request::now_micros()
                            .map_err(RpcError::Protocol)?,
                        identity: identity.clone(),
                        decision_id,
                        catalog_commit_bytes,
                        manifest_digest,
                        page_size,
                        logical_page_count,
                    })
                    .await?
                {
                    RaftAppResponse::Base(result) => {
                        result.map(|manifest_digest| RpcResponse::BaseInitialized {
                            identity: identity.clone(),
                            decision_id,
                            manifest_digest,
                        })
                    }
                    response => Err(unexpected_raft_response("InitializeBase", response)),
                }
            }
            RpcRequest::Metrics { identity } => {
                self.check_region(identity.storage_shard_id)?;
                let region = self.region_raft.metrics().borrow().clone();
                let meta_applied = self.meta_state.last_applied_index().await;
                let committed = self
                    .region_raft
                    .with_raft_state(|state| state.committed)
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
                    fetch_rpc_requests: self.fetch_rpc_requests.load(Ordering::Relaxed),
                    page_read_requests: self.page_read_requests.load(Ordering::Relaxed),
                    metadata_image_bytes,
                    payload_memory_bytes,
                    page_index_bytes,
                    compacted_lsn: storage.compacted_lsn,
                    retained_records: storage.retained_records,
                    retained_bytes: storage.retained_bytes,
                    oldest_retained_lsn: storage.oldest_lsn,
                    embedded_transport: false,
                }))
            }
        }
    }
}

impl RpcHandler for KeeperService {
    fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        #[cfg(feature = "benchmarks")]
        if let RpcRequest::RaftAdmin {
            cluster_id,
            group,
            action: RaftAdminAction::Benchmark { operation },
        } = &request
        {
            return self.benchmark_operation(cluster_id, *group, operation);
        }
        let (identity, page_nos, base_lsn, at_lsn, single, retention_token) = match request {
            RpcRequest::ReadPage {
                identity,
                page_no,
                base_lsn,
                at_lsn,
            } => (identity, vec![page_no], base_lsn, at_lsn, true,None),
            RpcRequest::ReadPages {
                retention_token,
                identity,
                page_nos,
                base_lsn,
                at_lsn,
            } => (identity, page_nos, base_lsn, at_lsn, false,Some(retention_token)),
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
            if let Some(token) = retention_token {
                region
                    .region_state
                    .validate_read_view(&identity, &token, at_lsn)
                    .await?;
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
        if single {
            Ok(RpcResponse::Page(convert(
                results.into_iter().next().expect("single page"),
            )))
        } else {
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
}

pub(super) fn unexpected_raft_response(expected: &str, response: RaftAppResponse) -> RpcError {
    RpcError::Protocol(format!(
        "expected {expected} Raft state-machine response, got {response:?}"
    ))
}

pub(super) fn map_read_error<E>(error: openraft::error::RaftError<NodeId, E>) -> RpcError
where
    E: fmt::Debug + openraft::TryAsRef<openraft::error::ForwardToLeader<NodeId, BasicNode>>,
{
    if let Some(forward) = error.forward_to_leader() {
        return RpcError::NotLeader {
            leader_hint: forward.leader_id,
            term: 0,
        };
    }
    RpcError::Unavailable(format!("Raft linearizable read failed: {error:?}"))
}

pub(super) fn map_write_error<E>(error: openraft::error::RaftError<NodeId, E>) -> RpcError
where
    E: fmt::Debug + openraft::TryAsRef<openraft::error::ForwardToLeader<NodeId, BasicNode>>,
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
    /// Group-commit entry: concurrent AppendCommit RPCs share one Raft
    /// append/fsync/replication through the CommitBatch command. Falls back
    /// to identical semantics; the admission precheck inside the flush loop
    /// covers the whole batch's bytes.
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
        drop(record);
        let region = self.clone();
        let flush: crate::keeper::node::gateway::FlushFn = Arc::new(move |requests| {
            let region = region.clone();
            Box::pin(async move {
                let deadline = tokio::time::Instant::now()
                    + region.journal_maintenance.admission_wait;
                let total: u64 =
                    requests.iter().map(|r| r.command.len() as u64 + 1024).sum();
                match region
                    .write_batch_until(
                        RaftAppRequest::CommitBatch { requests },
                        total,
                        deadline,
                    )
                    .await
                {
                    Ok(RaftAppResponse::CommitBatch(results)) => results,
                    Ok(_) => vec![Err(RpcError::Protocol(
                        "unexpected CommitBatch response".into(),
                    ))],
                    Err(error) => vec![Err(error)],
                }
            })
        });
        let receipt = self
            .commit_gateway
            .submit(request, flush)
            .await?;
        Ok(RpcResponse::CommitReceipt(receipt))
    }
}
