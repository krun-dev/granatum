//! Benchmark-only diagnostics and explicit maintenance for separate Keeper processes.
use super::*;
use serde_json::json;

impl KeeperService {
    pub(super) fn benchmark_operation(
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
            "commit-trace-file" => {
                // Local benchmark runner owns this path; never accept a path from RPC.
                let path = std::env::var("GRANATUM_BENCH_COMMIT_TRACE_FILE")
                    .map_err(|e| RpcError::Protocol(e.to_string()))?;
                let file =
                    std::fs::File::create(&path).map_err(|e| RpcError::Protocol(e.to_string()))?;
                serde_json::to_writer(
                    std::io::BufWriter::new(file),
                    &crate::support::commit_trace::snapshot((region_id, incarnation)),
                )
                .map_err(|e| RpcError::Protocol(e.to_string()))?;
                json!({"path":path})
            }
            "journal" => serde_json::to_value(
                self.handle
                    .block_on(region.region_state.journal_state())
                    .map_err(RpcError::Protocol)?,
            )
            .map_err(|e| RpcError::Protocol(e.to_string()))?,
            "commit-trace" => serde_json::to_value(crate::support::commit_trace::snapshot((
                region_id,
                incarnation,
            )))
            .map_err(|e| RpcError::Protocol(e.to_string()))?,
            "stats" => {
                let metrics = region.region_raft.metrics().borrow_watched().clone();
                let reader = self
                    .archive_reader
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                json!({"node_id":self.node_id,"leader":metrics.current_leader,"term":metrics.current_term,"applied_index":metrics.last_applied.map(|l|l.index),"process_usage":crate::support::timing::process_usage(),"timing":crate::support::timing::snapshot(),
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
                json!({"batches":batches})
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
                json!({"deleted":deleted,"complete":complete})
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
