use super::*;
use crate::keeper::rpc::KeeperMetrics;
use crate::runtime::engine::Status;
use crate::storage::reader::ReadStats;
use std::fmt::Write;

const READY_TIMEOUT: Duration = Duration::from_secs(2);
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

pub(super) struct Ready {
    commit_lsn: u64,
    writer_epoch: u64,
    raft_committed_index: u64,
}

pub(super) struct Snapshot {
    runtime: Status,
    wal_bytes: u64,
    archive: ReadStats,
    keeper: KeeperMetrics,
}

pub(super) trait Source: Send + Sync + 'static {
    fn readiness(&self) -> Result<Ready, String>;
    fn snapshot(&self) -> Result<Snapshot, String>;
}

impl Source for Databases {
    fn readiness(&self) -> Result<Ready, String> {
        let view = self.lease.runtime().region_view()?;
        let keeper = self.lease.keeper_metrics()?;
        Ok(Ready {
            commit_lsn: view.commit_lsn,
            writer_epoch: view.writer_epoch,
            raft_committed_index: keeper.committed_index.unwrap_or_default(),
        })
    }

    fn snapshot(&self) -> Result<Snapshot, String> {
        let keeper = self.lease.keeper_metrics()?;
        let (_, _, wal_bytes, _) = self.lease.local_file_sizes();
        Ok(Snapshot {
            runtime: self.lease.status(),
            wal_bytes,
            archive: self.lease.archive_read_stats(),
            keeper,
        })
    }
}

pub(super) async fn healthz<D: Source>(
    State(service): State<Arc<Service<D>>>,
) -> Json<serde_json::Value> {
    Json(json!({"status": "ok", "uptime_seconds": service.started_at.elapsed().as_secs()}))
}

pub(super) async fn readyz<D: Source>(State(service): State<Arc<Service<D>>>) -> Response {
    let check = async move {
        // A running blocking task survives timeout. Keep its slot until it exits.
        let slot = service.ready_slot.clone().acquire_owned().await.unwrap();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            service.databases.readiness()
        })
        .await
        .map_err(|e| e.to_string())?
    };
    let result = tokio::time::timeout(READY_TIMEOUT, check)
        .await
        .unwrap_or_else(|_| Err("Keeper check timed out".into()));
    match result {
        Ok(ready) => Json(json!({
            "status": "ready",
            "commit_lsn": ready.commit_lsn,
            "writer_epoch": ready.writer_epoch,
            "raft_committed_index": ready.raft_committed_index
        }))
        .into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "not_ready", "error": bounded_error(error)})),
        )
            .into_response(),
    }
}

pub(super) async fn scrape<D: Source>(State(service): State<Arc<Service<D>>>) -> Response {
    let result = tokio::task::spawn_blocking(move || {
        service
            .databases
            .snapshot()
            .map(|snapshot| render(&service, snapshot))
    })
    .await;
    match result {
        Ok(Ok(text)) => ([(header::CONTENT_TYPE, CONTENT_TYPE)], text).into_response(),
        Ok(Err(error)) => failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "METRICS_UNAVAILABLE",
            error,
        ),
        Err(error) => failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "METRICS_UNAVAILABLE",
            error.to_string(),
        ),
    }
}

fn render<D>(
    service: &Service<D>,
    Snapshot {
        runtime,
        wal_bytes,
        archive,
        keeper,
    }: Snapshot,
) -> String {
    let mut text = String::with_capacity(4096);
    macro_rules! samples {
        ($($kind:ident $name:ident = $value:expr, $help:literal;)*) => {
            $(writeln!(text, concat!(
                "# HELP granatum_", stringify!($name), " ", $help, "\n",
                "# TYPE granatum_", stringify!($name), " ", stringify!($kind), "\n",
                "granatum_", stringify!($name), " {}"
            ), $value).expect("writing to a String cannot fail");)*
        };
    }
    samples! {
        counter http_requests_total = service.http_requests_total.load(Ordering::Relaxed), "Authenticated HTTP requests accepted.";
        counter http_errors_total = service.http_errors_total.load(Ordering::Relaxed), "Authenticated HTTP requests returning 4xx or 5xx.";
        gauge d1_jobs_in_flight = MAX_D1_JOBS - service.d1_jobs.available_permits(), "D1 jobs holding an execution permit.";
        gauge d1_jobs_max = MAX_D1_JOBS, "Maximum concurrent D1 jobs.";
        gauge process_uptime_seconds = service.started_at.elapsed().as_secs(), "Seconds since SQL HTTP service startup.";

        gauge commit_lsn = runtime.commit_lsn, "Committed log sequence number for the bootstrap database.";
        gauge applied_lsn = runtime.applied_lsn, "Applied log sequence number for the bootstrap database.";
        gauge writer_epoch = runtime.writer_epoch, "Current bootstrap database writer epoch.";
        counter page_cache_hits_total = runtime.page_cache_hits, "Compute page cache hits.";
        counter page_cache_misses_total = runtime.page_cache_misses, "Compute page cache misses.";
        gauge page_cache_bytes = runtime.page_cache_bytes, "Resident bytes in the Compute page cache.";
        gauge page_cache_max_bytes = runtime.page_cache_max_bytes, "Compute page cache byte limit.";
        gauge compute_wal_bytes = wal_bytes, "Bytes in the bootstrap database Compute WAL.";
        gauge logical_db_bytes = runtime.logical_db_bytes, "Logical size of the bootstrap database in bytes.";

        counter archive_base_range_requests_total = archive.base_range_requests, "Archive base range requests.";
        counter archive_base_cache_hits_total = archive.base_cache_hits, "Archive base cache hits.";
        counter object_cache_downloads_total = archive.object_cache_downloads, "Object cache downloads.";
        counter object_cache_download_bytes_total = archive.object_cache_download_bytes, "Bytes downloaded into the object cache.";
        counter object_cache_hits_total = archive.object_cache_hits, "Object cache hits.";

        gauge keeper_raft_last_log_index = keeper.last_log_index.unwrap_or_default(), "Last Keeper Raft log index.";
        gauge keeper_raft_committed_index = keeper.committed_index.unwrap_or_default(), "Committed Keeper Raft log index.";
        gauge keeper_raft_applied_index = keeper.applied_index.unwrap_or_default(), "Applied Keeper Raft log index.";
        counter keeper_client_writes_total = keeper.client_writes, "Keeper client writes.";
        counter keeper_rpc_requests_total = keeper.rpc_requests, "Keeper RPC requests.";
        counter keeper_page_read_requests_total = keeper.page_read_requests, "Keeper page read requests.";
        gauge keeper_region_metadata_bytes = keeper.metadata_image_bytes, "Keeper Region metadata image size in bytes.";
        gauge keeper_region_payload_bytes = keeper.payload_memory_bytes, "Keeper Region payload memory in bytes.";
        gauge keeper_region_page_index_bytes = keeper.page_index_bytes, "Keeper Region page index size in bytes.";
        gauge keeper_retained_records = keeper.retained_records, "Records retained by the Keeper.";
        gauge keeper_retained_bytes = keeper.retained_bytes, "Bytes retained by the Keeper.";
    }
    text
}

#[cfg(test)]
mod tests;
