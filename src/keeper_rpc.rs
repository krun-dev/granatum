use crate::keeper::{
    AppendCommitRequest, ClusterMap, CommitReceipt, CommitStatus, KeeperTransport, NodeId,
    RequestDigest, RequestId, RpcError, MAX_REGION_READ_PAGES,
};
use crate::protocol::{FrozenGenerationV1, WalIdentityV1};
use crate::raft_state::CatalogStateV1;
use bincode::Options;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

// One RPC must carry any command accepted by the storage protocol. The extra
// MiB covers the bincode response/request envelope without weakening the
// 64 MiB command limit enforced by protocol::MAX_RECORD_BYTES.
pub const MAX_RPC_FRAME_BYTES: usize = crate::protocol::MAX_RECORD_BYTES + 1024 * 1024;
pub const MAX_REGION_FETCH_RECORDS: u32 = 1024;
pub const MAX_REGION_FETCH_BYTES: u32 = crate::protocol::MAX_RECORD_BYTES as u32;
pub const DEFAULT_REGION_FETCH_RECORDS: u32 = 256;
pub const DEFAULT_REGION_FETCH_BYTES: u32 = MAX_REGION_FETCH_BYTES;
// The default transaction budget is 32 MiB and the configured hard maximum is
// just below the protocol's 64 MiB command limit. The timeout must cover
// transfer plus durable Raft/redb apply; a five-second control-plane timeout
// incorrectly made valid large commits look indeterminate on ordinary disks.
pub const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(30);
const RPC_PROTOCOL_VERSION: u16 = 11;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcRequest {
    GetClusterMap {
        cluster_id: String,
    },
    AppendCommit {
        identity: WalIdentityV1,
        request: AppendCommitRequest,
    },
    GetCommitStatus {
        identity: WalIdentityV1,
        request: AppendCommitRequest,
    },
    FetchRegionRecords {
        identity: WalIdentityV1,
        after_lsn: u64,
        max_records: u32,
        max_bytes: u32,
    },
    ReadPage {
        identity: WalIdentityV1,
        page_no: u32,
        base_lsn: u64,
        at_lsn: u64,
    },
    RegionView {
        identity: WalIdentityV1,
    },
    FreezeGeneration {
        identity: WalIdentityV1,
        expected_head_lsn: u64,
        expected_head_commit_digest: RequestDigest,
        new_generation: u64,
    },
    RotateWalSession {
        identity: WalIdentityV1,
        expected_head_lsn: u64,
        expected_head_commit_digest: RequestDigest,
    },
    DecideCheckpoint {
        identity: WalIdentityV1,
        decision_id: RequestDigest,
        catalog_commit_bytes: Vec<u8>,
        revision: u64,
        head_lsn: u64,
        head_commit_digest: RequestDigest,
        manifest_digest: RequestDigest,
    },
    ConfirmPublished {
        identity: WalIdentityV1,
        decision_id: RequestDigest,
    },
    Metrics {
        identity: WalIdentityV1,
    },
    InitializeBase {
        identity: WalIdentityV1,
        decision_id: RequestDigest,
        catalog_commit_bytes: Vec<u8>,
        manifest_digest: RequestDigest,
        page_size: u32,
        logical_page_count: u32,
    },
    ReadPages {
        identity: WalIdentityV1,
        page_nos: Vec<u32>,
        base_lsn: u64,
        at_lsn: u64,
    },
}

impl RpcRequest {
    fn may_have_mutated_remote_state(&self) -> bool {
        matches!(
            self,
            Self::AppendCommit { .. }
                | Self::FreezeGeneration { .. }
                | Self::RotateWalSession { .. }
                | Self::DecideCheckpoint { .. }
                | Self::ConfirmPublished { .. }
                | Self::InitializeBase { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedRegionRecord {
    pub identity: WalIdentityV1,
    pub commit_lsn: u64,
    pub request_id: RequestId,
    pub request_digest: RequestDigest,
    pub command: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionView {
    pub identity: WalIdentityV1,
    pub leader_id: NodeId,
    pub term: u64,
    pub base_lsn: u64,
    pub base_manifest_digest: RequestDigest,
    pub archived_lsn: u64,
    pub commit_lsn: u64,
    pub writer_epoch: u64,
    pub wal_generation: u64,
    pub generation_start_lsn: u64,
    pub generation_start_page_count: u32,
    pub wal_session_command_bytes: u64,
    pub generation_command_bytes: u64,
    pub frozen_generation: Option<FrozenGenerationV1>,
    pub page_size: u32,
    pub logical_page_count: u32,
    pub commit_digest: RequestDigest,
    /// Replicated catalog publication state used to resume an interrupted
    /// Decide -> publish -> confirm sequence after process restart.
    pub catalog: CatalogStateV1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionRecordsPage {
    pub records: Vec<CommittedRegionRecord>,
    pub next_lsn: u64,
    pub has_more: bool,
    pub compacted_lsn: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReadPageResult {
    Found { page: Vec<u8>, source_lsn: u64 },
    PageAbsent,
    NotInTail,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadPageEntry {
    pub page_no: u32,
    pub result: ReadPageResult,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeeperMetrics {
    pub identity: WalIdentityV1,
    pub node_id: NodeId,
    pub current_leader: Option<NodeId>,
    pub term: u64,
    pub last_log_index: Option<u64>,
    pub committed_index: Option<u64>,
    pub applied_index: Option<u64>,
    pub meta_applied_index: Option<u64>,
    pub client_writes: u64,
    pub rpc_requests: u64,
    pub fetch_rpc_requests: u64,
    pub page_read_requests: u64,
    pub compacted_lsn: u64,
    pub retained_records: u64,
    pub retained_bytes: u64,
    pub oldest_retained_lsn: Option<u64>,
    pub embedded_transport: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcResponse {
    ClusterMap(ClusterMap),
    CommitReceipt(CommitReceipt),
    CommitStatus(CommitStatus),
    RegionRecords(RegionRecordsPage),
    Page(ReadPageResult),
    // Box keeps the response envelope small. Serde serializes Box<T>
    // transparently, so this does not change the on-wire representation.
    RegionView(Box<RegionView>),
    GenerationFrozen {
        identity: WalIdentityV1,
        frozen: FrozenGenerationV1,
    },
    WalSessionRotated {
        identity: WalIdentityV1,
        session_start_lsn: u64,
    },
    CheckpointDecided {
        identity: WalIdentityV1,
        decision_id: RequestDigest,
    },
    CheckpointConfirmed {
        identity: WalIdentityV1,
        decision_id: RequestDigest,
    },
    Metrics(KeeperMetrics),
    BaseInitialized {
        identity: WalIdentityV1,
        decision_id: RequestDigest,
        manifest_digest: RequestDigest,
    },
    Pages(Vec<ReadPageEntry>),
}

#[derive(Debug, Serialize, Deserialize)]
struct RequestEnvelope {
    version: u16,
    request: RpcRequest,
}

#[derive(Debug, Serialize, Deserialize)]
struct ResponseEnvelope {
    version: u16,
    response: Result<RpcResponse, RpcError>,
}

pub trait RpcHandler: Send + Sync + fmt::Debug + 'static {
    fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError>;
}

#[derive(Debug, Clone)]
pub struct RpcClient {
    timeout: Duration,
}

#[derive(Debug)]
pub struct InitializeBaseParams {
    pub decision_id: RequestDigest,
    pub catalog_commit_bytes: Vec<u8>,
    pub manifest_digest: RequestDigest,
    pub page_size: u32,
    pub logical_page_count: u32,
}

impl Default for RpcClient {
    fn default() -> Self {
        Self::new(DEFAULT_RPC_TIMEOUT)
    }
}

impl RpcClient {
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }

    pub fn call(&self, endpoint: &str, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        let mut stream = connect(endpoint, self.timeout)?;
        stream
            .set_read_timeout(Some(self.timeout))
            .and_then(|_| stream.set_write_timeout(Some(self.timeout)))
            .and_then(|_| stream.set_nodelay(true))
            .map_err(|error| RpcError::Unavailable(format!("configure {endpoint}: {error}")))?;

        let mutation = request.may_have_mutated_remote_state();
        let payload = encode(&RequestEnvelope {
            version: RPC_PROTOCOL_VERSION,
            request,
        })
        .map_err(RpcError::Protocol)?;
        write_frame(&mut stream, &payload)
            .map_err(|error| post_connect_error(endpoint, mutation, "write request", error))?;
        let response = read_frame(&mut stream)
            .map_err(|error| post_connect_error(endpoint, mutation, "read response", error))?;
        let envelope: ResponseEnvelope = decode(&response).map_err(|error| {
            if mutation {
                RpcError::OutcomeUnknown(format!("decode response from {endpoint}: {error}"))
            } else {
                RpcError::Protocol(format!("decode response from {endpoint}: {error}"))
            }
        })?;
        if envelope.version != RPC_PROTOCOL_VERSION {
            return Err(if mutation {
                RpcError::OutcomeUnknown(format!(
                    "unsupported response version {} from {endpoint}",
                    envelope.version
                ))
            } else {
                RpcError::Protocol(format!(
                    "unsupported response version {} from {endpoint}",
                    envelope.version
                ))
            });
        }
        envelope.response
    }

    pub fn fetch_region_records_page(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        after_lsn: u64,
    ) -> Result<RegionRecordsPage, RpcError> {
        let max_records = region_fetch_limit(
            "GRANATUM_REGION_FETCH_MAX_RECORDS",
            DEFAULT_REGION_FETCH_RECORDS,
            MAX_REGION_FETCH_RECORDS,
        )?;
        let max_bytes = region_fetch_limit(
            "GRANATUM_REGION_FETCH_MAX_BYTES",
            DEFAULT_REGION_FETCH_BYTES,
            MAX_REGION_FETCH_BYTES,
        )?;
        match self.call(
            endpoint,
            RpcRequest::FetchRegionRecords {
                identity: identity.clone(),
                after_lsn,
                max_records,
                max_bytes,
            },
        )? {
            RpcResponse::RegionRecords(page) => Ok(page),
            other => Err(unexpected_response("RegionRecords", &other)),
        }
    }

    #[allow(dead_code)] // Used by the sparse PageServer integration.
    pub fn read_page(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        page_no: u32,
        base_lsn: u64,
        at_lsn: u64,
    ) -> Result<ReadPageResult, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::ReadPage {
                identity: identity.clone(),
                page_no,
                base_lsn,
                at_lsn,
            },
        )? {
            RpcResponse::Page(ReadPageResult::Found { page, source_lsn })
                if source_lsn > base_lsn && source_lsn <= at_lsn =>
            {
                Ok(ReadPageResult::Found { page, source_lsn })
            }
            RpcResponse::Page(ReadPageResult::Found { .. }) => Err(RpcError::Protocol(
                "ReadPage response source LSN is outside the request".to_string(),
            )),
            RpcResponse::Page(result) => Ok(result),
            other => Err(unexpected_response("Page", &other)),
        }
    }

    #[allow(dead_code)] // Retained as a bounded Region diagnostic/read API.
    pub fn read_pages(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        page_nos: Vec<u32>,
        base_lsn: u64,
        at_lsn: u64,
    ) -> Result<Vec<ReadPageEntry>, RpcError> {
        if page_nos.is_empty() || page_nos.len() > MAX_REGION_READ_PAGES {
            return Err(RpcError::Protocol(format!(
                "ReadPages requires 1 to {MAX_REGION_READ_PAGES} pages"
            )));
        }
        let expected = page_nos.clone();
        match self.call(
            endpoint,
            RpcRequest::ReadPages {
                identity: identity.clone(),
                page_nos,
                base_lsn,
                at_lsn,
            },
        )? {
            RpcResponse::Pages(pages)
                if pages.len() == expected.len()
                    && pages
                        .iter()
                        .zip(&expected)
                        .all(|(page, expected)| page.page_no == *expected)
                    && pages.iter().all(|page| match &page.result {
                        ReadPageResult::Found { source_lsn, .. } => {
                            *source_lsn > base_lsn && *source_lsn <= at_lsn
                        }
                        ReadPageResult::PageAbsent | ReadPageResult::NotInTail => true,
                    }) =>
            {
                Ok(pages)
            }
            RpcResponse::Pages(_) => Err(RpcError::Protocol(
                "ReadPages response disagrees with the request".to_string(),
            )),
            other => Err(unexpected_response("Pages", &other)),
        }
    }

    pub fn region_view(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
    ) -> Result<RegionView, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::RegionView {
                identity: identity.clone(),
            },
        )? {
            RpcResponse::RegionView(view) if view.identity == *identity => Ok(*view),
            RpcResponse::RegionView(_) => Err(RpcError::Protocol(
                "RegionView response belongs to another database stream".to_string(),
            )),
            other => Err(unexpected_response("RegionView", &other)),
        }
    }

    pub fn freeze_generation(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        expected_head_lsn: u64,
        expected_head_commit_digest: RequestDigest,
        new_generation: u64,
    ) -> Result<FrozenGenerationV1, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::FreezeGeneration {
                identity: identity.clone(),
                expected_head_lsn,
                expected_head_commit_digest,
                new_generation,
            },
        )? {
            RpcResponse::GenerationFrozen {
                identity: frozen_identity,
                frozen,
            } if frozen_identity == *identity
                && frozen.end_lsn == expected_head_lsn
                && frozen.end_commit_digest == expected_head_commit_digest
                && frozen.wal_generation.checked_add(1) == Some(new_generation) =>
            {
                frozen.validate().map_err(|error| {
                    RpcError::OutcomeUnknown(format!(
                        "invalid FreezeGeneration response after remote mutation: {error}"
                    ))
                })?;
                Ok(frozen)
            }
            other => Err(RpcError::OutcomeUnknown(format!(
                "unexpected FreezeGeneration response: {other:?}"
            ))),
        }
    }

    pub fn rotate_wal_session(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        expected_head_lsn: u64,
        expected_head_commit_digest: RequestDigest,
    ) -> Result<u64, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::RotateWalSession {
                identity: identity.clone(),
                expected_head_lsn,
                expected_head_commit_digest,
            },
        )? {
            RpcResponse::WalSessionRotated {
                identity: rotated_identity,
                session_start_lsn,
            } if rotated_identity == *identity && session_start_lsn == expected_head_lsn => {
                Ok(session_start_lsn)
            }
            other => Err(RpcError::OutcomeUnknown(format!(
                "unexpected RotateWalSession response: {other:?}"
            ))),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn decide_checkpoint(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        decision_id: RequestDigest,
        catalog_commit_bytes: Vec<u8>,
        revision: u64,
        head_lsn: u64,
        head_commit_digest: RequestDigest,
        manifest_digest: RequestDigest,
    ) -> Result<RequestDigest, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::DecideCheckpoint {
                identity: identity.clone(),
                decision_id,
                catalog_commit_bytes,
                revision,
                head_lsn,
                head_commit_digest,
                manifest_digest,
            },
        )? {
            RpcResponse::CheckpointDecided {
                identity: decided_identity,
                decision_id: decided_id,
            } if decided_identity == *identity && decided_id == decision_id => Ok(decided_id),
            other => Err(RpcError::OutcomeUnknown(format!(
                "unexpected DecideCheckpoint response: {other:?}"
            ))),
        }
    }

    pub fn confirm_published(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        decision_id: RequestDigest,
    ) -> Result<RequestDigest, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::ConfirmPublished {
                identity: identity.clone(),
                decision_id,
            },
        )? {
            RpcResponse::CheckpointConfirmed {
                identity: confirmed_identity,
                decision_id: confirmed_id,
            } if confirmed_identity == *identity && confirmed_id == decision_id => Ok(confirmed_id),
            other => Err(RpcError::OutcomeUnknown(format!(
                "unexpected ConfirmPublished response: {other:?}"
            ))),
        }
    }

    pub fn metrics(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
    ) -> Result<KeeperMetrics, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::Metrics {
                identity: identity.clone(),
            },
        )? {
            RpcResponse::Metrics(metrics) if metrics.identity == *identity => Ok(metrics),
            RpcResponse::Metrics(_) => Err(RpcError::Protocol(
                "Metrics response belongs to another database stream".to_string(),
            )),
            other => Err(unexpected_response("Metrics", &other)),
        }
    }

    pub fn initialize_base(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        params: InitializeBaseParams,
    ) -> Result<RequestDigest, RpcError> {
        let InitializeBaseParams {
            decision_id,
            catalog_commit_bytes,
            manifest_digest,
            page_size,
            logical_page_count,
        } = params;
        match self.call(
            endpoint,
            RpcRequest::InitializeBase {
                identity: identity.clone(),
                decision_id,
                catalog_commit_bytes,
                manifest_digest,
                page_size,
                logical_page_count,
            },
        )? {
            RpcResponse::BaseInitialized {
                identity: initialized_identity,
                decision_id: initialized_decision_id,
                manifest_digest: initialized_digest,
            } if initialized_identity == *identity
                && initialized_decision_id == decision_id
                && initialized_digest == manifest_digest =>
            {
                Ok(initialized_digest)
            }
            other => Err(RpcError::OutcomeUnknown(format!(
                "unexpected InitializeBase response: {other:?}"
            ))),
        }
    }
}

fn region_fetch_limit(name: &str, default: u32, maximum: u32) -> Result<u32, RpcError> {
    match std::env::var(name) {
        Ok(value) => value
            .parse::<u32>()
            .ok()
            .filter(|value| *value > 0 && *value <= maximum)
            .ok_or_else(|| RpcError::Protocol(format!("{name} must be between 1 and {maximum}"))),
        Err(_) => Ok(default),
    }
}

#[derive(Debug, Clone, Default)]
pub struct TcpKeeperTransport {
    client: RpcClient,
}

impl TcpKeeperTransport {
    pub fn rpc_client(&self) -> &RpcClient {
        &self.client
    }
}

impl KeeperTransport for TcpKeeperTransport {
    fn get_cluster_map(&self, endpoint: &str, cluster_id: &str) -> Result<ClusterMap, RpcError> {
        match self.client.call(
            endpoint,
            RpcRequest::GetClusterMap {
                cluster_id: cluster_id.to_string(),
            },
        )? {
            RpcResponse::ClusterMap(map) => Ok(map),
            other => Err(unexpected_response("ClusterMap", &other)),
        }
    }

    fn append_commit(
        &self,
        endpoint: &str,
        request: &AppendCommitRequest,
    ) -> Result<CommitReceipt, RpcError> {
        let identity = request_identity(request)?;
        match self.client.call(
            endpoint,
            RpcRequest::AppendCommit {
                identity,
                request: request.clone(),
            },
        )? {
            RpcResponse::CommitReceipt(receipt) => Ok(receipt),
            other => Err(RpcError::OutcomeUnknown(format!(
                "unexpected AppendCommit response: {other:?}"
            ))),
        }
    }

    fn get_commit_status(
        &self,
        endpoint: &str,
        request: &AppendCommitRequest,
    ) -> Result<CommitStatus, RpcError> {
        let identity = request_identity(request)?;
        match self.client.call(
            endpoint,
            RpcRequest::GetCommitStatus {
                identity,
                request: request.clone(),
            },
        )? {
            RpcResponse::CommitStatus(status) => Ok(status),
            other => Err(unexpected_response("CommitStatus", &other)),
        }
    }
}

pub(crate) fn request_identity(request: &AppendCommitRequest) -> Result<WalIdentityV1, RpcError> {
    let command =
        crate::protocol::RaftCommandV1::decode(&request.command).map_err(RpcError::Protocol)?;
    let crate::protocol::RaftCommandV1::CommitWal(record) = command;
    if record.identity.storage_shard_id != request.region_id
        || record.identity.placement_epoch != request.placement_epoch
        || record.writer_epoch != request.writer_epoch
        || record.previous_lsn != request.previous_lsn
        || record.commit_lsn != request.commit_lsn
        || record.request_id != request.request_id
        || record.request_digest != request.request_digest
    {
        return Err(RpcError::Protocol(
            "Keeper commit envelope disagrees with its WAL command".to_string(),
        ));
    }
    Ok(record.identity)
}

pub struct RpcServer {
    endpoint: String,
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
}

impl fmt::Debug for RpcServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RpcServer")
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

impl RpcServer {
    pub fn start(handler: Arc<dyn RpcHandler>) -> Result<Self, String> {
        Self::bind("127.0.0.1:0", handler)
    }

    pub fn bind(bind_address: &str, handler: Arc<dyn RpcHandler>) -> Result<Self, String> {
        let listener = TcpListener::bind(bind_address)
            .map_err(|error| format!("bind Keeper RPC at {bind_address}: {error}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|error| format!("configure Keeper RPC listener: {error}"))?;
        let local_address = listener
            .local_addr()
            .map_err(|error| format!("read Keeper RPC listener address: {error}"))?;
        let endpoint = format!("tcp://{local_address}");
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread_shutdown = shutdown.clone();
        let accept_thread = thread::Builder::new()
            .name("granatum-keeper-rpc".to_string())
            .spawn(move || accept_loop(listener, handler, thread_shutdown))
            .map_err(|error| format!("start Keeper RPC thread: {error}"))?;
        Ok(Self {
            endpoint,
            shutdown,
            accept_thread: Some(accept_thread),
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

impl Drop for RpcServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(thread) = self.accept_thread.take() {
            let _ = thread.join();
        }
    }
}

fn accept_loop(listener: TcpListener, handler: Arc<dyn RpcHandler>, shutdown: Arc<AtomicBool>) {
    let mut connections = Vec::new();
    while !shutdown.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                let handler = handler.clone();
                match thread::Builder::new()
                    .name("granatum-keeper-rpc-connection".to_string())
                    .spawn(move || handle_connection(stream, handler))
                {
                    Ok(thread) => connections.push(thread),
                    Err(_) => break,
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                let mut index = 0;
                while index < connections.len() {
                    if connections[index].is_finished() {
                        let thread = connections.swap_remove(index);
                        let _ = thread.join();
                    } else {
                        index += 1;
                    }
                }
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => break,
        }
    }
    for thread in connections {
        let _ = thread.join();
    }
}

fn handle_connection(mut stream: TcpStream, handler: Arc<dyn RpcHandler>) {
    // The listener is nonblocking so the accept loop can observe shutdown.
    // Accepted sockets may inherit that mode on some platforms; RPC framing
    // uses blocking read_exact/write_all with explicit deadlines.
    if stream.set_nonblocking(false).is_err() {
        return;
    }
    let _ = stream.set_read_timeout(Some(DEFAULT_RPC_TIMEOUT));
    let _ = stream.set_write_timeout(Some(DEFAULT_RPC_TIMEOUT));
    let response = match read_frame(&mut stream).and_then(|bytes| {
        decode::<RequestEnvelope>(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }) {
        Ok(envelope) if envelope.version == RPC_PROTOCOL_VERSION => {
            handler.handle(envelope.request)
        }
        Ok(envelope) => Err(RpcError::Protocol(format!(
            "unsupported request version {}",
            envelope.version
        ))),
        Err(error) => Err(RpcError::Protocol(format!(
            "decode Keeper RPC request: {error}"
        ))),
    };
    let _ = write_response(&mut stream, response);
}

fn write_response(
    stream: &mut TcpStream,
    response: Result<RpcResponse, RpcError>,
) -> io::Result<()> {
    let envelope = ResponseEnvelope {
        version: RPC_PROTOCOL_VERSION,
        response,
    };
    match encode(&envelope) {
        Ok(payload) => write_frame(stream, &payload),
        Err(error) => {
            let fallback = ResponseEnvelope {
                version: RPC_PROTOCOL_VERSION,
                response: Err(RpcError::Protocol(format!(
                    "encode Keeper RPC response: {error}"
                ))),
            };
            let payload = encode(&fallback).map_err(io::Error::other)?;
            write_frame(stream, &payload)
        }
    }
}

fn connect(endpoint: &str, timeout: Duration) -> Result<TcpStream, RpcError> {
    let address = endpoint.strip_prefix("tcp://").unwrap_or(endpoint);
    let addresses: Vec<SocketAddr> = address
        .to_socket_addrs()
        .map_err(|error| RpcError::Unavailable(format!("resolve {endpoint}: {error}")))?
        .collect();
    if addresses.is_empty() {
        return Err(RpcError::Unavailable(format!(
            "resolve {endpoint}: no addresses"
        )));
    }
    let mut last_error = None;
    for address in addresses {
        match TcpStream::connect_timeout(&address, timeout) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }
    Err(RpcError::Unavailable(format!(
        "connect {endpoint}: {}",
        last_error
            .map(|error| error.to_string())
            .unwrap_or_else(|| "no addresses".to_string())
    )))
}

fn post_connect_error(
    endpoint: &str,
    mutation: bool,
    operation: &str,
    error: io::Error,
) -> RpcError {
    let message = format!("{operation} at {endpoint}: {error}");
    if mutation {
        RpcError::OutcomeUnknown(message)
    } else {
        RpcError::Unavailable(message)
    }
}

fn unexpected_response(expected: &str, response: &RpcResponse) -> RpcError {
    RpcError::Protocol(format!(
        "expected {expected} Keeper RPC response, got {response:?}"
    ))
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(MAX_RPC_FRAME_BYTES as u64)
        .serialize(value)
        .map_err(|error| error.to_string())
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, String> {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(MAX_RPC_FRAME_BYTES as u64)
        .reject_trailing_bytes()
        .deserialize(bytes)
        .map_err(|error| error.to_string())
}

fn write_frame(stream: &mut TcpStream, payload: &[u8]) -> io::Result<()> {
    if payload.len() > MAX_RPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Keeper RPC frame exceeds 64 MiB",
        ));
    }
    let length = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "RPC frame is too large"))?;
    stream.write_all(&length.to_be_bytes())?;
    stream.write_all(payload)?;
    stream.flush()
}

fn read_frame(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut header = [0_u8; 4];
    stream.read_exact(&mut header)?;
    let length = u32::from_be_bytes(header) as usize;
    if length > MAX_RPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Keeper RPC frame exceeds 64 MiB",
        ));
    }
    let mut payload = vec![0_u8; length];
    stream.read_exact(&mut payload)?;
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keeper::{KeeperNode, RegionRoute};
    use crate::protocol::RaftCommandV1;
    use crate::raft_state::CheckpointDecisionV1;

    fn catalog_state() -> CatalogStateV1 {
        CatalogStateV1 {
            sealed: CheckpointDecisionV1 {
                decision_id: [11; 32],
                catalog_commit_bytes: vec![1],
                revision: 1,
                previous_catalog_commit_sha: [0; 32],
                base_lsn: 0,
                base_manifest_digest: [6; 32],
                head_lsn: 3,
                head_commit_digest: [12; 32],
                writer_epoch: 1,
                wal_generation: 1,
                page_size: 4096,
                logical_page_count: 8,
                manifest_digest: [6; 32],
            },
            pending_decision: None,
        }
    }

    #[derive(Debug)]
    struct LoopbackHandler {
        cluster_map: ClusterMap,
    }

    impl RpcHandler for LoopbackHandler {
        fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
            match request {
                RpcRequest::GetClusterMap { cluster_id }
                    if cluster_id == self.cluster_map.cluster_id =>
                {
                    Ok(RpcResponse::ClusterMap(self.cluster_map.clone()))
                }
                RpcRequest::GetClusterMap { .. } => {
                    Err(RpcError::Protocol("cluster id mismatch".to_string()))
                }
                RpcRequest::AppendCommit { request, .. } => {
                    Ok(RpcResponse::CommitReceipt(CommitReceipt {
                        region_id: request.region_id,
                        commit_lsn: request.commit_lsn,
                        request_id: request.request_id,
                        request_digest: request.request_digest,
                        leader_id: 1,
                        term: 2,
                    }))
                }
                RpcRequest::GetCommitStatus { request, .. } => Ok(RpcResponse::CommitStatus(
                    CommitStatus::Committed(CommitReceipt {
                        region_id: request.region_id,
                        commit_lsn: request.commit_lsn,
                        request_id: request.request_id,
                        request_digest: request.request_digest,
                        leader_id: 1,
                        term: 2,
                    }),
                )),
                RpcRequest::FetchRegionRecords {
                    identity,
                    after_lsn,
                    ..
                } => Ok(RpcResponse::RegionRecords(RegionRecordsPage {
                    records: vec![CommittedRegionRecord {
                        identity,
                        commit_lsn: after_lsn + 1,
                        request_id: [3; 16],
                        request_digest: [4; 32],
                        command: vec![5, 6],
                    }],
                    next_lsn: after_lsn + 1,
                    has_more: false,
                    compacted_lsn: 3,
                })),
                RpcRequest::ReadPage { .. } => Ok(RpcResponse::Page(ReadPageResult::Found {
                    page: vec![9; 4096],
                    source_lsn: 5,
                })),
                RpcRequest::RegionView { identity } => {
                    Ok(RpcResponse::RegionView(Box::new(RegionView {
                        identity,
                        leader_id: 1,
                        term: 2,
                        base_lsn: 3,
                        base_manifest_digest: [6; 32],
                        archived_lsn: 4,
                        commit_lsn: 5,
                        writer_epoch: 1,
                        wal_generation: 2,
                        generation_start_lsn: 3,
                        generation_start_page_count: 1,
                        wal_session_command_bytes: 100,
                        generation_command_bytes: 100,
                        frozen_generation: None,
                        page_size: 4096,
                        logical_page_count: 8,
                        commit_digest: [7; 32],
                        catalog: catalog_state(),
                    })))
                }
                RpcRequest::FreezeGeneration {
                    identity,
                    expected_head_lsn,
                    expected_head_commit_digest,
                    new_generation,
                } => Ok(RpcResponse::GenerationFrozen {
                    identity,
                    frozen: FrozenGenerationV1 {
                        wal_generation: new_generation.saturating_sub(1),
                        start_lsn: expected_head_lsn.saturating_sub(1),
                        end_lsn: expected_head_lsn,
                        end_commit_digest: expected_head_commit_digest,
                        writer_epoch: 1,
                        page_size: 4096,
                        logical_page_count: 8,
                        command_bytes: 100,
                    },
                }),
                RpcRequest::RotateWalSession {
                    identity,
                    expected_head_lsn,
                    ..
                } => Ok(RpcResponse::WalSessionRotated {
                    identity,
                    session_start_lsn: expected_head_lsn,
                }),
                RpcRequest::DecideCheckpoint {
                    identity,
                    decision_id,
                    ..
                } => Ok(RpcResponse::CheckpointDecided {
                    identity,
                    decision_id,
                }),
                RpcRequest::ConfirmPublished {
                    identity,
                    decision_id,
                } => Ok(RpcResponse::CheckpointConfirmed {
                    identity,
                    decision_id,
                }),
                RpcRequest::Metrics { identity } => Ok(RpcResponse::Metrics(KeeperMetrics {
                    identity,
                    node_id: 1,
                    current_leader: Some(1),
                    term: 2,
                    last_log_index: Some(8),
                    committed_index: Some(8),
                    applied_index: Some(8),
                    meta_applied_index: Some(2),
                    client_writes: 5,
                    rpc_requests: 9,
                    fetch_rpc_requests: 1,
                    page_read_requests: 1,
                    compacted_lsn: 3,
                    retained_records: 2,
                    retained_bytes: 200,
                    oldest_retained_lsn: Some(4),
                    embedded_transport: false,
                })),
                RpcRequest::InitializeBase {
                    identity,
                    decision_id,
                    manifest_digest,
                    ..
                } => Ok(RpcResponse::BaseInitialized {
                    identity,
                    decision_id,
                    manifest_digest,
                }),
                RpcRequest::ReadPages { page_nos, .. } => Ok(RpcResponse::Pages(
                    page_nos
                        .into_iter()
                        .map(|page_no| ReadPageEntry {
                            page_no,
                            result: ReadPageResult::Found {
                                page: vec![page_no as u8; 4096],
                                source_lsn: 5,
                            },
                        })
                        .collect(),
                )),
            }
        }
    }

    fn request() -> AppendCommitRequest {
        let mut record = crate::protocol::tests::record(0, 1, 1);
        record.identity.storage_shard_id = 17;
        record.identity.placement_epoch = 1;
        record.assign_request_identity().unwrap();
        let command = RaftCommandV1::CommitWal(Box::new(record.clone()))
            .encode()
            .unwrap();
        AppendCommitRequest::new(
            17,
            1,
            record.writer_epoch,
            record.previous_lsn,
            record.commit_lsn,
            record.request_id,
            record.request_digest,
            command,
        )
        .unwrap()
    }

    fn rpc_identity() -> WalIdentityV1 {
        let mut identity = crate::protocol::tests::record(0, 1, 1).identity;
        identity.storage_shard_id = 17;
        identity.placement_epoch = 1;
        identity
    }

    fn server() -> RpcServer {
        let map = ClusterMap {
            format_version: 1,
            cluster_id: "loopback-test".to_string(),
            meta_revision: 1,
            keepers: vec![KeeperNode {
                node_id: 1,
                endpoint: "tcp://127.0.0.1:1".to_string(),
            }],
            regions: vec![RegionRoute {
                region_id: 17,
                members: vec![1],
                leader_hint: Some(1),
                route_epoch: 1,
            }],
        };
        RpcServer::start(Arc::new(LoopbackHandler { cluster_map: map })).unwrap()
    }

    #[test]
    fn keeper_transport_round_trips_over_tcp() {
        let server = server();
        let transport = TcpKeeperTransport::default();
        let map = transport
            .get_cluster_map(server.endpoint(), "loopback-test")
            .unwrap();
        assert_eq!(map.cluster_id, "loopback-test");

        let request = request();
        let receipt = transport
            .append_commit(server.endpoint(), &request)
            .unwrap();
        assert_eq!(receipt.commit_lsn, request.commit_lsn);
        assert!(matches!(
            transport
                .get_commit_status(server.endpoint(), &request)
                .unwrap(),
            CommitStatus::Committed(status) if status.request_id == request.request_id
        ));
    }

    #[test]
    fn admin_calls_round_trip_over_tcp() {
        let server = server();
        let client = RpcClient::default();
        let identity = rpc_identity();
        assert_eq!(
            client
                .initialize_base(
                    server.endpoint(),
                    &identity,
                    InitializeBaseParams {
                        decision_id: [7; 32],
                        catalog_commit_bytes: vec![1],
                        manifest_digest: [8; 32],
                        page_size: 4096,
                        logical_page_count: 1,
                    },
                )
                .unwrap(),
            [8; 32]
        );
        let records = client
            .fetch_region_records_page(server.endpoint(), &identity, 5)
            .unwrap()
            .records;
        assert_eq!(records[0].commit_lsn, 6);
        let pages = client
            .read_pages(server.endpoint(), &identity, vec![1, 2], 3, 5)
            .unwrap();
        assert_eq!(
            pages.iter().map(|page| page.page_no).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            client
                .region_view(server.endpoint(), &identity)
                .unwrap()
                .commit_lsn,
            5
        );
        let frozen = client
            .freeze_generation(server.endpoint(), &identity, 5, [7; 32], 3)
            .unwrap();
        assert_eq!(frozen.wal_generation, 2);
        assert_eq!((frozen.start_lsn, frozen.end_lsn), (4, 5));
        assert_eq!(
            client
                .rotate_wal_session(server.endpoint(), &identity, 5, [7; 32])
                .unwrap(),
            5
        );
        assert_eq!(
            client
                .decide_checkpoint(
                    server.endpoint(),
                    &identity,
                    [6; 32],
                    vec![2],
                    2,
                    5,
                    [9; 32],
                    [8; 32],
                )
                .unwrap(),
            [6; 32]
        );
        assert_eq!(
            client
                .confirm_published(server.endpoint(), &identity, [6; 32])
                .unwrap(),
            [6; 32]
        );
        assert_eq!(
            client
                .metrics(server.endpoint(), &identity)
                .unwrap()
                .node_id,
            1
        );
    }

    #[test]
    fn oversized_frame_is_rejected_without_allocation() {
        let server = server();
        let address = server.endpoint().strip_prefix("tcp://").unwrap();
        let mut stream = TcpStream::connect(address).unwrap();
        stream
            .write_all(&((MAX_RPC_FRAME_BYTES as u32) + 1).to_be_bytes())
            .unwrap();
        let response = read_frame(&mut stream).unwrap();
        let envelope: ResponseEnvelope = decode(&response).unwrap();
        assert!(matches!(envelope.response, Err(RpcError::Protocol(_))));
    }

    #[test]
    fn dropping_server_stops_the_listener() {
        let endpoint = {
            let server = server();
            server.endpoint().to_string()
        };
        assert!(connect(&endpoint, Duration::from_millis(100)).is_err());
    }
}
