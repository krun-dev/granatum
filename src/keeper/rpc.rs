pub mod auth;
mod transport;
use crate::keeper::client::{
    AppendCommitRequest, ClusterMap, CommitReceipt, CommitStatus, KeeperTransport, NodeId,
    RequestDigest, RpcError, MAX_REGION_READ_PAGES,
};
use crate::model::protocol::WalIdentityV1;
use bincode::Options;
use serde::{Deserialize, Serialize};
use std::borrow::Borrow;
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

// One RPC must carry any command accepted by the storage protocol. The extra
// MiB covers the bincode response/request envelope without weakening the
// 64 MiB command limit enforced by protocol::MAX_RECORD_BYTES.
pub const MAX_RPC_FRAME_BYTES: usize = crate::model::protocol::MAX_RECORD_BYTES + 1024 * 1024;
pub(crate) const MAX_RAFT_PEER_BYTES: u64 = (MAX_RPC_FRAME_BYTES - 4096) as u64;
pub(crate) const MAX_RAFT_APPEND_BYTES: u64 = MAX_RAFT_PEER_BYTES - 64 * 1024;
// The default transaction budget is 32 MiB and the configured hard maximum is
// just below the protocol's 64 MiB command limit. The timeout must cover
// transfer plus durable Raft/redb apply; a five-second control-plane timeout
// incorrectly made valid large commits look indeterminate on ordinary disks.
pub const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(30);
// Build features never change normal request/response layouts. Optional
// diagnostics have their own payload and are rejected by non-benchmark nodes.
pub const RPC_MIN_PROTOCOL_VERSION: u16 = 1;
pub const RPC_MAX_PROTOCOL_VERSION: u16 = 1;
const RPC_PROTOCOL_VERSION: u16 = RPC_MAX_PROTOCOL_VERSION;

pub(crate) fn negotiate_version(
    client_min: u16,
    client_max: u16,
    server_min: u16,
    server_max: u16,
) -> Result<u16, RpcError> {
    if client_min <= client_max
        && server_min <= server_max
        && client_min <= server_max
        && server_min <= client_max
    {
        Ok(client_max.min(server_max))
    } else {
        Err(RpcError::Protocol(format!("incompatible RPC protocol version range client=[{client_min},{client_max}] server=[{server_min},{server_max}]")))
    }
}
pub(crate) const MAX_WRITER_RENEWALS: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterRenewal {
    pub identity: WalIdentityV1,
    pub owner: [u8; 32],
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcRequest<C = AppendCommitRequest> {
    RetainView {
        identity: WalIdentityV1,
        token: [u8; 32],
        owner: [u8; 32],
        floor: Option<u64>,
    },
    WriterSession {
        identity: WalIdentityV1,
        owner: [u8; 32],
        release: bool,
        expected_epoch: Option<u64>,
    },
    RaftPeer {
        cluster_id: String,
        target: NodeId,
        group: crate::keeper::node::RaftGroup,
        #[serde(with = "serde_bytes")]
        payload: Vec<u8>,
    },
    RaftAdmin {
        cluster_id: String,
        group: crate::keeper::node::RaftGroup,
        action: crate::keeper::node::RaftAdminAction,
    },
    CheckRequest {
        identity: WalIdentityV1,
        token: crate::model::request::RequestToken,
    },
    CompleteRequest {
        identity: WalIdentityV1,
        token: crate::model::request::RequestToken,
        error: Option<String>,
    },
    ExpireRequests {
        identity: WalIdentityV1,
    },
    GetClusterMap {
        cluster_id: String,
    },
    AppendCommit {
        identity: WalIdentityV1,
        request: C,
    },
    GetCommitStatus {
        identity: WalIdentityV1,
        request: C,
    },
    RegionView {
        identity: WalIdentityV1,
    },
    RotateWalSession {
        identity: WalIdentityV1,
        expected_writer_epoch: u64,
        expected_head_lsn: u64,
        expected_head_commit_digest: RequestDigest,
    },
    Metrics {
        identity: WalIdentityV1,
    },
    InitializeBase {
        identity: WalIdentityV1,
    },
    ReadPages {
        retention_token: [u8; 32],
        identity: WalIdentityV1,
        page_nos: Vec<u32>,
        base_lsn: u64,
        at_lsn: u64,
    },
    Diagnostic {
        cluster_id: String,
        group: crate::keeper::node::RaftGroup,
        operation: String,
    },
    RenewWriterSessions {
        region_id: u64,
        incarnation: u64,
        sessions: Vec<WriterRenewal>,
    },
    Authenticate {
        token: String,
    },
    Hello {
        min_version: u16,
        max_version: u16,
        token: Option<String>,
    },
}

impl<C> RpcRequest<C> {
    fn may_have_mutated_remote_state(&self) -> bool {
        // RenewWriterSessions can be retried: it only extends a matching owner and epoch.
        if let Self::Diagnostic { operation, .. } = self {
            return !matches!(operation.as_str(), "stats" | "journal");
        }
        matches!(
            self,
            Self::WriterSession { .. }
                | Self::RetainView { .. }
                | Self::CompleteRequest { .. }
                | Self::ExpireRequests { .. }
                | Self::AppendCommit { .. }
                | Self::RotateWalSession { .. }
                | Self::InitializeBase { .. }
                | Self::RaftAdmin {
                    action: crate::keeper::node::RaftAdminAction::AddLearner { .. }
                        | crate::keeper::node::RaftAdminAction::ChangeMembership { .. }
                        | crate::keeper::node::RaftAdminAction::Snapshot
                        | crate::keeper::node::RaftAdminAction::RegisterRegion { .. }
                        | crate::keeper::node::RaftAdminAction::RemoveLearner { .. },
                    ..
                }
        )
    }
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
    pub writer_owner: [u8; 32],
    pub wal_generation: u64,
    pub generation_start_lsn: u64,
    pub generation_start_page_count: u32,
    pub wal_session_command_bytes: u64,
    pub page_size: u32,
    pub logical_page_count: u32,
    pub commit_digest: RequestDigest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReadPageResult {
    Found {
        #[serde(with = "serde_bytes")]
        page: Vec<u8>,
        source_lsn: u64,
    },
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
    pub page_read_requests: u64,
    /// Region-wide component sizes, not total allocations or per-database RSS.
    pub metadata_image_bytes: u64,
    pub payload_memory_bytes: u64,
    pub page_index_bytes: u64,
    pub compacted_lsn: u64,
    pub retained_records: u64,
    pub retained_bytes: u64,
    pub oldest_retained_lsn: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcResponse {
    ReadViewRetained {
        token: [u8; 32],
    },
    WriterSession {
        identity: WalIdentityV1,
        owner: [u8; 32],
        epoch: u64,
    },
    RaftPeer(#[serde(with = "serde_bytes")] Vec<u8>),
    RaftStatus(crate::keeper::node::RaftGroupStatus),
    ClientRequest(Option<crate::model::request::RequestReceipt>),
    ClusterMap(ClusterMap),
    CommitReceipt(CommitReceipt),
    CommitStatus(CommitStatus),
    // Box keeps the response envelope small. Serde serializes Box<T>
    // transparently, so this does not change the on-wire representation.
    RegionView(Box<RegionView>),
    WalSessionRotated {
        identity: WalIdentityV1,
        session_start_lsn: u64,
    },
    Metrics(KeeperMetrics),
    BaseInitialized {
        identity: WalIdentityV1,
        manifest_digest: RequestDigest,
    },
    Pages(Vec<ReadPageEntry>),
    Diagnostic(String),
    WriterSessionsRenewed(Vec<Result<(), RpcError>>),
    Authenticated,
    Hello {
        version: u16,
        min_version: u16,
        max_version: u16,
    },
}

#[derive(Debug, Serialize, Deserialize)]
struct RequestEnvelope<R = RpcRequest> {
    version: u16,
    request: R,
}

#[derive(Debug, Serialize, Deserialize)]
struct ResponseEnvelope {
    version: u16,
    response: Result<RpcResponse, RpcError>,
}

pub trait RpcHandler: Send + Sync + fmt::Debug + 'static {
    fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError>;
    fn handle_async(
        self: Arc<Self>,
        request: RpcRequest,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<RpcResponse, RpcError>> + Send>>
    {
        Box::pin(async move {
            tokio::task::spawn_blocking(move || self.handle(request))
                .await
                .map_err(|e| RpcError::Unavailable(format!("RPC handler panicked: {e}")))?
        })
    }
}

#[derive(Clone)]
pub struct RpcClient {
    timeout: Duration,
    pool: Arc<transport::ConnectionPool>,
    router: Option<Arc<crate::keeper::client::KeeperClient>>,
    auth_token: Option<String>,
    min_version: u16,
    max_version: u16,
}

impl fmt::Debug for RpcClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcClient")
            .field("timeout", &self.timeout)
            .field("authenticated", &self.auth_token.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for RpcClient {
    fn default() -> Self {
        Self::new(DEFAULT_RPC_TIMEOUT)
    }
}

impl RpcClient {
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            min_version: RPC_MIN_PROTOCOL_VERSION,
            max_version: RPC_PROTOCOL_VERSION,
            pool: Arc::default(),
            router: None,
            auth_token: auth::RpcAuthClient::from_env()
                .expect("invalid Keeper RPC auth configuration"),
        }
    }

    #[cfg(test)]
    fn with_version_range(mut self, min_version: u16, max_version: u16) -> Self {
        self.min_version = min_version;
        self.max_version = max_version;
        self.pool = Arc::default();
        self
    }

    pub fn with_auth_token(mut self, token: String) -> Self {
        self.auth_token = Some(token);
        self.pool = Arc::default();
        self
    }

    pub(crate) fn with_timeout(&self, timeout: Duration) -> Self {
        Self {
            timeout,
            pool: self.pool.clone(),
            router: self.router.clone(),
            auth_token: self.auth_token.clone(),
            min_version: self.min_version,
            max_version: self.max_version,
        }
    }
    pub(crate) fn routed(&self, router: Arc<crate::keeper::client::KeeperClient>) -> Self {
        Self {
            timeout: self.timeout,
            pool: self.pool.clone(),
            router: Some(router),
            auth_token: self.auth_token.clone(),
            min_version: self.min_version,
            max_version: self.max_version,
        }
    }

    pub fn call(&self, endpoint: &str, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        self.call_ref(endpoint, &request)
    }

    // References serialize identically to owned requests. Keep the caller's WAL
    // allocation alive across routing/retries without cloning the payload.
    fn call_ref<C: Serialize + Borrow<AppendCommitRequest>>(
        &self,
        endpoint: &str,
        request: &RpcRequest<C>,
    ) -> Result<RpcResponse, RpcError> {
        if let Some(router) = &self.router {
            let region = match &request {
                RpcRequest::Hello { .. }
                | RpcRequest::Authenticate { .. }
                | RpcRequest::RaftPeer { .. }
                | RpcRequest::RaftAdmin { .. }
                | RpcRequest::Diagnostic { .. }
                | RpcRequest::GetClusterMap { .. } => None,
                RpcRequest::AppendCommit { request, .. }
                | RpcRequest::GetCommitStatus { request, .. } => Some(request.borrow().region_id),
                RpcRequest::RenewWriterSessions { region_id, .. } => Some(*region_id),
                RpcRequest::CheckRequest { identity, .. }
                | RpcRequest::CompleteRequest { identity, .. }
                | RpcRequest::ExpireRequests { identity }
                | RpcRequest::ReadPages { identity, .. }
                | RpcRequest::RetainView { identity, .. }
                | RpcRequest::WriterSession { identity, .. }
                | RpcRequest::RegionView { identity }
                | RpcRequest::RotateWalSession { identity, .. }
                | RpcRequest::Metrics { identity }
                | RpcRequest::InitializeBase { identity, .. } => Some(identity.storage_shard_id),
            };
            if let Some(region) = region {
                let plain = Self {
                    timeout: self.timeout,
                    pool: self.pool.clone(),
                    router: None,
                    auth_token: self.auth_token.clone(),
                    min_version: self.min_version,
                    max_version: self.max_version,
                };
                let renewal = matches!(request, RpcRequest::RenewWriterSessions { .. });
                let refresh = || {
                    if renewal {
                        router.refresh_cluster_map_with(|target, cluster_id| {
                            match plain.call(
                                target,
                                RpcRequest::GetClusterMap {
                                    cluster_id: cluster_id.to_owned(),
                                },
                            )? {
                                RpcResponse::ClusterMap(map) => Ok(map),
                                _ => Err(RpcError::Protocol("invalid ClusterMap response".into())),
                            }
                        })
                    } else {
                        router.refresh_cluster_map()
                    }
                };
                let mut last = RpcError::Unavailable("no reachable Region leader".into());
                if router.cached_meta_revision().is_none() {
                    refresh().map_err(|e| RpcError::Unavailable(e.to_string()))?;
                }
                for _ in 0..if renewal { 1 } else { 3 } {
                    let (route, endpoints) = match router.route_endpoints(region) {
                        Ok(route) => route,
                        Err(error) => {
                            last = RpcError::Unavailable(error.to_string());
                            let _ = refresh();
                            continue;
                        }
                    };
                    for (_, target) in endpoints {
                        match plain.call_ref(&target, request) {
                            Ok(response) => return Ok(response),
                            Err(RpcError::NotLeader { leader_hint, .. }) => {
                                if let Some(id) =
                                    leader_hint.filter(|id| route.members.contains(id))
                                {
                                    router.set_leader_hint(region, id);
                                }
                            }
                            Err(error @ RpcError::Unavailable(_)) => last = error,
                            // Never replay an indeterminate application mutation.
                            Err(error) => return Err(error),
                        }
                    }
                    let _ = refresh();
                }
                return Err(last);
            }
        }
        let _timing = crate::support::timing::Timer::start(crate::support::timing::Phase::Rpc);
        let mutation = request.may_have_mutated_remote_state();
        let (stream, version, response) = transport::exchange(self, endpoint, request, mutation)?;
        let envelope: ResponseEnvelope = decode(&response).map_err(|error| {
            if mutation {
                RpcError::OutcomeUnknown(format!("decode response from {endpoint}: {error}"))
            } else {
                RpcError::Protocol(format!("decode response from {endpoint}: {error}"))
            }
        })?;
        if envelope.version != version {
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
        self.pool
            .put_with_timeout(endpoint, stream, self.timeout, version);
        envelope.response
    }

    pub fn read_pages(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        page_nos: Vec<u32>,
        base_lsn: u64,
        at_lsn: u64,
        retention_token: [u8; 32],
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
                retention_token,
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
                        ReadPageResult::Found { source_lsn, .. } => *source_lsn <= at_lsn,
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

    pub fn rotate_wal_session(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        expected_writer_epoch: u64,
        expected_head_lsn: u64,
        expected_head_commit_digest: RequestDigest,
    ) -> Result<u64, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::RotateWalSession {
                identity: identity.clone(),
                expected_writer_epoch,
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
    ) -> Result<RequestDigest, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::InitializeBase {
                identity: identity.clone(),
            },
        )? {
            RpcResponse::BaseInitialized {
                identity: initialized,
                manifest_digest,
            } if initialized == *identity
                && manifest_digest == crate::model::sqlite_image::empty_base_digest(identity) =>
            {
                Ok(manifest_digest)
            }
            other => Err(RpcError::OutcomeUnknown(format!(
                "unexpected InitializeBase response: {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct TcpKeeperTransport {
    client: RpcClient,
}

impl TcpKeeperTransport {
    pub(crate) fn for_remote_compute() -> Self {
        // The manager shares this bounded cache across all databases and Keeper
        // endpoints. Bursty writes should reuse sockets released by other writers.
        const MAX_IDLE: usize = 128;
        Self {
            client: RpcClient {
                pool: Arc::new(transport::ConnectionPool::new(MAX_IDLE)),
                ..RpcClient::default()
            },
        }
    }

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
        match self
            .client
            .call_ref(endpoint, &RpcRequest::AppendCommit { identity, request })?
        {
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
        match self
            .client
            .call_ref(endpoint, &RpcRequest::GetCommitStatus { identity, request })?
        {
            RpcResponse::CommitStatus(status) => Ok(status),
            other => Err(unexpected_response("CommitStatus", &other)),
        }
    }
}

pub(crate) fn request_identity(request: &AppendCommitRequest) -> Result<WalIdentityV1, RpcError> {
    // Routing only needs the bounded prefix. Keeper validates the entire WAL
    // and all envelope bindings at its trust boundary, including direct calls.
    let identity = crate::model::protocol::WalTxnRecordV1::encoded_identity(&request.command)
        .map_err(RpcError::Protocol)?;
    if identity.storage_shard_id != request.region_id
        || identity.placement_epoch != request.placement_epoch
    {
        return Err(RpcError::Protocol(
            "commit routing identity mismatch".into(),
        ));
    }
    Ok(identity)
}

pub use transport::{RpcServer, RpcStats};

fn encode_response_framed(
    version: u16,
    response: Result<RpcResponse, RpcError>,
) -> io::Result<Vec<u8>> {
    let envelope = ResponseEnvelope { version, response };
    match encode_framed(&envelope) {
        Ok(framed) => Ok(framed),
        Err(error) => {
            let fallback = ResponseEnvelope {
                version,
                response: Err(RpcError::Protocol(format!(
                    "encode Keeper RPC response: {error}"
                ))),
            };
            encode_framed(&fallback).map_err(io::Error::other)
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
            Ok(stream) => {
                stream
                    .set_nodelay(true)
                    .and_then(|_| stream.set_read_timeout(Some(timeout)))
                    .and_then(|_| stream.set_write_timeout(Some(timeout)))
                    .map_err(|e| RpcError::Unavailable(format!("configure {endpoint}: {e}")))?;
                return Ok(stream);
            }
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

fn encode_framed<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    let options = bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(MAX_RPC_FRAME_BYTES as u64);
    let len = options
        .serialized_size(value)
        .map_err(|error| error.to_string())?;
    if len as usize > MAX_RPC_FRAME_BYTES {
        return Err("Keeper RPC frame exceeds 64 MiB".into());
    }
    let length = u32::try_from(len).map_err(|_| "RPC frame is too large".to_string())?;
    let mut buf = Vec::with_capacity(4 + len as usize);
    buf.extend_from_slice(&length.to_be_bytes());
    options
        .serialize_into(&mut buf, value)
        .map_err(|error| error.to_string())?;
    Ok(buf)
}

#[cfg(test)]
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
mod tests;
