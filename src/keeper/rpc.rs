mod transport;
use crate::keeper::client::{
    AppendCommitRequest, ClusterMap, CommitReceipt, CommitStatus, KeeperTransport, NodeId,
    RequestDigest, RequestId, RpcError, MAX_REGION_READ_PAGES,
};
use crate::keeper::state::CatalogStateV1;
use crate::model::protocol::{FrozenGenerationV1, WalIdentityV1};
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
pub const MAX_REGION_FETCH_RECORDS: u32 = 1024;
pub const MAX_REGION_FETCH_BYTES: u32 = crate::model::protocol::MAX_RECORD_BYTES as u32;
pub const DEFAULT_REGION_FETCH_RECORDS: u32 = 256;
pub const DEFAULT_REGION_FETCH_BYTES: u32 = MAX_REGION_FETCH_BYTES;
// The default transaction budget is 32 MiB and the configured hard maximum is
// just below the protocol's 64 MiB command limit. The timeout must cover
// transfer plus durable Raft/redb apply; a five-second control-plane timeout
// incorrectly made valid large commits look indeterminate on ordinary disks.
pub const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(30);
// Benchmark diagnostics add an optional status payload; all benchmark peers use
// the same binary and a separate wire version. Archive admission adds a typed
// backpressure response; reject old peers before they can misdecode it.
const RPC_PROTOCOL_VERSION: u16 = if cfg!(feature = "benchmarks") { 26 } else { 25 };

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
        expected_writer_epoch: u64,
        expected_head_lsn: u64,
        expected_head_commit_digest: RequestDigest,
        new_generation: u64,
    },
    RotateWalSession {
        identity: WalIdentityV1,
        expected_writer_epoch: u64,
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
        retention_token: [u8; 32],
        identity: WalIdentityV1,
        page_nos: Vec<u32>,
        base_lsn: u64,
        at_lsn: u64,
    },
}

impl<C> RpcRequest<C> {
    fn may_have_mutated_remote_state(&self) -> bool {
        #[cfg(feature = "benchmarks")]
        if let Self::RaftAdmin {
            action: crate::keeper::node::RaftAdminAction::Benchmark { operation },
            ..
        } = self
        {
            return !matches!(operation.as_str(), "stats" | "journal");
        }
        matches!(
            self,
            Self::WriterSession { .. }
                | Self::RetainView { .. }
                | Self::CompleteRequest { .. }
                | Self::ExpireRequests { .. }
                | Self::AppendCommit { .. }
                | Self::FreezeGeneration { .. }
                | Self::RotateWalSession { .. }
                | Self::DecideCheckpoint { .. }
                | Self::ConfirmPublished { .. }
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
pub struct CommittedRegionRecord {
    pub identity: WalIdentityV1,
    pub commit_lsn: u64,
    pub request_id: RequestId,
    pub request_digest: RequestDigest,
    #[serde(with = "serde_bytes")]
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
    pub writer_owner: [u8; 32],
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
    pub fetch_rpc_requests: u64,
    pub page_read_requests: u64,
    /// Region-wide component sizes, not total allocations or per-database RSS.
    pub metadata_image_bytes: u64,
    pub payload_memory_bytes: u64,
    pub page_index_bytes: u64,
    pub compacted_lsn: u64,
    pub retained_records: u64,
    pub retained_bytes: u64,
    pub oldest_retained_lsn: Option<u64>,
    pub embedded_transport: bool,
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
}

#[derive(Debug, Clone)]
pub struct RpcClient {
    timeout: Duration,
    pool: Arc<transport::ConnectionPool>,
    router: Option<Arc<crate::keeper::client::KeeperClient>>,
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
        Self {
            timeout,
            pool: Arc::default(),
            router: None,
        }
    }

    pub(crate) fn with_timeout(&self, timeout: Duration) -> Self {
        Self {
            timeout,
            pool: self.pool.clone(),
            router: self.router.clone(),
        }
    }
    pub(crate) fn routed(&self, router: Arc<crate::keeper::client::KeeperClient>) -> Self {
        Self {
            timeout: self.timeout,
            pool: self.pool.clone(),
            router: Some(router),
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
                RpcRequest::RaftPeer { .. }
                | RpcRequest::RaftAdmin { .. }
                | RpcRequest::GetClusterMap { .. } => None,
                RpcRequest::AppendCommit { request, .. }
                | RpcRequest::GetCommitStatus { request, .. } => Some(request.borrow().region_id),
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
                | RpcRequest::Metrics { identity }
                | RpcRequest::InitializeBase { identity, .. } => Some(identity.storage_shard_id),
            };
            if let Some(region) = region {
                let plain = Self {
                    timeout: self.timeout,
                    pool: self.pool.clone(),
                    router: None,
                };
                let mut last = RpcError::Unavailable("no reachable Region leader".into());
                if router.cached_meta_revision().is_none() {
                    router
                        .refresh_cluster_map()
                        .map_err(|e| RpcError::Unavailable(e.to_string()))?;
                }
                for _ in 0..3 {
                    let (route, endpoints) = match router.route_endpoints(region) {
                        Ok(route) => route,
                        Err(error) => {
                            last = RpcError::Unavailable(error.to_string());
                            let _ = router.refresh_cluster_map();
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
                    let _ = router.refresh_cluster_map();
                }
                return Err(last);
            }
        }
        let _timing = crate::support::timing::Timer::start(crate::support::timing::Phase::Rpc);
        let mutation = request.may_have_mutated_remote_state();
        let payload = encode(&RequestEnvelope {
            version: RPC_PROTOCOL_VERSION,
            request,
        })
        .map_err(RpcError::Protocol)?;
        let (stream, response) = transport::exchange(self, endpoint, &payload, mutation)?;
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
        self.pool.put(endpoint, stream);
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
                if source_lsn <= at_lsn =>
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

    pub fn freeze_generation(
        &self,
        endpoint: &str,
        identity: &WalIdentityV1,
        expected_writer_epoch: u64,
        expected_head_lsn: u64,
        expected_head_commit_digest: RequestDigest,
        new_generation: u64,
    ) -> Result<FrozenGenerationV1, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::FreezeGeneration {
                identity: identity.clone(),
                expected_writer_epoch,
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
mod tests;
