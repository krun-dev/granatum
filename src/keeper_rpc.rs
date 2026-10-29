use crate::keeper::{
    AppendCommitRequest, ClusterMap, CommitReceipt, CommitStatus, KeeperTransport, NodeId,
    RegionId, RequestDigest, RequestId, RpcError,
};
use bincode::Options;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

pub const MAX_RPC_FRAME_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(5);
const RPC_PROTOCOL_VERSION: u16 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcRequest {
    GetClusterMap {
        cluster_id: String,
    },
    AppendCommit(AppendCommitRequest),
    GetCommitStatus(AppendCommitRequest),
    FetchRegionRecords {
        region_id: RegionId,
        after_lsn: u64,
    },
    RegionView {
        region_id: RegionId,
    },
    ConfirmArchive {
        region_id: RegionId,
        placement_epoch: u64,
        lsn: u64,
        digest: RequestDigest,
    },
    SealGeneration {
        region_id: RegionId,
        placement_epoch: u64,
        new_generation: u64,
        base_lsn: u64,
        base_manifest_digest: RequestDigest,
    },
    Metrics {
        region_id: RegionId,
    },
}

impl RpcRequest {
    fn may_have_mutated_remote_state(&self) -> bool {
        matches!(
            self,
            Self::AppendCommit(_) | Self::ConfirmArchive { .. } | Self::SealGeneration { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedRegionRecord {
    pub region_id: RegionId,
    pub commit_lsn: u64,
    pub request_id: RequestId,
    pub request_digest: RequestDigest,
    pub command: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionView {
    pub region_id: RegionId,
    pub placement_epoch: u64,
    pub leader_id: NodeId,
    pub term: u64,
    pub base_lsn: u64,
    pub base_manifest_digest: RequestDigest,
    pub archived_lsn: u64,
    pub commit_lsn: u64,
    pub writer_epoch: u64,
    pub wal_generation: u64,
    pub commit_digest: RequestDigest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeeperMetrics {
    pub node_id: NodeId,
    pub current_leader: Option<NodeId>,
    pub term: u64,
    pub last_log_index: Option<u64>,
    pub committed_index: Option<u64>,
    pub applied_index: Option<u64>,
    pub meta_applied_index: Option<u64>,
    pub client_writes: u64,
    pub rpc_requests: u64,
    pub embedded_transport: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcResponse {
    ClusterMap(ClusterMap),
    CommitReceipt(CommitReceipt),
    CommitStatus(CommitStatus),
    RegionRecords(Vec<CommittedRegionRecord>),
    RegionView(RegionView),
    ArchiveConfirmed {
        region_id: RegionId,
        archived_lsn: u64,
    },
    GenerationSealed {
        region_id: RegionId,
        generation: u64,
    },
    Metrics(KeeperMetrics),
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

    pub fn fetch_region_records(
        &self,
        endpoint: &str,
        region_id: RegionId,
        after_lsn: u64,
    ) -> Result<Vec<CommittedRegionRecord>, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::FetchRegionRecords {
                region_id,
                after_lsn,
            },
        )? {
            RpcResponse::RegionRecords(records) => Ok(records),
            other => Err(unexpected_response("RegionRecords", &other)),
        }
    }

    pub fn region_view(&self, endpoint: &str, region_id: RegionId) -> Result<RegionView, RpcError> {
        match self.call(endpoint, RpcRequest::RegionView { region_id })? {
            RpcResponse::RegionView(view) => Ok(view),
            other => Err(unexpected_response("RegionView", &other)),
        }
    }

    pub fn confirm_archive(
        &self,
        endpoint: &str,
        region_id: RegionId,
        placement_epoch: u64,
        lsn: u64,
        digest: RequestDigest,
    ) -> Result<u64, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::ConfirmArchive {
                region_id,
                placement_epoch,
                lsn,
                digest,
            },
        )? {
            RpcResponse::ArchiveConfirmed {
                region_id: confirmed_region,
                archived_lsn,
            } if confirmed_region == region_id && archived_lsn == lsn => Ok(archived_lsn),
            other => Err(RpcError::OutcomeUnknown(format!(
                "unexpected ConfirmArchive response: {other:?}"
            ))),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn seal_generation(
        &self,
        endpoint: &str,
        region_id: RegionId,
        placement_epoch: u64,
        new_generation: u64,
        base_lsn: u64,
        base_manifest_digest: RequestDigest,
    ) -> Result<u64, RpcError> {
        match self.call(
            endpoint,
            RpcRequest::SealGeneration {
                region_id,
                placement_epoch,
                new_generation,
                base_lsn,
                base_manifest_digest,
            },
        )? {
            RpcResponse::GenerationSealed {
                region_id: sealed_region,
                generation,
            } if sealed_region == region_id && generation == new_generation => Ok(generation),
            other => Err(RpcError::OutcomeUnknown(format!(
                "unexpected SealGeneration response: {other:?}"
            ))),
        }
    }

    pub fn metrics(&self, endpoint: &str, region_id: RegionId) -> Result<KeeperMetrics, RpcError> {
        match self.call(endpoint, RpcRequest::Metrics { region_id })? {
            RpcResponse::Metrics(metrics) => Ok(metrics),
            other => Err(unexpected_response("Metrics", &other)),
        }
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
        match self
            .client
            .call(endpoint, RpcRequest::AppendCommit(request.clone()))?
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
        match self
            .client
            .call(endpoint, RpcRequest::GetCommitStatus(request.clone()))?
        {
            RpcResponse::CommitStatus(status) => Ok(status),
            other => Err(unexpected_response("CommitStatus", &other)),
        }
    }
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
                RpcRequest::AppendCommit(request) => {
                    Ok(RpcResponse::CommitReceipt(CommitReceipt {
                        region_id: request.region_id,
                        commit_lsn: request.commit_lsn,
                        request_id: request.request_id,
                        request_digest: request.request_digest,
                        leader_id: 1,
                        term: 2,
                    }))
                }
                RpcRequest::GetCommitStatus(request) => Ok(RpcResponse::CommitStatus(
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
                    region_id,
                    after_lsn,
                } => Ok(RpcResponse::RegionRecords(vec![CommittedRegionRecord {
                    region_id,
                    commit_lsn: after_lsn + 1,
                    request_id: [3; 16],
                    request_digest: [4; 32],
                    command: vec![5, 6],
                }])),
                RpcRequest::RegionView { region_id } => Ok(RpcResponse::RegionView(RegionView {
                    region_id,
                    placement_epoch: 1,
                    leader_id: 1,
                    term: 2,
                    base_lsn: 3,
                    base_manifest_digest: [6; 32],
                    archived_lsn: 4,
                    commit_lsn: 5,
                    writer_epoch: 1,
                    wal_generation: 2,
                    commit_digest: [7; 32],
                })),
                RpcRequest::ConfirmArchive { region_id, lsn, .. } => {
                    Ok(RpcResponse::ArchiveConfirmed {
                        region_id,
                        archived_lsn: lsn,
                    })
                }
                RpcRequest::SealGeneration {
                    region_id,
                    new_generation,
                    ..
                } => Ok(RpcResponse::GenerationSealed {
                    region_id,
                    generation: new_generation,
                }),
                RpcRequest::Metrics { .. } => Ok(RpcResponse::Metrics(KeeperMetrics {
                    node_id: 1,
                    current_leader: Some(1),
                    term: 2,
                    last_log_index: Some(8),
                    committed_index: Some(8),
                    applied_index: Some(8),
                    meta_applied_index: Some(2),
                    client_writes: 5,
                    rpc_requests: 9,
                    embedded_transport: false,
                })),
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
                placement_epoch: 1,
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
        let records = client
            .fetch_region_records(server.endpoint(), 17, 5)
            .unwrap();
        assert_eq!(records[0].commit_lsn, 6);
        assert_eq!(
            client
                .region_view(server.endpoint(), 17)
                .unwrap()
                .commit_lsn,
            5
        );
        assert_eq!(
            client
                .confirm_archive(server.endpoint(), 17, 1, 5, [9; 32])
                .unwrap(),
            5
        );
        assert_eq!(client.metrics(server.endpoint(), 17).unwrap().node_id, 1);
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
