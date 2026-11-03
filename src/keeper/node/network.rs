//! Typed OpenRaft messages over the bounded Keeper TCP transport.
#[cfg(test)]
mod tests;
use super::*;
use bincode::Options;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
pub(super) const MAX_PEER_BYTES: u64 = (crate::keeper::rpc::MAX_RPC_FRAME_BYTES - 4096) as u64;
pub(super) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(MAX_PEER_BYTES)
        .serialize(value)
        .map_err(|e| e.to_string())
}
pub(super) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(MAX_PEER_BYTES)
        .reject_trailing_bytes()
        .deserialize(bytes)
        .map_err(|e| e.to_string())
}
#[derive(Debug, Serialize, Deserialize)]
pub(super) enum PeerRequest {
    Append(AppendEntriesRequest<RaftTypeConfig>),
    Vote(VoteRequest<NodeId>),
    Snapshot(InstallSnapshotRequest<RaftTypeConfig>),
}
#[derive(Debug, Clone)]
pub(super) struct PeerNetworkFactory {
    cluster_id: String,
    group: RaftGroup,
    rpc: crate::keeper::rpc::RpcClient,
    bulk_slots: Arc<Mutex<BTreeMap<NodeId, Arc<tokio::sync::Semaphore>>>>,
}
impl PeerNetworkFactory {
    pub fn new(cluster_id: &str, group: RaftGroup, rpc: crate::keeper::rpc::RpcClient) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            group,
            rpc,
            bulk_slots: Arc::default(),
        }
    }
}
#[derive(Debug, Clone)]
pub(super) struct PeerNetwork {
    factory: PeerNetworkFactory,
    target: NodeId,
    node: BasicNode,
    bulk: Arc<tokio::sync::Semaphore>,
}
impl RaftNetworkFactory<RaftTypeConfig> for PeerNetworkFactory {
    type Network = PeerNetwork;
    async fn new_client(&mut self, target: NodeId, node: &BasicNode) -> Self::Network {
        let bulk = self
            .bulk_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(target)
            .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(1)))
            .clone();
        PeerNetwork {
            factory: self.clone(),
            target,
            node: node.clone(),
            bulk,
        }
    }
}
impl PeerNetwork {
    #[allow(clippy::result_large_err)] // OpenRaft's network trait fixes this error type.
    async fn send<R, E>(
        &self,
        message: PeerRequest,
        option: RPCOption,
        bulk: bool,
    ) -> Result<R, RaftRpcError<NodeId, BasicNode, RaftError<NodeId, E>>>
    where
        R: DeserializeOwned,
        E: std::error::Error + DeserializeOwned,
    {
        // A timed-out OpenRaft future cannot cancel blocking socket I/O. Keep
        // at most one large transfer per group/peer alive, including detached I/O.
        // Small votes/heartbeats bypass this slot so bulk transfer cannot starve elections.
        let permit = if bulk {
            Some(
                self.bulk
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|e| self.unreachable(e.to_string()))?,
            )
        } else {
            None
        };
        let timeout = if bulk {
            crate::keeper::rpc::DEFAULT_RPC_TIMEOUT.max(option.soft_ttl())
        } else {
            option.soft_ttl()
        };
        let rpc = self
            .factory
            .rpc
            .with_timeout(timeout.max(Duration::from_millis(1)));
        let endpoint = self.node.addr.clone();
        let cluster_id = self.factory.cluster_id.clone();
        let target = self.target;
        let group = self.factory.group;
        let count = match &message {
            PeerRequest::Append(rpc) => rpc.entries.len(),
            _ => 0,
        };
        let encoded = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let payload = encode(&message)?;
            Ok::<_, String>(rpc.call(
                &endpoint,
                RpcRequest::RaftPeer {
                    cluster_id,
                    target,
                    group,
                    payload,
                },
            ))
        })
        .await
        .map_err(|e| self.unreachable(e.to_string()))?;
        let response = match encoded {
            Ok(response) => response.map_err(|e| self.unreachable(e.to_string()))?,
            Err(_) if count > 1 => {
                return Err(
                    openraft::error::PayloadTooLarge::new_entries_hint((count / 2) as u64).into(),
                )
            }
            Err(error) => return Err(self.unreachable(error)),
        };
        let RpcResponse::RaftPeer(bytes) = response else {
            return Err(self.unreachable("unexpected peer response"));
        };
        let result: Result<R, RaftError<NodeId, E>> =
            decode(&bytes).map_err(|e| self.unreachable(e))?;
        result.map_err(|source| {
            openraft::error::RemoteError::new_with_node(self.target, self.node.clone(), source)
                .into()
        })
    }
    fn unreachable<E: std::error::Error>(
        &self,
        message: impl Into<String>,
    ) -> RaftRpcError<NodeId, BasicNode, RaftError<NodeId, E>> {
        Unreachable::new(&io::Error::new(io::ErrorKind::NotConnected, message.into())).into()
    }
}
impl RaftNetwork<RaftTypeConfig> for PeerNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<RaftTypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RaftRpcError<NodeId, BasicNode, RaftError<NodeId>>>
    {
        let payload_bytes = rpc
            .entries
            .iter()
            .map(|e| match &e.payload {
                openraft::EntryPayload::Normal(bytes) => bytes.len(),
                _ => 0,
            })
            .sum::<usize>();
        // Size the raw app bytes before serialization: an oversized catch-up
        // batch must return its split hint within the heartbeat deadline.
        if rpc.entries.len() > 1 && payload_bytes > MAX_PEER_BYTES as usize - 64 * 1024 {
            return Err(openraft::error::PayloadTooLarge::new_entries_hint(
                (rpc.entries.len() / 2) as u64,
            )
            .into());
        }
        let bulk = payload_bytes >= 256 * 1024;
        if bulk {
            // A previous bulk transfer may have outlived OpenRaft's heartbeat
            // deadline. Ask the follower to freshly confirm the exact last log ID
            // under this vote before retransmitting its bytes. Never cache ACKs.
            let probe = AppendEntriesRequest {
                vote: rpc.vote,
                prev_log_id: rpc.entries.last().map(|e| e.log_id),
                leader_commit: rpc.leader_commit,
                entries: vec![],
            };
            let response: AppendEntriesResponse<NodeId> = self
                .send(PeerRequest::Append(probe), option.clone(), false)
                .await?;
            match response {
                AppendEntriesResponse::Conflict => {}
                AppendEntriesResponse::Success | AppendEntriesResponse::HigherVote(_) => {
                    return Ok(response)
                }
                AppendEntriesResponse::PartialSuccess(_) => {
                    return Err(self.unreachable("unexpected partial heartbeat response"))
                }
            }
        }
        self.send(PeerRequest::Append(rpc), option, bulk).await
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RaftRpcError<NodeId, BasicNode, RaftError<NodeId>>> {
        self.send(PeerRequest::Vote(rpc), option, false).await
    }
    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<RaftTypeConfig>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RaftRpcError<NodeId, BasicNode, RaftError<NodeId, openraft::error::InstallSnapshotError>>,
    > {
        self.send(PeerRequest::Snapshot(rpc), option, true).await
    }
}
