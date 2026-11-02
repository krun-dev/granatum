//! Raft peer transport for the current one-member deployment.
use super::*;
/// The peer transport is deliberately present even for the one-member deployment. OpenRaft
/// never calls it while the membership contains only node 1. Returning `Unreachable` instead of
/// pretending that a peer acknowledged a message keeps an accidental multi-member configuration
/// from violating quorum durability.
#[derive(Debug, Clone, Default)]
pub(super) struct SingleNodeNetworkFactory;

#[derive(Debug, Clone)]
pub(super) struct SingleNodeNetwork {
    target: NodeId,
}

impl RaftNetworkFactory<RaftTypeConfig> for SingleNodeNetworkFactory {
    type Network = SingleNodeNetwork;

    async fn new_client(&mut self, target: NodeId, _node: &BasicNode) -> Self::Network {
        SingleNodeNetwork { target }
    }
}

impl SingleNodeNetwork {
    fn unreachable<E>(&self) -> RaftRpcError<NodeId, BasicNode, RaftError<NodeId, E>>
    where
        E: std::error::Error,
    {
        let error = io::Error::new(
            io::ErrorKind::NotConnected,
            format!(
                "single-node Keeper has no peer transport for node {}",
                self.target
            ),
        );
        Unreachable::new(&error).into()
    }
}

impl RaftNetwork<RaftTypeConfig> for SingleNodeNetwork {
    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<RaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RaftRpcError<NodeId, BasicNode, RaftError<NodeId>>>
    {
        Err(self.unreachable())
    }

    async fn install_snapshot(
        &mut self,
        _rpc: InstallSnapshotRequest<RaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RaftRpcError<NodeId, BasicNode, RaftError<NodeId, openraft::error::InstallSnapshotError>>,
    > {
        Err(self.unreachable())
    }

    async fn vote(
        &mut self,
        _rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RaftRpcError<NodeId, BasicNode, RaftError<NodeId>>> {
        Err(self.unreachable())
    }
}
