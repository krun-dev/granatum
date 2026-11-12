//! Peer dispatch and quorum-backed membership administration.
use super::super::service::map_write_error;
use super::*;
impl KeeperService {
    pub(in crate::keeper::node) fn raft_group(
        &self,
        group: RaftGroup,
    ) -> Result<AppRaft, RpcError> {
        match group {
            RaftGroup::Meta => Ok(self.meta_raft.clone()),
            RaftGroup::Region {
                region_id,
                incarnation,
            } => self
                .regions
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&region_id)
                .filter(|r| r.incarnation == incarnation)
                .map(|r| r.region_raft.clone())
                .ok_or_else(|| {
                    RpcError::Unavailable("Raft Region is not hosted at this incarnation".into())
                }),
        }
    }
    pub(in crate::keeper::node) async fn peer(
        &self,
        cluster: String,
        target: NodeId,
        group: RaftGroup,
        payload: Vec<u8>,
    ) -> Result<RpcResponse, RpcError> {
        if cluster != self.cluster_id || target != self.node_id {
            return Err(RpcError::Protocol(
                "Raft cluster or target node mismatch".into(),
            ));
        }
        let raft = self.raft_group(group)?;
        let bytes = match network::decode(&payload).map_err(RpcError::Protocol)? {
            network::PeerRequest::Append(rpc) => {
                let index = rpc.entries.last().map(|entry| entry.log_id.index);
                let result = raft
                    .append_entries(rpc)
                    .await
                    .map(AppendEntriesResponse::from);
                network::delay_ack(group, target, index).await;
                network::encode(&result)
            }
            network::PeerRequest::Vote(rpc) => network::encode(&raft.vote(rpc).await),
            network::PeerRequest::Snapshot(rpc) => {
                network::encode(&raft.install_snapshot(rpc).await)
            }
        }
        .map_err(RpcError::Protocol)?;
        Ok(RpcResponse::RaftPeer(bytes))
    }
    pub(in crate::keeper::node) async fn admin(
        &self,
        cluster: String,
        group: RaftGroup,
        action: RaftAdminAction,
    ) -> Result<RpcResponse, RpcError> {
        if cluster != self.cluster_id {
            return Err(RpcError::Protocol("Raft cluster mismatch".into()));
        }
        let raft = self.raft_group(group)?;
        match action {
            RaftAdminAction::Status => {}
            RaftAdminAction::ReadStatus => {
                tokio::time::timeout(
                    Duration::from_secs(3),
                    raft.ensure_linearizable(ReadPolicy::ReadIndex),
                )
                .await
                .map_err(|_| RpcError::Unavailable("Raft quorum read deadline exceeded".into()))?
                .map_err(super::super::service::map_read_error)?;
            }
            _ if !self.distributed => {
                return Err(RpcError::Rejected(
                    "membership management requires explicit node configuration".into(),
                ));
            }
            RaftAdminAction::RegisterRegion { identity } => {
                if group != RaftGroup::Meta {
                    return Err(RpcError::Rejected(
                        "Region registration belongs to the Meta group".into(),
                    ));
                }
                tokio::time::timeout(
                    Duration::from_secs(3),
                    raft.ensure_linearizable(ReadPolicy::ReadIndex),
                )
                .await
                .map_err(|_| RpcError::Unavailable("Meta quorum read deadline exceeded".into()))?
                .map_err(super::super::service::map_read_error)?;
                self.register_cluster_region(identity)
                    .await
                    .map_err(RpcError::OutcomeUnknown)?;
            }
            RaftAdminAction::Snapshot => raft
                .trigger()
                .snapshot()
                .await
                .map_err(|e| RpcError::Unavailable(e.to_string()))?,
            RaftAdminAction::AddLearner { node_id, endpoint } => {
                if node_id == 0 {
                    return Err(RpcError::Rejected("node id must be positive".into()));
                }
                validate_endpoint(&endpoint).map_err(RpcError::Rejected)?;
                let map = self
                    .meta_state
                    .cluster_map()
                    .await
                    .map_err(RpcError::Protocol)?;
                if map.as_ref().is_some_and(|m| {
                    m.keepers.iter().any(|n| {
                        (n.node_id == node_id && n.endpoint != endpoint)
                            || (n.node_id != node_id && n.endpoint == endpoint)
                    })
                }) {
                    return Err(RpcError::Rejected(
                        "node id and endpoint conflict with cluster discovery".into(),
                    ));
                }
                if matches!(group, RaftGroup::Region { .. })
                    && !self
                        .meta_raft
                        .metrics()
                        .borrow_watched()
                        .membership_config
                        .membership()
                        .get_node(&node_id)
                        .is_some_and(|n| n.addr == endpoint)
                {
                    return Err(RpcError::Rejected(
                        "join the Meta group before adding a Region replica".into(),
                    ));
                }
                if raft
                    .metrics()
                    .borrow_watched()
                    .membership_config
                    .membership()
                    .get_node(&node_id)
                    .is_some_and(|n| n.addr != endpoint)
                {
                    return Err(RpcError::Rejected(
                        "existing node endpoints are immutable; use a new node id".into(),
                    ));
                }
                raft.add_learner(node_id, BasicNode::new(endpoint), true)
                    .await
                    .map_err(map_write_error)?;
                // Publish discovery before promotion can elect this new node.
                loop {
                    let map = self
                        .meta_state
                        .cluster_map()
                        .await
                        .map_err(RpcError::Protocol)?;
                    if map.is_some_and(|m| match group {
                        RaftGroup::Meta => m.keepers.iter().any(|n| n.node_id == node_id),
                        RaftGroup::Region { region_id, .. } => m
                            .regions
                            .iter()
                            .any(|r| r.region_id == region_id && r.members.contains(&node_id)),
                    }) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            RaftAdminAction::ChangeMembership { voters } => {
                if voters.is_empty() || voters.contains(&0) {
                    return Err(RpcError::Rejected(
                        "voters must be nonempty and positive".into(),
                    ));
                }
                raft.change_membership(voters, false)
                    .await
                    .map_err(map_write_error)?;
            }
            RaftAdminAction::RemoveLearner { node_id } => {
                if node_id == 0 {
                    return Err(RpcError::Rejected("node id must be positive".into()));
                }
                raft.ensure_linearizable(ReadPolicy::ReadIndex)
                    .await
                    .map_err(super::super::service::map_read_error)?;
                if raft
                    .metrics()
                    .borrow_watched()
                    .membership_config
                    .membership()
                    .voter_ids()
                    .any(|id| id == node_id)
                {
                    return Err(RpcError::Rejected(
                        "remove voters with change_membership first".into(),
                    ));
                }
                if group == RaftGroup::Meta
                    && self
                        .meta_state
                        .cluster_map()
                        .await
                        .map_err(RpcError::Protocol)?
                        .is_some_and(|m| m.regions.iter().any(|r| r.members.contains(&node_id)))
                {
                    return Err(RpcError::Rejected(
                        "remove this node from all Regions before removing its Meta learner".into(),
                    ));
                }
                raft.change_membership(
                    openraft::ChangeMembers::RemoveNodes(BTreeSet::from([node_id])),
                    false,
                )
                .await
                .map_err(map_write_error)?;
            }
        }
        let m = raft.metrics().borrow_watched().clone();
        Ok(RpcResponse::RaftStatus(RaftGroupStatus {
            node_id: self.node_id,
            group,
            leader: m.current_leader,
            term: m.current_term,
            voters: m.membership_config.membership().voter_ids().collect(),
            joint: m
                .membership_config
                .membership()
                .get_joint_config()
                .iter()
                .map(|v| v.iter().copied().collect())
                .collect(),
            membership_index: m.membership_config.log_id().map(|l| l.index),
            nodes: m
                .membership_config
                .membership()
                .nodes()
                .map(|(&id, n)| (id, n.addr.clone()))
                .collect(),
            last_log_index: m.last_log_index,
            applied_index: m.last_applied.map(|l| l.index),
            snapshot_index: m.snapshot.map(|l| l.index),
            purged_index: m.purged.map(|l| l.index),
        }))
    }
}
