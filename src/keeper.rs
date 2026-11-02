use crate::protocol::RaftCommandV1;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

pub type NodeId = u64;
pub type RegionId = u64;
pub type RequestId = [u8; 16];
pub type RequestDigest = [u8; 32];
pub const MAX_REGION_READ_PAGES: usize = 64;
pub const MAX_HOSTED_REGIONS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KeeperNode {
    pub node_id: NodeId,
    pub endpoint: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RegionRoute {
    pub region_id: RegionId,
    pub members: Vec<NodeId>,
    pub leader_hint: Option<NodeId>,
    /// Monotonic control-plane revision for this Region membership/leader
    /// route. Database placement fencing is per stream and is never inferred
    /// from this value.
    pub route_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ClusterMap {
    pub format_version: u32,
    pub cluster_id: String,
    pub meta_revision: u64,
    pub keepers: Vec<KeeperNode>,
    pub regions: Vec<RegionRoute>,
}

impl ClusterMap {
    #[cfg(test)]
    pub fn single_node(
        cluster_id: String,
        node_id: NodeId,
        endpoint: String,
        region_id: RegionId,
        route_epoch: u64,
    ) -> Result<Self, String> {
        let map = Self {
            format_version: 1,
            cluster_id,
            meta_revision: 1,
            keepers: vec![KeeperNode { node_id, endpoint }],
            regions: vec![RegionRoute {
                region_id,
                members: vec![node_id],
                leader_hint: Some(node_id),
                route_epoch,
            }],
        };
        map.validate()?;
        Ok(map)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.format_version != 1 {
            return Err("unsupported ClusterMap format version".to_string());
        }
        validate_identifier("cluster_id", &self.cluster_id)?;
        if self.meta_revision == 0 {
            return Err("ClusterMap meta_revision must be positive".to_string());
        }
        if self.keepers.is_empty() {
            return Err("ClusterMap contains no Keeper nodes".to_string());
        }
        if self.regions.is_empty() {
            return Err("ClusterMap contains no Regions".to_string());
        }

        let mut node_ids = HashSet::with_capacity(self.keepers.len());
        let mut endpoints = HashSet::with_capacity(self.keepers.len());
        for node in &self.keepers {
            if node.node_id == 0 {
                return Err("Keeper node_id must be positive".to_string());
            }
            validate_endpoint(&node.endpoint)?;
            if !node_ids.insert(node.node_id) {
                return Err(format!("duplicate Keeper node_id {}", node.node_id));
            }
            if !endpoints.insert(node.endpoint.as_str()) {
                return Err(format!("duplicate Keeper endpoint {}", node.endpoint));
            }
        }

        let mut region_ids = HashSet::with_capacity(self.regions.len());
        for region in &self.regions {
            if region.region_id == 0 || region.route_epoch == 0 {
                return Err("Region id and route epoch must be positive".to_string());
            }
            if !region_ids.insert(region.region_id) {
                return Err(format!("duplicate Region id {}", region.region_id));
            }
            if region.members.is_empty() {
                return Err(format!("Region {} has no Keeper members", region.region_id));
            }
            let mut members = HashSet::with_capacity(region.members.len());
            for member in &region.members {
                if !node_ids.contains(member) {
                    return Err(format!(
                        "Region {} references unknown Keeper {}",
                        region.region_id, member
                    ));
                }
                if !members.insert(*member) {
                    return Err(format!(
                        "Region {} contains duplicate Keeper {}",
                        region.region_id, member
                    ));
                }
            }
            if region
                .leader_hint
                .is_some_and(|leader| !members.contains(&leader))
            {
                return Err(format!(
                    "Region {} leader hint is not a member",
                    region.region_id
                ));
            }
        }
        Ok(())
    }

    fn region(&self, region_id: RegionId) -> Option<&RegionRoute> {
        self.regions
            .iter()
            .find(|region| region.region_id == region_id)
    }

    fn node(&self, node_id: NodeId) -> Option<&KeeperNode> {
        self.keepers.iter().find(|node| node.node_id == node_id)
    }
}

fn validate_identifier(name: &str, value: &str) -> Result<(), String> {
    if value.is_empty() || value.len() > 255 {
        return Err(format!("invalid {name}"));
    }
    if value
        .bytes()
        .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return Err(format!("invalid {name}"));
    }
    Ok(())
}

fn validate_endpoint(endpoint: &str) -> Result<(), String> {
    if endpoint.is_empty()
        || endpoint.len() > 2048
        || endpoint
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return Err("invalid Keeper endpoint".to_string());
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AppendCommitRequest {
    pub region_id: RegionId,
    pub placement_epoch: u64,
    pub writer_epoch: u64,
    pub previous_lsn: u64,
    pub commit_lsn: u64,
    pub request_id: RequestId,
    pub request_digest: RequestDigest,
    pub command_digest: RequestDigest,
    pub command: Vec<u8>,
}

impl AppendCommitRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        region_id: RegionId,
        placement_epoch: u64,
        writer_epoch: u64,
        previous_lsn: u64,
        commit_lsn: u64,
        request_id: RequestId,
        request_digest: RequestDigest,
        command: Vec<u8>,
    ) -> Result<Self, String> {
        let command_digest = Sha256::digest(&command).into();
        let request = Self {
            region_id,
            placement_epoch,
            writer_epoch,
            previous_lsn,
            commit_lsn,
            request_id,
            request_digest,
            command_digest,
            command,
        };
        request.validate()?;
        Ok(request)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.region_id == 0 || self.placement_epoch == 0 || self.writer_epoch == 0 {
            return Err("commit routing and writer epochs must be positive".to_string());
        }
        if self.commit_lsn != self.previous_lsn.saturating_add(1) {
            return Err("commit request LSN is not contiguous".to_string());
        }
        if self.request_id == [0; 16]
            || self.request_digest == [0; 32]
            || self.command_digest == [0; 32]
        {
            return Err("commit request identity must be non-zero".to_string());
        }
        if self.command.is_empty()
            || Sha256::digest(&self.command[..]).as_slice() != self.command_digest
        {
            return Err("commit command digest mismatch".to_string());
        }
        Ok(())
    }

    pub(crate) fn validate_command(&self) -> Result<(), String> {
        let command = RaftCommandV1::decode(&self.command)?;
        let RaftCommandV1::CommitWal(record) = command;
        if record.identity.storage_shard_id != self.region_id
            || record.identity.placement_epoch != self.placement_epoch
            || record.writer_epoch != self.writer_epoch
            || record.previous_lsn != self.previous_lsn
            || record.commit_lsn != self.commit_lsn
            || record.request_id != self.request_id
            || record.request_digest != self.request_digest
        {
            return Err("AppendCommit envelope disagrees with CommitWal".to_string());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CommitReceipt {
    pub region_id: RegionId,
    pub commit_lsn: u64,
    pub request_id: RequestId,
    pub request_digest: RequestDigest,
    pub leader_id: NodeId,
    pub term: u64,
}

impl CommitReceipt {
    pub(crate) fn validate_for(&self, request: &AppendCommitRequest) -> Result<(), ClientError> {
        if self.region_id != request.region_id
            || self.commit_lsn != request.commit_lsn
            || self.request_id != request.request_id
            || self.request_digest != request.request_digest
            || self.leader_id == 0
            || self.term == 0
        {
            return Err(ClientError::Protocol(
                "Keeper commit receipt does not match the request".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CommitStatus {
    Committed(CommitReceipt),
    /// The request outcome aged out of the bounded receipt window. Retrying
    /// it as a fresh append would be unsafe because it may already have ACKed.
    Expired {
        receipt_floor_lsn: u64,
    },
    /// The current leader has performed a linearizable check and has not seen
    /// the request. A follower must never return this status.
    Absent {
        leader_id: NodeId,
        term: u64,
    },
    #[allow(dead_code)] // Constructed by the future network transport.
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RpcError {
    /// The request was not accepted by the remote endpoint and is safe to send
    /// to another member.
    Unavailable(String),
    NotLeader {
        leader_hint: Option<NodeId>,
        term: u64,
    },
    StalePlacement {
        current_epoch: u64,
    },
    /// The transport cannot tell whether the append committed. The client must
    /// query the request id and must not invent a new request id.
    #[allow(dead_code)] // Constructed by the future network transport.
    OutcomeUnknown(String),
    #[allow(dead_code)] // Constructed by the future network transport.
    Fenced {
        current_writer_epoch: u64,
    },
    HistoryCompacted {
        compacted_lsn: u64,
    },
    /// The Region exists, but this logical database/timeline has not been
    /// initialized in it yet.
    StreamNotFound,
    RequestConflict,
    Rejected(String),
    Protocol(String),
}

impl fmt::Display for RpcError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(message) => write!(formatter, "Keeper unavailable: {message}"),
            Self::NotLeader { .. } => formatter.write_str("Keeper is not Region leader"),
            Self::StalePlacement { current_epoch } => {
                write!(
                    formatter,
                    "stale Region placement; current epoch is {current_epoch}"
                )
            }
            Self::OutcomeUnknown(message) => write!(formatter, "commit outcome unknown: {message}"),
            Self::Fenced {
                current_writer_epoch,
            } => write!(formatter, "writer fenced at epoch {current_writer_epoch}"),
            Self::HistoryCompacted { compacted_lsn } => write!(
                formatter,
                "Region history through LSN {compacted_lsn} was compacted"
            ),
            Self::StreamNotFound => formatter.write_str("database stream is not initialized"),
            Self::RequestConflict => formatter.write_str("commit request id was reused"),
            Self::Rejected(message) => write!(formatter, "Keeper rejected commit: {message}"),
            Self::Protocol(message) => write!(formatter, "Keeper protocol error: {message}"),
        }
    }
}

pub trait KeeperTransport: Send + Sync + fmt::Debug {
    fn get_cluster_map(&self, endpoint: &str, cluster_id: &str) -> Result<ClusterMap, RpcError>;

    fn append_commit(
        &self,
        endpoint: &str,
        request: &AppendCommitRequest,
    ) -> Result<CommitReceipt, RpcError>;

    fn get_commit_status(
        &self,
        endpoint: &str,
        request: &AppendCommitRequest,
    ) -> Result<CommitStatus, RpcError>;
}

#[derive(Debug, Clone)]
pub struct KeeperClientConfig {
    pub cluster_id: String,
    pub seed_keepers: Vec<String>,
    pub max_route_refreshes: usize,
}

impl KeeperClientConfig {
    pub fn validate(&self) -> Result<(), String> {
        validate_identifier("cluster_id", &self.cluster_id)?;
        if self.seed_keepers.is_empty() {
            return Err("at least one Keeper seed is required".to_string());
        }
        if self.max_route_refreshes == 0 || self.max_route_refreshes > 16 {
            return Err("max_route_refreshes must be between 1 and 16".to_string());
        }
        let mut unique = HashSet::with_capacity(self.seed_keepers.len());
        for endpoint in &self.seed_keepers {
            validate_endpoint(endpoint)?;
            if !unique.insert(endpoint) {
                return Err(format!("duplicate Keeper seed {endpoint}"));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientError {
    Invalid(String),
    Discovery(String),
    RouteUnavailable(RegionId),
    CommitOutcomeUnknown,
    StalePlacement(u64),
    Fenced(u64),
    RequestConflict,
    Rejected(String),
    Protocol(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => write!(formatter, "invalid Keeper request: {message}"),
            Self::Discovery(message) => write!(formatter, "Keeper discovery failed: {message}"),
            Self::RouteUnavailable(region) => {
                write!(formatter, "no reachable Keeper for Region {region}")
            }
            Self::CommitOutcomeUnknown => formatter.write_str("Keeper commit outcome is unknown"),
            Self::StalePlacement(epoch) => {
                write!(formatter, "database placement was fenced at epoch {epoch}")
            }
            Self::Fenced(epoch) => write!(formatter, "writer was fenced at epoch {epoch}"),
            Self::RequestConflict => formatter.write_str("Keeper request id conflict"),
            Self::Rejected(message) => write!(formatter, "Keeper rejected commit: {message}"),
            Self::Protocol(message) => write!(formatter, "Keeper protocol error: {message}"),
        }
    }
}

#[derive(Debug, Default)]
struct ClientState {
    cluster_map: Option<ClusterMap>,
    leader_overrides: HashMap<RegionId, NodeId>,
}

#[derive(Debug)]
pub struct KeeperClient {
    config: KeeperClientConfig,
    transport: Arc<dyn KeeperTransport>,
    state: Mutex<ClientState>,
}

impl KeeperClient {
    pub fn new(
        config: KeeperClientConfig,
        transport: Arc<dyn KeeperTransport>,
    ) -> Result<Self, String> {
        config.validate()?;
        Ok(Self {
            config,
            transport,
            state: Mutex::new(ClientState::default()),
        })
    }

    fn lock_state(&self) -> MutexGuard<'_, ClientState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn cached_meta_revision(&self) -> Option<u64> {
        self.lock_state()
            .cluster_map
            .as_ref()
            .map(|map| map.meta_revision)
    }

    pub fn refresh_cluster_map(&self) -> Result<u64, ClientError> {
        let minimum_revision = self.cached_meta_revision().unwrap_or(0);
        self.refresh_cluster_map_at_least(minimum_revision)
    }

    fn refresh_newer_cluster_map(&self) -> Result<u64, ClientError> {
        let minimum_revision = self
            .cached_meta_revision()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| ClientError::Protocol("ClusterMap revision overflow".to_string()))?;
        self.refresh_cluster_map_at_least(minimum_revision)
    }

    fn refresh_cluster_map_at_least(&self, minimum_revision: u64) -> Result<u64, ClientError> {
        let mut candidates = self.config.seed_keepers.clone();
        if let Some(map) = self.lock_state().cluster_map.as_ref() {
            for node in &map.keepers {
                if !candidates.contains(&node.endpoint) {
                    candidates.push(node.endpoint.clone());
                }
            }
        }

        let mut errors = Vec::new();
        for endpoint in candidates {
            let map = match self
                .transport
                .get_cluster_map(&endpoint, &self.config.cluster_id)
            {
                Ok(map) => map,
                Err(error) => {
                    errors.push(format!("{endpoint}: {error}"));
                    continue;
                }
            };
            if let Err(error) = map.validate() {
                errors.push(format!("{endpoint}: invalid ClusterMap: {error}"));
                continue;
            }
            if map.cluster_id != self.config.cluster_id {
                errors.push(format!("{endpoint}: ClusterMap belongs to another cluster"));
                continue;
            }
            if map.meta_revision < minimum_revision {
                errors.push(format!(
                    "{endpoint}: stale ClusterMap revision {} < {minimum_revision}",
                    map.meta_revision,
                ));
                continue;
            }

            let mut state = self.lock_state();
            if let Some(current) = state.cluster_map.as_ref() {
                if map.meta_revision < current.meta_revision {
                    return Ok(current.meta_revision);
                }
                if map.meta_revision == current.meta_revision && &map != current {
                    return Err(ClientError::Protocol(format!(
                        "conflicting ClusterMap values at revision {}",
                        map.meta_revision
                    )));
                }
            }
            let revision = map.meta_revision;
            state.leader_overrides.retain(|region_id, leader| {
                map.region(*region_id)
                    .is_some_and(|route| route.members.contains(leader))
            });
            state.cluster_map = Some(map);
            return Ok(revision);
        }
        if let Some(revision) = self.cached_meta_revision() {
            if revision >= minimum_revision {
                return Ok(revision);
            }
        }
        Err(ClientError::Discovery(errors.join("; ")))
    }

    pub fn append_commit(
        &self,
        request: &AppendCommitRequest,
    ) -> Result<CommitReceipt, ClientError> {
        request.validate().map_err(ClientError::Invalid)?;
        if self.cached_meta_revision().is_none() {
            self.refresh_cluster_map()?;
        }

        for _ in 0..self.config.max_route_refreshes {
            let (route, endpoints) = self.route_endpoints(request.region_id)?;
            let mut refresh = false;
            for (node_id, endpoint) in endpoints {
                match self.transport.append_commit(&endpoint, request) {
                    Ok(receipt) => {
                        receipt.validate_for(request)?;
                        if !route.members.contains(&receipt.leader_id) {
                            return Err(ClientError::Protocol(
                                "commit receipt leader is not a Region member".to_string(),
                            ));
                        }
                        self.set_leader_hint(request.region_id, receipt.leader_id);
                        return Ok(receipt);
                    }
                    Err(RpcError::NotLeader { leader_hint, .. }) => {
                        if let Some(leader) = leader_hint {
                            if !route.members.contains(&leader) {
                                refresh = true;
                                break;
                            }
                            self.set_leader_hint(request.region_id, leader);
                            if leader != node_id {
                                continue;
                            }
                        }
                    }
                    Err(RpcError::StalePlacement { current_epoch }) => {
                        return Err(ClientError::StalePlacement(current_epoch))
                    }
                    Err(RpcError::Unavailable(_)) => continue,
                    Err(RpcError::OutcomeUnknown(_)) => {
                        return self.resolve_unknown(request, &route);
                    }
                    Err(RpcError::Fenced {
                        current_writer_epoch,
                    }) => return Err(ClientError::Fenced(current_writer_epoch)),
                    Err(RpcError::HistoryCompacted { compacted_lsn }) => {
                        return Err(ClientError::Protocol(format!(
                            "append unexpectedly targeted compacted LSN {compacted_lsn}"
                        )))
                    }
                    Err(RpcError::RequestConflict) => return Err(ClientError::RequestConflict),
                    Err(RpcError::StreamNotFound) => {
                        return Err(ClientError::Rejected(
                            "database stream is not initialized".to_string(),
                        ))
                    }
                    Err(RpcError::Rejected(message)) => return Err(ClientError::Rejected(message)),
                    Err(RpcError::Protocol(message)) => return Err(ClientError::Protocol(message)),
                }
            }
            if refresh {
                self.refresh_newer_cluster_map()?;
                continue;
            }
            if self.refresh_newer_cluster_map().is_ok() {
                continue;
            }
        }
        Err(ClientError::RouteUnavailable(request.region_id))
    }

    fn resolve_unknown(
        &self,
        request: &AppendCommitRequest,
        _: &RegionRoute,
    ) -> Result<CommitReceipt, ClientError> {
        #[derive(Clone, Copy)]
        enum ResolutionStep {
            QueryStatus,
            AppendSameRequest,
        }

        let mut step = ResolutionStep::QueryStatus;
        // A single unknown outcome may require status -> append -> status.
        // Keep that recovery finite while allowing every configured route
        // refresh to make progress through both halves of the exchange.
        let max_steps = self.config.max_route_refreshes * 2 + 1;
        for _ in 0..max_steps {
            let (route, endpoints) = self.route_endpoints(request.region_id)?;
            let mut refresh = false;
            let mut advanced = false;
            match step {
                ResolutionStep::QueryStatus => {
                    for (_, endpoint) in endpoints {
                        match self.transport.get_commit_status(&endpoint, request) {
                            Ok(CommitStatus::Committed(receipt)) => {
                                receipt.validate_for(request)?;
                                if !route.members.contains(&receipt.leader_id) {
                                    return Err(ClientError::Protocol(
                                        "commit status leader is not a Region member".to_string(),
                                    ));
                                }
                                self.set_leader_hint(request.region_id, receipt.leader_id);
                                return Ok(receipt);
                            }
                            Ok(CommitStatus::Absent { leader_id, term }) => {
                                let responder = self.endpoint_node_id(&endpoint)?;
                                if leader_id != responder
                                    || term == 0
                                    || !route.members.contains(&leader_id)
                                {
                                    return Err(ClientError::Protocol(
                                        "non-leader returned authoritative absence".to_string(),
                                    ));
                                }
                                self.set_leader_hint(request.region_id, leader_id);
                                step = ResolutionStep::AppendSameRequest;
                                advanced = true;
                                break;
                            }
                            Ok(CommitStatus::Expired { .. }) => {
                                return Err(ClientError::CommitOutcomeUnknown)
                            }
                            Ok(CommitStatus::Unknown)
                            | Err(RpcError::Unavailable(_))
                            | Err(RpcError::HistoryCompacted { .. }) => continue,
                            Err(RpcError::NotLeader {
                                leader_hint: Some(leader),
                                ..
                            }) if route.members.contains(&leader) => {
                                self.set_leader_hint(request.region_id, leader);
                            }
                            Err(RpcError::StalePlacement { current_epoch }) => {
                                return Err(ClientError::StalePlacement(current_epoch))
                            }
                            Err(RpcError::NotLeader { .. }) => {
                                refresh = true;
                                break;
                            }
                            Err(RpcError::Fenced {
                                current_writer_epoch,
                            }) => return Err(ClientError::Fenced(current_writer_epoch)),
                            Err(RpcError::RequestConflict) => {
                                return Err(ClientError::RequestConflict)
                            }
                            Err(RpcError::StreamNotFound) => {
                                return Err(ClientError::Rejected(
                                    "database stream is not initialized".to_string(),
                                ))
                            }
                            Err(RpcError::Rejected(message)) => {
                                return Err(ClientError::Rejected(message))
                            }
                            Err(RpcError::Protocol(message)) => {
                                return Err(ClientError::Protocol(message))
                            }
                            Err(RpcError::OutcomeUnknown(_)) => continue,
                        }
                    }
                }
                ResolutionStep::AppendSameRequest => {
                    for (_, endpoint) in endpoints {
                        match self.transport.append_commit(&endpoint, request) {
                            Ok(receipt) => {
                                receipt.validate_for(request)?;
                                if !route.members.contains(&receipt.leader_id) {
                                    return Err(ClientError::Protocol(
                                        "commit receipt leader is not a Region member".to_string(),
                                    ));
                                }
                                self.set_leader_hint(request.region_id, receipt.leader_id);
                                return Ok(receipt);
                            }
                            Err(RpcError::NotLeader {
                                leader_hint: Some(leader),
                                ..
                            }) if route.members.contains(&leader) => {
                                self.set_leader_hint(request.region_id, leader);
                            }
                            Err(RpcError::Unavailable(_)) => continue,
                            Err(RpcError::OutcomeUnknown(_)) => {
                                step = ResolutionStep::QueryStatus;
                                advanced = true;
                                break;
                            }
                            Err(RpcError::Fenced {
                                current_writer_epoch,
                            }) => return Err(ClientError::Fenced(current_writer_epoch)),
                            Err(RpcError::HistoryCompacted { compacted_lsn }) => {
                                return Err(ClientError::Protocol(format!(
                                    "append unexpectedly targeted compacted LSN {compacted_lsn}"
                                )))
                            }
                            Err(RpcError::RequestConflict) => {
                                return Err(ClientError::RequestConflict)
                            }
                            Err(RpcError::StreamNotFound) => {
                                return Err(ClientError::Rejected(
                                    "database stream is not initialized".to_string(),
                                ))
                            }
                            Err(RpcError::Rejected(message)) => {
                                return Err(ClientError::Rejected(message))
                            }
                            Err(RpcError::Protocol(message)) => {
                                return Err(ClientError::Protocol(message))
                            }
                            Err(RpcError::StalePlacement { current_epoch }) => {
                                return Err(ClientError::StalePlacement(current_epoch))
                            }
                            Err(RpcError::NotLeader { .. }) => {
                                refresh = true;
                                break;
                            }
                        }
                    }
                }
            }
            if advanced {
                continue;
            }
            if refresh {
                if self.refresh_newer_cluster_map().is_err() {
                    break;
                }
                continue;
            }
            if self.refresh_newer_cluster_map().is_ok() {
                continue;
            }
            break;
        }
        Err(ClientError::CommitOutcomeUnknown)
    }

    fn route_endpoints(
        &self,
        region_id: RegionId,
    ) -> Result<(RegionRoute, Vec<(NodeId, String)>), ClientError> {
        let state = self.lock_state();
        let map = state
            .cluster_map
            .as_ref()
            .ok_or_else(|| ClientError::Discovery("ClusterMap cache is empty".to_string()))?;
        let route = map
            .region(region_id)
            .cloned()
            .ok_or(ClientError::RouteUnavailable(region_id))?;
        let mut node_ids = Vec::with_capacity(route.members.len());
        if let Some(leader) = state
            .leader_overrides
            .get(&region_id)
            .copied()
            .or(route.leader_hint)
        {
            node_ids.push(leader);
        }
        for member in &route.members {
            if !node_ids.contains(member) {
                node_ids.push(*member);
            }
        }
        let endpoints = node_ids
            .into_iter()
            .map(|node_id| {
                let endpoint = map
                    .node(node_id)
                    .ok_or_else(|| {
                        ClientError::Protocol(format!(
                            "Region {region_id} references unknown Keeper {node_id}"
                        ))
                    })?
                    .endpoint
                    .clone();
                Ok((node_id, endpoint))
            })
            .collect::<Result<_, ClientError>>()?;
        Ok((route, endpoints))
    }

    fn set_leader_hint(&self, region_id: RegionId, leader: NodeId) {
        let mut state = self.lock_state();
        if state
            .cluster_map
            .as_ref()
            .and_then(|map| map.region(region_id))
            .is_some_and(|route| route.members.contains(&leader))
        {
            state.leader_overrides.insert(region_id, leader);
        }
    }

    fn endpoint_node_id(&self, endpoint: &str) -> Result<NodeId, ClientError> {
        self.lock_state()
            .cluster_map
            .as_ref()
            .and_then(|map| {
                map.keepers
                    .iter()
                    .find(|node| node.endpoint == endpoint)
                    .map(|node| node.node_id)
            })
            .ok_or_else(|| {
                ClientError::Protocol(format!("response came from unknown Keeper {endpoint}"))
            })
    }
}

#[cfg(test)]
type CommitHandler = dyn Fn(&AppendCommitRequest) -> Result<(), RpcError> + Send + Sync;
#[cfg(test)]
type StatusHandler = dyn Fn(&AppendCommitRequest) -> Result<CommitStatus, RpcError> + Send + Sync;

#[cfg(test)]
pub struct EmbeddedKeeperTransport {
    cluster_map: ClusterMap,
    handler: Arc<CommitHandler>,
    status_handler: Arc<StatusHandler>,
    committed: Mutex<HashMap<RequestId, CommitReceipt>>,
}

#[cfg(test)]
impl fmt::Debug for EmbeddedKeeperTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EmbeddedKeeperTransport")
            .field("cluster_map", &self.cluster_map)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
impl EmbeddedKeeperTransport {
    pub fn new_with_history_and_status(
        cluster_map: ClusterMap,
        history: Vec<CommitReceipt>,
        handler: impl Fn(&AppendCommitRequest) -> Result<(), RpcError> + Send + Sync + 'static,
        status_handler: impl Fn(&AppendCommitRequest) -> Result<CommitStatus, RpcError>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self, String> {
        cluster_map.validate()?;
        let mut committed = HashMap::with_capacity(history.len());
        for receipt in history {
            if receipt.request_id == [0; 16]
                || receipt.request_digest == [0; 32]
                || receipt.region_id == 0
                || receipt.commit_lsn == 0
                || receipt.leader_id == 0
                || receipt.term == 0
            {
                return Err("invalid embedded Keeper history receipt".to_string());
            }
            let route = cluster_map
                .region(receipt.region_id)
                .ok_or_else(|| "embedded Keeper history references unknown Region".to_string())?;
            if !route.members.contains(&receipt.leader_id) {
                return Err("embedded Keeper history leader is not a Region member".to_string());
            }
            if let Some(previous) = committed.insert(receipt.request_id, receipt.clone()) {
                if previous != receipt {
                    return Err("conflicting embedded Keeper history receipt".to_string());
                }
            }
        }
        Ok(Self {
            cluster_map,
            handler: Arc::new(handler),
            status_handler: Arc::new(status_handler),
            committed: Mutex::new(committed),
        })
    }

    fn endpoint_node(&self, endpoint: &str) -> Option<NodeId> {
        self.cluster_map
            .keepers
            .iter()
            .find(|node| node.endpoint == endpoint)
            .map(|node| node.node_id)
    }

    fn route(&self, region_id: RegionId) -> Result<&RegionRoute, RpcError> {
        self.cluster_map
            .region(region_id)
            .ok_or_else(|| RpcError::Rejected(format!("unknown Region {region_id}")))
    }
}

#[cfg(test)]
impl KeeperTransport for EmbeddedKeeperTransport {
    fn get_cluster_map(&self, endpoint: &str, cluster_id: &str) -> Result<ClusterMap, RpcError> {
        if cluster_id != self.cluster_map.cluster_id {
            return Err(RpcError::Protocol("cluster id mismatch".to_string()));
        }
        if self.endpoint_node(endpoint).is_none() {
            return Err(RpcError::Unavailable(endpoint.to_string()));
        }
        Ok(self.cluster_map.clone())
    }

    fn append_commit(
        &self,
        endpoint: &str,
        request: &AppendCommitRequest,
    ) -> Result<CommitReceipt, RpcError> {
        request.validate().map_err(RpcError::Protocol)?;
        request.validate_command().map_err(RpcError::Protocol)?;
        let route = self.route(request.region_id)?;
        let node_id = self
            .endpoint_node(endpoint)
            .ok_or_else(|| RpcError::Unavailable(endpoint.to_string()))?;
        let leader = route
            .leader_hint
            .ok_or_else(|| RpcError::Unavailable("Region has no leader".to_string()))?;
        if node_id != leader {
            return Err(RpcError::NotLeader {
                leader_hint: Some(leader),
                term: 1,
            });
        }

        let mut committed = self
            .committed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(receipt) = committed.get(&request.request_id) {
            if receipt.request_digest != request.request_digest {
                return Err(RpcError::RequestConflict);
            }
            return Ok(receipt.clone());
        }
        (self.handler)(request)?;
        let receipt = CommitReceipt {
            region_id: request.region_id,
            commit_lsn: request.commit_lsn,
            request_id: request.request_id,
            request_digest: request.request_digest,
            leader_id: leader,
            term: 1,
        };
        committed.insert(request.request_id, receipt.clone());
        Ok(receipt)
    }

    fn get_commit_status(
        &self,
        endpoint: &str,
        request: &AppendCommitRequest,
    ) -> Result<CommitStatus, RpcError> {
        request.validate().map_err(RpcError::Protocol)?;
        request.validate_command().map_err(RpcError::Protocol)?;
        let route = self.route(request.region_id)?;
        let node_id = self
            .endpoint_node(endpoint)
            .ok_or_else(|| RpcError::Unavailable(endpoint.to_string()))?;
        let leader = route
            .leader_hint
            .ok_or_else(|| RpcError::Unavailable("Region has no leader".to_string()))?;
        if node_id != leader {
            return Err(RpcError::NotLeader {
                leader_hint: Some(leader),
                term: 1,
            });
        }
        let committed = self
            .committed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match committed.get(&request.request_id) {
            Some(receipt) if receipt.request_digest == request.request_digest => {
                Ok(CommitStatus::Committed(receipt.clone()))
            }
            Some(_) => Err(RpcError::RequestConflict),
            None => {
                drop(committed);
                let status = (self.status_handler)(request)?;
                if let CommitStatus::Committed(receipt) = &status {
                    if receipt.request_id != request.request_id
                        || receipt.request_digest != request.request_digest
                    {
                        return Err(RpcError::RequestConflict);
                    }
                    let mut committed = self
                        .committed
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if committed
                        .get(&request.request_id)
                        .is_some_and(|previous| previous != receipt)
                    {
                        return Err(RpcError::RequestConflict);
                    }
                    committed.insert(request.request_id, receipt.clone());
                }
                Ok(status)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    #[derive(Debug, Default)]
    struct TestState {
        discovery: HashMap<String, VecDeque<Result<ClusterMap, RpcError>>>,
        appends: HashMap<String, VecDeque<Result<CommitReceipt, RpcError>>>,
        statuses: HashMap<String, VecDeque<Result<CommitStatus, RpcError>>>,
        calls: Vec<String>,
        requests: Vec<(String, AppendCommitRequest)>,
    }

    #[derive(Debug, Default)]
    struct TestTransport {
        state: Mutex<TestState>,
    }

    impl TestTransport {
        fn push_map(&self, endpoint: &str, result: Result<ClusterMap, RpcError>) {
            self.state
                .lock()
                .unwrap()
                .discovery
                .entry(endpoint.to_string())
                .or_default()
                .push_back(result);
        }

        fn push_append(&self, endpoint: &str, result: Result<CommitReceipt, RpcError>) {
            self.state
                .lock()
                .unwrap()
                .appends
                .entry(endpoint.to_string())
                .or_default()
                .push_back(result);
        }

        fn push_status(&self, endpoint: &str, result: Result<CommitStatus, RpcError>) {
            self.state
                .lock()
                .unwrap()
                .statuses
                .entry(endpoint.to_string())
                .or_default()
                .push_back(result);
        }

        fn calls(&self) -> Vec<String> {
            self.state.lock().unwrap().calls.clone()
        }

        fn requests(&self) -> Vec<(String, AppendCommitRequest)> {
            self.state.lock().unwrap().requests.clone()
        }
    }

    impl KeeperTransport for TestTransport {
        fn get_cluster_map(&self, endpoint: &str, _: &str) -> Result<ClusterMap, RpcError> {
            let mut state = self.state.lock().unwrap();
            state.calls.push(format!("map:{endpoint}"));
            state
                .discovery
                .get_mut(endpoint)
                .and_then(VecDeque::pop_front)
                .unwrap_or_else(|| Err(RpcError::Unavailable(endpoint.to_string())))
        }

        fn append_commit(
            &self,
            endpoint: &str,
            request: &AppendCommitRequest,
        ) -> Result<CommitReceipt, RpcError> {
            let mut state = self.state.lock().unwrap();
            state.calls.push(format!("append:{endpoint}"));
            state
                .requests
                .push((format!("append:{endpoint}"), request.clone()));
            state
                .appends
                .get_mut(endpoint)
                .and_then(VecDeque::pop_front)
                .unwrap_or_else(|| Err(RpcError::Unavailable(endpoint.to_string())))
        }

        fn get_commit_status(
            &self,
            endpoint: &str,
            request: &AppendCommitRequest,
        ) -> Result<CommitStatus, RpcError> {
            let mut state = self.state.lock().unwrap();
            state.calls.push(format!("status:{endpoint}"));
            state
                .requests
                .push((format!("status:{endpoint}"), request.clone()));
            state
                .statuses
                .get_mut(endpoint)
                .and_then(VecDeque::pop_front)
                .unwrap_or(Ok(CommitStatus::Unknown))
        }
    }

    fn cluster_map(revision: u64, leader: NodeId, epoch: u64) -> ClusterMap {
        ClusterMap {
            format_version: 1,
            cluster_id: "test-cluster".to_string(),
            meta_revision: revision,
            keepers: vec![
                KeeperNode {
                    node_id: 1,
                    endpoint: "keeper-a:7000".to_string(),
                },
                KeeperNode {
                    node_id: 2,
                    endpoint: "keeper-b:7000".to_string(),
                },
                KeeperNode {
                    node_id: 3,
                    endpoint: "keeper-c:7000".to_string(),
                },
            ],
            regions: vec![RegionRoute {
                region_id: 17,
                members: vec![1, 2, 3],
                leader_hint: Some(leader),
                route_epoch: epoch,
            }],
        }
    }

    fn config() -> KeeperClientConfig {
        KeeperClientConfig {
            cluster_id: "test-cluster".to_string(),
            seed_keepers: vec!["seed-a:7000".to_string(), "seed-b:7000".to_string()],
            max_route_refreshes: 3,
        }
    }

    fn request(epoch: u64) -> AppendCommitRequest {
        AppendCommitRequest::new(17, epoch, 3, 8, 9, [7; 16], [8; 32], b"command".to_vec()).unwrap()
    }

    fn valid_request() -> AppendCommitRequest {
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

    fn receipt(request: &AppendCommitRequest, leader: NodeId) -> CommitReceipt {
        CommitReceipt {
            region_id: request.region_id,
            commit_lsn: request.commit_lsn,
            request_id: request.request_id,
            request_digest: request.request_digest,
            leader_id: leader,
            term: 4,
        }
    }

    #[test]
    fn cluster_map_validation_fails_closed() {
        let mut map = cluster_map(1, 1, 1);
        map.keepers.push(map.keepers[0].clone());
        assert!(map.validate().unwrap_err().contains("duplicate Keeper"));

        let mut map = cluster_map(1, 1, 1);
        map.regions[0].leader_hint = Some(99);
        assert!(map.validate().unwrap_err().contains("leader hint"));

        let mut map = cluster_map(1, 1, 1);
        map.regions[0].members.push(99);
        assert!(map.validate().unwrap_err().contains("unknown Keeper"));
    }

    #[test]
    fn discovery_falls_through_to_second_seed_and_then_uses_cache() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map(
            "seed-a:7000",
            Err(RpcError::Unavailable("down".to_string())),
        );
        transport.push_map("seed-b:7000", Ok(cluster_map(1, 1, 1)));
        let request = valid_request();
        transport.push_append("keeper-a:7000", Ok(receipt(&request, 1)));
        transport.push_append("keeper-a:7000", Ok(receipt(&request, 1)));
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        client.append_commit(&request).unwrap();
        client.append_commit(&request).unwrap();

        let calls = transport.calls();
        assert_eq!(
            calls.iter().filter(|call| call.starts_with("map:")).count(),
            2
        );
        assert_eq!(
            calls
                .iter()
                .filter(|call| call.starts_with("append:"))
                .count(),
            2
        );
    }

    #[test]
    fn not_leader_redirect_stays_inside_region_membership() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        let request = valid_request();
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::NotLeader {
                leader_hint: Some(2),
                term: 4,
            }),
        );
        transport.push_append("keeper-b:7000", Ok(receipt(&request, 2)));
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert_eq!(client.append_commit(&request).unwrap().leader_id, 2);
        assert_eq!(
            transport.calls(),
            vec![
                "map:seed-a:7000",
                "append:keeper-a:7000",
                "append:keeper-b:7000"
            ]
        );
        assert!(transport
            .requests()
            .iter()
            .filter(|(operation, _)| operation.starts_with("append:"))
            .all(|(_, observed)| observed == &request));
    }

    #[test]
    fn untrusted_leader_hint_requires_fresh_cluster_map() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        let request = request(1);
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::NotLeader {
                leader_hint: Some(99),
                term: 4,
            }),
        );
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        transport.push_map("keeper-a:7000", Ok(cluster_map(2, 2, 1)));
        transport.push_append("keeper-b:7000", Ok(receipt(&request, 2)));
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert_eq!(client.append_commit(&request).unwrap().leader_id, 2);
        assert!(!transport
            .calls()
            .iter()
            .any(|call| call.contains("keeper-99")));
    }

    #[test]
    fn stale_database_placement_terminates_without_route_refresh_or_replay() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        let request = request(2);
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::StalePlacement { current_epoch: 7 }),
        );
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert_eq!(
            client.append_commit(&request),
            Err(ClientError::StalePlacement(7))
        );
        assert_eq!(request.placement_epoch, 2);
        assert_eq!(
            transport.calls(),
            vec![
                "map:seed-a:7000".to_string(),
                "append:keeper-a:7000".to_string()
            ]
        );
    }

    #[test]
    fn region_route_epoch_is_independent_from_database_placement_epoch() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 99)));
        let request = request(7);
        transport.push_append("keeper-a:7000", Ok(receipt(&request, 1)));
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert_eq!(client.append_commit(&request).unwrap().leader_id, 1);
        assert_eq!(
            transport.calls(),
            vec![
                "map:seed-a:7000".to_string(),
                "append:keeper-a:7000".to_string()
            ]
        );
    }

    #[test]
    fn older_cluster_map_does_not_replace_last_good_revision() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(10, 1, 1)));
        transport.push_map("seed-a:7000", Ok(cluster_map(9, 2, 1)));
        let client = KeeperClient::new(config(), transport).unwrap();

        assert_eq!(client.refresh_cluster_map().unwrap(), 10);
        assert_eq!(client.refresh_cluster_map().unwrap(), 10);
        assert_eq!(client.cached_meta_revision(), Some(10));
    }

    #[test]
    fn refreshed_membership_evicts_removed_leader_override() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        let request = request(1);
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::NotLeader {
                leader_hint: Some(2),
                term: 4,
            }),
        );
        transport.push_append("keeper-b:7000", Ok(receipt(&request, 2)));
        let client = KeeperClient::new(config(), transport.clone()).unwrap();
        client.append_commit(&request).unwrap();

        let mut updated = cluster_map(2, 1, 1);
        updated.regions[0].members = vec![1, 3];
        transport.push_map("seed-a:7000", Ok(updated));
        assert_eq!(client.refresh_cluster_map().unwrap(), 2);
        transport.push_append("keeper-a:7000", Ok(receipt(&request, 1)));
        let call_count = transport.calls().len();

        assert_eq!(client.append_commit(&request).unwrap().leader_id, 1);
        assert_eq!(
            &transport.calls()[call_count..],
            &["append:keeper-a:7000".to_string()]
        );
    }

    #[test]
    fn multiple_regions_keep_independent_leader_routes() {
        let transport = Arc::new(TestTransport::default());
        let mut map = cluster_map(1, 1, 1);
        map.regions.push(RegionRoute {
            region_id: 18,
            members: vec![1, 2, 3],
            leader_hint: Some(2),
            route_epoch: 1,
        });
        transport.push_map("seed-a:7000", Ok(map));
        let first = request(1);
        let mut second = request(1);
        second.region_id = 18;
        second.request_id = [9; 16];
        transport.push_append("keeper-a:7000", Ok(receipt(&first, 1)));
        transport.push_append("keeper-b:7000", Ok(receipt(&second, 2)));
        transport.push_append("keeper-a:7000", Ok(receipt(&first, 1)));
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert_eq!(client.append_commit(&first).unwrap().leader_id, 1);
        assert_eq!(client.append_commit(&second).unwrap().leader_id, 2);
        assert_eq!(client.append_commit(&first).unwrap().leader_id, 1);
        assert_eq!(
            transport
                .calls()
                .into_iter()
                .filter(|call| call.starts_with("append:"))
                .collect::<Vec<_>>(),
            vec![
                "append:keeper-a:7000",
                "append:keeper-b:7000",
                "append:keeper-a:7000"
            ]
        );
    }

    #[test]
    fn unknown_append_is_resolved_by_request_status() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        let request = request(1);
        let committed = receipt(&request, 1);
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::OutcomeUnknown("response lost".to_string())),
        );
        transport.push_status(
            "keeper-a:7000",
            Ok(CommitStatus::Committed(committed.clone())),
        );
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert_eq!(client.append_commit(&request).unwrap(), committed);
        assert_eq!(
            transport.calls(),
            vec![
                "map:seed-a:7000",
                "append:keeper-a:7000",
                "status:keeper-a:7000"
            ]
        );
    }

    #[test]
    fn unresolved_append_is_not_blindly_retried() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        let request = request(1);
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::OutcomeUnknown("response lost".to_string())),
        );
        for endpoint in ["keeper-a:7000", "keeper-b:7000", "keeper-c:7000"] {
            transport.push_status(endpoint, Ok(CommitStatus::Unknown));
        }
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert_eq!(
            client.append_commit(&request),
            Err(ClientError::CommitOutcomeUnknown)
        );
        assert_eq!(
            transport
                .calls()
                .iter()
                .filter(|call| call.starts_with("append:"))
                .count(),
            1
        );
    }

    #[test]
    fn authoritative_absence_retries_the_exact_same_request() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        let request = request(1);
        let committed = receipt(&request, 1);
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::OutcomeUnknown("response lost".to_string())),
        );
        transport.push_status(
            "keeper-a:7000",
            Ok(CommitStatus::Absent {
                leader_id: 1,
                term: 4,
            }),
        );
        transport.push_append("keeper-a:7000", Ok(committed.clone()));
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert_eq!(client.append_commit(&request).unwrap(), committed);
        let observed: Vec<_> = transport
            .requests()
            .into_iter()
            .map(|(_, request)| request)
            .collect();
        assert_eq!(observed, vec![request.clone(), request.clone(), request]);
    }

    #[test]
    fn unknown_retry_is_resolved_by_status_without_a_third_append() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        let request = request(1);
        let committed = receipt(&request, 1);
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::OutcomeUnknown("first response lost".to_string())),
        );
        transport.push_status(
            "keeper-a:7000",
            Ok(CommitStatus::Absent {
                leader_id: 1,
                term: 4,
            }),
        );
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::OutcomeUnknown("retry response lost".to_string())),
        );
        transport.push_status(
            "keeper-a:7000",
            Ok(CommitStatus::Committed(committed.clone())),
        );
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert_eq!(client.append_commit(&request).unwrap(), committed);
        assert_eq!(
            transport.calls(),
            vec![
                "map:seed-a:7000",
                "append:keeper-a:7000",
                "status:keeper-a:7000",
                "append:keeper-a:7000",
                "status:keeper-a:7000",
            ]
        );
        let observed: Vec<_> = transport
            .requests()
            .into_iter()
            .map(|(_, request)| request)
            .collect();
        assert_eq!(observed, vec![request.clone(); 4]);
    }

    #[test]
    fn follower_absence_is_rejected_without_retrying_append() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        let request = request(1);
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::OutcomeUnknown("response lost".to_string())),
        );
        transport.push_status(
            "keeper-a:7000",
            Err(RpcError::NotLeader {
                leader_hint: Some(2),
                term: 4,
            }),
        );
        transport.push_status(
            "keeper-b:7000",
            Ok(CommitStatus::Absent {
                leader_id: 1,
                term: 4,
            }),
        );
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert!(matches!(
            client.append_commit(&request),
            Err(ClientError::Protocol(_))
        ));
        assert_eq!(
            transport
                .calls()
                .iter()
                .filter(|call| call.starts_with("append:"))
                .count(),
            1
        );
    }

    #[test]
    fn server_stale_database_placement_does_not_refresh_the_region_route() {
        let transport = Arc::new(TestTransport::default());
        transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
        let request = request(1);
        transport.push_append(
            "keeper-a:7000",
            Err(RpcError::StalePlacement { current_epoch: 2 }),
        );
        let client = KeeperClient::new(config(), transport.clone()).unwrap();

        assert_eq!(
            client.append_commit(&request),
            Err(ClientError::StalePlacement(2))
        );
        assert_eq!(
            transport.calls(),
            vec![
                "map:seed-a:7000".to_string(),
                "append:keeper-a:7000".to_string()
            ]
        );
    }

    #[test]
    fn embedded_transport_deduplicates_and_rejects_digest_reuse() {
        let map = ClusterMap::single_node(
            "test-cluster".to_string(),
            1,
            "embedded://keeper-1".to_string(),
            17,
            1,
        )
        .unwrap();
        let applied = Arc::new(Mutex::new(0_u64));
        let applied_by_handler = applied.clone();
        let transport = Arc::new(
            EmbeddedKeeperTransport::new_with_history_and_status(
                map,
                Vec::new(),
                move |_| {
                    *applied_by_handler.lock().unwrap() += 1;
                    Ok(())
                },
                |_| Ok(CommitStatus::Unknown),
            )
            .unwrap(),
        );
        let client = KeeperClient::new(
            KeeperClientConfig {
                cluster_id: "test-cluster".to_string(),
                seed_keepers: vec!["embedded://keeper-1".to_string()],
                max_route_refreshes: 2,
            },
            transport,
        )
        .unwrap();
        let request = valid_request();

        let first = client.append_commit(&request).unwrap();
        assert_eq!(client.append_commit(&request).unwrap(), first);
        assert_eq!(*applied.lock().unwrap(), 1);

        let mut conflicting_record = crate::protocol::tests::record(0, 1, 1);
        conflicting_record.identity.db_id = "different-db".to_string();
        conflicting_record.identity.storage_shard_id = 17;
        conflicting_record.identity.placement_epoch = 1;
        conflicting_record.assign_request_identity().unwrap();
        let conflicting_command = RaftCommandV1::CommitWal(Box::new(conflicting_record.clone()))
            .encode()
            .unwrap();
        let conflicting = AppendCommitRequest::new(
            17,
            1,
            conflicting_record.writer_epoch,
            conflicting_record.previous_lsn,
            conflicting_record.commit_lsn,
            request.request_id,
            conflicting_record.request_digest,
            conflicting_command,
        )
        .unwrap();
        assert_eq!(
            client.append_commit(&conflicting),
            Err(ClientError::Protocol(
                "AppendCommit envelope disagrees with CommitWal".to_string()
            ))
        );
    }

    #[test]
    fn embedded_transport_restores_deduplication_history() {
        let map = ClusterMap::single_node(
            "test-cluster".to_string(),
            1,
            "embedded://keeper-1".to_string(),
            17,
            1,
        )
        .unwrap();
        let request = valid_request();
        let committed = receipt(&request, 1);
        let applied = Arc::new(Mutex::new(0_u64));
        let applied_by_handler = applied.clone();
        let transport = Arc::new(
            EmbeddedKeeperTransport::new_with_history_and_status(
                map,
                vec![committed.clone()],
                move |_| {
                    *applied_by_handler.lock().unwrap() += 1;
                    Ok(())
                },
                |_| Ok(CommitStatus::Unknown),
            )
            .unwrap(),
        );
        let client = KeeperClient::new(
            KeeperClientConfig {
                cluster_id: "test-cluster".to_string(),
                seed_keepers: vec!["embedded://keeper-1".to_string()],
                max_route_refreshes: 2,
            },
            transport,
        )
        .unwrap();

        let restored = client.append_commit(&request).unwrap();
        assert_eq!(restored.request_id, committed.request_id);
        assert_eq!(restored.request_digest, committed.request_digest);
        assert_eq!(*applied.lock().unwrap(), 0);
    }

    #[test]
    fn fenced_error_preserves_current_epoch() {
        assert!(RpcError::Fenced {
            current_writer_epoch: 8
        }
        .to_string()
        .contains("epoch 8"));
    }
}
