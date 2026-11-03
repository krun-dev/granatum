//! Node configuration and Raft management protocol.
use super::*;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RaftGroup {
    Meta,
    Region { region_id: u64, incarnation: u64 },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RaftAdminAction {
    Status,
    ReadStatus,
    RegisterRegion {
        identity: WalIdentityV1,
    },
    AddLearner {
        node_id: NodeId,
        endpoint: String,
    },
    ChangeMembership {
        voters: BTreeSet<NodeId>,
    },
    Snapshot,
    RemoveLearner {
        node_id: NodeId,
    },
    #[cfg(feature = "benchmarks")]
    Benchmark {
        operation: String,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftGroupStatus {
    pub node_id: NodeId,
    pub group: RaftGroup,
    pub leader: Option<NodeId>,
    pub term: u64,
    pub voters: Vec<NodeId>,
    pub joint: Vec<Vec<NodeId>>,
    pub membership_index: Option<u64>,
    pub nodes: BTreeMap<NodeId, String>,
    pub last_log_index: Option<u64>,
    pub applied_index: Option<u64>,
    pub snapshot_index: Option<u64>,
    pub purged_index: Option<u64>,
    #[cfg(feature = "benchmarks")]
    pub benchmark: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeeperNodeConfig {
    pub node_id: NodeId,
    pub listen: String,
    pub advertise: String,
    pub initial_members: BTreeMap<NodeId, String>,
    pub regions: Vec<WalIdentityV1>,
    #[serde(default)]
    pub bootstrap: bool,
}
impl KeeperNodeConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.node_id == 0 || self.regions.is_empty() || self.regions.len() > MAX_HOSTED_REGIONS {
            return Err("node id must be positive and 1..64 Region seeds are required".into());
        }
        validate_endpoint(&self.advertise)?;
        let mut regions = BTreeSet::new();
        for seed in &self.regions {
            seed.validate()?;
            if !regions.insert(seed.storage_shard_id) {
                return Err("duplicate Region seed".into());
            }
        }
        for (&id, endpoint) in &self.initial_members {
            if id == 0 {
                return Err("member node id must be positive".into());
            }
            validate_endpoint(endpoint)?;
        }
        if self.bootstrap && self.initial_members.get(&self.node_id) != Some(&self.advertise) {
            return Err("bootstrap membership must contain this node's advertised endpoint".into());
        }
        if self
            .initial_members
            .get(&self.node_id)
            .is_some_and(|e| e != &self.advertise)
        {
            return Err("initial membership disagrees with this node's advertised endpoint".into());
        }
        if self.initial_members.values().collect::<BTreeSet<_>>().len()
            != self.initial_members.len()
        {
            return Err("duplicate member endpoint".into());
        }
        Ok(())
    }
}
pub(super) fn validate_endpoint(endpoint: &str) -> Result<(), String> {
    let address = endpoint
        .strip_prefix("tcp://")
        .ok_or("endpoint requires tcp://")?;
    if address.is_empty()
        || address.len() > 255
        || address.contains(['/', '?', '#', '@'])
        || address
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
        || address
            .rsplit_once(':')
            .filter(|(host, _)| !host.is_empty())
            .and_then(|(_, p)| p.parse::<u16>().ok())
            .is_none_or(|p| p == 0)
    {
        return Err("endpoint must contain a host and a fixed nonzero port".into());
    }
    Ok(())
}
