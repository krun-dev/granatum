use crate::keeper::client::RpcError;
use crate::keeper::node::{RaftAdminAction, RaftGroup};
use crate::keeper::rpc::{RpcClient, RpcRequest, RpcResponse};
use serde_json::Value;
use std::cell::Cell;
use std::time::Duration;

pub(super) struct RemoteControl {
    pub endpoints: Vec<String>,
    cluster: String,
    leader: Cell<Option<usize>>,
    rpc: RpcClient,
}
impl RemoteControl {
    pub fn from_env() -> Result<Option<Self>, String> {
        let Some(seeds) = std::env::var("BENCH_KEEPER_SEEDS").ok() else {
            return Ok(None);
        };
        let endpoints: Vec<String> = serde_json::from_str(&seeds).map_err(|e| e.to_string())?;
        if endpoints.is_empty() {
            return Err("BENCH_KEEPER_SEEDS must be nonempty".into());
        }
        Ok(Some(Self {
            endpoints,
            cluster: std::env::var("BENCH_CLUSTER_ID").map_err(|e| e.to_string())?,
            leader: Cell::new(None),
            rpc: RpcClient::new(Duration::from_secs(600)),
        }))
    }
    fn call(
        &self,
        index: usize,
        action: RaftAdminAction,
    ) -> Result<crate::keeper::node::RaftGroupStatus, RpcError> {
        match self.rpc.call(
            &self.endpoints[index],
            RpcRequest::RaftAdmin {
                cluster_id: self.cluster.clone(),
                group: RaftGroup::Region {
                    region_id: 1,
                    incarnation: 1,
                },
                action,
            },
        )? {
            RpcResponse::RaftStatus(status) => Ok(status),
            _ => Err(RpcError::Protocol("unexpected benchmark response".into())),
        }
    }
    pub fn nodes(&self) -> Result<Vec<Value>, String> {
        (0..self.endpoints.len())
            .map(|index| {
                let status = self
                    .call(
                        index,
                        RaftAdminAction::Benchmark {
                            operation: "stats".into(),
                        },
                    )
                    .map_err(|e| e.to_string())?;
                if status.leader == Some(status.node_id) {
                    self.leader.set(Some(index));
                }
                serde_json::from_str(&status.benchmark.ok_or("missing benchmark stats")?)
                    .map_err(|e| e.to_string())
            })
            .collect()
    }
    pub fn op(&self, operation: &str) -> Result<Value, String> {
        if self.leader.get().is_none() {
            self.nodes()?;
        }
        let index = self.leader.get().ok_or("no Region leader for benchmark")?;
        let status = self
            .call(
                index,
                RaftAdminAction::Benchmark {
                    operation: operation.into(),
                },
            )
            .map_err(|e| e.to_string())?
            .benchmark
            .ok_or("missing benchmark result")?;
        serde_json::from_str(&status).map_err(|e| e.to_string())
    }
}
pub(super) fn add(destination: &mut Value, source: &Value) {
    if let Some(object) = source.as_object() {
        if !destination.is_object() {
            *destination = serde_json::json!({});
        }
        for (key, value) in object {
            add(&mut destination[key], value);
        }
    } else if let Some(value) = source.as_u64() {
        *destination = serde_json::json!(destination.as_u64().unwrap_or(0) + value);
    } else if let Some(value) = source.as_f64() {
        *destination = serde_json::json!(destination.as_f64().unwrap_or(0.0) + value);
    }
}
