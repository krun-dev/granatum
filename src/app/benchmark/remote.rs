use crate::keeper::node::RaftGroup;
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
    fn call(&self, index: usize, region_id: u64, operation: &str) -> Result<Value, String> {
        match self
            .rpc
            .call(
                &self.endpoints[index],
                RpcRequest::Diagnostic {
                    cluster_id: self.cluster.clone(),
                    group: RaftGroup::Region {
                        region_id,
                        incarnation: 1,
                    },
                    operation: operation.into(),
                },
            )
            .map_err(|e| e.to_string())?
        {
            RpcResponse::Diagnostic(payload) => {
                serde_json::from_str(&payload).map_err(|e| e.to_string())
            }
            _ => Err("unexpected diagnostic response".into()),
        }
    }
    pub fn nodes(&self) -> Result<Vec<Value>, String> {
        (0..self.endpoints.len())
            .map(|index| {
                let stats = self.call(index, 1, "stats")?;
                if stats["leader"]
                    .as_u64()
                    .is_some_and(|leader| Some(leader) == stats["node_id"].as_u64())
                {
                    self.leader.set(Some(index));
                }
                Ok(stats)
            })
            .collect()
    }
    pub fn op(&self, operation: &str) -> Result<Value, String> {
        self.op_region(1, operation)
    }
    pub fn op_region(&self, region_id: u64, operation: &str) -> Result<Value, String> {
        if self.leader.get().is_none() {
            self.nodes()?;
        }
        self.call(
            self.leader.get().ok_or("no Region leader for benchmark")?,
            region_id,
            operation,
        )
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
