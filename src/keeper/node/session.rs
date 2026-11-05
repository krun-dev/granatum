use super::*;
use crate::model::protocol::StreamKeyV1;
use crate::support::lease_clock::{now, KEEPER_LEASE_NS};
use std::collections::BTreeMap;
#[derive(Default)]
pub(super) struct LeaseAuthority {
    term: u64,
    quarantine_until: u64,
    grants: BTreeMap<StreamKeyV1, ([u8; 32], u64)>,
}
impl RegionService {
    pub(super) async fn writer_session(
        &self,
        identity: WalIdentityV1,
        owner: [u8; 32],
        release: bool,
        expected_epoch: Option<u64>,
    ) -> Result<RpcResponse, RpcError> {
        if owner == [0; 32] {
            return Err(RpcError::Protocol("empty writer owner".into()));
        }
        let mut leases = self.writer_leases.lock().await;
        self.linearizable_region().await?;
        let term = self.region_raft.metrics().borrow().current_term;
        let started = now().map_err(RpcError::Unavailable)?;
        if leases.term != term {
            leases.term = term;
            leases.quarantine_until = started.saturating_add(KEEPER_LEASE_NS);
            leases.grants.clear();
        }
        let head = self.region_state.region_view(&identity).await?;
        let stream = StreamKeyV1::from(&identity);
        if expected_epoch
            .is_some_and(|epoch| epoch != head.writer_epoch || owner != head.writer_owner)
        {
            return Err(RpcError::Fenced {
                current_writer_epoch: head.writer_epoch,
            });
        }
        if release {
            if head.writer_owner != owner {
                return Err(RpcError::Fenced {
                    current_writer_epoch: head.writer_epoch,
                });
            }
        } else if head.writer_owner != owner && head.writer_owner != [0; 32] {
            if started < leases.quarantine_until
                || leases
                    .grants
                    .get(&stream)
                    .is_some_and(|(_, end)| started < *end)
            {
                return Err(RpcError::Unavailable(
                    "writer session is held by another Compute".into(),
                ));
            }
        }
        let target = if release { [0; 32] } else { owner };
        let epoch = if head.writer_owner != target {
            match self
                .write_region(RaftAppRequest::ChangeWriter {
                    identity: identity.clone(),
                    expected_epoch: head.writer_epoch,
                    owner: target,
                })
                .await?
            {
                RaftAppResponse::WriterChanged(result) => result?,
                response => {
                    return Err(RpcError::Protocol(format!(
                        "unexpected writer response: {response:?}"
                    )))
                }
            }
        } else {
            head.writer_epoch
        };
        // A grant is usable only after a current-leader barrier. A leadership
        // change after this barrier is covered by the next leader's quarantine.
        self.linearizable_region().await?;
        if self.region_raft.metrics().borrow().current_term != term {
            return Err(RpcError::Unavailable(
                "leader changed while granting writer session".into(),
            ));
        }
        if release {
            leases.grants.remove(&stream);
        } else {
            leases.grants.retain(|_, (_, end)| *end > started);
            if leases.grants.len() >= 65536 && !leases.grants.contains_key(&stream) {
                return Err(RpcError::Unavailable(
                    "writer lease capacity exhausted".into(),
                ));
            }
            leases.grants.insert(
                stream,
                (
                    owner,
                    now()
                        .map_err(RpcError::Unavailable)?
                        .saturating_add(KEEPER_LEASE_NS),
                ),
            );
        }
        Ok(RpcResponse::WriterSession {
            identity,
            owner: target,
            epoch,
        })
    }
}
