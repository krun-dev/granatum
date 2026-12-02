use super::*;
use crate::keeper::rpc::{WriterRenewal, MAX_WRITER_RENEWALS};
use crate::model::protocol::StreamKeyV1;
use crate::support::lease_clock::{now, KEEPER_LEASE_NS};
use std::collections::BTreeMap;
const MAX_WRITER_GRANTS: usize = 65_536;

#[derive(Default)]
pub(super) struct LeaseAuthority {
    term: u64,
    quarantine_until: u64,
    grants: BTreeMap<StreamKeyV1, ([u8; 32], u64)>,
}
impl LeaseAuthority {
    fn observe_term(&mut self, term: u64, started: u64) {
        if self.term != term {
            self.term = term;
            self.quarantine_until = started.saturating_add(KEEPER_LEASE_NS);
            self.grants.clear();
        }
    }

    fn grant(&mut self, stream: StreamKeyV1, owner: [u8; 32], end: u64) -> Result<(), RpcError> {
        if self.grants.len() >= MAX_WRITER_GRANTS && !self.grants.contains_key(&stream) {
            return Err(RpcError::Unavailable(
                "writer lease capacity exhausted".into(),
            ));
        }
        self.grants.insert(stream, (owner, end));
        Ok(())
    }
}
impl RegionService {
    pub(super) async fn renew_writer_sessions(
        &self,
        region_id: u64,
        incarnation: u64,
        sessions: Vec<WriterRenewal>,
    ) -> Result<RpcResponse, RpcError> {
        if incarnation != self.incarnation
            || sessions.is_empty()
            || sessions.len() > MAX_WRITER_RENEWALS
        {
            return Err(RpcError::Protocol("invalid writer renewal batch".into()));
        }
        for renewal in &sessions {
            if renewal.identity.storage_shard_id != region_id
                || renewal.identity.shard_incarnation != incarnation
                || renewal.owner == [0; 32]
            {
                return Err(RpcError::Protocol(
                    "invalid stream in writer renewal batch".into(),
                ));
            }
        }
        use crate::support::timing::{events, Phase, Timer};
        let _timing = Timer::start(Phase::WriterRenewal);
        events(Phase::WriterRenewalStreams, sessions.len());

        // Shares the same serialization as acquisition, release and takeover.
        let mut leases = self.writer_leases.lock().await;
        let term = self.region_raft.metrics().borrow_watched().current_term;
        self.confirm_writer_term(term).await?;
        leases.observe_term(term, now().map_err(RpcError::Unavailable)?);
        let mut results = Vec::with_capacity(sessions.len());
        for renewal in &sessions {
            results.push(
                self.region_state
                    .region_view(&renewal.identity)
                    .await
                    .and_then(|head| {
                        if head.writer_owner == renewal.owner && head.writer_epoch == renewal.epoch
                        {
                            Ok(())
                        } else {
                            Err(RpcError::Fenced {
                                current_writer_epoch: head.writer_epoch,
                            })
                        }
                    }),
            );
        }
        self.confirm_writer_term(term).await?;
        let granted_at = now().map_err(RpcError::Unavailable)?;
        leases.grants.retain(|_, (_, end)| *end > granted_at);
        for (result, renewal) in results.iter_mut().zip(sessions) {
            if result.is_ok() {
                *result = leases.grant(
                    StreamKeyV1::from(&renewal.identity),
                    renewal.owner,
                    granted_at.saturating_add(KEEPER_LEASE_NS),
                );
            }
        }
        Ok(RpcResponse::WriterSessionsRenewed(results))
    }

    async fn confirm_writer_term(&self, term: u64) -> Result<(), RpcError> {
        // A change after this barrier is covered by the next leader's quarantine.
        self.linearizable_region().await?;
        if self.region_raft.metrics().borrow_watched().current_term != term {
            return Err(RpcError::Unavailable(
                "leader changed while granting writer session".into(),
            ));
        }
        Ok(())
    }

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
        let term = self.region_raft.metrics().borrow_watched().current_term;
        self.confirm_writer_term(term).await?;
        let started = now().map_err(RpcError::Unavailable)?;
        leases.observe_term(term, started);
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
        } else if head.writer_owner != owner
            && head.writer_owner != [0; 32]
            && (started < leases.quarantine_until
                || leases
                    .grants
                    .get(&stream)
                    .is_some_and(|(_, end)| started < *end))
        {
            return Err(RpcError::Unavailable(
                "writer session is held by another Compute".into(),
            ));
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
        self.confirm_writer_term(term).await?;
        if release {
            leases.grants.remove(&stream);
        } else {
            leases.grants.retain(|_, (_, end)| *end > started);
            leases.grant(
                stream,
                owner,
                now()
                    .map_err(RpcError::Unavailable)?
                    .saturating_add(KEEPER_LEASE_NS),
            )?;
        }
        Ok(RpcResponse::WriterSession {
            identity,
            owner: target,
            epoch,
        })
    }
}
