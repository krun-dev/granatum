use super::*;
use crate::keeper::rpc::{WriterRenewal, MAX_WRITER_RENEWALS};
use crate::model::protocol::StreamKeyV1;
use crate::support::lease_clock::{now, KEEPER_LEASE_NS};
use std::collections::{BTreeMap, HashMap};
const MAX_WRITER_GRANTS: usize = 65_536;

#[derive(Default)]
pub(super) struct LeaseAuthority {
    term: u64,
    quarantine_until: u64,
    change_seq: u64,
    grants: BTreeMap<StreamKeyV1, u64>,
    in_flight_changes: HashMap<StreamKeyV1, Arc<tokio::sync::Notify>>,
}
impl LeaseAuthority {
    fn observe_term(&mut self, term: u64, started: u64) {
        if self.term != term {
            self.term = term;
            self.quarantine_until = started.saturating_add(KEEPER_LEASE_NS);
            self.grants.clear();
        }
    }

    fn grant(&mut self, stream: StreamKeyV1, end: u64) -> Result<(), RpcError> {
        if self.grants.len() >= MAX_WRITER_GRANTS && !self.grants.contains_key(&stream) {
            return Err(RpcError::Unavailable(
                "writer lease capacity exhausted".into(),
            ));
        }
        // Concurrent renewals can finish in reverse start order.
        let deadline = self.grants.entry(stream).or_default();
        *deadline = (*deadline).max(end);
        Ok(())
    }
}

struct ChangeGuard<'a> {
    leases: &'a Mutex<LeaseAuthority>,
    stream: StreamKeyV1,
}

impl Drop for ChangeGuard<'_> {
    fn drop(&mut self) {
        let notify = {
            let mut leases = self.leases.lock().unwrap_or_else(|e| e.into_inner());
            leases.change_seq = leases.change_seq.wrapping_add(1);
            leases.in_flight_changes.remove(&self.stream)
        };
        if let Some(notify) = notify {
            notify.notify_waiters();
        }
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

        // Capture `started` BEFORE the single coalesced ReadIndex quorum proof.
        // Because quorum confirms leadership at t_q >= started, any future leader
        // in term' > term starts quarantine at t_new > t_q >= started, so a lease
        // granted until `started + KEEPER_LEASE_NS` strictly expires before the
        // next leader's quarantine ends. Never hold `writer_leases` across `.await`.
        let term = self.region_raft.metrics().borrow_watched().current_term;
        let started = now().map_err(RpcError::Unavailable)?;
        self.confirm_writer_term(term).await?;

        let results = loop {
            let seq_before = self
                .writer_leases
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .change_seq;
            let checked = self.region_state.check_writer_renewals(&sessions).await;
            let mut leases = self.writer_leases.lock().unwrap_or_else(|e| e.into_inner());
            if leases.change_seq != seq_before {
                drop(leases);
                continue;
            }
            if self.region_raft.metrics().borrow_watched().current_term != term {
                return Err(RpcError::Unavailable(
                    "leader changed while granting writer session".into(),
                ));
            }
            leases.observe_term(term, started);
            leases.grants.retain(|_, end| *end > started);
            let mut results = checked;
            for (result, renewal) in results.iter_mut().zip(&sessions) {
                if result.is_ok() {
                    let stream = StreamKeyV1::from(&renewal.identity);
                    if leases.in_flight_changes.contains_key(&stream) {
                        *result = Err(RpcError::Unavailable(
                            "writer session change in progress".into(),
                        ));
                    } else {
                        *result = leases.grant(stream, started.saturating_add(KEEPER_LEASE_NS));
                    }
                }
            }
            break results;
        };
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
        let stream = StreamKeyV1::from(&identity);
        // Serialize acquire/release/takeover per-stream without blocking
        // renewals or other streams across Raft `.await` points.
        let _guard = loop {
            let wait = {
                let mut leases = self.writer_leases.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(notify) = leases.in_flight_changes.get(&stream) {
                    Some(notify.clone().notified_owned())
                } else {
                    leases.change_seq = leases.change_seq.wrapping_add(1);
                    leases
                        .in_flight_changes
                        .insert(stream.clone(), Arc::new(tokio::sync::Notify::new()));
                    None
                }
            };
            if let Some(notified) = wait {
                notified.await;
            } else {
                break ChangeGuard {
                    leases: &self.writer_leases,
                    stream: stream.clone(),
                };
            }
        };

        let term = self.region_raft.metrics().borrow_watched().current_term;
        let started = now().map_err(RpcError::Unavailable)?;
        self.confirm_writer_term(term).await?;
        let head = self.region_state.region_view(&identity).await?;
        {
            let mut leases = self.writer_leases.lock().unwrap_or_else(|e| e.into_inner());
            if self.region_raft.metrics().borrow_watched().current_term != term {
                return Err(RpcError::Unavailable(
                    "leader changed while granting writer session".into(),
                ));
            }
            leases.observe_term(term, started);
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
                    || leases.grants.get(&stream).is_some_and(|end| started < *end))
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
        let confirm_started = now().map_err(RpcError::Unavailable)?;
        self.confirm_writer_term(term).await?;
        {
            let mut leases = self.writer_leases.lock().unwrap_or_else(|e| e.into_inner());
            if self.region_raft.metrics().borrow_watched().current_term != term {
                return Err(RpcError::Unavailable(
                    "leader changed while granting writer session".into(),
                ));
            }
            leases.observe_term(term, confirm_started);
            if release {
                leases.grants.remove(&stream);
            } else {
                leases.grants.retain(|_, end| *end > confirm_started);
                leases.grant(stream, confirm_started.saturating_add(KEEPER_LEASE_NS))?;
            }
        }
        Ok(RpcResponse::WriterSession {
            identity,
            owner: target,
            epoch,
        })
    }
}
