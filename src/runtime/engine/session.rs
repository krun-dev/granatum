use super::*;
use crate::keeper::rpc::{RpcRequest, RpcResponse, WriterRenewal};

mod scheduler;
use crate::support::lease_clock::{now, CLIENT_LEASE_NS};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
#[derive(Debug, Default)]
pub(crate) struct SessionClock {
    deadline: AtomicU64,
    stopped: AtomicBool,
    failed: AtomicBool,
}
impl SessionClock {
    #[cfg(test)]
    pub(crate) fn for_test() -> Arc<Self> {
        Arc::new(Self {
            deadline: AtomicU64::new(u64::MAX),
            ..Default::default()
        })
    }
    pub(crate) fn valid(&self) -> bool {
        !self.stopped.load(Ordering::Acquire)
            && !self.failed.load(Ordering::Acquire)
            && now().is_ok_and(|n| n < self.deadline.load(Ordering::Acquire))
    }
}
/// A copied MAIN reference or an asynchronous read holds this Arc until its last
/// remote access completes. The retirement worker releases only unreferenced views.
#[derive(Debug)]
pub(super) struct ReadView {
    pub token: [u8; 32],
    pub floor: u64,
}
#[derive(Debug)]
pub(super) struct WriterSession {
    pub clock: Arc<SessionClock>,
    pub epoch: u64,
    renewal: Arc<Renewal>,
}
#[derive(Debug)]
struct Renewal {
    // Workers can outlive a session while finishing an RPC. Keep the routing
    // client alive for batch identity, without retaining the embedded Keeper.
    routing_client: Arc<KeeperClient>,
    rpc: RpcClient,
    endpoint: String,
    clock: Arc<SessionClock>,
    request: WriterRenewal,
    next: AtomicU64,
    views: Mutex<Vec<Arc<ReadView>>>,
}
impl WriterSession {
    pub(super) fn retain_view(&self, floor: u64, initial: bool) -> Result<Arc<ReadView>, String> {
        self.ensure()?;
        let mut token = self.renewal.request.owner;
        if !initial {
            use std::io::Read;
            std::fs::File::open("/dev/urandom")
                .and_then(|mut f| f.read_exact(&mut token))
                .map_err(|e| e.to_string())?;
        }
        let view = Arc::new(ReadView { token, floor });
        {
            let mut views = self.renewal.views.lock().unwrap_or_else(|e| e.into_inner());
            if views.len() >= crate::model::read_view::MAX_READ_VIEWS {
                return Err("Compute ReadView quota exhausted".into());
            }
            // Register before sending: an ambiguous reply must also be released.
            views.push(view.clone());
        }
        if !initial {
            match self.renewal.rpc.with_timeout(Duration::from_secs(2)).call(
                &self.renewal.endpoint,
                RpcRequest::RetainView {
                    identity: self.renewal.request.identity.clone(),
                    token,
                    owner: self.renewal.request.owner,
                    floor: Some(floor),
                },
            ) {
                Ok(RpcResponse::ReadViewRetained { token: got }) if got == token => (),
                result => return Err(format!("retain MAIN ReadView: {result:?}")),
            }
        }
        Ok(view)
    }
    fn ensure(&self) -> Result<(), String> {
        if self.clock.valid() {
            return Ok(());
        }
        if self.clock.failed.load(Ordering::Acquire) || self.clock.stopped.load(Ordering::Acquire) {
            return Err("WriterSession fenced".into());
        }
        crate::support::timing::events(crate::support::timing::Phase::WriterLeaseExpired, 1);
        Err("WriterSession lease expired".into())
    }
    pub fn acquire(connection: &KeeperConnection, identity: WalIdentityV1) -> Result<Self, String> {
        Self::acquire_if_present(connection, identity)?
            .ok_or_else(|| "acquire WriterSession: Err(StreamNotFound)".to_string())
    }
    pub fn acquire_if_present(
        connection: &KeeperConnection,
        identity: WalIdentityV1,
    ) -> Result<Option<Self>, String> {
        use std::io::Read;
        let mut owner = [0; 32];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut f| f.read_exact(&mut owner))
            .map_err(|e| e.to_string())?;
        let rpc = connection.rpc.with_timeout(Duration::from_secs(2));
        let until = now()?.saturating_add(10_000_000_000);
        let (epoch, deadline) = loop {
            let sent = now()?;
            match rpc.call(
                &connection.endpoint,
                RpcRequest::WriterSession {
                    identity: identity.clone(),
                    owner,
                    release: false,
                    expected_epoch: None,
                },
            ) {
                Ok(RpcResponse::WriterSession {
                    identity: returned,
                    owner: granted,
                    epoch,
                }) if returned == identity
                    && granted == owner
                    && now()? < sent.saturating_add(CLIENT_LEASE_NS) =>
                {
                    break (epoch, sent + CLIENT_LEASE_NS)
                }
                Err(RpcError::StreamNotFound) => return Ok(None),
                Err(RpcError::Unavailable(_)) if now()? < until => {
                    std::thread::sleep(Duration::from_millis(100))
                }
                result => return Err(format!("acquire WriterSession: {result:?}")),
            }
        };
        let clock = Arc::new(SessionClock {
            deadline: AtomicU64::new(deadline),
            ..Default::default()
        });
        let renewal = Arc::new(Renewal {
            routing_client: connection.client.clone(),
            rpc: connection.rpc.clone(),
            endpoint: connection.endpoint.clone(),
            clock: clock.clone(),
            request: WriterRenewal {
                identity,
                owner,
                epoch,
            },
            next: AtomicU64::new(deadline - CLIENT_LEASE_NS + scheduler::RENEW_INTERVAL_NS),
            views: Mutex::default(),
        });
        let session = Self {
            clock,
            epoch,
            renewal,
        };
        scheduler::register(&session.renewal)?;
        Ok(Some(session))
    }
}
impl Drop for WriterSession {
    fn drop(&mut self) {
        self.clock.stopped.store(true, Ordering::Release);
        let _ = self.renewal.rpc.with_timeout(Duration::from_secs(2)).call(
            &self.renewal.endpoint,
            RpcRequest::WriterSession {
                identity: self.renewal.request.identity.clone(),
                owner: self.renewal.request.owner,
                release: true,
                expected_epoch: Some(self.epoch),
            },
        );
    }
}
impl Runtime {
    /// A missed renewal deadline can recover in place after a partition.
    /// Only discard owners whose session or runtime has permanently failed.
    pub(crate) fn requires_reopen(&self) -> bool {
        self.lock_state().poisoned
            || self.session.as_ref().is_none_or(|session| {
                session.clock.failed.load(Ordering::Acquire)
                    || session.clock.stopped.load(Ordering::Acquire)
            })
    }

    pub(crate) fn check_session(&self) -> Result<(), String> {
        if self.lock_state().poisoned {
            return Err("Compute runtime is poisoned".into());
        }
        self.session
            .as_ref()
            .ok_or("WriterSession not initialized")?
            .ensure()
    }
    pub(crate) fn session_clock(&self) -> Arc<SessionClock> {
        self.session
            .as_ref()
            .expect("initialized WriterSession")
            .clock
            .clone()
    }
}

#[cfg(test)]
mod tests;
