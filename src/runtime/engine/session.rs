use super::*;
use crate::keeper::rpc::{RpcRequest, RpcResponse};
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
#[derive(Debug)]
pub(super) struct WriterSession {
    pub clock: Arc<SessionClock>,
    rpc: RpcClient,
    endpoint: String,
    identity: WalIdentityV1,
    owner: [u8; 32],
    pub epoch: u64,
}
impl WriterSession {
    fn ensure(&self) -> Result<(), String> {
        if self.clock.valid() {
            return Ok(());
        }
        if self.clock.failed.load(Ordering::Acquire) || self.clock.stopped.load(Ordering::Acquire) {
            return Err("WriterSession fenced".into());
        }
        let sent = now()?;
        match self.rpc.call(
            &self.endpoint,
            RpcRequest::WriterSession {
                identity: self.identity.clone(),
                owner: self.owner,
                release: false,
                expected_epoch: Some(self.epoch),
            },
        ) {
            Ok(RpcResponse::WriterSession {
                identity,
                owner,
                epoch,
            }) if identity == self.identity
                && owner == self.owner
                && epoch == self.epoch
                && now()? < sent.saturating_add(CLIENT_LEASE_NS) =>
            {
                self.clock
                    .deadline
                    .fetch_max(sent + CLIENT_LEASE_NS, Ordering::AcqRel);
                Ok(())
            }
            result => Err(format!("WriterSession unavailable or fenced: {result:?}")),
        }
    }
    pub fn acquire(
        rpc: RpcClient,
        endpoint: String,
        identity: WalIdentityV1,
    ) -> Result<Self, String> {
        use std::io::Read;
        let mut owner = [0; 32];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut f| f.read_exact(&mut owner))
            .map_err(|e| e.to_string())?;
        let rpc = rpc.with_timeout(Duration::from_secs(2));
        let until = now()?.saturating_add(10_000_000_000);
        let (epoch, deadline) = loop {
            let sent = now()?;
            match rpc.call(
                &endpoint,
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
                Err(RpcError::Unavailable(_)) if now()? < until => {
                    std::thread::sleep(Duration::from_millis(100))
                }
                result => return Err(format!("acquire WriterSession: {result:?}")),
            }
        };
        let session = Self {
            clock: Arc::new(SessionClock {
                deadline: AtomicU64::new(deadline),
                ..Default::default()
            }),
            rpc,
            endpoint,
            identity,
            owner,
            epoch,
        };
        let (clock, rpc, endpoint, identity, owner, epoch) = (
            session.clock.clone(),
            session.rpc.with_timeout(Duration::from_millis(250)),
            session.endpoint.clone(),
            session.identity.clone(),
            owner,
            epoch,
        );
        std::thread::Builder::new()
            .name("writer-renewal".into())
            .spawn(move || {
                let mut next = now().unwrap_or(u64::MAX).saturating_add(1_000_000_000);
                loop {
                    std::thread::sleep(Duration::from_millis(50));
                    if clock.stopped.load(Ordering::Acquire) {
                        break;
                    }
                    let Ok(sent) = now() else {
                        clock.failed.store(true, Ordering::Release);
                        break;
                    };
                    if sent < next {
                        continue;
                    }
                    let result = rpc.call(
                        &endpoint,
                        RpcRequest::WriterSession {
                            identity: identity.clone(),
                            owner,
                            release: false,
                            expected_epoch: Some(epoch),
                        },
                    );
                    match result {
                        Ok(RpcResponse::WriterSession {
                            identity: returned,
                            owner: granted,
                            epoch: got,
                        }) if returned == identity && granted == owner && got == epoch => {
                            clock
                                .deadline
                                .fetch_max(sent.saturating_add(CLIENT_LEASE_NS), Ordering::AcqRel);
                            next = sent.saturating_add(1_000_000_000);
                        }
                        Err(RpcError::Fenced { .. }) => {
                            clock.failed.store(true, Ordering::Release);
                            break;
                        }
                        Err(_) => next = sent.saturating_add(100_000_000),
                        _ => {
                            clock.failed.store(true, Ordering::Release);
                            break;
                        }
                    }
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(session)
    }
}
impl Drop for WriterSession {
    fn drop(&mut self) {
        self.clock.stopped.store(true, Ordering::Release);
        let _ = self.rpc.call(
            &self.endpoint,
            RpcRequest::WriterSession {
                identity: self.identity.clone(),
                owner: self.owner,
                release: true,
                expected_epoch: Some(self.epoch),
            },
        );
    }
}
impl Runtime {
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
mod tests {
    use super::*;
    use crate::sqlite::{connection::Database, vfs::RegisteredVfs};
    #[test]
    fn expired_compute_cannot_read_hot_pages_and_takeover_starts_at_lazy_head() {
        let root = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("granatum-session-handoff-{}", std::process::id()));
        let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
        let config =
            RuntimeConfig::new_unsafe_local(identity.clone(), "session-handoff".into()).unwrap();
        let a = Arc::new(Runtime::open(root.join("a"), config.clone()).unwrap());
        let av = Arc::new(RegisteredVfs::new(a.clone()).unwrap());
        let adb = Database::open(&av).unwrap();
        adb.exec("CREATE TABLE t(v); INSERT INTO t VALUES(11)")
            .unwrap();
        assert_eq!(
            adb.query_text("SELECT v FROM t").unwrap(),
            Some("11".into())
        );
        let old_epoch = a.lock_state().writer_epoch;
        let old_head = a.lock_state().commit_lsn;
        let connection = a._keeper_connection.clone();
        // Stop renewal without releasing ownership, as a suspended Compute.
        a.session
            .as_ref()
            .unwrap()
            .clock
            .stopped
            .store(true, Ordering::Release);
        assert!(
            adb.query_text("SELECT v FROM t").is_err(),
            "hot pager bypassed lease fence"
        );
        let b = Arc::new(
            Runtime::open_inner(
                root.join("b"),
                config,
                None,
                runtime_resource_limits_from_env().unwrap(),
                Some(connection),
                None,
            )
            .unwrap(),
        );
        assert!(b.lock_state().writer_epoch > old_epoch);
        assert_eq!(b.lock_state().commit_lsn, old_head);
        assert_eq!(b.lock_state().last_frame, 0);
        assert_eq!(
            b.page_rpc_calls.load(Ordering::Relaxed),
            0,
            "startup downloaded pages/WAL"
        );
        let bv = Arc::new(RegisteredVfs::new(b.clone()).unwrap());
        let bdb = Database::open(&bv).unwrap();
        assert_eq!(
            bdb.query_text("SELECT v FROM t").unwrap(),
            Some("11".into())
        );
        bdb.exec("UPDATE t SET v=22").unwrap();
        assert!(adb.exec("UPDATE t SET v=33").is_err());
        assert!(adb.query_text("SELECT v FROM t").is_err());
        assert_eq!(
            bdb.query_text("SELECT v FROM t").unwrap(),
            Some("22".into())
        );
        drop(adb);
        drop(av);
        drop(a);
        drop(bdb);
        drop(bv);
        drop(b);
        std::fs::remove_dir_all(root).unwrap();
    }
}
