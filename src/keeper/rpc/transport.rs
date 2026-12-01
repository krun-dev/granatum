//! Persistent, bounded idle connections and a blocking, wakeable listener.
use super::*;
use std::collections::VecDeque;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, Shutdown, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::time::Instant;

const DEFAULT_MAX_IDLE: usize = 32;
const DEFAULT_MAX_CONNECTIONS: usize = 128;
const MAX_CONNECTIONS_ENV: &str = "GRANATUM_KEEPER_RPC_MAX_CONNECTIONS";
const IDLE_LIFETIME: Duration = Duration::from_secs(15);

#[derive(Debug)]
pub(super) struct ConnectionPool {
    max_idle: usize,
    idle: Mutex<VecDeque<(String, Instant, TcpStream)>>,
    calls: AtomicU64,
    connects: AtomicU64,
    reused: AtomicU64,
}
#[derive(Debug, serde::Serialize)]
pub struct RpcStats {
    pub calls: u64,
    pub connects: u64,
    pub reused: u64,
}
impl RpcClient {
    pub fn stats(&self) -> RpcStats {
        RpcStats {
            calls: self.pool.calls.load(Ordering::Relaxed),
            connects: self.pool.connects.load(Ordering::Relaxed),
            reused: self.pool.reused.load(Ordering::Relaxed),
        }
    }
}
impl Default for ConnectionPool {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_IDLE)
    }
}

impl ConnectionPool {
    pub(super) fn new(max_idle: usize) -> Self {
        Self {
            max_idle,
            idle: Mutex::default(),
            calls: AtomicU64::new(0),
            connects: AtomicU64::new(0),
            reused: AtomicU64::new(0),
        }
    }

    fn take(&self, endpoint: &str) -> Option<TcpStream> {
        let mut pool = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        pool.retain(|(_, used, _)| used.elapsed() < IDLE_LIFETIME);
        let position = pool.iter().rposition(|(key, _, _)| key == endpoint)?;
        pool.remove(position).map(|(_, _, stream)| stream)
    }
    pub(super) fn put(&self, endpoint: &str, stream: TcpStream) {
        let mut pool = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        while pool.len() >= self.max_idle {
            pool.pop_front();
        }
        pool.push_back((endpoint.to_string(), Instant::now(), stream));
    }
}

pub(super) fn exchange(
    client: &RpcClient,
    endpoint: &str,
    payload: &[u8],
    mutation: bool,
) -> Result<(TcpStream, Vec<u8>), RpcError> {
    client.pool.calls.fetch_add(1, Ordering::Relaxed);
    let cached = client.pool.take(endpoint);
    let reused = cached.is_some();
    if reused {
        client.pool.reused.fetch_add(1, Ordering::Relaxed);
    } else {
        client.pool.connects.fetch_add(1, Ordering::Relaxed);
    }
    let mut stream = match cached {
        Some(stream) => stream,
        None => connect(endpoint, client.timeout)?,
    };
    let transfer = |stream: &mut TcpStream| -> Result<Vec<u8>, RpcError> {
        stream
            .set_read_timeout(Some(client.timeout))
            .and_then(|_| stream.set_write_timeout(Some(client.timeout)))
            .and_then(|_| stream.set_nodelay(true))
            .map_err(|e| RpcError::Unavailable(format!("configure {endpoint}: {e}")))?;
        write_frame(stream, payload)
            .map_err(|e| post_connect_error(endpoint, mutation, "write request", e))?;
        read_frame(stream).map_err(|e| post_connect_error(endpoint, mutation, "read response", e))
    };
    match transfer(&mut stream) {
        Ok(bytes) => Ok((stream, bytes)),
        // Only reads can be transparently retried after an idle socket closes.
        // Mutations retain OutcomeUnknown and use the existing receipt protocol.
        Err(_) if reused && !mutation => {
            client.pool.connects.fetch_add(1, Ordering::Relaxed);
            let mut stream = connect(endpoint, client.timeout)?;
            let bytes = transfer(&mut stream)?;
            Ok((stream, bytes))
        }
        Err(error) => Err(error),
    }
}

pub struct RpcServer {
    endpoint: String,
    wake: SocketAddr,
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
}
impl fmt::Debug for RpcServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcServer")
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}
impl RpcServer {
    pub fn start(handler: Arc<dyn RpcHandler>) -> Result<Self, String> {
        Self::bind("127.0.0.1:0", handler)
    }
    pub fn bind(address: &str, handler: Arc<dyn RpcHandler>) -> Result<Self, String> {
        let listener =
            TcpListener::bind(address).map_err(|e| format!("bind Keeper RPC at {address}: {e}"))?;
        Self::from_listener(listener, handler)
    }
    pub(crate) fn from_listener(
        listener: TcpListener,
        handler: Arc<dyn RpcHandler>,
    ) -> Result<Self, String> {
        let max_connections = match std::env::var(MAX_CONNECTIONS_ENV) {
            Ok(value) => value
                .parse::<usize>()
                .ok()
                .filter(|&limit| limit > 0)
                .ok_or_else(|| format!("{MAX_CONNECTIONS_ENV} must be a positive integer"))?,
            Err(std::env::VarError::NotPresent) => DEFAULT_MAX_CONNECTIONS,
            Err(error) => return Err(format!("read {MAX_CONNECTIONS_ENV}: {error}")),
        };
        let address = listener.local_addr().map_err(|e| e.to_string())?;
        let mut wake = address;
        if wake.ip().is_unspecified() {
            wake.set_ip(match wake.ip() {
                IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
                IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
            });
        }
        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = shutdown.clone();
        let accept_thread = thread::Builder::new()
            .name("granatum-keeper-rpc".into())
            .spawn(move || accept_loop(listener, handler, flag, max_connections))
            .map_err(|e| e.to_string())?;
        Ok(Self {
            endpoint: format!("tcp://{address}"),
            wake,
            shutdown,
            accept_thread: Some(accept_thread),
        })
    }
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}
impl Drop for RpcServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        // Wake blocking accept without periodic polling or a per-request timer.
        let _ = TcpStream::connect_timeout(&self.wake, Duration::from_secs(1));
        if let Some(thread) = self.accept_thread.take() {
            let _ = thread.join();
        }
    }
}
fn accept_loop(
    listener: TcpListener,
    handler: Arc<dyn RpcHandler>,
    shutdown: Arc<AtomicBool>,
    max_connections: usize,
) {
    let mut connections: Vec<(TcpStream, JoinHandle<()>)> = Vec::new();
    while !shutdown.load(Ordering::Acquire) {
        let stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        let mut i = 0;
        while i < connections.len() {
            if connections[i].1.is_finished() {
                let (_, worker) = connections.swap_remove(i);
                let _ = worker.join();
            } else {
                i += 1;
            }
        }
        if connections.len() >= max_connections {
            continue;
        }
        let control = match stream.try_clone() {
            Ok(stream) => stream,
            Err(_) => continue,
        };
        let handler = handler.clone();
        match thread::Builder::new()
            .name("granatum-keeper-rpc-connection".into())
            .spawn(move || handle_connection(stream, handler))
        {
            Ok(worker) => connections.push((control, worker)),
            Err(_) => break,
        }
    }
    // Persistent idle connections must not delay shutdown until their deadline.
    for (stream, _) in &connections {
        let _ = stream.shutdown(Shutdown::Both);
    }
    for (_, worker) in connections {
        let _ = worker.join();
    }
}
fn handle_connection(mut stream: TcpStream, handler: Arc<dyn RpcHandler>) {
    if stream.set_nonblocking(false).is_err() || stream.set_nodelay(true).is_err() {
        return;
    }
    let _ = stream.set_read_timeout(Some(DEFAULT_RPC_TIMEOUT));
    let _ = stream.set_write_timeout(Some(DEFAULT_RPC_TIMEOUT));
    loop {
        let bytes = match read_frame(&mut stream) {
            Ok(bytes) => bytes,
            Err(e) => {
                if e.kind() == io::ErrorKind::InvalidData {
                    let _ = write_response(&mut stream, Err(RpcError::Protocol(e.to_string())));
                }
                return;
            }
        };
        #[cfg(feature = "benchmarks")]
        let received_at = crate::support::commit_trace::now();
        let request = match decode::<RequestEnvelope>(&bytes) {
            Ok(e) if e.version == RPC_PROTOCOL_VERSION => e.request,
            Ok(e) => {
                let _ = write_response(
                    &mut stream,
                    Err(RpcError::Protocol(format!(
                        "unsupported request version {}",
                        e.version
                    ))),
                );
                return;
            }
            Err(e) => {
                let _ = write_response(&mut stream, Err(RpcError::Protocol(e)));
                return;
            }
        };
        #[cfg(feature = "benchmarks")]
        let trace = match &request {
            RpcRequest::AppendCommit { request, .. } => {
                Some((request.region_id, request.request_id))
            }
            _ => None,
        };
        #[cfg(feature = "benchmarks")]
        let decoded_at = crate::support::commit_trace::now();
        let response = handler.handle(request);
        #[cfg(feature = "benchmarks")]
        let handled_at = crate::support::commit_trace::now();
        let written = write_response(&mut stream, response);
        #[cfg(feature = "benchmarks")]
        if let Some(key) = trace {
            use crate::support::commit_trace::{self, RequestPhase};
            let end = commit_trace::now();
            commit_trace::request(
                key,
                RequestPhase::ServerDecode,
                received_at,
                decoded_at,
                None,
            );
            commit_trace::request(
                key,
                RequestPhase::ServerHandle,
                decoded_at,
                handled_at,
                None,
            );
            commit_trace::request(key, RequestPhase::ServerWrite, handled_at, end, None);
        }
        if written.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod pool_tests {
    use super::*;

    #[test]
    fn remote_compute_keeps_a_second_wave_reusable_and_bounds_idle_fds() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (_peer, _) = listener.accept().unwrap();
        let transport = TcpKeeperTransport::for_remote_compute();
        let pool = &transport.rpc_client().pool;
        for _ in 0..64 {
            pool.put("keeper", stream.try_clone().unwrap());
        }
        for _ in 0..64 {
            assert!(pool.take("keeper").is_some());
        }
        for _ in 0..140 {
            pool.put("keeper", stream.try_clone().unwrap());
        }
        assert_eq!(pool.idle.lock().unwrap().len(), 128);
        assert_eq!(TcpKeeperTransport::default().rpc_client().pool.max_idle, 32);
    }
}
