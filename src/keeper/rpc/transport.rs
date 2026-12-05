//! Persistent, bounded idle connections and an async Tokio listener (with sync fallback).
use super::*;
use std::collections::VecDeque;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, Shutdown, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DEFAULT_MAX_IDLE: usize = 32;
const DEFAULT_MAX_CONNECTIONS: usize = 4096;
const MAX_CONNECTIONS_ENV: &str = "GRANATUM_KEEPER_RPC_MAX_CONNECTIONS";
const IDLE_LIFETIME: Duration = Duration::from_secs(15);

#[derive(Debug)]
struct PooledStream {
    endpoint: String,
    used: Instant,
    timeout: Duration,
    stream: TcpStream,
}

#[derive(Debug)]
pub(super) struct ConnectionPool {
    max_idle: usize,
    idle: Mutex<VecDeque<PooledStream>>,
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

    fn take(&self, endpoint: &str) -> Option<(TcpStream, Duration)> {
        let now = Instant::now();
        let mut pool = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        while let Some(front) = pool.front() {
            if now.saturating_duration_since(front.used) >= IDLE_LIFETIME {
                pool.pop_front();
            } else {
                break;
            }
        }
        let position = pool.iter().rposition(|entry| entry.endpoint == endpoint)?;
        let entry = pool.remove(position)?;
        if now.saturating_duration_since(entry.used) >= IDLE_LIFETIME {
            return None;
        }
        Some((entry.stream, entry.timeout))
    }

    #[cfg(test)]
    pub(super) fn put(&self, endpoint: &str, stream: TcpStream) {
        self.put_with_timeout(endpoint, stream, DEFAULT_RPC_TIMEOUT);
    }

    pub(super) fn put_with_timeout(&self, endpoint: &str, stream: TcpStream, timeout: Duration) {
        let mut pool = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        while pool.len() >= self.max_idle {
            pool.pop_front();
        }
        pool.push_back(PooledStream {
            endpoint: endpoint.to_string(),
            used: Instant::now(),
            timeout,
            stream,
        });
    }
}

pub(super) fn exchange(
    client: &RpcClient,
    endpoint: &str,
    framed_payload: &[u8],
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
    let (mut stream, mut current_timeout) = match cached {
        Some((stream, timeout)) => (stream, timeout),
        None => (connect(endpoint, client.timeout)?, client.timeout),
    };
    let transfer = |stream: &mut TcpStream,
                    current_timeout: &mut Duration|
     -> Result<Vec<u8>, RpcError> {
        if *current_timeout != client.timeout {
            stream
                .set_read_timeout(Some(client.timeout))
                .and_then(|_| stream.set_write_timeout(Some(client.timeout)))
                .map_err(|e| RpcError::Unavailable(format!("configure {endpoint}: {e}")))?;
            *current_timeout = client.timeout;
        }
        stream
            .write_all(framed_payload)
            .map_err(|e| post_connect_error(endpoint, mutation, "write request", e))?;
        read_frame(stream).map_err(|e| post_connect_error(endpoint, mutation, "read response", e))
    };
    match transfer(&mut stream, &mut current_timeout) {
        Ok(bytes) => Ok((stream, bytes)),
        // Only reads can be transparently retried after an idle socket closes.
        // Mutations retain OutcomeUnknown and use the existing receipt protocol.
        Err(_) if reused && !mutation => {
            client.pool.connects.fetch_add(1, Ordering::Relaxed);
            let mut stream = connect(endpoint, client.timeout)?;
            let mut timeout = client.timeout;
            let bytes = transfer(&mut stream, &mut timeout)?;
            Ok((stream, bytes))
        }
        Err(error) => Err(error),
    }
}

enum ServerBackend {
    Blocking {
        wake: SocketAddr,
        shutdown: Arc<AtomicBool>,
        accept_thread: Option<JoinHandle<()>>,
    },
    Async {
        shutdown: Option<tokio::sync::watch::Sender<bool>>,
        handle: tokio::runtime::Handle,
        accept_task: Option<tokio::task::JoinHandle<()>>,
    },
}

pub struct RpcServer {
    endpoint: String,
    backend: ServerBackend,
}
impl fmt::Debug for RpcServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcServer")
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

fn parse_max_connections() -> Result<usize, String> {
    match std::env::var(MAX_CONNECTIONS_ENV) {
        Ok(value) => value
            .parse::<usize>()
            .ok()
            .filter(|&limit| limit > 0)
            .ok_or_else(|| format!("{MAX_CONNECTIONS_ENV} must be a positive integer")),
        Err(std::env::VarError::NotPresent) => Ok(DEFAULT_MAX_CONNECTIONS),
        Err(error) => Err(format!("read {MAX_CONNECTIONS_ENV}: {error}")),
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
        let max_connections = parse_max_connections()?;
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
            backend: ServerBackend::Blocking {
                wake,
                shutdown,
                accept_thread: Some(accept_thread),
            },
        })
    }

    /// Run the RPC listener directly on the Keeper's Tokio runtime so hundreds
    /// or thousands of persistent Compute/Peer TCP connections run as lightweight
    /// async tasks with zero OS-thread-per-connection overhead.
    pub(crate) fn from_listener_on_runtime(
        listener: TcpListener,
        handler: Arc<dyn RpcHandler>,
        handle: tokio::runtime::Handle,
    ) -> Result<Self, String> {
        let max_connections = parse_max_connections()?;
        let address = listener.local_addr().map_err(|e| e.to_string())?;
        listener
            .set_nonblocking(true)
            .map_err(|e| format!("configure nonblocking Keeper RPC listener: {e}"))?;
        let listener = {
            let _guard = handle.enter();
            tokio::net::TcpListener::from_std(listener)
                .map_err(|e| format!("register Keeper RPC listener with Tokio: {e}"))?
        };
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let accept_task = handle.spawn(async_accept_loop(
            listener,
            handler,
            shutdown_rx,
            max_connections,
        ));
        Ok(Self {
            endpoint: format!("tcp://{address}"),
            backend: ServerBackend::Async {
                shutdown: Some(shutdown_tx),
                handle,
                accept_task: Some(accept_task),
            },
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}
impl Drop for RpcServer {
    fn drop(&mut self) {
        match &mut self.backend {
            ServerBackend::Blocking {
                wake,
                shutdown,
                accept_thread,
            } => {
                shutdown.store(true, Ordering::Release);
                // Wake blocking accept without periodic polling or a per-request timer.
                let _ = TcpStream::connect_timeout(wake, Duration::from_secs(1));
                if let Some(thread) = accept_thread.take() {
                    let _ = thread.join();
                }
            }
            ServerBackend::Async {
                shutdown,
                handle,
                accept_task,
            } => {
                if let Some(tx) = shutdown.take() {
                    let _ = tx.send(true);
                }
                if let Some(task) = accept_task.take() {
                    if tokio::runtime::Handle::try_current().is_ok() {
                        task.abort();
                    } else {
                        handle.block_on(async {
                            let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
                        });
                    }
                }
            }
        }
    }
}

async fn async_accept_loop(
    listener: tokio::net::TcpListener,
    handler: Arc<dyn RpcHandler>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    max_connections: usize,
) {
    let permits = Arc::new(tokio::sync::Semaphore::new(max_connections));
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        while tasks.try_join_next().is_some() {}
        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                };
                if *shutdown.borrow() {
                    break;
                }
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    continue;
                };
                let handler = handler.clone();
                let conn_shutdown = shutdown.clone();
                tasks.spawn(async move {
                    let _permit = permit;
                    handle_connection_async(stream, handler, conn_shutdown).await;
                });
            }
        }
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

async fn read_frame_async(
    stream: &mut tokio::net::TcpStream,
    buf: &mut Vec<u8>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> io::Result<Option<usize>> {
    let mut header = [0_u8; 4];
    tokio::select! {
        biased;
        _ = shutdown.changed() => {
            if *shutdown.borrow_and_update() {
                return Ok(None);
            }
            return Err(io::Error::new(io::ErrorKind::Interrupted, "shutdown signal"));
        }
        res = tokio::time::timeout(DEFAULT_RPC_TIMEOUT, stream.read_exact(&mut header)) => {
            match res {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err(io::Error::new(io::ErrorKind::TimedOut, "RPC read timeout")),
            }
        }
    }
    let length = u32::from_be_bytes(header) as usize;
    if length > MAX_RPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Keeper RPC frame exceeds 64 MiB",
        ));
    }
    if buf.len() < length {
        buf.resize(length, 0);
    }
    match tokio::time::timeout(DEFAULT_RPC_TIMEOUT, stream.read_exact(&mut buf[..length])).await {
        Ok(Ok(_)) => Ok(Some(length)),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "RPC payload read timeout",
        )),
    }
}

async fn write_response_async(
    stream: &mut tokio::net::TcpStream,
    response: Result<RpcResponse, RpcError>,
) -> io::Result<()> {
    let framed = encode_response_framed(response)?;
    match tokio::time::timeout(DEFAULT_RPC_TIMEOUT, stream.write_all(&framed)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "RPC write timeout")),
    }
}

async fn handle_connection_async(
    mut stream: tokio::net::TcpStream,
    handler: Arc<dyn RpcHandler>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    if stream.set_nodelay(true).is_err() {
        return;
    }
    let mut buf = Vec::with_capacity(8192);
    loop {
        let len = match read_frame_async(&mut stream, &mut buf, &mut shutdown).await {
            Ok(Some(len)) => len,
            Ok(None) => return,
            Err(e) => {
                if e.kind() == io::ErrorKind::InvalidData {
                    let _ =
                        write_response_async(&mut stream, Err(RpcError::Protocol(e.to_string())))
                            .await;
                }
                return;
            }
        };
        #[cfg(feature = "benchmarks")]
        let received_at = crate::support::commit_trace::now();
        let request = match decode::<RequestEnvelope>(&buf[..len]) {
            Ok(e) if e.version == RPC_PROTOCOL_VERSION => e.request,
            Ok(e) => {
                let _ = write_response_async(
                    &mut stream,
                    Err(RpcError::Protocol(format!(
                        "unsupported request version {}",
                        e.version
                    ))),
                )
                .await;
                return;
            }
            Err(e) => {
                let _ = write_response_async(&mut stream, Err(RpcError::Protocol(e))).await;
                return;
            }
        };
        if buf.capacity() > 1024 * 1024 {
            buf = Vec::with_capacity(8192);
        }
        #[cfg(feature = "benchmarks")]
        let trace = match &request {
            RpcRequest::AppendCommit { request, .. } => {
                Some((request.region_id, request.request_id))
            }
            _ => None,
        };
        #[cfg(feature = "benchmarks")]
        let decoded_at = crate::support::commit_trace::now();
        let response = handler.clone().handle_async(request).await;
        #[cfg(feature = "benchmarks")]
        let handled_at = crate::support::commit_trace::now();
        let written = write_response_async(&mut stream, response).await;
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
