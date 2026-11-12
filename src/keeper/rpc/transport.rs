//! Persistent, bounded idle connections and a blocking, wakeable listener.
use super::*;
use std::collections::VecDeque;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, Shutdown, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::time::Instant;

const MAX_IDLE: usize = 32;
const MAX_UNARY_CONNECTIONS: usize = 128;
const MAX_APPEND_STREAMS: usize = 80;
const IDLE_LIFETIME: Duration = Duration::from_secs(15);

#[derive(Debug, Default)]
pub(super) struct ConnectionPool {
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
impl ConnectionPool {
    fn take(&self, endpoint: &str) -> Option<TcpStream> {
        let mut pool = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        pool.retain(|(_, used, _)| used.elapsed() < IDLE_LIFETIME);
        let position = pool.iter().rposition(|(key, _, _)| key == endpoint)?;
        pool.remove(position).map(|(_, _, stream)| stream)
    }
    pub(super) fn put(&self, endpoint: &str, stream: TcpStream) {
        let mut pool = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        while pool.len() >= MAX_IDLE {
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
            .spawn(move || accept_loop(listener, handler, flag))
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
fn accept_loop(listener: TcpListener, handler: Arc<dyn RpcHandler>, shutdown: Arc<AtomicBool>) {
    let mut connections: Vec<(TcpStream, JoinHandle<()>)> = Vec::new();
    let append_streams = Arc::new(tokio::sync::Semaphore::new(MAX_APPEND_STREAMS));
    let unary_connections = Arc::new(tokio::sync::Semaphore::new(MAX_UNARY_CONNECTIONS));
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
        if connections.len() >= MAX_UNARY_CONNECTIONS + MAX_APPEND_STREAMS {
            continue;
        }
        let control = match stream.try_clone() {
            Ok(stream) => stream,
            Err(_) => continue,
        };
        let handler = handler.clone();
        let append_streams = append_streams.clone();
        let unary_connections = unary_connections.clone();
        match thread::Builder::new()
            .name("granatum-keeper-rpc-connection".into())
            .spawn(move || handle_connection(stream, handler, append_streams, unary_connections))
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
fn handle_connection(
    mut stream: TcpStream,
    handler: Arc<dyn RpcHandler>,
    append_streams: Arc<tokio::sync::Semaphore>,
    unary_connections: Arc<tokio::sync::Semaphore>,
) {
    if stream.set_nonblocking(false).is_err() || stream.set_nodelay(true).is_err() {
        return;
    }
    let _ = stream.set_read_timeout(Some(DEFAULT_RPC_TIMEOUT));
    let _ = stream.set_write_timeout(Some(DEFAULT_RPC_TIMEOUT));
    let mut unary_slot = None;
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
        if let RpcRequest::RaftAppendStream {
            cluster_id,
            target,
            group,
        } = request
        {
            let stream = IncomingAppendStream::new(stream);
            if unary_slot.is_some() {
                stream.reject(RpcError::Protocol(
                    "Raft stream requires a fresh socket".into(),
                ));
                return;
            }
            match append_streams.try_acquire() {
                Ok(_slot) => handler.handle_append_stream(stream, &cluster_id, target, group),
                Err(_) => {
                    stream.reject(RpcError::Unavailable("Raft stream capacity reached".into()))
                }
            }
            return;
        }
        if unary_slot.is_none() {
            let Ok(slot) = unary_connections.try_acquire() else {
                return;
            };
            unary_slot = Some(slot);
        }
        if write_response(&mut stream, handler.handle(request)).is_err() {
            return;
        }
    }
}
