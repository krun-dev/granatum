//! Persistent, bounded idle connections and an async Tokio listener.
use super::*;
use std::collections::VecDeque;
use std::net::TcpListener;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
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
    negotiated_version: u16,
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

    pub(super) fn take(&self, endpoint: &str) -> Option<(TcpStream, Duration, u16)> {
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
        Some((entry.stream, entry.timeout, entry.negotiated_version))
    }

    #[cfg(test)]
    pub(super) fn put(&self, endpoint: &str, stream: TcpStream) {
        self.put_with_timeout(endpoint, stream, DEFAULT_RPC_TIMEOUT, RPC_PROTOCOL_VERSION);
    }

    pub(super) fn put_with_timeout(
        &self,
        endpoint: &str,
        stream: TcpStream,
        timeout: Duration,
        negotiated_version: u16,
    ) {
        let mut pool = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        while pool.len() >= self.max_idle {
            pool.pop_front();
        }
        pool.push_back(PooledStream {
            endpoint: endpoint.to_string(),
            used: Instant::now(),
            timeout,
            stream,
            negotiated_version,
        });
    }
}

pub(super) fn exchange<C: Serialize>(
    client: &RpcClient,
    endpoint: &str,
    request: &RpcRequest<C>,
    mutation: bool,
) -> Result<(TcpStream, u16, Vec<u8>), RpcError> {
    client.pool.calls.fetch_add(1, Ordering::Relaxed);
    let cached = client.pool.take(endpoint);
    let reused = cached.is_some();
    if reused {
        client.pool.reused.fetch_add(1, Ordering::Relaxed);
    } else {
        client.pool.connects.fetch_add(1, Ordering::Relaxed);
    }
    let (mut stream, mut current_timeout, version) = match cached {
        Some(entry) => entry,
        None => {
            let (stream, version) = connect_authenticated(client, endpoint)?;
            (stream, client.timeout, version)
        }
    };
    let transfer = |stream: &mut TcpStream,
                    current_timeout: &mut Duration,
                    version: u16|
     -> Result<Vec<u8>, RpcError> {
        if *current_timeout != client.timeout {
            stream
                .set_read_timeout(Some(client.timeout))
                .and_then(|_| stream.set_write_timeout(Some(client.timeout)))
                .map_err(|e| RpcError::Unavailable(format!("configure {endpoint}: {e}")))?;
            *current_timeout = client.timeout;
        }
        let framed_payload =
            encode_framed(&RequestEnvelope { version, request }).map_err(RpcError::Protocol)?;
        stream
            .write_all(&framed_payload)
            .map_err(|e| post_connect_error(endpoint, mutation, "write request", e))?;
        read_frame(stream).map_err(|e| post_connect_error(endpoint, mutation, "read response", e))
    };
    match transfer(&mut stream, &mut current_timeout, version) {
        Ok(bytes) => Ok((stream, version, bytes)),
        // Only reads can be transparently retried after an idle socket closes.
        // Mutations retain OutcomeUnknown and use the existing receipt protocol.
        Err(_) if reused && !mutation => {
            client.pool.connects.fetch_add(1, Ordering::Relaxed);
            let (mut stream, version) = connect_authenticated(client, endpoint)?;
            let mut timeout = client.timeout;
            let bytes = transfer(&mut stream, &mut timeout, version)?;
            Ok((stream, version, bytes))
        }
        Err(error) => Err(error),
    }
}

fn connect_authenticated(client: &RpcClient, endpoint: &str) -> Result<(TcpStream, u16), RpcError> {
    if client.min_version > client.max_version {
        return Err(RpcError::Protocol(
            "invalid client RPC protocol version range".into(),
        ));
    }
    let mut stream = connect(endpoint, client.timeout)?;
    let mut version = client.min_version;
    if client.auth_token.is_some() || client.min_version != client.max_version {
        let framed = encode_framed(&RequestEnvelope {
            version: client.min_version,
            request: RpcRequest::<AppendCommitRequest>::Hello {
                min_version: client.min_version,
                max_version: client.max_version,
                token: client.auth_token.clone(),
            },
        })
        .map_err(RpcError::Protocol)?;
        stream
            .write_all(&framed)
            .map_err(|e| RpcError::Unavailable(format!("write hello to {endpoint}: {e}")))?;
        let bytes = read_frame(&mut stream)
            .map_err(|e| RpcError::Unavailable(format!("read hello from {endpoint}: {e}")))?;
        let response: ResponseEnvelope = decode(&bytes).map_err(RpcError::Protocol)?;
        match response.response? {
            RpcResponse::Hello {
                version: selected,
                min_version,
                max_version,
            } => {
                let expected = negotiate_version(
                    client.min_version,
                    client.max_version,
                    min_version,
                    max_version,
                )?;
                if selected != expected || response.version != selected {
                    return Err(RpcError::Protocol("invalid hello response version".into()));
                }
                version = selected;
            }
            _ => return Err(RpcError::Protocol("invalid hello response".into())),
        }
    }
    Ok((stream, version))
}

pub struct RpcServer {
    endpoint: String,
    shutdown: tokio::sync::watch::Sender<bool>,
    handle: tokio::runtime::Handle,
    accept_task: tokio::task::JoinHandle<()>,
    // Standalone servers own their runtime. Keeper nodes supply their own handle.
    owned_runtime: Option<tokio::runtime::Runtime>,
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
        Self::bind_with_auth(
            address,
            handler,
            auth::RpcAuthKeys::from_env()?.map(Arc::new),
        )
    }
    pub fn start_with_auth(
        handler: Arc<dyn RpcHandler>,
        keys: Option<Arc<auth::RpcAuthKeys>>,
    ) -> Result<Self, String> {
        Self::bind_with_auth("127.0.0.1:0", handler, keys)
    }
    pub fn bind_with_auth(
        address: &str,
        handler: Arc<dyn RpcHandler>,
        keys: Option<Arc<auth::RpcAuthKeys>>,
    ) -> Result<Self, String> {
        Self::bind_with_versions(
            address,
            handler,
            keys,
            RPC_MIN_PROTOCOL_VERSION,
            RPC_MAX_PROTOCOL_VERSION,
        )
    }
    #[cfg(test)]
    pub(super) fn start_with_versions(
        handler: Arc<dyn RpcHandler>,
        min: u16,
        max: u16,
    ) -> Result<Self, String> {
        Self::bind_with_versions("127.0.0.1:0", handler, None, min, max)
    }
    fn bind_with_versions(
        address: &str,
        handler: Arc<dyn RpcHandler>,
        keys: Option<Arc<auth::RpcAuthKeys>>,
        min: u16,
        max: u16,
    ) -> Result<Self, String> {
        if min > max {
            return Err("invalid server RPC protocol version range".into());
        }
        let listener =
            TcpListener::bind(address).map_err(|e| format!("bind Keeper RPC at {address}: {e}"))?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|e| format!("start Keeper RPC runtime: {e}"))?;
        let mut server = Self::from_listener_with_auth(
            listener,
            handler,
            runtime.handle().clone(),
            keys,
            min,
            max,
        );
        match &mut server {
            Ok(server) => server.owned_runtime = Some(runtime),
            Err(_) => runtime.shutdown_background(),
        }
        server
    }

    /// Run the RPC listener directly on the Keeper's Tokio runtime so hundreds
    /// or thousands of persistent Compute/Peer TCP connections run as lightweight
    /// async tasks with zero OS-thread-per-connection overhead.
    pub(crate) fn from_listener_on_runtime(
        listener: TcpListener,
        handler: Arc<dyn RpcHandler>,
        handle: tokio::runtime::Handle,
    ) -> Result<Self, String> {
        Self::from_listener_with_auth(
            listener,
            handler,
            handle,
            auth::RpcAuthKeys::from_env()?.map(Arc::new),
            RPC_MIN_PROTOCOL_VERSION,
            RPC_MAX_PROTOCOL_VERSION,
        )
    }
    fn from_listener_with_auth(
        listener: TcpListener,
        handler: Arc<dyn RpcHandler>,
        handle: tokio::runtime::Handle,
        keys: Option<Arc<auth::RpcAuthKeys>>,
        min: u16,
        max: u16,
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
            keys,
            min,
            max,
        ));
        Ok(Self {
            endpoint: format!("tcp://{address}"),
            shutdown: shutdown_tx,
            handle,
            accept_task,
            owned_runtime: None,
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}
impl Drop for RpcServer {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
        if tokio::runtime::Handle::try_current().is_ok() {
            self.accept_task.abort();
            if let Some(runtime) = self.owned_runtime.take() {
                runtime.shutdown_background();
            }
        } else {
            self.handle.block_on(async {
                let _ = tokio::time::timeout(Duration::from_secs(2), &mut self.accept_task).await;
            });
        }
    }
}

async fn async_accept_loop(
    listener: tokio::net::TcpListener,
    handler: Arc<dyn RpcHandler>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    max_connections: usize,
    keys: Option<Arc<auth::RpcAuthKeys>>,
    min: u16,
    max: u16,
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
                let keys = keys.clone();
                tasks.spawn(async move {
                    let _permit = permit;
                    handle_connection_async(stream, handler, conn_shutdown, keys, min, max).await;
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
    version: u16,
    response: Result<RpcResponse, RpcError>,
) -> io::Result<()> {
    let framed = encode_response_framed(version, response)?;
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
    keys: Option<Arc<auth::RpcAuthKeys>>,
    min: u16,
    max: u16,
) {
    let mut negotiated_version = None;
    let mut conn_scope = None;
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
                    let _ = write_response_async(
                        &mut stream,
                        negotiated_version.unwrap_or(min),
                        Err(RpcError::Protocol(e.to_string())),
                    )
                    .await;
                }
                return;
            }
        };
        let request = match decode::<RequestEnvelope>(&buf[..len]) {
            Ok(e) if (min..=max).contains(&e.version) => {
                negotiated_version.get_or_insert(e.version);
                e.request
            }
            Ok(e) => {
                let _ = write_response_async(
                    &mut stream,
                    negotiated_version.unwrap_or(min),
                    Err(RpcError::Protocol(format!(
                        "unsupported request version {}",
                        e.version
                    ))),
                )
                .await;
                return;
            }
            Err(e) => {
                let _ = write_response_async(
                    &mut stream,
                    negotiated_version.unwrap_or(min),
                    Err(RpcError::Protocol(e)),
                )
                .await;
                return;
            }
        };
        if buf.capacity() > 1024 * 1024 {
            buf = Vec::with_capacity(8192);
        }
        let response = match request {
            RpcRequest::Hello {
                min_version,
                max_version,
                token,
            } => match negotiate_version(min_version, max_version, min, max) {
                Err(error) => Err(error),
                Ok(version) => {
                    let scope = if let Some(keys) = &keys {
                        token
                            .as_deref()
                            .and_then(|token| {
                                auth::now_secs()
                                    .ok()
                                    .and_then(|now| keys.verify(token, now).ok())
                            })
                            .map(Some)
                            .ok_or_else(|| RpcError::Rejected("RPC authentication failed".into()))
                    } else {
                        Ok(None)
                    };
                    match scope {
                        Ok(scope) => {
                            conn_scope = scope;
                            negotiated_version = Some(version);
                            Ok(RpcResponse::Hello {
                                version,
                                min_version: min,
                                max_version: max,
                            })
                        }
                        Err(error) => {
                            conn_scope = None;
                            Err(error)
                        }
                    }
                }
            },
            RpcRequest::Authenticate { token } => {
                if let Some(keys) = &keys {
                    match auth::now_secs().and_then(|now| keys.verify(&token, now)) {
                        Ok(scope) => {
                            conn_scope = Some(scope);
                            Ok(RpcResponse::Authenticated)
                        }
                        Err(_) => {
                            conn_scope = None;
                            Err(RpcError::Rejected("RPC authentication failed".into()))
                        }
                    }
                } else {
                    Ok(RpcResponse::Authenticated)
                }
            }
            request => {
                let authorization = if keys.is_some() {
                    match &conn_scope {
                        Some(scope) => auth::authorize(scope, &request),
                        None => Err(RpcError::Rejected("RPC authentication required".into())),
                    }
                } else {
                    Ok(())
                };
                match authorization {
                    Ok(()) => handler.clone().handle_async(request).await,
                    Err(error) => Err(error),
                }
            }
        };
        let written =
            write_response_async(&mut stream, negotiated_version.unwrap_or(min), response).await;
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
