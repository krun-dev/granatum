//! Length-delimited frames for a full-duplex Keeper peer connection.
use super::*;
use socket2::{SockRef, TcpKeepalive};
use std::io::IoSlice;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub struct IncomingAppendStream(TcpStream);

impl IncomingAppendStream {
    pub(super) fn new(stream: TcpStream) -> Self {
        Self(stream)
    }

    pub(crate) fn accept(mut self) -> io::Result<tokio::net::TcpStream> {
        let keepalive = TcpKeepalive::new().with_time(Duration::from_secs(30));
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let keepalive = keepalive
            .with_interval(Duration::from_secs(10))
            .with_retries(3);
        SockRef::from(&self.0).set_tcp_keepalive(&keepalive)?;
        write_response(&mut self.0, Ok(RpcResponse::RaftPeer(Vec::new())))?;
        self.0.set_nonblocking(true)?;
        tokio::net::TcpStream::from_std(self.0)
    }

    pub(crate) fn reject(mut self, error: RpcError) {
        let _ = write_response(&mut self.0, Err(error));
    }
}

pub(crate) async fn open(
    endpoint: &str,
    request: RpcRequest,
) -> io::Result<Option<tokio::net::TcpStream>> {
    let address = endpoint.strip_prefix("tcp://").unwrap_or(endpoint);
    let mut socket = tokio::net::TcpStream::connect(address).await?;
    socket.set_nodelay(true)?;
    let payload = encode(&RequestEnvelope {
        version: RPC_PROTOCOL_VERSION,
        request,
    })
    .map_err(io::Error::other)?;
    write(&mut socket, &payload).await?;
    let reply = read_reply(&mut socket).await?;
    let reply: ResponseEnvelope = decode(&reply).map_err(io::Error::other)?;
    if reply.version != RPC_PROTOCOL_VERSION {
        return Ok(None);
    }
    match reply.response {
        Ok(RpcResponse::RaftPeer(bytes)) if bytes.is_empty() => Ok(Some(socket)),
        // The request variant is appended to the wire enum. Older peers send
        // a protocol error and close before any AppendEntries have been sent.
        Err(RpcError::Protocol(_)) => Ok(None),
        other => Err(io::Error::other(format!(
            "Raft stream handshake: {other:?}"
        ))),
    }
}

pub(crate) async fn write(socket: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    if bytes.len() > MAX_RPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Keeper RPC frame too large",
        ));
    }
    let header = (bytes.len() as u32).to_be_bytes();
    let written = socket
        .write_vectored(&[IoSlice::new(&header), IoSlice::new(bytes)])
        .await?;
    if written == 0 {
        return Err(io::ErrorKind::WriteZero.into());
    }
    if written < header.len() {
        socket.write_all(&header[written..]).await?;
    }
    socket
        .write_all(&bytes[written.saturating_sub(header.len())..])
        .await
}

pub(crate) async fn read_request_length(
    socket: &mut (impl AsyncRead + Unpin),
) -> io::Result<usize> {
    let mut header = [0; 4];
    let received = socket.read(&mut header).await?;
    if received == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    if received < header.len() {
        tokio::time::timeout(
            DEFAULT_RPC_TIMEOUT,
            socket.read_exact(&mut header[received..]),
        )
        .await
        .map_err(io::Error::other)??;
    }
    let length = u32::from_be_bytes(header) as usize;
    if length > MAX_RPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Keeper RPC frame too large",
        ));
    }
    Ok(length)
}

pub(crate) async fn read_body(
    socket: &mut (impl AsyncRead + Unpin),
    length: usize,
) -> io::Result<Vec<u8>> {
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).await?;
    Ok(bytes)
}

pub(crate) async fn read_reply(socket: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let length = socket.read_u32().await? as usize;
    if length > 4096 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft stream response too large",
        ));
    }
    read_body(socket, length).await
}
