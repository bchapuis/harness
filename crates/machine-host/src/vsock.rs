//! How a host reaches a guest agent: Firecracker's `CONNECT <port>\n` →
//! `OK <port>\n` handshake, then frames of a `u32` little-endian length and a
//! body. A receive checks the length against its cap before it allocates.

use std::io;
use std::path::Path;

use serde_json::Value;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;

/// Connect to guest listener `port` through Firecracker's host-side socket.
pub async fn connect(uds: &Path, port: u32) -> io::Result<UnixStream> {
    let mut stream = UnixStream::connect(uds).await?;
    handshake(&mut stream, port).await?;
    Ok(stream)
}

/// The handshake alone, over any stream: the container mechanism reaches the
/// same agent through a relayed pipe.
pub(crate) async fn handshake(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    port: u32,
) -> io::Result<()> {
    stream
        .write_all(format!("CONNECT {port}\n").as_bytes())
        .await?;
    // Read to the newline and no further: what follows is frames.
    let mut line = Vec::new();
    loop {
        match stream.read_u8().await? {
            b'\n' => break,
            byte => line.push(byte),
        }
        if line.len() > 64 {
            return Err(io::Error::other("vsock handshake: oversized reply"));
        }
    }
    if !line.starts_with(b"OK ") {
        let reply = String::from_utf8_lossy(&line);
        return Err(io::Error::other(format!("vsock handshake: {reply}")));
    }
    Ok(())
}

pub async fn send_frame(stream: &mut (impl AsyncWrite + Unpin), body: &[u8]) -> io::Result<()> {
    stream.write_all(&(body.len() as u32).to_le_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await
}

/// Receive one frame of at most `cap` bytes.
pub async fn recv_frame(stream: &mut (impl AsyncRead + Unpin), cap: usize) -> io::Result<Vec<u8>> {
    let len = stream.read_u32_le().await? as usize;
    if len > cap {
        return Err(io::Error::other(format!(
            "frame of {len} bytes exceeds the {cap}-byte cap"
        )));
    }
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).await?;
    Ok(body)
}

pub async fn send_json(stream: &mut (impl AsyncWrite + Unpin), value: &Value) -> io::Result<()> {
    send_frame(stream, value.to_string().as_bytes()).await
}

pub async fn recv_json(stream: &mut (impl AsyncRead + Unpin), cap: usize) -> io::Result<Value> {
    let body = recv_frame(stream, cap).await?;
    serde_json::from_slice(&body).map_err(|e| io::Error::other(format!("bad frame: {e}")))
}
