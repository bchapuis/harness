//! How a host reaches a listener inside a microVM: Firecracker's host-side
//! Unix socket, dialed with the handshake its muxer answers
//! ([`machine_proto::aio::dial`]). What the stream then carries is the
//! protocol of whichever agent listens (`machine_proto`).

use std::io;
use std::path::Path;

use tokio::net::UnixStream;

/// Connect to guest listener `port` through Firecracker's host-side socket.
pub async fn connect(uds: &Path, port: u32) -> io::Result<UnixStream> {
    let mut stream = UnixStream::connect(uds).await?;
    machine_proto::aio::dial(&mut stream, port).await?;
    Ok(stream)
}
