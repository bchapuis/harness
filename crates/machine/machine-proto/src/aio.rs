//! The crate root's calls for a host on `tokio` (feature `tokio`), and the
//! machine protocol's three workspace exchanges as one call each.
//!
//! The agent is the guest owner's code (machine §10), so every read here is
//! capped before it allocates. Nothing here bounds an exchange in time: the
//! caller wraps the call in its own timeout.

use std::io;

use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;

use crate::ChannelKind;
use crate::Frame;
use crate::MAX_FRAME;
use crate::MAX_TAR;
use crate::TAR_CHUNK;
use crate::frame;

pub(crate) async fn write(stream: &mut (impl AsyncWrite + Unpin), body: &[u8]) -> io::Result<()> {
    stream.write_all(&frame::prefix(body)?).await?;
    stream.write_all(body).await?;
    stream.flush().await
}

/// Read one frame body of at most `cap` bytes.
pub(crate) async fn read(stream: &mut (impl AsyncRead + Unpin), cap: usize) -> io::Result<Vec<u8>> {
    let mut prefix = [0u8; 4];
    stream.read_exact(&mut prefix).await?;
    let mut body = vec![0u8; frame::body_len(prefix, cap)?];
    stream.read_exact(&mut body).await?;
    Ok(body)
}

/// Dial listener `port` over `stream`: Firecracker's host-side socket, or any
/// relay to a guest agent that answers as its muxer does
/// ([`answer_dial`](crate::answer_dial)).
pub async fn dial(stream: &mut (impl AsyncRead + AsyncWrite + Unpin), port: u32) -> io::Result<()> {
    stream.write_all(frame::dial_line(port).as_bytes()).await?;
    // Read to the newline and no further: what follows is frames.
    let mut line = Vec::new();
    loop {
        match stream.read_u8().await? {
            b'\n' => return frame::check_dial_answer(&line),
            byte => line.push(byte),
        }
        if line.len() > frame::LINE_MAX {
            return Err(frame::oversized_line());
        }
    }
}

/// Open a channel of `kind` on a dialed stream.
pub async fn open(stream: &mut (impl AsyncWrite + Unpin), kind: &ChannelKind) -> io::Result<()> {
    write(stream, &kind.header()).await
}

/// Read the header of the channel a host opened: a test's agent calls it.
pub async fn accept(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<ChannelKind> {
    ChannelKind::parse(&read(stream, MAX_FRAME).await?)
}

pub async fn send(stream: &mut (impl AsyncWrite + Unpin), frame: &Frame) -> io::Result<()> {
    write(stream, &frame.encode()).await
}

/// The next frame, as [`crate::recv`] gives it: an unknown one is skipped.
pub async fn recv(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Frame> {
    loop {
        if let Some(frame) = Frame::decode(&read(stream, MAX_FRAME).await?) {
            return Ok(frame);
        }
    }
}

/// Have the agent flush the guest's filesystems to its disk. `channel` is a
/// dialed stream, spent by the exchange, as for the two calls below.
pub async fn sync(mut channel: impl AsyncRead + AsyncWrite + Unpin) -> io::Result<()> {
    open(&mut channel, &ChannelKind::Sync).await?;
    finish(&mut channel).await.map(drop)
}

/// Replace the guest's `/workspace` with `tar`.
pub async fn ws_push(
    mut channel: impl AsyncRead + AsyncWrite + Unpin,
    tar: &[u8],
) -> io::Result<()> {
    open(&mut channel, &ChannelKind::WsPush).await?;
    for chunk in tar.chunks(TAR_CHUNK) {
        send(&mut channel, &Frame::Data(chunk.to_vec())).await?;
    }
    send(&mut channel, &Frame::Eof).await?;
    finish(&mut channel).await.map(drop)
}

/// The guest's `/workspace` as a tar of at most [`MAX_TAR`] bytes.
pub async fn ws_pull(mut channel: impl AsyncRead + AsyncWrite + Unpin) -> io::Result<Vec<u8>> {
    open(&mut channel, &ChannelKind::WsPull).await?;
    finish(&mut channel).await
}

/// Read an exchange to its exit status. Status 0 yields the data the agent
/// sent; any other is an error carrying its stderr. Data and stderr together
/// may not pass [`MAX_TAR`].
async fn finish(channel: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let (mut data, mut stderr) = (Vec::new(), Vec::new());
    loop {
        match recv(channel).await? {
            Frame::Data(bytes) => data.extend_from_slice(&bytes),
            Frame::Stderr(bytes) => stderr.extend_from_slice(&bytes),
            Frame::Eof => {}
            Frame::ExitStatus(0) => return Ok(data),
            Frame::ExitStatus(code) => {
                let stderr = String::from_utf8_lossy(&stderr);
                return Err(io::Error::other(format!("status {code}: {stderr}")));
            }
            _ => return Err(io::Error::other("unexpected frame")),
        }
        if data.len() + stderr.len() > MAX_TAR {
            return Err(crate::over_tar_cap());
        }
    }
}
