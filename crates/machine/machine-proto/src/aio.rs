//! The crate root's calls for a host on `tokio` (feature `tokio`), and three
//! exchanges as one call each: a workspace push, a workspace pull, and a
//! command run to its end.
//!
//! The guest is the guest owner's code (machine §10), so every read here is
//! capped before it allocates. Nothing here bounds an exchange in time: the
//! caller wraps the call in its own timeout.

use std::io;

use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;

use crate::ChannelRequest;
use crate::Frame;
use crate::MAX_FRAME_BYTES;
use crate::MAX_TAR_BYTES;
use crate::TAR_CHUNK_BYTES;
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
/// relay to a guest that answers as its muxer does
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
        if line.len() > frame::MAX_LINE_BYTES {
            return Err(frame::oversized_line());
        }
    }
}

/// Open a channel of `kind` on a dialed stream.
pub async fn open(stream: &mut (impl AsyncWrite + Unpin), kind: &ChannelRequest) -> io::Result<()> {
    write(stream, &kind.header()).await
}

/// Read the header of the channel a host opened: a test's guest calls it.
pub async fn accept(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<ChannelRequest> {
    ChannelRequest::parse(&read(stream, MAX_FRAME_BYTES).await?)
}

pub async fn send(stream: &mut (impl AsyncWrite + Unpin), frame: &Frame) -> io::Result<()> {
    write(stream, &frame.encode()).await
}

/// The next frame, as [`crate::recv`] gives it: an unknown one is skipped.
pub async fn recv(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Frame> {
    loop {
        if let Some(frame) = Frame::decode(&read(stream, MAX_FRAME_BYTES).await?) {
            return Ok(frame);
        }
    }
}

/// Why an exchange with a guest failed. Only a transport failure says the
/// machine, or its guest, is lost.
#[derive(Debug)]
pub enum ExchangeError {
    /// The guest answered that it could not do it, with its reason. The guest
    /// is as it was.
    Refused(String),
    /// The channel failed, or the guest sent what the protocol does not
    /// allow.
    Transport(io::Error),
}

impl std::fmt::Display for ExchangeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExchangeError::Refused(e) => write!(f, "guest: {e}"),
            ExchangeError::Transport(e) => write!(f, "{e}"),
        }
    }
}

impl From<io::Error> for ExchangeError {
    fn from(e: io::Error) -> ExchangeError {
        ExchangeError::Transport(e)
    }
}

/// Replace the guest's `/workspace` with `tar`. `channel` is a dialed stream,
/// spent by the exchange, as for the two calls below.
pub async fn workspace_push(
    mut channel: impl AsyncRead + AsyncWrite + Unpin,
    tar: &[u8],
) -> Result<(), ExchangeError> {
    let sent = async {
        open(&mut channel, &ChannelRequest::WorkspacePush).await?;
        for chunk in tar.chunks(TAR_CHUNK_BYTES) {
            send(&mut channel, &Frame::Data(chunk.to_vec())).await?;
        }
        send(&mut channel, &Frame::Eof).await
    };
    let sent = sent.await;
    let answer = finish(&mut channel, false).await.map(drop);
    match (sent, answer) {
        // A guest that refuses midway closes the channel behind its answer.
        (Err(_), Err(ExchangeError::Refused(e))) => Err(ExchangeError::Refused(e)),
        (Err(e), _) => Err(e.into()),
        (Ok(()), answer) => answer,
    }
}

/// The guest's `/workspace` as a tar of at most [`MAX_TAR_BYTES`] bytes.
pub async fn workspace_pull(
    mut channel: impl AsyncRead + AsyncWrite + Unpin,
) -> Result<Vec<u8>, ExchangeError> {
    open(&mut channel, &ChannelRequest::WorkspacePull).await?;
    finish(&mut channel, true).await
}

/// Read a workspace exchange to its exit status. Status 0 yields the data the
/// guest sent, which `Eof` must have ended if a tar was `expected`; any other is
/// a refusal carrying its stderr. Data and stderr together may not pass
/// [`MAX_TAR_BYTES`].
async fn finish(
    channel: &mut (impl AsyncRead + Unpin),
    expected: bool,
) -> Result<Vec<u8>, ExchangeError> {
    let (mut data, mut stderr) = (Vec::new(), Vec::new());
    let mut whole = !expected;
    loop {
        match recv(channel).await? {
            Frame::Data(bytes) => data.extend_from_slice(&bytes),
            Frame::Stderr(bytes) => stderr.extend_from_slice(&bytes),
            Frame::Eof => whole = true,
            Frame::ExitStatus(0) if whole => return Ok(data),
            Frame::ExitStatus(0) => {
                return Err(io::Error::other("the guest's tar has no end").into());
            }
            Frame::ExitStatus(_) => {
                let stderr = String::from_utf8_lossy(&stderr);
                return Err(ExchangeError::Refused(stderr.into_owned()));
            }
            _ => return Err(io::Error::other("unexpected frame").into()),
        }
        if data.len() + stderr.len() > MAX_TAR_BYTES {
            return Err(crate::over_tar_cap().into());
        }
    }
}

/// What a command left when it ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    /// The command's exit code: 255 when a signal ended it, 127 when it could
    /// not start.
    pub status: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// Run `argv` in the guest, with no input, to its end. Each output stream is
/// kept up to `cap` bytes and read on past that, so a command that prints
/// without end costs the host no memory.
pub async fn exec(
    mut channel: impl AsyncRead + AsyncWrite + Unpin,
    argv: Vec<String>,
    cap: usize,
) -> io::Result<Output> {
    let env = Vec::new();
    open(&mut channel, &ChannelRequest::Exec { argv, env }).await?;
    send(&mut channel, &Frame::Eof).await?;
    let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
    let keep = |kept: &mut Vec<u8>, bytes: &[u8]| {
        let room = cap.saturating_sub(kept.len());
        kept.extend_from_slice(&bytes[..bytes.len().min(room)]);
    };
    loop {
        match recv(&mut channel).await? {
            Frame::Data(bytes) => keep(&mut stdout, &bytes),
            Frame::Stderr(bytes) => keep(&mut stderr, &bytes),
            Frame::ExitStatus(status) => {
                return Ok(Output {
                    status,
                    stdout,
                    stderr,
                });
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::DuplexStream;

    use super::*;

    /// A channel whose guest has already sent `frames`, and the guest's end,
    /// which a test drops for a guest that went away.
    async fn answered(frames: &[Frame]) -> (DuplexStream, DuplexStream) {
        let (host, mut guest) = tokio::io::duplex(1024 * 1024);
        for frame in frames {
            send(&mut guest, frame).await.expect("guest frame");
        }
        (host, guest)
    }

    #[tokio::test]
    async fn an_exec_sends_no_input_and_keeps_each_stream_to_its_cap() {
        let (host, mut guest) = answered(&[
            Frame::Data(b"abcdef".to_vec()),
            Frame::Stderr(b"uvwxyz".to_vec()),
            Frame::Data(b"ghi".to_vec()),
            Frame::ExitStatus(3),
        ])
        .await;
        let argv = vec!["/bin/sh".to_string(), "-c".to_string(), "x".to_string()];
        let output = exec(host, argv.clone(), 4).await.expect("exec");
        assert_eq!(output.status, 3);
        assert_eq!(output.stdout, b"abcd");
        assert_eq!(output.stderr, b"uvwx");

        let env = Vec::new();
        let header = accept(&mut guest).await.expect("header");
        assert_eq!(header, ChannelRequest::Exec { argv, env });
        assert_eq!(recv(&mut guest).await.expect("the input's end"), Frame::Eof);
    }

    #[tokio::test]
    async fn a_pull_returns_the_guests_data() {
        let frames = [
            Frame::Data(b"ta".to_vec()),
            Frame::Data(b"r".to_vec()),
            Frame::Eof,
            Frame::ExitStatus(0),
        ];
        let (host, _guest) = answered(&frames).await;
        assert_eq!(workspace_pull(host).await.expect("pull"), b"tar");
    }

    #[tokio::test]
    async fn only_a_status_from_the_guest_is_a_refusal() {
        let refusal = [Frame::Stderr(b"too large".to_vec()), Frame::ExitStatus(1)];
        let (host, _guest) = answered(&refusal).await;
        let refused = workspace_pull(host).await;
        assert!(
            matches!(&refused, Err(ExchangeError::Refused(e)) if e == "too large"),
            "{refused:?}"
        );
        let (host, _guest) = answered(&refusal).await;
        let refused = workspace_push(host, b"tar").await;
        assert!(
            matches!(refused, Err(ExchangeError::Refused(_))),
            "{refused:?}"
        );

        // A guest that refuses midway, and reads no more.
        let (host, mut guest) = tokio::io::duplex(1024);
        let refusing = async move {
            for frame in &refusal {
                send(&mut guest, frame).await.expect("guest frame");
            }
        };
        let tar = vec![0; 1024 * 1024];
        let (refused, ()) = tokio::join!(workspace_push(host, &tar), refusing);
        assert!(
            matches!(refused, Err(ExchangeError::Refused(_))),
            "{refused:?}"
        );

        // A status with no end of the data before it.
        let cut = [Frame::Data(b"half".to_vec()), Frame::ExitStatus(0)];
        let (host, _guest) = answered(&cut).await;
        let cut = workspace_pull(host).await;
        assert!(matches!(cut, Err(ExchangeError::Transport(_))), "{cut:?}");

        // A guest that went away before it reported.
        let (host, guest) = answered(&[Frame::Data(b"half".to_vec())]).await;
        drop(guest);
        let cut = workspace_pull(host).await;
        assert!(matches!(cut, Err(ExchangeError::Transport(_))), "{cut:?}");
        let (host, guest) = answered(&[]).await;
        drop(guest);
        let cut = exec(host, Vec::new(), 16).await;
        assert!(cut.is_err(), "{cut:?}");
    }
}
