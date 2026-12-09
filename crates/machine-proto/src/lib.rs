//! The machine guest-agent wire protocol (machine §3.3), defined once for its
//! three peers: the front door's relay, the machine's workspace sync, and the
//! guest agent (`guest/machine-agent`, a path dependency).
//!
//! One stream carries one channel: a header frame naming the [`ChannelKind`],
//! then [`Frame`]s. Every frame is a `u32` little-endian length and a body.
//! The framing here blocks, so the guest needs no async runtime;
//! `machine_host::vsock` holds the async twin.

use std::io;

use serde::Deserialize;
use serde::Serialize;

/// The vsock port the agent listens on.
pub const AGENT_PORT: u32 = 62;

/// Cap on one frame body. The reader checks it before allocating.
pub const MAX_FRAME: usize = 1024 * 1024;

/// Cap on one workspace tar stream, either direction, summed over its frames.
pub const MAX_TAR: usize = 64 * 1024 * 1024;

/// What one channel does: the header frame, as JSON.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChannelKind {
    /// An interactive session on a pseudo-terminal; an empty `argv` is the
    /// login shell.
    Pty {
        term: String,
        cols: u16,
        rows: u16,
        argv: Vec<String>,
    },
    /// A command with piped stdio.
    Exec {
        argv: Vec<String>,
        env: Vec<(String, String)>,
    },
    /// The rootfs's `sftp-server`, stdio relayed.
    Sftp,
    /// Flush the guest's filesystems; the reply is `ExitStatus(0)`.
    Sync,
    /// Replace `/workspace` with the tar the host sends as `Data` frames then
    /// `Eof`. The reply is `ExitStatus(0)`, or `Stderr` then `ExitStatus(1)`.
    WsPush,
    /// Send `/workspace` as a tar: `Data` frames, `Eof`, `ExitStatus(0)`; or
    /// `Stderr` then `ExitStatus(1)` and no data.
    WsPull,
}

impl ChannelKind {
    pub fn header(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a ChannelKind always encodes")
    }

    pub fn parse(header: &[u8]) -> io::Result<ChannelKind> {
        serde_json::from_slice(header).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }
}

/// One message after the header: a tag byte, then the payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Frame {
    /// To the guest: stdin. To the host: stdout, or a terminal's output.
    Data(Vec<u8>),
    /// To the host: stderr. A terminal never sends it.
    Stderr(Vec<u8>),
    /// To the guest: the terminal resized.
    WindowChange { cols: u16, rows: u16 },
    /// To the guest: signal the process group, by name (`"TERM"`, `"INT"`).
    Signal(String),
    /// To the guest: no more input.
    Eof,
    /// To the host: the process's exit code, 255 for a signal death. The
    /// channel's last frame.
    ExitStatus(i32),
}

impl Frame {
    /// The frame's body: tag, then payload.
    pub fn encode(&self) -> Vec<u8> {
        let body = |tag: u8, payload: &[u8]| [&[tag][..], payload].concat();
        match self {
            Frame::Data(bytes) => body(0, bytes),
            Frame::Stderr(bytes) => body(1, bytes),
            Frame::WindowChange { cols, rows } => {
                body(2, &[cols.to_le_bytes(), rows.to_le_bytes()].concat())
            }
            Frame::Signal(name) => body(3, name.as_bytes()),
            Frame::Eof => body(4, &[]),
            Frame::ExitStatus(code) => body(5, &code.to_le_bytes()),
        }
    }

    /// `None` for an unknown tag or a short payload.
    pub fn decode(body: &[u8]) -> Option<Frame> {
        let (&tag, rest) = body.split_first()?;
        Some(match tag {
            0 => Frame::Data(rest.to_vec()),
            1 => Frame::Stderr(rest.to_vec()),
            2 => Frame::WindowChange {
                cols: u16::from_le_bytes(rest.get(0..2)?.try_into().ok()?),
                rows: u16::from_le_bytes(rest.get(2..4)?.try_into().ok()?),
            },
            3 => Frame::Signal(String::from_utf8_lossy(rest).into_owned()),
            4 => Frame::Eof,
            5 => Frame::ExitStatus(i32::from_le_bytes(rest.get(0..4)?.try_into().ok()?)),
            _ => return None,
        })
    }
}

pub fn send_frame(stream: &mut impl io::Write, body: &[u8]) -> io::Result<()> {
    stream.write_all(&(body.len() as u32).to_le_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

/// Read one frame body of at most `cap` bytes.
pub fn recv_frame(stream: &mut impl io::Read, cap: usize) -> io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    stream.read_exact(&mut len)?;
    let len = u32::from_le_bytes(len) as usize;
    if len > cap {
        return Err(io::Error::other(format!(
            "frame of {len} bytes exceeds the {cap}-byte cap"
        )));
    }
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_and_frames_round_trip_and_unknown_tags_are_refused() {
        for kind in [
            ChannelKind::Pty {
                term: "xterm".to_string(),
                cols: 80,
                rows: 24,
                argv: vec![],
            },
            ChannelKind::Exec {
                argv: vec!["ls".to_string()],
                env: vec![("K".to_string(), "v".to_string())],
            },
            ChannelKind::Sftp,
            ChannelKind::Sync,
            ChannelKind::WsPush,
            ChannelKind::WsPull,
        ] {
            assert_eq!(ChannelKind::parse(&kind.header()).expect("parse"), kind);
        }
        for frame in [
            Frame::Data(b"hello".to_vec()),
            Frame::Stderr(b"oops".to_vec()),
            Frame::WindowChange {
                cols: 120,
                rows: 40,
            },
            Frame::Signal("TERM".to_string()),
            Frame::Eof,
            Frame::ExitStatus(-1),
        ] {
            assert_eq!(Frame::decode(&frame.encode()), Some(frame));
        }
        assert_eq!(Frame::decode(&[99, 1, 2, 3]), None);
        assert_eq!(Frame::decode(&[]), None);
        assert_eq!(Frame::decode(&[5, 0]), None, "a short exit status");
    }

    #[test]
    fn framing_round_trips_and_refuses_a_body_over_the_cap() {
        let mut wire = Vec::new();
        send_frame(&mut wire, b"payload").expect("send");
        assert_eq!(recv_frame(&mut &wire[..], 1024).expect("recv"), b"payload");
        assert!(recv_frame(&mut &wire[..], 3).is_err());
    }
}
