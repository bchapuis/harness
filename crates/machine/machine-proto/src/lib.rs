//! The wire between a host and the agent inside a guest, defined once for
//! every peer. Two protocols share one frame and one handshake:
//!
//! - the **machine** protocol (machine-host §3.2), at this crate's root:
//!   `guest/machine-agent` serves it, and the front door's relay and the
//!   machine's workspace sync speak it;
//! - the **sandbox** protocol ([`sandbox`]): `guest/fc-agent` serves it to the
//!   agent sandbox's microVM tier.
//!
//! A caller names a message and never a byte: a host dials a listener and then
//! sends typed requests; a guest answers the dial and serves them. The
//! functions here block, so a guest agent needs no async runtime. [`aio`]
//! (feature `tokio`) holds the same calls for a host on `tokio`.
//!
//! # The machine protocol
//!
//! One stream carries one channel. The host [`open`]s it with a header naming
//! its [`ChannelKind`], and the guest [`accept`]s that; then both ends [`send`]
//! and [`recv`] [`Frame`]s. A workspace tar travels as `Data` frames ended by
//! `Eof` ([`send_tar`], [`recv_tar`]).

use std::io;
use std::io::Read;
use std::io::Write;

use serde::Deserialize;
use serde::Serialize;

#[cfg(feature = "tokio")]
pub mod aio;
mod frame;
pub mod sandbox;

pub use frame::answer_dial;
pub use frame::dial;

/// The vsock port the machine's agent listens on.
pub const AGENT_PORT: u32 = 62;

/// Cap on one frame body, a workspace tar's single frame in the sandbox
/// protocol excepted. A reader checks it before allocating.
pub const MAX_FRAME: usize = 1024 * 1024;

/// Cap on one workspace tar, either direction, under either protocol: summed
/// over a stream's `Data` frames, or the one frame the sandbox protocol sends.
pub const MAX_TAR: usize = 64 * 1024 * 1024;

/// A `Data` frame's payload in a tar stream, well under [`MAX_FRAME`].
const TAR_CHUNK: usize = 256 * 1024;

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
    fn header(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a ChannelKind always encodes")
    }

    fn parse(header: &[u8]) -> io::Result<ChannelKind> {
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
    fn encode(&self) -> Vec<u8> {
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
    fn decode(body: &[u8]) -> Option<Frame> {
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

/// Open a channel of `kind` on a dialed stream: the host's first act.
pub fn open(stream: &mut impl Write, kind: &ChannelKind) -> io::Result<()> {
    frame::write(stream, &kind.header())
}

/// Read the header of the channel a host opened: the guest's first act.
pub fn accept(stream: &mut impl Read) -> io::Result<ChannelKind> {
    ChannelKind::parse(&frame::read(stream, MAX_FRAME)?)
}

pub fn send(stream: &mut impl Write, frame: &Frame) -> io::Result<()> {
    frame::write(stream, &frame.encode())
}

/// The next frame. One whose tag this build does not know, or whose payload
/// is short, is skipped, so a newer peer's frame is not an error. A frame over
/// [`MAX_FRAME`] is.
pub fn recv(stream: &mut impl Read) -> io::Result<Frame> {
    loop {
        if let Some(frame) = Frame::decode(&frame::read(stream, MAX_FRAME)?) {
            return Ok(frame);
        }
    }
}

/// Send a workspace tar: `Data` frames, then `Eof`.
pub fn send_tar(stream: &mut impl Write, tar: &[u8]) -> io::Result<()> {
    for chunk in tar.chunks(TAR_CHUNK) {
        send(stream, &Frame::Data(chunk.to_vec()))?;
    }
    send(stream, &Frame::Eof)
}

/// Receive a workspace tar to its `Eof`, refusing one over [`MAX_TAR`].
pub fn recv_tar(stream: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut tar = Vec::new();
    loop {
        match recv(stream)? {
            Frame::Data(bytes) if tar.len() + bytes.len() <= MAX_TAR => tar.extend(bytes),
            Frame::Data(_) => return Err(over_tar_cap()),
            Frame::Eof => return Ok(tar),
            _ => return Err(io::Error::other("unexpected frame in a workspace stream")),
        }
    }
}

fn over_tar_cap() -> io::Error {
    io::Error::other(format!("workspace exceeds the {MAX_TAR}-byte sync cap"))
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

    /// The bytes of machine-host §3.2, written out: a built image speaks these.
    #[test]
    fn a_channel_is_the_bytes_the_spec_gives() {
        let mut wire = Vec::new();
        open(&mut wire, &ChannelKind::Sftp).expect("open");
        send(&mut wire, &Frame::Data(b"hi".to_vec())).expect("data");
        send(&mut wire, &Frame::WindowChange { cols: 80, rows: 24 }).expect("resize");
        send(&mut wire, &Frame::ExitStatus(7)).expect("status");
        assert_eq!(
            wire,
            b"\x06\0\0\0\"Sftp\"\
              \x03\0\0\0\x00hi\
              \x05\0\0\0\x02\x50\0\x18\0\
              \x05\0\0\0\x05\x07\0\0\0"
        );

        let mut wire = &wire[..];
        assert_eq!(accept(&mut wire).expect("accept"), ChannelKind::Sftp);
        assert_eq!(recv(&mut wire).expect("data"), Frame::Data(b"hi".to_vec()));

        let exec = ChannelKind::Exec {
            argv: vec!["ls".to_string()],
            env: vec![("K".to_string(), "v".to_string())],
        };
        assert_eq!(
            String::from_utf8(exec.header()).expect("utf8"),
            r#"{"Exec":{"argv":["ls"],"env":[["K","v"]]}}"#
        );
    }

    #[test]
    fn a_frame_this_build_does_not_know_is_skipped() {
        let mut wire = Vec::new();
        frame::write(&mut wire, &[99, 1, 2, 3]).expect("unknown tag");
        frame::write(&mut wire, &[5, 0]).expect("short status");
        send(&mut wire, &Frame::Eof).expect("eof");
        assert_eq!(recv(&mut &wire[..]).expect("recv"), Frame::Eof);
    }

    #[test]
    fn a_tar_stream_round_trips_in_chunks_and_stops_at_the_cap() {
        let tar: Vec<u8> = (0..TAR_CHUNK * 2 + 5).map(|i| i as u8).collect();
        let mut wire = Vec::new();
        send_tar(&mut wire, &tar).expect("send");
        assert_eq!(recv_tar(&mut &wire[..]).expect("recv"), tar);

        // One byte over, as frames of the largest payload.
        let chunk = Frame::Data(vec![0; MAX_FRAME - 1]);
        let mut wire = Vec::new();
        for _ in 0..MAX_TAR / (MAX_FRAME - 1) + 1 {
            send(&mut wire, &chunk).expect("chunk");
        }
        let refused = recv_tar(&mut &wire[..]).expect_err("over the cap");
        assert!(refused.to_string().contains("cap"), "{refused}");
    }
}
