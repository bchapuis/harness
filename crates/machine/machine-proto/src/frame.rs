//! What every guest protocol stands on: the frame, and the handshake that
//! precedes it. The decisions are the pure functions here; this module's
//! blocking readers and [`crate::aio`]'s async ones only move the bytes.
//!
//! A frame is a `u32` little-endian body length, then the body. The handshake
//! is Firecracker's, which its vsock muxer performs on the host's socket: the
//! host writes `CONNECT <port>\n` and reads `OK <port>\n`. A guest on a
//! Unix socket answers it itself, so a host dials either the same way.

use std::io;
use std::io::Read;
use std::io::Write;

use crate::MAX_FRAME_BYTES;

/// The longest handshake line either side reads.
pub(crate) const MAX_LINE_BYTES: usize = 64;

/// What a listener standing in for the muxer answers.
pub(crate) const DIAL_ANSWER: &[u8] = b"OK 1024\n";

/// The length prefix of `body`, refused over the cap the other end reads to:
/// it would end the channel there, with nothing to say why.
pub(crate) fn prefix(body: &[u8]) -> io::Result<[u8; 4]> {
    check_len(body.len(), MAX_FRAME_BYTES)?;
    Ok((body.len() as u32).to_le_bytes())
}

fn check_len(len: usize, cap: usize) -> io::Result<()> {
    match len > cap {
        true => Err(io::Error::other(format!(
            "frame of {len} bytes exceeds the {cap}-byte cap"
        ))),
        false => Ok(()),
    }
}

/// The body length `prefix` announces, refused over `cap` so that a prefix
/// cannot size an allocation.
pub(crate) fn body_len(prefix: [u8; 4], cap: usize) -> io::Result<usize> {
    let len = u32::from_le_bytes(prefix) as usize;
    check_len(len, cap).map(|()| len)
}

/// The line a host dials listener `port` with.
pub(crate) fn dial_line(port: u32) -> String {
    format!("CONNECT {port}\n")
}

/// Whether `line`, a dial's answer without its newline, accepts it.
pub(crate) fn check_dial_answer(line: &[u8]) -> io::Result<()> {
    if line.starts_with(b"OK ") {
        return Ok(());
    }
    let answer = String::from_utf8_lossy(line);
    Err(io::Error::other(format!("vsock handshake: {answer}")))
}

pub(crate) fn oversized_line() -> io::Error {
    io::Error::other("vsock handshake: oversized line")
}

pub(crate) fn write(stream: &mut impl Write, body: &[u8]) -> io::Result<()> {
    stream.write_all(&prefix(body)?)?;
    stream.write_all(body)?;
    stream.flush()
}

/// Read one frame body of at most `cap` bytes.
pub(crate) fn read(stream: &mut impl Read, cap: usize) -> io::Result<Vec<u8>> {
    let mut prefix = [0u8; 4];
    stream.read_exact(&mut prefix)?;
    let mut body = vec![0u8; body_len(prefix, cap)?];
    stream.read_exact(&mut body)?;
    Ok(body)
}

/// Read to the newline and no further: what follows is frames.
fn read_line(stream: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut line = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        stream.read_exact(&mut byte)?;
        if byte[0] == b'\n' {
            return Ok(line);
        }
        line.push(byte[0]);
        if line.len() > MAX_LINE_BYTES {
            return Err(oversized_line());
        }
    }
}

/// Dial listener `port` over `stream`, as a host does. Blocking, for a test
/// that plays the host; a host on `tokio` calls [`crate::aio::dial`].
pub fn dial(stream: &mut (impl Read + Write), port: u32) -> io::Result<()> {
    stream.write_all(dial_line(port).as_bytes())?;
    check_dial_answer(&read_line(stream)?)
}

/// Answer a host's dial of `port` as Firecracker's muxer would. A guest
/// listening on a Unix socket calls this first on each connection; on vsock
/// the muxer has answered and none of the handshake reaches the guest.
pub fn answer_dial(stream: &mut (impl Read + Write), port: u32) -> io::Result<()> {
    let line = read_line(stream)?;
    if line != dial_line(port).trim_end().as_bytes() {
        return Err(io::Error::other(format!(
            "vsock handshake: expected a dial of port {port}"
        )));
    }
    stream.write_all(DIAL_ANSWER)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_frame_round_trips_and_a_body_over_the_cap_is_refused() {
        let mut wire = Vec::new();
        write(&mut wire, b"payload").expect("write");
        assert_eq!(wire, b"\x07\0\0\0payload", "the bytes built images read");
        assert_eq!(read(&mut &wire[..], 1024).expect("read"), b"payload");
        assert!(read(&mut &wire[..], 3).is_err());
        let refused = write(&mut Vec::new(), &vec![0; MAX_FRAME_BYTES + 1]);
        assert!(refused.is_err(), "a sender refuses what no receiver takes");
        // Refused from the prefix alone: no body follows it here.
        let lying = u32::MAX.to_le_bytes();
        let refused = read(&mut &lying[..], 1024).expect_err("over the cap");
        assert!(refused.to_string().contains("cap"), "{refused}");
    }

    /// One end of a conversation: reads `input`, records what it writes.
    struct Scripted<'a> {
        input: &'a [u8],
        output: Vec<u8>,
    }

    impl Read for Scripted<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.input.read(buf)
        }
    }

    impl Write for Scripted<'_> {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.output.write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn scripted(input: &[u8]) -> Scripted<'_> {
        Scripted {
            input,
            output: Vec::new(),
        }
    }

    #[test]
    fn the_handshake_is_the_muxers() {
        let mut host = scripted(b"OK 1024\nrest");
        dial(&mut host, 62).expect("dial");
        assert_eq!(host.output, b"CONNECT 62\n");
        assert_eq!(host.input, b"rest", "nothing past the newline is read");

        let mut guest = scripted(&host.output);
        answer_dial(&mut guest, 62).expect("answer");
        assert_eq!(guest.output, b"OK 1024\n");

        assert!(answer_dial(&mut scripted(b"CONNECT 52\n"), 62).is_err());
        assert!(dial(&mut scripted(b"Connection refused\n"), 62).is_err());
        assert!(dial(&mut scripted(&[b'x'; 200]), 62).is_err());
    }
}
