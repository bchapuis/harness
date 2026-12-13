//! Format stamps: how a build tells what it is reading, and refuses the rest by
//! name (`docs/compatibility-spec.md`).
//!
//! One build writes every durable byte sequence and every handshake, and another
//! reads it. A reader that decodes bytes from another version corrupts state
//! silently, so it compares versions before any decoder runs. A build reads
//! exactly the version it writes: no range, no negotiation, no second decoder.
//!
//! - [`Format`]: a format's name and the one version this build reads and writes.
//!   [`Format::admit`] gives the verdict. It is enough alone where the version
//!   travels another way, such as a handshake or a log header.
//! - [`Stamp`]: a magic, then the version as a little-endian `u16`, written ahead
//!   of a body at rest. [`Stamp::unstamp`] returns the body only once the version
//!   is admitted.
//! - [`CompatibilityError`]: the refusal, and the one wording every refusal reports.
//!
//! A version is a bare `u16`, compared for equality only.
//!
//! A reader MUST admit before it decodes. Nothing in a body's encoding enforces
//! that.

use std::fmt;

/// A format's stable dotted name and the one version this build reads and writes
/// (compatibility §3.1). Declare it `const`, once per format:
///
/// ```
/// use compatibility::Format;
/// const SNAPSHOT: Format = Format::new("entity.snapshot", 1);
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Format {
    name: &'static str,
    version: u16,
}

impl Format {
    /// The format `name`, as the spec's registry (§4) lists it, at `version`.
    pub const fn new(name: &'static str, version: u16) -> Format {
        Format { name, version }
    }

    /// The format's name.
    pub const fn name(&self) -> &'static str {
        self.name
    }

    /// The version this build reads and writes.
    pub const fn version(&self) -> u16 {
        self.version
    }

    /// Accepts `found` if it is this build's version (**V2**).
    ///
    /// # Errors
    ///
    /// [`CompatibilityError::Version`] for any other version.
    pub fn admit(&self, found: u16) -> Result<(), CompatibilityError> {
        if found == self.version {
            Ok(())
        } else {
            Err(CompatibilityError::Version {
                format: self.name,
                found,
                expected: self.version,
            })
        }
    }
}

/// A magic and a version, written ahead of a body at rest (compatibility §2).
///
/// The stamp sits outside the body because a positional encoding such as postcard
/// cannot version itself. Any change to such a body is a new version (§3.2).
#[derive(Clone, Copy, Debug)]
pub struct Stamp {
    magic: &'static [u8],
    format: Format,
}

impl Stamp {
    /// The stamp that writes `magic` ahead of `format`'s version.
    ///
    /// `magic` must not be a prefix of another stamp's magic, nor begin any
    /// unstamped bytes a reader can meet in its place (§3.1).
    pub const fn new(magic: &'static [u8], format: Format) -> Stamp {
        assert!(!magic.is_empty(), "a stamp needs a magic to recognize");
        Stamp { magic, format }
    }

    /// The format this stamp admits.
    pub const fn format(&self) -> &Format {
        &self.format
    }

    /// The magic.
    pub const fn magic(&self) -> &'static [u8] {
        self.magic
    }

    /// `body` behind the magic and this build's version.
    pub fn stamp(&self, body: &[u8]) -> Vec<u8> {
        [self.magic, &self.format.version.to_le_bytes(), body].concat()
    }

    /// The body behind a stamp, once its version is admitted.
    ///
    /// # Errors
    ///
    /// [`CompatibilityError::Unstamped`] when the magic does not match or the input is
    /// too short; [`CompatibilityError::Version`] when the version is not this build's.
    pub fn unstamp<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8], CompatibilityError> {
        let version = bytes
            .strip_prefix(self.magic)
            .and_then(|rest| rest.split_first_chunk());
        let Some((version, body)) = version else {
            return Err(CompatibilityError::Unstamped {
                format: self.format.name,
                expected: self.format.version,
            });
        };
        self.format.admit(u16::from_le_bytes(*version))?;
        Ok(body)
    }
}

/// A refusal (**V2**): this build cannot read the bytes or the peer.
///
/// It names the format and both versions, so an operator knows which end to move.
/// A caller reports it with its wording intact, and may add a path or a remedy
/// (§3.3).
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum CompatibilityError {
    /// The magic did not match, or the input was too short for a stamp.
    Unstamped { format: &'static str, expected: u16 },
    /// This format at another version.
    Version {
        format: &'static str,
        found: u16,
        expected: u16,
    },
}

impl fmt::Display for CompatibilityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CompatibilityError::Unstamped { format, expected } => write!(
                f,
                "{format}: not a stamped {format} record (this build reads v{expected})"
            ),
            CompatibilityError::Version {
                format,
                found,
                expected,
            } => write!(f, "{format}: found v{found}, this build reads v{expected}"),
        }
    }
}

impl std::error::Error for CompatibilityError {}

#[cfg(test)]
mod tests {
    use super::*;

    const FORMAT: Format = Format::new("test.format", 3);
    const STAMP: Stamp = Stamp::new(b"TSTAMP", FORMAT);

    #[test]
    fn a_format_admits_its_own_version_and_refuses_every_other() {
        assert_eq!(FORMAT.admit(3), Ok(()));
        for other in [0, 2, 4, u16::MAX] {
            assert_eq!(
                FORMAT.admit(other),
                Err(CompatibilityError::Version {
                    format: "test.format",
                    found: other,
                    expected: 3,
                }),
            );
        }
    }

    #[test]
    fn a_stamp_round_trips_its_body() {
        let bytes = STAMP.stamp(b"body");
        assert_eq!(bytes, b"TSTAMP\x03\x00body");
        assert_eq!(STAMP.unstamp(&bytes), Ok(&b"body"[..]));
    }

    #[test]
    fn another_version_is_refused_before_the_body_is_seen() {
        assert_eq!(
            STAMP.unstamp(b"TSTAMP\x04\x00body"),
            Err(CompatibilityError::Version {
                format: "test.format",
                found: 4,
                expected: 3,
            }),
        );
    }

    #[test]
    fn a_missing_or_foreign_magic_is_unstamped() {
        let unstamped = Err(CompatibilityError::Unstamped {
            format: "test.format",
            expected: 3,
        });
        assert_eq!(STAMP.unstamp(b""), unstamped);
        assert_eq!(STAMP.unstamp(b"TSTAM"), unstamped);
        assert_eq!(STAMP.unstamp(b"TSTAMP\x03"), unstamped);
        assert_eq!(STAMP.unstamp(b"OTHER\x03\x00body"), unstamped);
    }

    #[test]
    fn a_refusal_reports_the_wording_the_spec_fixes() {
        assert_eq!(
            FORMAT.admit(9).unwrap_err().to_string(),
            "test.format: found v9, this build reads v3",
        );
        assert_eq!(
            STAMP.unstamp(b"").unwrap_err().to_string(),
            "test.format: not a stamped test.format record (this build reads v3)",
        );
    }
}
