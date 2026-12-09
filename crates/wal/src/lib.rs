//! An append-only log of records in one file, and the atomic replacement of a
//! whole file.
//!
//! The crate decides how a record is framed, what recovery returns, and what
//! survives a crash. What a record means stays with the caller. Its callers are
//! the file-backed Raft log (`actor-runtime`) and entity store (`entity`).
//!
//! # Contract
//!
//! ## Seams
//!
//! - [`Wal<T>`]: one log file of `postcard`-encoded `T` records. One `Wal` owns the
//!   one append handle to its file; the caller opens no second.
//! - [`atomic_replace`]: replaces a file whole. [`Sidecar`]: a stamped `u64` file
//!   built on it, such as a fence term or a seal bound.
//! - [`sync_dir`]: the directory fsync, for a caller that creates directories.
//!
//! ## The file
//!
//! A header, then frames in append order. Integers are little-endian and nothing
//! is padded.
//!
//! ```text
//! header: [magic: 89 57 41 4C 0D 0A 1A 0A][u16 frame version][u16 record schema]
//! frame:  [u32 length][payload: the postcard encoding of one T][u64 checksum]
//! ```
//!
//! - `length` counts the payload alone.
//! - The checksum is XXH3-64 over the payload. It detects a torn write, not
//!   tampering.
//! - The frame version is the `wal.frame` format (compatibility §4).
//! - The record schema is the version of the caller's format. `postcard` is
//!   positional, so **any change to `T` is a new record-schema version**
//!   (compatibility §3.3). Without one, an older build reads the new record as a
//!   torn tail and drops it.
//!
//! ## Opening and recovery
//!
//! [`Wal::open`] admits the header before it scans a frame: the magic, the frame
//! version, then the record schema. It refuses a file it cannot read with an
//! [`io::ErrorKind::InvalidData`] error that names the format and the version
//! found.
//!
//! A missing file, an empty file, and a prefix of the header hold no records.
//! `open` writes the header, then fsyncs the file and its directory. It refuses
//! any other file shorter than a header, so it never overwrites a foreign file.
//!
//! Past the header, the log is the longest run of valid frames. The scan stops at
//! the first frame that is incomplete, longer than `max_record`,
//! checksum-failing, or not a `T`. No returned append acknowledged anything from
//! there on, so `open` truncates the file there and fsyncs it.
//!
//! ## Writing
//!
//! Every call fsyncs before it returns.
//!
//! - [`append`](Wal::append) writes its records with one write and one fsync.
//! - [`truncate(keep)`](Wal::truncate) drops every record past the first `keep`.
//! - [`rewrite`](Wal::rewrite) replaces the file with the given records,
//!   atomically. A caller compacts with it.
//!
//! The crate keeps no record and reports no length: the caller holds both.
//!
//! ## The record bound
//!
//! `max_record` bounds a frame's payload at both ends. Recovery ends the log at a
//! longer frame, so an append of a longer record **panics**: written, the next
//! `open` would drop it.
//!
//! `max_record` must stay below `0x4C41_5789`, the magic's first four bytes read
//! as a `u32`. A file with no header begins with a frame length, which is at most
//! `max_record`, so it never begins with the magic.
//!
//! ## Whole-file replacement and sidecars
//!
//! [`atomic_replace`] writes a scratch file beside the target, fsyncs it, renames
//! it over the target, and fsyncs the directory. A reader sees the old file or
//! the new one. Concurrent calls on one path all succeed, and one caller's bytes
//! land whole.
//!
//! A crash can leave a scratch file behind. A caller that lists the directory
//! skips the names it does not know, and deletes none while a call may be
//! running there.
//!
//! [`Sidecar`] holds one `u64` and its checksum behind a [`compat::Stamp`]. A read
//! returns `None` for an absent file only, and an `InvalidData` error for any
//! other file it cannot read: a fence read back as no fence would lose a safety
//! property silently.
//!
//! ## Failure policy
//!
//! Every fallible call returns [`io::Result`]. The crate neither retries nor
//! hides an I/O error, and after one the caller stops writing: both callers
//! poison themselves. Corruption is never an error. It shortens the valid prefix.
//!
//! ## Invariants
//!
//! | # | Invariant | Defined in |
//! |---|---|---|
//! | L1 | **Prefix recovery.** `open` returns the longest prefix of valid frames, drops the first invalid frame and everything after it, and truncates the file there before any append. | [Opening and recovery](#opening-and-recovery) |
//! | L2 | **Durability.** A record that a returned `append` or `rewrite` wrote survives a reopen byte for byte, until a `truncate` or `rewrite` removes it. | [Writing](#writing) |
//! | L3 | **Atomic replacement.** After a crash, `rewrite` and `atomic_replace` leave the whole old file or the whole new one. Concurrent `atomic_replace` calls on one path all succeed, and one caller's bytes land whole. | [Writing](#writing), [Whole-file replacement and sidecars](#whole-file-replacement-and-sidecars) |
//! | L4 | **Bound agreement.** A payload that recovery would reject for its size cannot be written. | [The record bound](#the-record-bound) |
//!
//! `tests/conformance_catalogue.rs` names the tests for each row.
//! `tests/crash_points.rs` checks L1 and L2 at every byte offset.
//!
//! ## Non-goals
//!
//! - **Concurrency.** One handle, one writer, no locking.
//! - **Tamper resistance.** The checksum catches accidents.
//! - **Segmentation.** A `Wal` is one file.
//! - **Group commit across logs.**
//!
//! # Mechanism
//!
//! `open` reads and verifies the whole file instead of trusting a stored
//! checkpoint: a gigabyte opens in a fraction of a second, and a checkpoint is one
//! more thing a crash can corrupt (`docs/hardware-envelope.md` §3.3). [`Wal`] keeps
//! each record's offset, so `truncate` is one `set_len`.

use std::fs;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::Write;
use std::marker::PhantomData;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

/// The digest that closes every frame and covers every sidecar value: XXH3-64.
/// `open` verifies every frame, so its speed bounds recovery.
fn checksum(bytes: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(bytes)
}

/// A file's bytes, or `None` if the file is absent.
fn read_if_present(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// The directory that holds `path`: the current one for a bare filename.
fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    }
}

/// Fsyncs a directory, so that a file created or renamed in it survives a crash.
/// A no-op off Unix, where a directory cannot be opened for sync.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// The scratch path of one [`atomic_replace`] call: `<path>.<pid>.<n>.tmp`.
///
/// Unique per call, because callers replace one path concurrently: entity's blob
/// store names a blob by its hash and puts equal blobs in parallel. Two calls that
/// shared a scratch file would truncate each other's bytes.
fn scratch_path(path: &Path) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let mut scratch = path.as_os_str().to_owned();
    scratch.push(format!(".{}.{seq}.tmp", std::process::id()));
    scratch.into()
}

/// Replaces the file at `path` with `bytes`, atomically: a reader sees the old
/// file or the whole new one.
///
/// Safe to call concurrently on one `path`, across threads and processes. Every
/// call succeeds and one caller's bytes land whole; which caller is unspecified.
///
/// The scratch file sits beside `path` until the rename. A caller MUST NOT delete
/// unknown names in that directory while a call may be running there: the call
/// would fail.
pub fn atomic_replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let scratch = scratch_path(path);
    let mut file = File::create(&scratch)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    // Leave no scratch file behind a failed rename.
    if let Err(err) = fs::rename(&scratch, path) {
        let _ = fs::remove_file(&scratch);
        return Err(err);
    }
    sync_dir(parent_dir(path))
}

/// One `u64` in a small stamped file of its own, such as a fence term or a seal
/// bound.
///
/// The body behind the stamp is `postcard`: a checksum of the value, then the
/// value.
pub struct Sidecar(compat::Stamp);

/// The body behind a sidecar's stamp.
#[derive(Serialize, Deserialize)]
struct SidecarBody {
    checksum: u64,
    value: u64,
}

impl Sidecar {
    /// A sidecar whose files carry `stamp`.
    pub const fn new(stamp: compat::Stamp) -> Sidecar {
        Sidecar(stamp)
    }

    /// Writes `value` to `path` with [`atomic_replace`].
    ///
    /// # Errors
    ///
    /// Any filesystem error.
    pub fn write(&self, path: &Path, value: u64) -> io::Result<()> {
        let body = postcard::to_allocvec(&SidecarBody {
            checksum: checksum(&value.to_le_bytes()),
            value,
        })
        .expect("a sidecar body is plain owned data");
        atomic_replace(path, &self.0.stamp(&body))
    }

    /// The value in the file at `path`, or `None` if the file is absent.
    ///
    /// `None` means absent and nothing else. A fence read back as no fence would lose
    /// a safety property silently, so any other file this build cannot read is an
    /// error.
    ///
    /// # Errors
    ///
    /// Any filesystem error but absence. `InvalidData`, naming the format and the
    /// path, for a file that is not this build's stamp, runs short or long, or fails
    /// its checksum.
    pub fn read(&self, path: &Path) -> io::Result<Option<u64>> {
        let Some(bytes) = read_if_present(path)? else {
            return Ok(None);
        };
        let refuse = |why: String| {
            let format = self.0.format().name();
            let message = format!("{format} at {}: {why}", path.display());
            io::Error::new(io::ErrorKind::InvalidData, message)
        };
        let body = self
            .0
            .unstamp(&bytes)
            .map_err(|err| refuse(err.to_string()))?;
        // `take_from_bytes`, not `from_bytes`, which ignores trailing bytes.
        let (body, rest): (SidecarBody, _) = postcard::take_from_bytes(body)
            .map_err(|err| refuse(format!("body did not decode: {err}")))?;
        if !rest.is_empty() {
            return Err(refuse(format!("body has {} trailing bytes", rest.len())));
        }
        if body.checksum != checksum(&body.value.to_le_bytes()) {
            return Err(refuse("checksum mismatch".to_string()));
        }
        Ok(Some(body.value))
    }
}

/// The width of a frame's length prefix.
const LEN_BYTES: usize = size_of::<u32>();
/// The width of a frame's checksum.
const CHECKSUM_BYTES: usize = size_of::<u64>();

/// The magic that opens every log file, after PNG's: a high-bit byte, the name,
/// then line endings and an end-of-file byte that a text-mode transfer would
/// mangle.
const MAGIC: &[u8; 8] = b"\x89WAL\r\n\x1a\n";

/// The magic's first four bytes read as a frame length: `0x4C41_5789`.
///
/// [`Wal::open`] requires `max_record` below it. A file with no header begins with
/// a frame length, so it can never begin with the magic.
const MAGIC_AS_LENGTH: u32 = u32::from_le_bytes([MAGIC[0], MAGIC[1], MAGIC[2], MAGIC[3]]);

/// The frame layout's format (compatibility spec §4).
const FRAME: compat::Stamp = compat::Stamp::new(MAGIC, compat::Format::new("wal.frame", 1));

/// The header's width: `[magic 8][frame version u16][record schema u16]`.
const HEADER_LEN: usize = MAGIC.len() + 2 * size_of::<u16>();

/// The header of a log whose records are at version `schema`.
fn header(schema: u16) -> Vec<u8> {
    FRAME.stamp(&schema.to_le_bytes())
}

/// Admits a header: the magic, the frame version, then the caller's record schema.
fn admit_header(bytes: &[u8], records: &compat::Format) -> Result<(), compat::Incompatible> {
    let Some(schema) = FRAME.unstamp(bytes)?.first_chunk() else {
        // Too short for a header, and not a prefix of this build's own.
        return Err(compat::Incompatible::Unstamped {
            format: FRAME.format().name(),
            expected: FRAME.format().version(),
        });
    };
    records.admit(u16::from_le_bytes(*schema))
}

/// Frames `record` onto the end of `buf`: `[u32 length][payload][u64 checksum]`.
///
/// `buf` moves through by value because postcard serializes into a sink it owns.
/// The length is written as zero, then patched once the payload's size is known.
///
/// # Panics
///
/// If the payload exceeds `max_record` (L4).
fn frame_onto<T: Serialize>(mut buf: Vec<u8>, record: &T, max_record: u32) -> Vec<u8> {
    let frame = buf.len();
    buf.extend_from_slice(&[0; LEN_BYTES]);
    let mut buf = postcard::to_extend(record, buf).expect("a WAL record always serializes");
    let payload = buf.len() - frame - LEN_BYTES;
    assert!(
        payload as u64 <= u64::from(max_record),
        "WAL record of {payload} bytes exceeds the {max_record}-byte limit; recovery \
         would discard it, so it must not be written",
    );
    buf[frame..frame + LEN_BYTES].copy_from_slice(&(payload as u32).to_le_bytes());
    let check = checksum(&buf[frame + LEN_BYTES..]);
    buf.extend_from_slice(&check.to_le_bytes());
    buf
}

/// The record framed at the head of `bytes` and its frame's width, or `None` if
/// the bytes are not one whole valid frame. The inverse of [`frame_onto`].
fn unframe<T: DeserializeOwned>(bytes: &[u8], max_record: u32) -> Option<(T, usize)> {
    let (len, rest) = bytes.split_first_chunk::<LEN_BYTES>()?;
    let len = u32::from_le_bytes(*len);
    if len > max_record {
        return None;
    }
    let (payload, rest) = rest.split_at_checked(len as usize)?;
    let check = rest.first_chunk::<CHECKSUM_BYTES>()?;
    if u64::from_le_bytes(*check) != checksum(payload) {
        return None;
    }
    let record = postcard::from_bytes(payload).ok()?;
    Some((record, LEN_BYTES + payload.len() + CHECKSUM_BYTES))
}

/// An append-only log of `postcard`-encoded `T` records in one file. The module
/// docs state its contract.
pub struct Wal<T> {
    path: PathBuf,
    /// Opened with `O_APPEND`, so a write lands at the end even after a `set_len`.
    file: File,
    /// Where each record's frame starts, so that `truncate` is one `set_len`.
    offsets: Vec<u64>,
    /// The file's length, where the next frame lands.
    end: u64,
    /// The bound on one frame's payload.
    max_record: u32,
    /// The caller's record-schema version, for the header `rewrite` writes.
    schema: u16,
    _records: PhantomData<fn() -> T>,
}

impl<T: Serialize + DeserializeOwned> Wal<T> {
    /// Opens the log at `path`, creating it if absent, and returns the records it
    /// holds. A torn tail is truncated away first. `max_record` bounds one frame's
    /// payload, and `records` is the format the header must carry.
    ///
    /// # Errors
    ///
    /// Any filesystem error. `InvalidData`, naming the format and the version found,
    /// for a file this build cannot read: a foreign file, another frame version, or
    /// another record schema.
    ///
    /// # Panics
    ///
    /// If `max_record` is not below the magic's `u32` reading (see [The record
    /// bound](crate#the-record-bound)).
    pub fn open(
        path: impl Into<PathBuf>,
        max_record: u32,
        records: &compat::Format,
    ) -> io::Result<(Wal<T>, Vec<T>)> {
        assert!(
            max_record < MAGIC_AS_LENGTH,
            "max_record must stay below the magic's u32 reading so an unstamped file \
             is never mistaken for a stamped one"
        );
        let path = path.into();
        let bytes = read_if_present(&path)?.unwrap_or_default();
        let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
        let fresh = header(records.version());

        let mut recovered = Vec::new();
        let mut offsets = Vec::new();
        let mut end = HEADER_LEN;
        if bytes.len() < HEADER_LEN && fresh.starts_with(&bytes) {
            // A missing file, an empty one, or a header cut short by a crash. No frame
            // can follow a header that was never fsynced, so writing it again loses
            // nothing.
            file.set_len(0)?;
            file.write_all(&fresh)?;
            file.sync_all()?;
            // The directory too, even if the file existed: a crashed `open` may have
            // created it and synced nothing.
            sync_dir(parent_dir(&path))?;
        } else {
            // Any other short file is refused here, not overwritten.
            admit_header(&bytes, records)
                .map_err(|refusal| io::Error::new(io::ErrorKind::InvalidData, refusal))?;
            while let Some((record, width)) = unframe(&bytes[end..], max_record) {
                if recovered.is_empty() {
                    // The first frame's width estimates the record count. Capped: it is a guess.
                    let estimate = (bytes.len() / width).min(1 << 16);
                    recovered.reserve(estimate);
                    offsets.reserve(estimate);
                }
                offsets.push(end as u64);
                recovered.push(record);
                end += width;
            }
            if end < bytes.len() {
                // A torn tail, which no append acknowledged. Cut it before any append.
                file.set_len(end as u64)?;
                file.sync_all()?;
            }
        }
        let wal = Wal {
            path,
            file,
            offsets,
            end: end as u64,
            max_record,
            schema: records.version(),
            _records: PhantomData,
        };
        Ok((wal, recovered))
    }

    /// Appends `records` with one write and one fsync: all are durable when the call
    /// returns. An empty slice is a no-op.
    ///
    /// The fsync is `sync_all`: on macOS only that one flushes the drive's write
    /// cache.
    ///
    /// # Errors
    ///
    /// Any filesystem error.
    ///
    /// # Panics
    ///
    /// If a record's payload exceeds `max_record`, before anything is written.
    pub fn append(&mut self, records: &[T]) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        // Frame everything first and record the offsets last: a panic or a failed
        // write must leave no offset for a frame that is not in the file.
        let mut frames = Vec::new();
        let mut offsets = Vec::with_capacity(records.len());
        for record in records {
            offsets.push(self.end + frames.len() as u64);
            frames = frame_onto(frames, record, self.max_record);
        }
        self.file.write_all(&frames)?;
        self.file.sync_all()?;
        self.offsets.append(&mut offsets);
        self.end += frames.len() as u64;
        Ok(())
    }

    /// Drops every record past the first `keep`, durably. A no-op when the log holds
    /// `keep` records or fewer. The header stays, even at zero records.
    ///
    /// # Errors
    ///
    /// Any filesystem error.
    pub fn truncate(&mut self, keep: usize) -> io::Result<()> {
        let Some(&cut) = self.offsets.get(keep) else {
            return Ok(());
        };
        self.file.set_len(cut)?;
        self.file.sync_all()?;
        self.offsets.truncate(keep);
        self.end = cut;
        Ok(())
    }

    /// Replaces the file with exactly `records`, atomically, and reopens the append
    /// handle. A caller compacts with it. A crash leaves the old file or the new one.
    ///
    /// # Errors
    ///
    /// Any filesystem error.
    ///
    /// # Panics
    ///
    /// If a record's payload exceeds `max_record`, before anything is written.
    pub fn rewrite(&mut self, records: &[T]) -> io::Result<()> {
        let mut bytes = header(self.schema);
        let mut offsets = Vec::with_capacity(records.len());
        for record in records {
            offsets.push(bytes.len() as u64);
            bytes = frame_onto(bytes, record, self.max_record);
        }
        atomic_replace(&self.path, &bytes)?;
        self.file = OpenOptions::new().append(true).open(&self.path)?;
        self.offsets = offsets;
        self.end = bytes.len() as u64;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX: u32 = 1 << 20;

    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
    struct Rec {
        index: u64,
        data: Vec<u8>,
    }

    fn rec(index: u64, data: &[u8]) -> Rec {
        Rec {
            index,
            data: data.to_vec(),
        }
    }

    const RECORDS: compat::Format = compat::Format::new("wal.test", 1);

    fn open(path: &Path) -> (Wal<Rec>, Vec<Rec>) {
        Wal::<Rec>::open(path, MAX, &RECORDS).unwrap()
    }

    /// What a reopen recovers from the log at `path`.
    fn reopened(path: &Path) -> Vec<Rec> {
        open(path).1
    }

    #[test]
    fn records_round_trip_across_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let (mut wal, recovered) = open(&path);
        assert!(recovered.is_empty());
        wal.append(&[rec(1, b"a")]).unwrap();
        wal.append(&[]).unwrap();
        wal.append(&[rec(2, b"bb"), rec(3, b"ccc")]).unwrap();
        assert_eq!(
            reopened(&path),
            [rec(1, b"a"), rec(2, b"bb"), rec(3, b"ccc")]
        );
    }

    #[test]
    fn truncate_drops_a_conflicting_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let (mut wal, _) = open(&path);
        wal.append(&[rec(1, b"a"), rec(2, b"b"), rec(3, b"c")])
            .unwrap();
        // Keep the first record, then append a different suffix.
        wal.truncate(1).unwrap();
        wal.append(&[rec(2, b"x"), rec(3, b"y")]).unwrap();
        assert_eq!(reopened(&path), [rec(1, b"a"), rec(2, b"x"), rec(3, b"y")]);
    }

    #[test]
    fn truncate_at_or_past_the_end_is_a_noop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let (mut wal, _) = open(&path);
        wal.append(&[rec(1, b"a"), rec(2, b"b")]).unwrap();
        wal.truncate(2).unwrap();
        wal.truncate(9).unwrap();
        assert_eq!(reopened(&path), [rec(1, b"a"), rec(2, b"b")]);
    }

    #[test]
    fn truncating_every_record_keeps_the_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let (mut wal, _) = open(&path);
        wal.append(&[rec(1, b"a"), rec(2, b"b")]).unwrap();
        wal.truncate(0).unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), HEADER_LEN as u64);
        // The emptied log still opens.
        wal.append(&[rec(3, b"c")]).unwrap();
        assert_eq!(reopened(&path), [rec(3, b"c")]);
    }

    #[test]
    fn rewrite_replaces_the_whole_file_and_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let (mut wal, _) = open(&path);
        wal.append(&[rec(1, b"a"), rec(2, b"b"), rec(3, b"c")])
            .unwrap();
        let before = fs::metadata(&path).unwrap().len();
        // Compact to one record: the file shrinks, keeps its header (the reopen
        // below would refuse it otherwise), and the handle still works.
        wal.rewrite(&[rec(9, b"z")]).unwrap();
        let after = fs::metadata(&path).unwrap().len();
        assert!(
            after < before,
            "rewrite shrank the file: {after} < {before}"
        );
        wal.append(&[rec(10, b"w")]).unwrap();
        wal.truncate(1).unwrap();
        wal.append(&[rec(11, b"v")]).unwrap();
        assert_eq!(reopened(&path), [rec(9, b"z"), rec(11, b"v")]);
    }

    #[test]
    #[should_panic(expected = "exceeds")]
    fn appending_a_record_past_the_limit_panics_instead_of_losing_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        // A tiny bound, so that a small record exceeds it.
        let (mut wal, _) = Wal::<Rec>::open(&path, 8, &RECORDS).unwrap();
        wal.append(&[rec(1, &[0u8; 64])]).unwrap();
    }

    #[test]
    #[should_panic(expected = "max_record must stay below the magic")]
    fn a_max_record_that_could_alias_the_magic_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let _ = Wal::<Rec>::open(dir.path().join("log"), 0x4C41_5789, &RECORDS);
    }

    #[test]
    fn a_new_log_is_stamped_before_it_holds_a_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let (_wal, recovered) = open(&path);
        assert!(recovered.is_empty());
        // An empty log is still a recognizable one.
        assert_eq!(fs::read(&path).unwrap(), header(RECORDS.version()));
        assert_eq!(HEADER_LEN, 12);
    }

    #[test]
    fn a_header_lost_to_a_crash_before_the_first_append_is_reinitialized() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        // A crash between creating the file and syncing its header. The file holds
        // no frame, so `open` writes the header again.
        for partial in [&b""[..], &MAGIC[..3]] {
            fs::write(&path, partial).unwrap();
            let (mut wal, recovered) = open(&path);
            assert!(recovered.is_empty());
            wal.append(&[rec(1, b"a")]).unwrap();
            assert_eq!(
                reopened(&path),
                [rec(1, b"a")],
                "the log works after re-stamping"
            );
        }
    }

    #[test]
    fn a_short_file_that_is_not_a_torn_header_is_refused_rather_than_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        // Too short for a header and not a prefix of one: a foreign file.
        fs::write(&path, b"notes").unwrap();
        let err = Wal::<Rec>::open(&path, MAX, &RECORDS)
            .err()
            .expect("a foreign file must not open");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(fs::read(&path).unwrap(), b"notes", "and it is left alone");
    }

    #[test]
    fn an_unstamped_file_is_refused_rather_than_scanned() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        // A log with no header: one valid frame. Its frames could parse and still
        // mean something else.
        fs::write(&path, frame_onto(Vec::new(), &rec(1, b"a"), MAX)).unwrap();

        let err = Wal::<Rec>::open(&path, MAX, &RECORDS)
            .err()
            .expect("an unstamped file must not open");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("not a stamped wal.frame record"),
            "expected an Unstamped refusal naming the format, got {err}"
        );
    }

    #[test]
    fn a_record_schema_other_than_the_callers_is_refused_by_name() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        open(&path).0.append(&[rec(1, b"a")]).unwrap();
        // The frames are intact, but the caller's records have moved on.
        const LATER: compat::Format = compat::Format::new("wal.test", 4);
        let err = Wal::<Rec>::open(&path, MAX, &LATER)
            .err()
            .expect("another schema version must not open");
        let msg = err.to_string();
        assert!(
            msg.contains("wal.test") && msg.contains("v1") && msg.contains("v4"),
            "the refusal must name the format and both versions: {msg}"
        );
    }

    #[test]
    fn atomic_replace_replaces_a_file_whole() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");
        atomic_replace(&path, b"hello").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"hello");
        atomic_replace(&path, b"world!").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"world!");
    }

    /// Entity's blob store does this: equal blobs share a name and are put in
    /// parallel. With one shared scratch name the calls truncated each other's bytes.
    ///
    /// The payloads are long, because a few bytes land in one write whatever the
    /// interleaving.
    #[test]
    fn concurrent_replaces_of_one_name_all_succeed_and_none_tears() {
        const WRITERS: u8 = 16;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");
        let payloads: Vec<Vec<u8>> = (0..WRITERS).map(|w| vec![w; 256 * 1024]).collect();

        std::thread::scope(|scope| {
            for bytes in &payloads {
                scope.spawn(|| atomic_replace(&path, bytes).expect("replace"));
            }
        });

        let landed = fs::read(&path).unwrap();
        assert!(
            payloads.contains(&landed),
            "the file that landed is not any single writer's bytes: {} bytes, first {:?}",
            landed.len(),
            landed.first(),
        );

        // Every scratch file was renamed away.
        let strays: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .map(|e| e.file_name())
            .filter(|n| n != "state")
            .collect();
        assert!(strays.is_empty(), "scratch files left behind: {strays:?}");
    }

    /// A crash between creating the scratch file and renaming it. The log is still the
    /// whole prior file, and the stray is neither adopted nor removed.
    #[test]
    fn a_scratch_file_left_by_a_crash_mid_rewrite_leaves_the_prior_log_whole() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        open(&path).0.append(&[rec(1, b"a"), rec(2, b"b")]).unwrap();
        let prior = fs::read(&path).unwrap();

        // What a `rewrite(&[rec(9, b"z")])` had written when the crash hit.
        let replacement = frame_onto(header(RECORDS.version()), &rec(9, b"z"), MAX);
        let stray = scratch_path(&path);
        fs::write(&stray, &replacement).unwrap();

        assert_eq!(reopened(&path), [rec(1, b"a"), rec(2, b"b")]);
        assert_eq!(
            fs::read(&path).unwrap(),
            prior,
            "the prior file is untouched"
        );
        assert_eq!(fs::read(&stray).unwrap(), replacement, "the stray is inert");
    }

    /// `None` is absence and nothing else. A file longer than the body this build
    /// writes is refused, not read by its prefix.
    #[test]
    fn a_sidecar_round_trips_and_refuses_a_file_it_did_not_write() {
        const SIDECAR: Sidecar = Sidecar::new(compat::Stamp::new(
            b"WLSIDE",
            compat::Format::new("test.sidecar", 1),
        ));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fence");
        assert_eq!(SIDECAR.read(&path).unwrap(), None);
        SIDECAR.write(&path, 7).unwrap();
        assert_eq!(SIDECAR.read(&path).unwrap(), Some(7));

        let mut bytes = fs::read(&path).unwrap();
        bytes.extend_from_slice(b"xyz");
        fs::write(&path, &bytes).unwrap();
        let err = SIDECAR.read(&path).expect_err("a long file must not read");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let message = err.to_string();
        assert!(
            message.contains("test.sidecar") && message.contains("fence"),
            "the refusal must name the format and the path: {message}",
        );
        assert!(
            message.contains("3 trailing bytes"),
            "the refusal must say what is wrong: {message}",
        );
    }
}
