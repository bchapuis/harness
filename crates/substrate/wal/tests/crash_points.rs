//! Recovery from every crash point: prefix recovery (L1) and durability (L2).
//!
//! A log of a few records is a few hundred bytes, so these tests try every
//! truncation and every single-byte corruption instead of sampling them. At every
//! truncation:
//!
//! 1. **Prefix.** Recovery returns a prefix of the appended records.
//! 2. **Monotone.** A shorter file never recovers more records.
//! 3. **Durable.** A second open returns the same records: the torn tail is gone
//!    from the disk.
//! 4. **Usable.** The recovered log takes an append, after the prefix.
//!
//! Damage to any of the header's twelve bytes is refused, not recovered.

use std::fs;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use wal::Wal;

/// The bound on one record.
const MAX_RECORD_BYTES: u32 = 1 << 16;

/// This suite's record schema.
const RECORDS: compatibility::Format = compatibility::Format::new("wal.crash_points", 1);

/// Records of varied width, so that a cut lands inside lengths, payloads, and checksums.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Entry {
    seq: u64,
    body: String,
}

fn entries(n: u64) -> Vec<Entry> {
    (0..n)
        .map(|seq| Entry {
            seq,
            // Lengths cycle 1, 8, 27, 64.
            body: "x".repeat(((seq % 4) as usize + 1).pow(3)),
        })
        .collect()
}

/// Writes `records` to a fresh log and returns the file's bytes.
fn written(dir: &Path, records: &[Entry]) -> Vec<u8> {
    let path = dir.join("full.log");
    let (mut wal, recovered) = Wal::<Entry>::open(&path, MAX_RECORD_BYTES, &RECORDS).expect("open");
    assert!(recovered.is_empty(), "a fresh log recovers nothing");
    wal.append(records).expect("append");
    fs::read(&path).expect("read back")
}

/// A log's header width: the length of a log that holds no record.
fn header_len(dir: &Path) -> usize {
    let path = dir.join("empty.log");
    drop(Wal::<Entry>::open(&path, MAX_RECORD_BYTES, &RECORDS).expect("open"));
    fs::read(&path).expect("read back").len()
}

/// Writes `bytes` as a log file and opens it. Returns what recovery found, and the path.
fn recover(dir: &Path, name: &str, bytes: &[u8]) -> (Vec<Entry>, PathBuf) {
    let path = dir.join(name);
    fs::write(&path, bytes).expect("write case");
    let (_wal, recovered) = Wal::<Entry>::open(&path, MAX_RECORD_BYTES, &RECORDS).expect("open");
    (recovered, path)
}

#[test]
fn every_truncation_recovers_a_prefix_and_stays_recovered() {
    let dir = tempfile::tempdir().expect("tempdir");
    let records = entries(6);
    let full = written(dir.path(), &records);

    let mut previous = 0usize;
    for cut in 0..=full.len() {
        let (recovered, path) = recover(dir.path(), &format!("cut{cut}.log"), &full[..cut]);

        // 1. Prefix.
        assert_eq!(
            recovered[..],
            records[..recovered.len()],
            "truncating at {cut} recovered something that is not a prefix of the \
             appended records",
        );

        // 2. Monotone.
        assert!(
            recovered.len() >= previous,
            "truncating at {cut} recovered {} records, fewer than the {previous} \
             recovered at {}: recovery is not monotone in how much of the file \
             survived",
            recovered.len(),
            cut - 1,
        );
        previous = recovered.len();

        // 3. Durable.
        let again = Wal::<Entry>::open(&path, MAX_RECORD_BYTES, &RECORDS)
            .expect("reopen")
            .1;
        assert_eq!(
            again, recovered,
            "reopening the log recovered at {cut} produced a different history: \
             the torn tail was not truncated durably",
        );

        // 4. Usable.
        let mut wal = Wal::<Entry>::open(&path, MAX_RECORD_BYTES, &RECORDS)
            .expect("reopen")
            .0;
        let extra = Entry {
            seq: 999,
            body: "after".into(),
        };
        wal.append(std::slice::from_ref(&extra))
            .expect("append after recovery");
        drop(wal);
        let after = Wal::<Entry>::open(&path, MAX_RECORD_BYTES, &RECORDS)
            .expect("reopen after append")
            .1;
        let mut expected = recovered.clone();
        expected.push(extra);
        assert_eq!(
            after, expected,
            "a log recovered at {cut} did not accept an append cleanly",
        );
    }

    // The loop saw the log grow from empty to whole.
    assert_eq!(
        previous,
        records.len(),
        "the untruncated file did not recover every record",
    );
    assert!(full.len() > 50, "the corpus of crash points was too small");
}

#[test]
fn every_single_byte_corruption_drops_that_record_and_the_rest() {
    let dir = tempfile::tempdir().expect("tempdir");
    let records = entries(5);
    let full = written(dir.path(), &records);

    let header = header_len(dir.path());
    for pos in 0..full.len() {
        let mut corrupt = full.clone();
        // Flip the low bit.
        corrupt[pos] ^= 1;

        if pos < header {
            // A damaged header is refused: nothing says what the frames are.
            let path = dir.path().join(format!("hdr{pos}.log"));
            fs::write(&path, &corrupt).expect("write case");
            assert!(
                Wal::<Entry>::open(&path, MAX_RECORD_BYTES, &RECORDS).is_err(),
                "corrupting header byte {pos} was accepted; a log whose identity is \
                 damaged must be refused, not scanned",
            );
            continue;
        }

        let (recovered, _) = recover(dir.path(), &format!("bit{pos}.log"), &corrupt);

        assert!(
            recovered.len() <= records.len(),
            "corrupting byte {pos} recovered more records than were ever written",
        );
        assert_eq!(
            recovered[..],
            records[..recovered.len()],
            "corrupting byte {pos} recovered a history that is not a prefix of \
             the appended records: a damaged record was returned as good",
        );
    }
}

#[test]
fn a_length_header_claiming_more_than_the_file_holds_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let records = entries(3);
    let mut full = written(dir.path(), &records);

    // Set the first frame's length to `MAX_RECORD_BYTES + 1`. The scan must stop there,
    // not trust the length.
    let header = header_len(dir.path());
    full[header..header + 4].copy_from_slice(&(MAX_RECORD_BYTES + 1).to_le_bytes());
    let (recovered, _) = recover(dir.path(), "oversized.log", &full);
    assert!(
        recovered.is_empty(),
        "an oversized length header was trusted; recovery returned {} records",
        recovered.len(),
    );
}
