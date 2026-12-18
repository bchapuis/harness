//! A byte range of a blob and the proof that binds it to the blob id
//! (entity-storage §9), so a ranged get moves the range and not the whole blob.
//! It travels as the reply to `entity.GetBlob` (entity-storage §3.3).
//!
//! A blob id is the root of a BLAKE3 tree over 1 KiB chunks. A replica answers a
//! range with the chunks that cover it and, for each subtree beside them, the
//! subtree's chaining value: at most two per level, so a few hundred bytes. The
//! reader hashes the chunks, merges them with the chaining values up to the root,
//! and compares the root with the id. Nothing outside the chunks is trusted:
//! a wrong chaining value or byte gives another root, and so does a claimed
//! length that would change the answer.
//!
//! The replica recomputes the chaining values from its copy on every answer
//! rather than storing the tree beside the blob. Hashing a blob is cheap beside
//! sending it (hardware-envelope §3.3), and a stored tree is a second thing to
//! keep right. The price is that a fault anywhere in the serving copy fails the
//! proof, not only one inside the range; the reader then asks the next replica.

use std::ops::Range;

use blake3::CHUNK_LEN;
use blake3::hazmat::ChainingValue;
use blake3::hazmat::HasherExt;
use blake3::hazmat::Mode;
use blake3::hazmat::left_subtree_len;
use blake3::hazmat::merge_subtrees_non_root;
use blake3::hazmat::merge_subtrees_root;
use serde::Deserialize;
use serde::Serialize;

use super::BlobId;

const CHUNK: u64 = CHUNK_LEN as u64;
const CV_LEN: usize = 32;

/// The chunks of a blob that cover a requested range, the blob's length, and the
/// chaining values of the subtrees beside them, in the tree's left-to-right
/// order. A whole blob is the slice that covers every chunk, with no proof.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobSlice {
    /// The blob's length in bytes, which fixes the tree's shape.
    pub len: u64,
    /// The covering chunks, from the first's start to the last's end.
    #[serde(with = "serde_bytes")]
    pub bytes: Vec<u8>,
    /// Concatenated 32-byte chaining values.
    #[serde(with = "serde_bytes")]
    pub proof: Vec<u8>,
}

impl std::fmt::Debug for BlobSlice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlobSlice")
            .field("len", &self.len)
            .field("bytes", &self.bytes.len())
            .field("proof", &(self.proof.len() / CV_LEN))
            .finish()
    }
}

/// `range` clamped to a blob of `len` bytes, as a get answers it: past the end
/// is empty, and so is a range that ends before it starts.
pub(crate) fn clamp(len: u64, range: &Range<u64>) -> Range<u64> {
    let start = range.start.min(len);
    start..range.end.min(len).max(start)
}

/// The chunk-aligned bytes a slice carries for `range` of a blob of `len` bytes.
/// An empty range still carries one chunk, the one at its start or else the
/// last, so that every answer proves the blob is there. Wherever the blob's
/// length cuts the range, the chunk holding its last byte is among those
/// carried, so the length is proven exactly where it decides the answer: a
/// replica cannot claim a shorter blob and have a range read as past its end.
fn cover(len: u64, range: &Range<u64>) -> Range<u64> {
    let range = clamp(len, range);
    let (first, last) = if range.is_empty() {
        let chunk = range.start.min(len.saturating_sub(1)) / CHUNK;
        (chunk, chunk + 1)
    } else {
        (range.start / CHUNK, range.end.div_ceil(CHUNK))
    };
    first * CHUNK..(last * CHUNK).min(len)
}

/// The chaining value of the subtree of `bytes` starting at `offset` in its blob.
fn chaining_value(bytes: &[u8], offset: u64) -> ChainingValue {
    let mut hasher = blake3::Hasher::new();
    hasher.set_input_offset(offset);
    hasher.update(bytes);
    hasher.finalize_non_root()
}

impl BlobSlice {
    /// The slice of `blob` covering `range`, or the whole blob when `range` is
    /// `None`. What a replica answers to a get (entity-storage §3.3).
    pub fn cut(blob: Vec<u8>, range: Option<&Range<u64>>) -> BlobSlice {
        let len = blob.len() as u64;
        let span = match range {
            Some(range) => cover(len, range),
            None => 0..len,
        };
        let mut proof = Vec::new();
        if span != (0..len) {
            beside(&blob, 0, len, &span, &mut proof);
        }
        let bytes = if span == (0..len) {
            blob
        } else {
            blob[span.start as usize..span.end as usize].to_vec()
        };
        BlobSlice { len, bytes, proof }
    }

    /// Whether the slice carries the whole blob, so a verified one can be kept
    /// as a copy.
    pub fn is_whole(&self) -> bool {
        self.bytes.len() as u64 == self.len
    }

    /// Where `range` lies in [`bytes`](BlobSlice::bytes), if the slice is the
    /// one for `range` (or for the whole blob, when `range` is `None`) and it
    /// hashes to `id` (**E17**).
    pub fn verify(&self, id: BlobId, range: Option<&Range<u64>>) -> Option<Range<usize>> {
        let whole = 0..self.len;
        let span = match range {
            Some(range) => cover(self.len, range),
            None => whole.clone(),
        };
        if self.bytes.len() as u64 != span.end - span.start
            || !self.proof.len().is_multiple_of(CV_LEN)
        {
            return None;
        }
        let root = if span == whole {
            // The whole blob, which also covers every blob of one chunk.
            self.proof.is_empty().then(|| blake3::hash(&self.bytes))?
        } else {
            let mut reader = Reader {
                span: &span,
                bytes: &self.bytes,
                proof: self.proof.chunks_exact(CV_LEN),
            };
            // A partial span means at least two chunks, so the root is a parent.
            let left = left_subtree_len(self.len);
            let l = reader.chaining_value(0, left)?;
            let r = reader.chaining_value(left, self.len - left)?;
            if reader.proof.next().is_some() {
                return None;
            }
            merge_subtrees_root(&l, &r, Mode::Hash)
        };
        if root.as_bytes() != id.as_bytes() {
            return None;
        }
        let wanted = match range {
            Some(range) => clamp(self.len, range),
            None => whole,
        };
        Some((wanted.start - span.start) as usize..(wanted.end - span.start) as usize)
    }
}

/// Push the chaining value of every maximal subtree of `[offset, offset + size)`
/// that lies outside `span`, left to right. Span and subtree bounds are chunk
/// boundaries or the blob's end, so a subtree meets the span wholly, not at all,
/// or across a split.
fn beside(blob: &[u8], offset: u64, size: u64, span: &Range<u64>, proof: &mut Vec<u8>) {
    let end = offset + size;
    if span.start <= offset && end <= span.end {
        return;
    }
    if end <= span.start || span.end <= offset {
        proof.extend_from_slice(&chaining_value(
            &blob[offset as usize..end as usize],
            offset,
        ));
        return;
    }
    let left = left_subtree_len(size);
    beside(blob, offset, left, span, proof);
    beside(blob, offset + left, size - left, span, proof);
}

/// The reader's walk, the mirror of [`beside`]: a subtree inside the span is
/// hashed from the bytes, one outside it is the next value of the proof.
struct Reader<'a> {
    span: &'a Range<u64>,
    bytes: &'a [u8],
    proof: std::slice::ChunksExact<'a, u8>,
}

impl Reader<'_> {
    fn chaining_value(&mut self, offset: u64, size: u64) -> Option<ChainingValue> {
        let end = offset + size;
        if self.span.start <= offset && end <= self.span.end {
            let at = (offset - self.span.start) as usize;
            return Some(chaining_value(&self.bytes[at..at + size as usize], offset));
        }
        if end <= self.span.start || self.span.end <= offset {
            return self.proof.next()?.try_into().ok();
        }
        let left = left_subtree_len(size);
        let l = self.chaining_value(offset, left)?;
        let r = self.chaining_value(offset + left, size - left)?;
        Some(merge_subtrees_non_root(&l, &r, Mode::Hash))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bytes that differ chunk to chunk, so a misplaced chunk cannot verify.
    fn blob(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 + i / 1024) as u8).collect()
    }

    /// The range `range` of `bytes`, read the way a get reads it: cut on the
    /// replica, verified on the reader.
    fn read(bytes: &[u8], range: Range<u64>) -> Option<Vec<u8>> {
        let id = BlobId::of(bytes);
        let slice = BlobSlice::cut(bytes.to_vec(), Some(&range));
        let at = slice.verify(id, Some(&range))?;
        Some(slice.bytes[at].to_vec())
    }

    fn expected(bytes: &[u8], range: Range<u64>) -> Vec<u8> {
        let range = clamp(bytes.len() as u64, &range);
        bytes[range.start as usize..range.end as usize].to_vec()
    }

    const K: u64 = CHUNK;

    #[test]
    #[allow(
        clippy::reversed_empty_ranges,
        reason = "a reversed range reads as empty"
    )]
    fn a_range_verifies_at_every_boundary_unaligned_empty_and_past_the_end() {
        for len in [
            0,
            1,
            1023,
            1024,
            1025,
            2048,
            3000,
            4096,
            5 * 1024 + 7,
            64 * 1024 + 1,
        ] {
            let bytes = blob(len as usize);
            let ranges = [
                0..0,
                0..1,
                0..K,
                K - 1..K + 1,
                K..2 * K,
                K..K,
                3..4 * K + 5,
                2 * K + 1..2 * K + 2,
                0..len,
                len / 2..len,
                len..len + 10,
                len + 5..len + 9,
                7..3,
                0..u64::MAX,
            ];
            for range in ranges {
                assert_eq!(
                    read(&bytes, range.clone()),
                    Some(expected(&bytes, range.clone())),
                    "len {len}, range {range:?}"
                );
            }
        }
    }

    #[test]
    fn a_whole_slice_carries_the_blob_and_no_proof() {
        let bytes = blob(10_000);
        let id = BlobId::of(&bytes);
        let slice = BlobSlice::cut(bytes.clone(), None);
        assert!(slice.is_whole() && slice.proof.is_empty());
        assert_eq!(slice.verify(id, None), Some(0..bytes.len()));
        assert_eq!(slice.verify(BlobId::of(b"other"), None), None);
    }

    /// Recomputed from the serving copy, a proof fails on a fault anywhere in
    /// it; the reader then asks another replica.
    #[test]
    fn a_fault_in_the_serving_copy_fails_the_range() {
        let bytes = blob(16 * 1024);
        let id = BlobId::of(&bytes);
        let range = 5 * K + 10..6 * K + 20;
        for at in [0, 5 * K as usize + 15, 15 * K as usize] {
            let mut copy = bytes.clone();
            copy[at] ^= 1;
            let slice = BlobSlice::cut(copy, Some(&range));
            assert_eq!(
                slice.verify(id, Some(&range)),
                None,
                "a flip at {at} verified"
            );
        }
    }

    /// The reader trusts nothing of the answer but what hashes to the id: not a
    /// flipped byte or chaining value, a dropped or extra one, nor a slice cut
    /// for another range.
    #[test]
    fn a_tampered_answer_fails() {
        let bytes = blob(9 * 1024 + 100);
        let id = BlobId::of(&bytes);
        let range = 3 * K + 1..3 * K + 2;
        let honest = BlobSlice::cut(bytes.clone(), Some(&range));
        assert!(honest.verify(id, Some(&range)).is_some());
        assert!(!honest.proof.is_empty());

        let mut tampered = Vec::new();
        let mut t = honest.clone();
        t.bytes[0] ^= 1;
        tampered.push(t);
        let mut t = honest.clone();
        t.proof[5] ^= 1;
        tampered.push(t);
        let mut t = honest.clone();
        t.proof.truncate(t.proof.len() - CV_LEN);
        tampered.push(t);
        let mut t = honest.clone();
        t.proof.extend_from_slice(&[0; CV_LEN]);
        tampered.push(t);
        tampered.push(BlobSlice::cut(bytes.clone(), Some(&(5 * K..5 * K + 1))));
        for t in tampered {
            assert_eq!(t.verify(id, Some(&range)), None, "{t:?} verified");
        }
    }

    /// The length a replica claims shapes the tree, and decides where a range
    /// is cut short. A claim that would change the answer puts the claimed last
    /// chunk among the hashed ones and fails; a claim that leaves the answer as
    /// it is may verify, since it only reshapes subtrees the proof stands in
    /// for. Either way no wrong byte comes back.
    #[test]
    fn a_false_length_never_changes_the_answer() {
        let bytes = blob(9 * 1024 + 100);
        let len = bytes.len() as u64;
        let id = BlobId::of(&bytes);
        for range in [
            3 * K + 1..3 * K + 2,
            8 * K..len + 5,
            len - 1..len + 1,
            len..len + 3,
            0..len,
        ] {
            let honest = BlobSlice::cut(bytes.clone(), Some(&range));
            for claim in [
                1,
                K,
                3 * K,
                3 * K + 2,
                4 * K,
                8 * K,
                len - 1,
                len + 1,
                10 * K,
                64 * K,
            ] {
                let mut t = honest.clone();
                t.len = claim;
                if let Some(at) = t.verify(id, Some(&range)) {
                    assert_eq!(
                        t.bytes[at].to_vec(),
                        expected(&bytes, range.clone()),
                        "a claimed length of {claim} changed the answer for {range:?}"
                    );
                }
            }
        }

        // A replica claiming the blob ends before the range, so that the range
        // reads as empty, must prove the end it claims.
        let range = 5 * K..5 * K + 10;
        let short = BlobSlice::cut(bytes[..3 * K as usize].to_vec(), Some(&range));
        assert_eq!(short.verify(id, Some(&range)), None);
    }

    /// The point of the slice: it costs the range, rounded out to chunks, and
    /// two chaining values per level of the tree at most.
    #[test]
    fn a_slice_costs_the_range_and_a_logarithmic_proof() {
        let len = 4 << 20;
        let bytes = blob(len);
        let levels = (len as u64 / K).ilog2() as usize;
        for range in [
            0..1,
            1_000_000..1_004_096,
            3 * K - 1..3 * K + 1,
            len as u64 - 1..len as u64,
        ] {
            let slice = BlobSlice::cut(bytes.clone(), Some(&range));
            assert!(slice.bytes.len() as u64 <= range.end - range.start + 2 * (K - 1) + 1);
            assert!(slice.proof.len() <= 2 * levels * CV_LEN, "{slice:?}");
        }
    }
}
