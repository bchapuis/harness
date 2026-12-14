//! Content-defined chunking, so an edit to facet 0's state disturbs only the
//! chunks it touches.
//!
//! Re-encoding a value shifts every byte after an edit, so fixed offsets would
//! make every later chunk new. A cut lands where a rolling hash of the last few
//! dozen bytes hits a rare pattern instead, and chunks after an insertion stay
//! byte-identical and dedup (entity-storage §9). The hash is FastCDC's gear function
//! without normalization: the min and max bounds already cap both tails.

/// Below this, the 32-byte id in the manifest rivals the bytes it names.
const MIN_CHUNK_BYTES: usize = 16 * 1024;

/// Each chunk is a quorum put with its own round trip, which bounds this from below.
const AVG_CHUNK_BYTES: usize = 64 * 1024;

/// Forces a cut when content starves the hash, such as a run of one byte.
const MAX_CHUNK_BYTES: usize = 256 * 1024;

/// The top `log2(AVG_CHUNK_BYTES)` bits. Bit *j* of the hash has seen only the last *j*
/// bytes, so the top bits are the ones that see a whole window.
const MASK: u64 = !(u64::MAX >> AVG_CHUNK_BYTES.trailing_zeros());

/// One pseudo-random word per byte value, from a fixed SplitMix64 sequence.
/// It must never change: a new table cuts new boundaries, and every chunk
/// already stored would then dedup against nothing.
const GEAR: [u64; 256] = {
    let mut table = [0u64; 256];
    let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut i = 0;
    while i < 256 {
        seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        table[i] = z ^ (z >> 31);
        i += 1;
    }
    table
};

/// Split `bytes` into chunks of `MIN_CHUNK_BYTES..=MAX_CHUNK_BYTES` bytes, but for a shorter last one.
pub(crate) fn split(bytes: &[u8]) -> Vec<&[u8]> {
    let mut chunks = Vec::new();
    let mut rest = bytes;
    while !rest.is_empty() {
        let (chunk, tail) = rest.split_at(cut_point(rest));
        chunks.push(chunk);
        rest = tail;
    }
    chunks
}

fn cut_point(bytes: &[u8]) -> usize {
    let limit = bytes.len().min(MAX_CHUNK_BYTES);
    if limit <= MIN_CHUNK_BYTES {
        return limit;
    }
    let mut hash = 0u64;
    for (i, &byte) in bytes[..limit].iter().enumerate() {
        hash = (hash << 1).wrapping_add(GEAR[byte as usize]);
        if i + 1 >= MIN_CHUNK_BYTES && hash & MASK == 0 {
            return i + 1;
        }
    }
    limit
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deterministic pseudo-random bytes, without an RNG crate.
    fn content(len: usize, seed: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        let mut z = seed | 1;
        while out.len() < len {
            z = z
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            out.extend_from_slice(&z.to_le_bytes());
        }
        out.truncate(len);
        out
    }

    #[test]
    fn chunks_cover_the_input_in_order() {
        let bytes = content(4 * 1024 * 1024, 7);
        let chunks = split(&bytes);
        assert_eq!(chunks.concat(), bytes, "the split must be lossless");
        assert!(chunks.len() > 1, "4 MiB must cut into more than one chunk");
    }

    #[test]
    fn every_chunk_but_the_last_respects_the_bounds() {
        let bytes = content(4 * 1024 * 1024, 11);
        let chunks = split(&bytes);
        for chunk in &chunks[..chunks.len() - 1] {
            assert!(
                (MIN_CHUNK_BYTES..=MAX_CHUNK_BYTES).contains(&chunk.len()),
                "chunk of {} bytes is outside {MIN_CHUNK_BYTES}..={MAX_CHUNK_BYTES}",
                chunk.len()
            );
        }
        assert!(chunks.last().unwrap().len() <= MAX_CHUNK_BYTES);
    }

    #[test]
    fn a_payload_under_the_minimum_is_one_chunk() {
        assert!(split(&[]).is_empty());
        let small = content(MIN_CHUNK_BYTES - 1, 3);
        assert_eq!(split(&small).len(), 1);
    }

    #[test]
    fn incompressible_sameness_still_terminates_at_the_maximum() {
        let flat = vec![0xABu8; 1024 * 1024];
        let chunks = split(&flat);
        assert_eq!(chunks.concat(), flat);
        for chunk in &chunks[..chunks.len() - 1] {
            assert_eq!(chunk.len(), MAX_CHUNK_BYTES);
        }
    }

    #[test]
    fn an_insertion_disturbs_only_the_chunks_around_it() {
        let before = content(2 * 1024 * 1024, 23);
        let mut after = before.clone();
        after.splice(1_000_000..1_000_000, content(1024, 99));

        let old: Vec<&[u8]> = split(&before);
        let new: Vec<&[u8]> = split(&after);
        let head = zip_common(old.iter(), new.iter());
        let tail = zip_common(old.iter().rev(), new.iter().rev());
        assert!(head > 0 && tail > 0, "the splice is in the middle");
        let disturbed = old.len() - head - tail;
        assert!(
            disturbed <= 2,
            "an insertion should disturb a chunk or two, not {disturbed} of {}",
            old.len()
        );
    }

    /// How many leading elements the two iterators agree on.
    fn zip_common<'a>(
        a: impl Iterator<Item = &'a &'a [u8]>,
        b: impl Iterator<Item = &'a &'a [u8]>,
    ) -> usize {
        a.zip(b).take_while(|(a, b)| a == b).count()
    }

    #[test]
    fn an_appended_tail_leaves_the_prefix_alone() {
        let before = content(1024 * 1024, 41);
        let mut after = before.clone();
        after.extend_from_slice(&content(200 * 1024, 42));

        let old = split(&before);
        let new = split(&after);
        let shared = zip_common(old.iter(), new.iter());
        assert!(
            shared + 1 >= old.len(),
            "an append must leave all but the final chunk untouched: {shared} of {}",
            old.len()
        );
    }
}
