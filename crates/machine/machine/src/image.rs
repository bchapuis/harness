//! The name of a base image (machine §2).

use std::fmt;
use std::io;
use std::str::FromStr;

use entity::facet::BlobId;
use serde::Deserialize;
use serde::Serialize;

/// The BLAKE3 digest of an image's bytes, written as 64 lowercase hexadecimal
/// digits (machine §8).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ImageId(BlobId);

impl ImageId {
    /// The id of the image `bytes` yields, read to its end.
    pub fn of(bytes: impl io::Read) -> io::Result<ImageId> {
        let mut hasher = blake3::Hasher::new();
        hasher.update_reader(bytes)?;
        Ok(ImageId::from(hasher.finalize()))
    }
}

impl From<blake3::Hash> for ImageId {
    fn from(digest: blake3::Hash) -> ImageId {
        ImageId(BlobId::from_bytes(*digest.as_bytes()))
    }
}

/// All zeros: what the state of a machine not yet provisioned holds.
impl Default for ImageId {
    fn default() -> ImageId {
        ImageId(BlobId::from_bytes([0; 32]))
    }
}

impl fmt::Display for ImageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for ImageId {
    type Err = String;

    /// Only the one written form: the store's key and the file a node holds
    /// are the id as text.
    fn from_str(text: &str) -> Result<ImageId, String> {
        let written = text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        let id = written.then(|| BlobId::from_hex(text)).flatten();
        id.map(ImageId)
            .ok_or_else(|| "expected an image id, 64 lowercase hexadecimal digits".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_reads_back_from_its_text_and_from_no_other_form() {
        let id = ImageId::of(&b"an image"[..]).expect("read");
        assert_eq!(id, ImageId(BlobId::of(b"an image")));
        let text = id.to_string();
        assert_eq!(text.parse(), Ok(id));
        for other in [
            text.to_uppercase(),
            text[1..].to_string(),
            format!("+{}", &text[1..]),
            // 64 bytes, one character over two of them.
            format!("{}é", &text[2..]),
            "machine.ext4".to_string(),
        ] {
            assert!(other.parse::<ImageId>().is_err(), "{other}");
        }
    }
}
