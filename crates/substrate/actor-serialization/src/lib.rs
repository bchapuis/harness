//! Turns a typed value into bytes and back, in the one format a system's
//! deployment chose (actor §3.4).
//!
//! Which types are built from network bytes is decided by the dispatch
//! registry in `actor`, not here (actor §6).

use serde::Serialize;
use serde::de::DeserializeOwned;

/// What a message or reply type meets to cross the wire (actor §3.4). Every
/// type that qualifies has it; nothing implements it by hand.
///
/// The bound checks that a type has both directions, not that one undoes the
/// other. That a value decodes to itself under the deployment's codec is the
/// author's to ensure: each [`Codec`] names the types it cannot carry.
pub trait SerializationRequirement: Serialize + DeserializeOwned + Send + 'static {}

impl<T: Serialize + DeserializeOwned + Send + 'static> SerializationRequirement for T {}

/// A wire format. Both ends of an association hold the same one.
///
/// Neither format sorts what it is given, so equal values encode to equal
/// bytes only when their types iterate in a fixed order: a `BTreeMap`, not a
/// `HashMap`.
#[derive(Clone, Copy, Debug)]
pub enum Codec {
    /// Readable and self-describing. It has no byte-string form, so a
    /// `Vec<u8>` costs about 3.6 bytes per byte.
    ///
    /// Some values do not survive it: `Some(None)` reads back as `None`, a
    /// float that is not finite encodes as `null` and does not decode, and a
    /// value nested more than 127 levels encodes but does not decode. A map
    /// whose keys are neither strings, integers, nor the like does not encode.
    Json,
    /// Compact: a `Vec<u8>` costs its length plus a varint. It is not
    /// self-describing, so a type that needs `deserialize_any`
    /// (`serde_json::Value`, `#[serde(untagged)]`, `#[serde(flatten)]`,
    /// `#[serde(tag = "...")]`) does not decode. Fields are told apart by
    /// position alone, so one that `skip_serializing_if` leaves out shifts
    /// those after it, which can misread with no error.
    Postcard,
}

impl Codec {
    /// The name two nodes compare when they associate, and a store stamps on
    /// its records. It is permanent (actor §3.4): a store written under one
    /// name opens under no other, and a change to an encoding takes a new
    /// name.
    pub fn name(self) -> &'static str {
        match self {
            Codec::Json => "json",
            Codec::Postcard => "postcard",
        }
    }

    pub fn encode<T: Serialize>(self, value: &T) -> Result<Vec<u8>, CodecError> {
        match self {
            Codec::Json => serde_json::to_vec(value).map_err(error),
            Codec::Postcard => postcard::to_allocvec(value).map_err(error),
        }
    }

    /// Decodes a value that takes up the whole of `bytes`. Bytes left over are
    /// an error under every codec: what they follow is a prefix of something
    /// else, not the value that was sent.
    pub fn decode<T: DeserializeOwned>(self, bytes: &[u8]) -> Result<T, CodecError> {
        match self {
            Codec::Json => serde_json::from_slice(bytes).map_err(error),
            // Not `from_bytes`, which ignores what it leaves unread.
            Codec::Postcard => match postcard::take_from_bytes(bytes).map_err(error)? {
                (value, []) => Ok(value),
                (_, rest) => Err(error(format_args!("{} trailing bytes", rest.len()))),
            },
        }
    }
}

/// Why a value did not encode or decode.
#[derive(Debug)]
pub struct CodecError(String);

fn error(cause: impl std::fmt::Display) -> CodecError {
    CodecError(cause.to_string())
}

impl std::fmt::Display for CodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CodecError {}

#[cfg(test)]
mod tests {
    use super::Codec;

    const CODECS: [Codec; 2] = [Codec::Json, Codec::Postcard];

    #[test]
    fn a_value_round_trips() {
        let value = ("greeter".to_string(), 3_u32, vec![0x5a_u8; 4]);
        for codec in CODECS {
            let bytes = codec.encode(&value).unwrap();
            let back: (String, u32, Vec<u8>) = codec.decode(&bytes).unwrap();
            assert_eq!(back, value, "{}", codec.name());
        }
    }

    #[test]
    fn malformed_input_is_an_error() {
        for codec in CODECS {
            let read = codec.decode::<String>(&[0xff, 0xff, 0xff]);
            assert!(read.is_err(), "{}", codec.name());
        }
    }

    #[test]
    fn a_value_followed_by_more_bytes_is_an_error() {
        for codec in CODECS {
            let mut bytes = codec.encode(&7_u32).unwrap();
            assert_eq!(codec.decode::<u32>(&bytes).unwrap(), 7);
            bytes.push(b'0');
            bytes.push(b'x');
            assert!(codec.decode::<u32>(&bytes).is_err(), "{}", codec.name());
        }
        // A unit struct encodes to nothing, so any bytes at all are left over.
        assert!(Codec::Postcard.decode::<()>(&[]).is_ok());
        assert!(Codec::Postcard.decode::<()>(&[0]).is_err());
    }

    /// A length far past the input is an error, found without allocating it.
    #[test]
    fn a_length_past_the_input_is_an_error() {
        let huge = Codec::Postcard.encode(&u64::from(u32::MAX)).unwrap();
        assert!(Codec::Postcard.decode::<Vec<u8>>(&huge).is_err());
        assert!(Codec::Postcard.decode::<Vec<u64>>(&huge).is_err());
        assert!(Codec::Postcard.decode::<String>(&huge).is_err());
    }

    /// Stored and compared, so a rename would lock every store out.
    #[test]
    fn the_names_are_permanent() {
        assert_eq!(CODECS.map(Codec::name), ["json", "postcard"]);
    }

    /// The sizes the variants' docs state, which steer a deployment's choice.
    #[test]
    fn bulk_bytes_cost_what_the_docs_say() {
        let block: Vec<u8> = (0..=255).cycle().take(1024).collect();
        let json = Codec::Json.encode(&block).unwrap().len() as f64 / 1024.0;
        assert!((3.5..3.7).contains(&json), "json: {json} bytes per byte");
        assert_eq!(Codec::Postcard.encode(&block).unwrap().len(), 1024 + 2);
    }
}
