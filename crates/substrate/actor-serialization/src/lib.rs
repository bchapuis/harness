//! Turns a typed value into bytes and back, in the one format a system's
//! deployment chose (spec §3.4).
//!
//! Which types are built from network bytes is decided by the dispatch
//! registry in `actor-core`, not here (spec §6).

use serde::Serialize;
use serde::de::DeserializeOwned;

/// What a message or reply type meets to cross the wire (spec §3.4). Every
/// type that qualifies has it; nothing implements it by hand.
pub trait SerializationRequirement: Serialize + DeserializeOwned + Send + 'static {}

impl<T: Serialize + DeserializeOwned + Send + 'static> SerializationRequirement for T {}

/// A wire format. Both ends of an association hold the same one.
#[derive(Clone, Copy, Debug)]
pub enum Codec {
    /// Readable and self-describing. It has no byte-string form, so a
    /// `Vec<u8>` costs about 3.6 bytes per byte.
    Json,
    /// Compact: a `Vec<u8>` costs its length plus a varint. It is not
    /// self-describing, so a type that needs `deserialize_any`
    /// (`serde_json::Value`, `#[serde(untagged)]`, `#[serde(flatten)]`) does
    /// not decode.
    Postcard,
}

impl Codec {
    /// The name two nodes compare when they associate, and a store stamps on
    /// its records.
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

    pub fn decode<T: DeserializeOwned>(self, bytes: &[u8]) -> Result<T, CodecError> {
        match self {
            Codec::Json => serde_json::from_slice(bytes).map_err(error),
            Codec::Postcard => postcard::from_bytes(bytes).map_err(error),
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

    /// The sizes the variants' docs state, which steer a deployment's choice.
    #[test]
    fn bulk_bytes_cost_what_the_docs_say() {
        let block: Vec<u8> = (0..=255).cycle().take(1024).collect();
        let json = Codec::Json.encode(&block).unwrap().len() as f64 / 1024.0;
        assert!((3.5..3.7).contains(&json), "json: {json} bytes per byte");
        assert_eq!(Codec::Postcard.encode(&block).unwrap().len(), 1024 + 2);
    }
}
