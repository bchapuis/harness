//! A JSON value inside a journaled or wire type: a tool's input, its result.
//!
//! `serde_json::Value` decodes only from a self-describing format, so under a
//! compact codec such as Postcard, which is not one, a field holding one is
//! written as its JSON text instead. A human-readable format, JSON, keeps the
//! value as it is, which is what the gateway serves. Use [`value`] on a
//! `Value` field and [`outcome`] on a `Result<Value, ToolError>` field.

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use serde::de::Error as _;
use serde::ser::Error as _;
use serde_json::Value;

use crate::sandbox::ToolError;

/// `#[serde(with = "crate::json::value")]`.
pub(crate) mod value {
    use super::*;

    pub(crate) fn serialize<S: Serializer>(value: &Value, s: S) -> Result<S::Ok, S::Error> {
        if s.is_human_readable() {
            value.serialize(s)
        } else {
            let text = serde_json::to_string(value).map_err(S::Error::custom)?;
            s.serialize_str(&text)
        }
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Value, D::Error> {
        if d.is_human_readable() {
            Value::deserialize(d)
        } else {
            let text = String::deserialize(d)?;
            serde_json::from_str(&text).map_err(D::Error::custom)
        }
    }
}

/// `#[serde(with = "crate::json::outcome")]`.
pub(crate) mod outcome {
    use super::*;

    pub(crate) fn serialize<S: Serializer>(
        outcome: &Result<Value, ToolError>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        outcome.as_ref().map(Borrowed).serialize(s)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Result<Value, ToolError>, D::Error> {
        Ok(Result::<Owned, ToolError>::deserialize(d)?.map(|Owned(value)| value))
    }

    // The value inside an outcome, written as `value` writes it: under JSON an
    // outcome still reads `{"Ok": ...}`.
    struct Borrowed<'a>(&'a Value);

    impl Serialize for Borrowed<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            value::serialize(self.0, s)
        }
    }

    struct Owned(Value);

    impl<'de> Deserialize<'de> for Owned {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Owned, D::Error> {
            value::deserialize(d).map(Owned)
        }
    }
}

#[cfg(test)]
mod tests {
    use actor::Codec;
    use serde::Serialize;
    use serde::de::DeserializeOwned;
    use serde_json::Value;
    use serde_json::json;

    use crate::agent::StepOutcome;
    use crate::model::ToolCall;
    use crate::record::CallId;
    use crate::record::RecordBody;
    use crate::record::TranscriptEntry;
    use crate::record::TurnId;
    use crate::record::UnansweredCall;
    use crate::sandbox::ToolError;

    fn input() -> Value {
        json!({"path": "a.txt", "lines": [1, 2.5, null], "deep": {"ok": true}})
    }

    /// Encodes, decodes, and encodes again to the same bytes, under each codec.
    fn round_trips<T: Serialize + DeserializeOwned>(value: &T) {
        for codec in [Codec::Json, Codec::Postcard] {
            let bytes = codec.encode(value).unwrap();
            let back: T = codec.decode(&bytes).unwrap();
            assert_eq!(codec.encode(&back).unwrap(), bytes, "{codec:?}");
        }
    }

    #[test]
    fn a_bare_value_does_not_decode_under_postcard() {
        let bytes = Codec::Postcard.encode(&input()).unwrap();
        assert!(Codec::Postcard.decode::<Value>(&bytes).is_err());
    }

    #[test]
    fn every_type_holding_a_value_round_trips_under_both_codecs() {
        let call = ToolCall {
            id: CallId::new("c1"),
            name: "read_file".into(),
            input: input(),
        };
        round_trips(&call);
        let back: ToolCall = Codec::Postcard
            .decode(&Codec::Postcard.encode(&call).unwrap())
            .unwrap();
        assert_eq!(back, call);
        for outcome in [Ok(input()), Err(ToolError::Timeout)] {
            round_trips(&RecordBody::ToolOutcome {
                turn: TurnId::new("t1"),
                call: CallId::new("c1"),
                outcome: outcome.clone(),
            });
            round_trips(&TranscriptEntry::ToolOutcome {
                call: CallId::new("c1"),
                outcome: outcome.clone(),
            });
            round_trips(&StepOutcome::Tool(outcome));
        }
        round_trips(&UnansweredCall {
            name: "read_file".into(),
            input: input(),
            child: None,
        });
    }

    #[test]
    fn json_keeps_the_value_as_it_is() {
        let entry = TranscriptEntry::ToolOutcome {
            call: CallId::new("c1"),
            outcome: Ok(json!({"n": 1})),
        };
        let text = String::from_utf8(Codec::Json.encode(&entry).unwrap()).unwrap();
        assert_eq!(
            text,
            r#"{"ToolOutcome":{"call":"c1","outcome":{"Ok":{"n":1}}}}"#
        );
    }
}
