//! Call errors (spec §8.2).

use serde::Deserialize;
use serde::Serialize;

/// A failure to complete a call. The set is closed, so callers match it
/// exhaustively. What a handler decides travels in its reply instead.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CallError {
    /// The call exceeded its deadline.
    Timeout,
    /// The target's node is down, or the association to it was lost.
    Unreachable,
    /// No live actor holds the id.
    DeadLetter,
    /// The target's actor type does not accept the manifest.
    Unhandled,
    /// The target's mailbox is full.
    MailboxFull,
    /// Encoding or decoding failed.
    Serialization(String),
    /// Any other failure of the system.
    System(String),
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::Timeout => f.write_str("call timed out"),
            CallError::Unreachable => f.write_str("recipient unreachable"),
            CallError::DeadLetter => f.write_str("no live actor for recipient"),
            CallError::Unhandled => f.write_str("recipient has no handler for this message"),
            CallError::MailboxFull => f.write_str("recipient mailbox full"),
            CallError::Serialization(e) => write!(f, "serialization failure: {e}"),
            CallError::System(e) => write!(f, "system failure: {e}"),
        }
    }
}

impl std::error::Error for CallError {}

impl From<actor_serialization::CodecError> for CallError {
    fn from(e: actor_serialization::CodecError) -> Self {
        CallError::Serialization(e.to_string())
    }
}
