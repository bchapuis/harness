//! The entity error (spec §3.2). An application failure travels inside the
//! command's reply, never here. The set is closed on purpose, so a caller handles
//! every kind.

use actor_core::CallError;
use actor_core::NodeId;
use serde::Deserialize;
use serde::Serialize;

/// A failure to reach an activation or to commit a command (spec §3.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntityError {
    Call(CallError),
    /// Leadership moved, and the command did not commit. Surfaced only once the
    /// redirect is spent (§5.2).
    NotLeader(NodeId),
    /// No quorum, or a timed-out commit. Ambiguous: the write can still become
    /// visible at its own `Seq`, so it is never retried automatically.
    Unavailable(String),
}

impl From<CallError> for EntityError {
    fn from(err: CallError) -> Self {
        EntityError::Call(err)
    }
}

impl std::fmt::Display for EntityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EntityError::Call(e) => write!(f, "entity call failed: {e}"),
            EntityError::NotLeader(node) => write!(f, "entity shard leadership moved to {node}"),
            EntityError::Unavailable(why) => write!(f, "entity shard unavailable: {why}"),
        }
    }
}

impl std::error::Error for EntityError {}
