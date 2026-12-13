//! Messages and their wire identity (actor §3.1, §6).

use actor_serialization::SerializationRequirement;

/// A message type's stable name on the wire, and its dispatch key (actor §6).
///
/// A `Manifest` is always a declared identity. Text read off the wire stays a
/// `&str` until the recipient's registration matches it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Manifest(&'static str);

impl Manifest {
    pub const fn new(id: &'static str) -> Manifest {
        Manifest(id)
    }

    pub const fn as_str(&self) -> &'static str {
        self.0
    }
}

impl std::fmt::Display for Manifest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

/// A serializable value sent to an actor (actor §3.1).
///
/// A handler that can fail declares `type Reply = Result<T, E>`: an
/// application failure is a value in the reply, never a
/// [`CallError`](crate::CallError).
pub trait Message: SerializationRequirement {
    type Reply: SerializationRequirement;

    /// Stable across recompilation and renames, and unique among the messages
    /// one actor accepts.
    const MANIFEST: Manifest;
}
