//! Node and actor identity (spec §3.2).

use std::sync::Arc;

use serde::Deserialize;
use serde::Serialize;

/// A node's identity: a bare number. Where the node is reached is the
/// transport's concern.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub struct NodeId(u64);

impl NodeId {
    pub const fn new(uid: u64) -> NodeId {
        NodeId(uid)
    }

    pub const fn uid(&self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "node-{}", self.0)
    }
}

/// An actor's name on its node, such as `/user/greeter`.
///
/// Refcounted because an [`ActorId`] is cloned several times per message and
/// the path is its only part that is not `Copy`. Ordering and hashing are the
/// string's: ids key ordered maps whose iteration order reaches the event
/// stream.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct Path(Arc<str>);

impl Path {
    pub fn new(path: impl Into<Arc<str>>) -> Path {
        Path(path.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

// Written by hand so the wire form is a plain string without serde's `rc`
// feature, which would make `Arc` and `Rc` serializable in every crate.
impl Serialize for Path {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

// A visitor, so a format that lends a `&str` allocates the path once. Every
// remote envelope decodes an `ActorId`, and going through `String` would
// allocate twice.
impl<'de> Deserialize<'de> for Path {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Path, D::Error> {
        struct PathVisitor;

        impl serde::de::Visitor<'_> for PathVisitor {
            type Value = Path;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an actor path string")
            }

            fn visit_str<E: serde::de::Error>(self, path: &str) -> Result<Path, E> {
                Ok(Path::new(path))
            }
        }

        deserializer.deserialize_str(PathVisitor)
    }
}

impl std::fmt::Display for Path {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// An actor's cluster-wide identity (spec §3.2).
///
/// The `node` classifies the actor as local or remote with no round trip
/// (spec §5). The `path` comes from a counter its node never reuses. The
/// `incarnation` is that of the process that issued the id, so an id from
/// before a restart never reaches the actor now at the same path.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub struct ActorId {
    node: NodeId,
    path: Path,
    incarnation: u64,
}

impl ActorId {
    pub fn new(node: NodeId, path: Path, incarnation: u64) -> ActorId {
        ActorId {
            node,
            path,
            incarnation,
        }
    }

    pub fn node(&self) -> NodeId {
        self.node
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }
}

impl std::fmt::Display for ActorId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}#{}", self.node, self.path, self.incarnation)
    }
}

#[cfg(test)]
mod tests {
    use actor_serialization::JsonCodec;
    use actor_serialization::PostcardCodec;
    use actor_serialization::decode;
    use actor_serialization::encode;

    use super::*;

    #[test]
    fn an_actor_id_round_trips_through_both_codecs() {
        let id = ActorId::new(NodeId::new(7), Path::new("/user/greeter"), 3);
        let bytes = encode(&PostcardCodec, &id).expect("encodes");
        assert_eq!(
            decode::<ActorId>(&PostcardCodec, &bytes).expect("decodes"),
            id
        );
        let bytes = encode(&JsonCodec, &id).expect("encodes");
        assert_eq!(decode::<ActorId>(&JsonCodec, &bytes).expect("decodes"), id);
    }

    #[test]
    fn cloning_a_path_shares_its_bytes() {
        let path = Path::new("/user/greeter");
        assert_eq!(path.as_str().as_ptr(), path.clone().as_str().as_ptr());
    }
}
