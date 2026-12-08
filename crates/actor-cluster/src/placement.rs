//! Rendezvous placement (utilities §4.1): each candidate is weighed against the
//! key and the heaviest owns it, so a member joining or leaving moves only its
//! own keys. The weight is an interop constant, pinned by the tests below.

use std::cmp::Reverse;

use actor_core::ActorId;
use actor_core::NodeId;

/// The owner of `key` among `nodes`: the heaviest, ties to the lower id.
pub fn owner(nodes: &[NodeId], key: &[u8]) -> Option<NodeId> {
    top(nodes, key, 1).pop()
}

/// The `n` heaviest of `nodes` for `key`, heaviest first, ties to the lower id.
pub fn top(nodes: &[NodeId], key: &[u8], n: usize) -> Vec<NodeId> {
    let mut ranked: Vec<NodeId> = nodes.to_vec();
    ranked.sort_by_cached_key(|&node| (Reverse(weight(&node_tag(node), key)), node));
    ranked.truncate(n);
    ranked
}

/// `mix64(fnv1a64(tag ‖ key))`.
pub(crate) fn weight(tag: &[u8], key: &[u8]) -> u64 {
    mix64(fnv1a64(tag.iter().chain(key)))
}

/// An actor's tag: its node's tag, its path, its incarnation.
pub(crate) fn actor_tag(id: &ActorId) -> Vec<u8> {
    let mut tag = node_tag(id.node()).to_vec();
    tag.extend_from_slice(id.path().as_str().as_bytes());
    tag.extend_from_slice(&id.incarnation().to_le_bytes());
    tag
}

fn node_tag(node: NodeId) -> [u8; 8] {
    node.uid().to_le_bytes()
}

fn fnv1a64<'a>(bytes: impl IntoIterator<Item = &'a u8>) -> u64 {
    bytes
        .into_iter()
        .fold(0xcbf2_9ce4_8422_2325, |hash, &byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
        })
}

/// The splitmix64 finalizer, which makes up for FNV-1a's weak mixing of short
/// inputs. Raft's first-campaign stagger shares it.
pub(crate) fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    x
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv1a64_meets_the_published_vectors() {
        assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv1a64(b"foobar"), 0x8594_4171_f739_67e8);
    }

    #[test]
    fn weights_are_pinned() {
        assert_eq!(node_tag(NodeId::new(0x0102_0304)), [4, 3, 2, 1, 0, 0, 0, 0]);
        assert_eq!(
            weight(&node_tag(NodeId::new(1)), b"key"),
            0xa814_7c24_bd36_5456
        );
        assert_eq!(
            weight(&node_tag(NodeId::new(2)), b"order-42"),
            0xad3b_202b_0a52_8c14
        );
    }
}
