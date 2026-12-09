//! Entity and shard events (spec §11), emitted as application events on the
//! actor event stream.

use actor_core::NodeId;

use crate::entity::EntityName;
use crate::journal::Seq;
use crate::journal::Term;

/// An entity-lifecycle or shard event (spec §11). Each carries its node, which is
/// what lets a checker tell a migrated activation from a second one (**E6**).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntityEvent {
    Activated {
        node: NodeId,
        name: EntityName,
    },
    Rehydrated {
        node: NodeId,
        name: EntityName,
        from_snapshot: bool,
        replayed: u64,
    },
    /// Emitted before the reply. Across a split, `shard` moves from parent to
    /// child once while `seq` keeps increasing (**E15**).
    Committed {
        node: NodeId,
        name: EntityName,
        shard: u32,
        seq: Seq,
    },
    Snapshotted {
        node: NodeId,
        name: EntityName,
        at: Seq,
    },
    Deactivated {
        node: NodeId,
        name: EntityName,
    },
    /// From the new leader, once per term it observes.
    LeaderChanged {
        node: NodeId,
        entity_type: &'static str,
        shard: u32,
        term: Term,
    },
    /// From every node as it applies the split: `child` owns `[boundary, ..]`.
    ShardSplit {
        node: NodeId,
        entity_type: &'static str,
        parent: u32,
        child: u32,
        boundary: u64,
    },
    /// From every node as it applies the merge: `left` absorbs `right`.
    ShardMerged {
        node: NodeId,
        entity_type: &'static str,
        left: u32,
        right: u32,
    },
}
