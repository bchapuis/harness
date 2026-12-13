//! Entity and shard events (entity §9), emitted as application events on the
//! actor event stream.

use actor::NodeId;

use crate::entity::EntityId;
use crate::journal::Seq;
use crate::journal::Term;

/// An entity-lifecycle or shard event (entity §9). Each carries its node, which is
/// what lets a checker tell a migrated activation from a second one (**E6**).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntityEvent {
    Activated {
        node: NodeId,
        entity: EntityId,
    },
    Rehydrated {
        node: NodeId,
        entity: EntityId,
        from_snapshot: bool,
        replayed: u64,
    },
    /// Emitted before the reply. Across a split, `shard` moves from parent to
    /// child once while `seq` keeps increasing (**E15**).
    Committed {
        node: NodeId,
        entity: EntityId,
        shard: u32,
        seq: Seq,
    },
    Snapshotted {
        node: NodeId,
        entity: EntityId,
        at: Seq,
    },
    Deactivated {
        node: NodeId,
        entity: EntityId,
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
