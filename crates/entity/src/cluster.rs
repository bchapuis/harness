//! Sharding, replication, and the node (spec storage §4.1, §5, §7, §8): what a
//! clustered deployment names and a `Local` one does not.

pub use crate::alarm_index::AlarmIndex;
pub use crate::node::EntityNode;
pub use crate::system::FailureDomains;
pub use crate::system::ShardId;
pub use crate::system::shard_for;

/// The alarm index's entity type and commands (spec facets §5.5).
pub mod alarm_index {
    pub use crate::alarm_index::ALARM_INDEX_TYPE;
    pub use crate::alarm_index::AllPending;
    pub use crate::alarm_index::DueBefore;
    pub use crate::alarm_index::Pending;
    // Aliased: a bare `Sync` in a consumer's scope would shadow the auto-trait.
    pub use crate::alarm_index::Sync as AlarmSync;
    pub use crate::alarm_index::index_key;
}
