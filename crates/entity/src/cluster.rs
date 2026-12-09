//! Sharding, replication, and the node (spec storage §4.1, §5, §7, §8): what a
//! clustered deployment names and a `Local` one does not.

pub use crate::alarm_index::AlarmIndex;
pub use crate::node::EntityNode;
pub use crate::replica_store::ReplicaTransport;
pub use crate::replicator::Deadlines;
pub use crate::shardmap::ShardMapSource;
pub use crate::system::FailureDomains;
pub use crate::system::ShardId;
pub use crate::system::shard_for;

/// The replica-store messages, one per [`ReplicaTransport`] method.
pub mod replica {
    pub use crate::replica_store::GetBlob;
    pub use crate::replica_store::HasBlob;
    pub use crate::replica_store::ListBlobs;
    pub use crate::replica_store::ListEntities;
    pub use crate::replica_store::Prepare;
    pub use crate::replica_store::PutBlob;
    pub use crate::replica_store::SealRange;
    pub use crate::replica_store::StoreRecord;
    pub use crate::replica_store::StoreSnapshot;
    pub use crate::replica_store::SweepBlobs;
}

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
