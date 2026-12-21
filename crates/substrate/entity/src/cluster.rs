//! Sharding and replication (entity-storage §4, §5.1, §6, §7): what a
//! clustered deployment names and a `Local` one does not.

pub(crate) mod moves;
pub(crate) mod replica_store;
pub(crate) mod replicator;
pub(crate) mod shard_map;

pub use crate::shard::FailureDomains;
pub use crate::shard::ShardId;
pub use crate::shard::shard_for;
