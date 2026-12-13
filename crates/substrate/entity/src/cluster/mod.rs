//! Sharding, replication, and the node (entity-storage §4, §5.1, §6, §7): what a
//! clustered deployment names and a `Local` one does not.

pub(crate) mod node;
pub(crate) mod replica_store;
pub(crate) mod replicator;
pub(crate) mod shard_map;

pub use crate::system::FailureDomains;
pub use crate::system::ShardId;
pub use crate::system::shard_for;
pub use node::EntityNode;
