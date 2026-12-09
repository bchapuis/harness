//! Sharding, replication, and the node (spec storage §4.1, §5, §7, §8): what a
//! clustered deployment names and a `Local` one does not.

pub use crate::node::EntityNode;
pub use crate::system::FailureDomains;
pub use crate::system::ShardId;
pub use crate::system::shard_for;
