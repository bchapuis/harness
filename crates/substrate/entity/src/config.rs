//! The per-type settings chosen when an entity type is hosted.

use std::time::Duration;

/// An entity type's runtime configuration
/// ([`EntityNode::entities`](crate::EntityNode::entities)). Where the
/// type's records and facets are kept is the node's choice, not the type's.
#[derive(Clone)]
pub struct EntityConfig {
    /// The founding shard count; split and merge change it later (entity-storage §7).
    pub shards: usize,
    /// Replicas per shard. Ignored on the local level.
    pub replication_factor: usize,
    /// The shard leader requests a split, as
    /// [`Entities::split_shard`](crate::Entities::split_shard) does, once the
    /// shard's local store passes this many bytes. `0`, the default, disables
    /// it, since a good threshold depends on the type (entity-storage §7).
    pub split_threshold_bytes: u64,
    /// Hibernate after this long idle (§8). Long by default: memory is abundant
    /// here and a cold activation costs a quorum round trip.
    pub idle_after: Duration,
    /// Snapshot every this many records; `0` disables snapshots (entity-storage §8).
    /// High by default, since a snapshot goes to every replica while a replay
    /// reads the local store. Lower it for events large relative to state.
    pub snapshot_every: u64,
    /// The failure domains replicas spread across (entity-storage §4). `None` makes
    /// every node its own domain. It MUST agree on every node.
    pub failure_domains: Option<crate::shard::FailureDomains>,
    /// How long a quorum append, snapshot, or blob put waits before answering
    /// `Unavailable` (entity-storage §10). Set it well above the observed p99.9: a timeout
    /// is ambiguous, so it ends the activation.
    pub quorum_timeout: Duration,
    /// How long a recovery read waits for a quorum (entity-storage §5). Separate because
    /// after a failover every entity on the shard pays it at once.
    pub recovery_timeout: Duration,
    /// Host handles cached per type (§5.2). The cache holds up to twice this.
    pub host_cache_capacity: usize,
    /// How often a node checks whether it leads more of the type's shards than
    /// the balance gives it, and if so hands one of them to the shard's
    /// preferred leader (entity-storage §6). A handoff ends every activation on
    /// that shard, so this is the rate limit too: one shard per node per
    /// interval. `Duration::ZERO` disables balancing. Ignored on the local level.
    pub balance_interval: Duration,
}

impl Default for EntityConfig {
    fn default() -> Self {
        EntityConfig {
            shards: 4,
            replication_factor: 3,
            split_threshold_bytes: 0,
            idle_after: Duration::from_secs(300),
            snapshot_every: 4096,
            failure_domains: None,
            quorum_timeout: Duration::from_secs(2),
            recovery_timeout: Duration::from_secs(2),
            host_cache_capacity: 65536,
            // One shard's entities move per node at a time, ten seconds apart.
            // A node that rejoins a cluster of six gets its share of 64, about 11,
            // from five peers handing off in parallel, under a minute after
            // the view settles, which itself takes three intervals.
            balance_interval: Duration::from_secs(10),
        }
    }
}

impl std::fmt::Debug for EntityConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EntityConfig")
            .field("shards", &self.shards)
            .field("replication_factor", &self.replication_factor)
            .field("split_threshold_bytes", &self.split_threshold_bytes)
            .field("idle_after", &self.idle_after)
            .field("snapshot_every", &self.snapshot_every)
            .field(
                "failure_domains",
                &self.failure_domains.as_ref().map(|_| "<map>"),
            )
            .field("quorum_timeout", &self.quorum_timeout)
            .field("recovery_timeout", &self.recovery_timeout)
            .field("host_cache_capacity", &self.host_cache_capacity)
            .field("balance_interval", &self.balance_interval)
            .finish()
    }
}
