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
    ///
    /// The base of the idle window. An activation that begins within its
    /// predecessor's window of that predecessor's end gets twice the
    /// predecessor's window, up to `idle_after_max`; any other starts again
    /// here. `ZERO` disables idle eviction.
    pub idle_after: Duration,
    /// The longest the idle window grows to (§8). An hour by default: memory
    /// holds the set (kilobyte entities against 128 GB, hardware-envelope §2),
    /// so residency is cheap, while a reload costs a quorum head recovery and
    /// a replay, and for an agent a cold sandbox, which a person waits on
    /// (hardware-envelope §3.8). The bound is how long an entity that came back
    /// often keeps what it holds after its last touch.
    pub idle_after_max: Duration,
    /// The jitter added to each activation's idle window, as a fraction of it
    /// in `0.0..=1.0`, drawn from the entropy seam (§8). It only lengthens the
    /// window, so entities activated together, after a failover or a burst,
    /// do not all evict on one tick.
    pub idle_jitter: f64,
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
    /// that shard, whatever it is doing, so this is the rate limit too: one
    /// shard per node per interval. `Duration::ZERO`, the default, disables
    /// balancing, since only the type knows whether its entities can be cut
    /// off at any time. Ignored on the local level.
    pub balance_interval: Duration,
}

impl Default for EntityConfig {
    fn default() -> Self {
        EntityConfig {
            shards: 4,
            replication_factor: 3,
            split_threshold_bytes: 0,
            idle_after: Duration::from_secs(300),
            idle_after_max: Duration::from_secs(3600),
            idle_jitter: 0.25,
            snapshot_every: 4096,
            failure_domains: None,
            quorum_timeout: Duration::from_secs(2),
            recovery_timeout: Duration::from_secs(2),
            host_cache_capacity: 65536,
            balance_interval: Duration::ZERO,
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
            .field("idle_after_max", &self.idle_after_max)
            .field("idle_jitter", &self.idle_jitter)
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
