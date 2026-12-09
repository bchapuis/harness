//! The per-type settings chosen when an entity type is hosted.

use std::time::Duration;

use crate::store::EntityStoreFactory;

/// An entity type's runtime configuration
/// ([`EntityNode::entities`](crate::cluster::EntityNode::entities)).
#[derive(Clone)]
pub struct EntityConfig {
    /// The founding shard count; split and merge change it later (storage §8).
    pub shards: usize,
    /// Replicas per shard. Ignored on the local tier.
    pub replication_factor: usize,
    /// The shard leader requests a split, as
    /// [`Entities::split_shard`](crate::Entities::split_shard) does, once the
    /// shard's local store passes this many bytes. `0`, the default, disables
    /// it, since a good threshold depends on the type (storage §8).
    pub split_threshold_bytes: u64,
    /// Hibernate after this long idle (§8). Long by default: memory is abundant
    /// here and a cold activation costs a quorum round trip.
    pub idle_after: Duration,
    /// Snapshot every this many records; `0` disables snapshots (storage §9).
    /// High by default, since a snapshot goes to every replica while a replay
    /// reads the local store. Lower it for events large relative to state.
    pub snapshot_every: u64,
    /// How each node obtains its durable store. `None` gives each node a fresh
    /// in-memory store, lost on restart.
    pub entity_store: Option<EntityStoreFactory>,
    /// The failure domains replicas spread across (storage §4.1). `None` makes
    /// every node its own domain. It MUST agree on every node.
    pub failure_domains: Option<crate::system::FailureDomains>,
    /// How long a quorum append, snapshot, or blob put waits before answering
    /// `Unavailable` (storage §11). Set it well above the observed p99.9: a timeout
    /// is ambiguous, so it ends the activation.
    pub quorum_timeout: Duration,
    /// How long a recovery read waits for a quorum (storage §6). Separate because
    /// after a failover every entity on the shard pays it at once.
    pub recover_timeout: Duration,
    /// Host handles cached per type (§5.4). The cache holds up to twice this.
    pub host_cache_capacity: usize,
    /// Where physical facets materialize, as rebuildable caches. `None` uses the
    /// system temp directory.
    pub data_dir: Option<std::path::PathBuf>,
}

impl EntityConfig {
    pub(crate) fn scratch_dir(&self) -> std::path::PathBuf {
        self.data_dir
            .clone()
            .unwrap_or_else(|| std::env::temp_dir().join("entity"))
    }
}

impl Default for EntityConfig {
    fn default() -> Self {
        EntityConfig {
            shards: 4,
            replication_factor: 3,
            split_threshold_bytes: 0,
            idle_after: Duration::from_secs(300),
            snapshot_every: 4096,
            entity_store: None,
            failure_domains: None,
            quorum_timeout: Duration::from_secs(2),
            recover_timeout: Duration::from_secs(2),
            host_cache_capacity: 65536,
            data_dir: None,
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
                "entity_store",
                &self.entity_store.as_ref().map(|_| "<factory>"),
            )
            .field(
                "failure_domains",
                &self.failure_domains.as_ref().map(|_| "<map>"),
            )
            .field("quorum_timeout", &self.quorum_timeout)
            .field("recover_timeout", &self.recover_timeout)
            .field("host_cache_capacity", &self.host_cache_capacity)
            .field("data_dir", &self.data_dir)
            .finish()
    }
}
