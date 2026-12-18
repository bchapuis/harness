//! The `EntitySystem` trait: what an entity needs from its actor system.
//!
//! One object-friendly trait keeps the `Clock`/`Entropy`/`Spawner` parameters
//! of [`LocalSystem`] off `EntityRef`, `Entities`, and the host.

use std::sync::Arc;

use actor::ActorSystem;
use actor::Clock;
use actor::Entropy;
use actor::Event;
use actor::LocalSystem;
use actor::NodeId;
use actor::Spawner;
use actor_cluster::ClusterSystem;
use actor_cluster::RaftConsensus;
use actor_cluster::Transport;

use crate::cluster::replica_store::ActorReplicaTransport;
use crate::cluster::replicator::Timeouts;
use crate::cluster::shard_map::LocalShardMap;
use crate::cluster::shard_map::RaftShardMap;
use crate::cluster::shard_map::ShardMapSource;
use crate::config::EntityConfig;
use crate::event::EntityEvent;
use crate::shard::ShardId;
use crate::shard::group_id_for;
use crate::store::node::NodeStore;

/// An [`ActorSystem`] that can host entities (entity §3.3). Its implementations
/// are the two durability levels, both in this crate: `LocalSystem`, where one node leads
/// every shard, and `ClusterSystem`, where a quorum replicates each.
pub trait EntitySystem: Durability {}

impl<S: Durability> EntitySystem for S {}

/// What a durability level supplies the entity runtime (entity §3.3). Apart from
/// [`EntitySystem`], and private to this crate, so the trait every entity and
/// caller names carries none of the runtime's wiring.
pub trait Durability: ActorSystem {
    /// Emit an entity event onto the system's event stream (§9).
    fn emit_entity_event(&self, event: EntityEvent) {
        self.emit(Event::app(event));
    }

    /// Build the shard map for an entity type hosted under `config`, over this
    /// node's store (entity-storage §6).
    fn shard_map(
        &self,
        entity_type: &'static str,
        config: &EntityConfig,
        local: NodeStore,
    ) -> Arc<dyn ShardMapSource>;

    /// The node leading `shard` (§5.1), or `None` if this node does not
    /// replicate it or an election is in flight.
    fn shard_leader(&self, shard: ShardId) -> Option<NodeId>;

    /// Whether this node leads `shard`: the single-writer fence (entity-storage §5).
    fn leads_shard(&self, shard: ShardId) -> bool;

    /// Whether this node leads every shard for good, so that none ever comes
    /// to it by election.
    fn leads_every_shard(&self) -> bool {
        false
    }
}

/// The `Local` level: one node replicates and leads every shard.
impl<C: Clock, E: Entropy, S: Spawner> Durability for LocalSystem<C, E, S> {
    fn shard_map(
        &self,
        _entity_type: &'static str,
        config: &EntityConfig,
        local: NodeStore,
    ) -> Arc<dyn ShardMapSource> {
        Arc::new(LocalShardMap::new(self.node(), config.shards.max(1), local))
    }

    fn shard_leader(&self, _shard: ShardId) -> Option<NodeId> {
        Some(self.node())
    }

    fn leads_shard(&self, _shard: ShardId) -> bool {
        true
    }

    fn leads_every_shard(&self) -> bool {
        true
    }
}

/// The `Quorum` level: a consensus group per shard, allocated by a Raft shard map.
impl<C, E, S, T> Durability for ClusterSystem<C, E, S, T>
where
    C: Clock,
    E: Entropy,
    S: Spawner,
    T: Transport,
{
    fn shard_map(
        &self,
        entity_type: &'static str,
        config: &EntityConfig,
        local: NodeStore,
    ) -> Arc<dyn ShardMapSource> {
        let system = self.clone();
        Arc::new(RaftShardMap::new(
            self.clone(),
            entity_type,
            config.shards.max(1),
            config.replication_factor.max(1),
            config.split_threshold_bytes,
            config.balance_interval,
            local,
            Arc::new(ActorReplicaTransport::new(self.clone(), entity_type)),
            Timeouts {
                quorum_timeout: config.quorum_timeout,
                recovery_timeout: config.recovery_timeout,
            },
            config.failure_domains.clone(),
            Arc::new(move |event| system.emit_entity_event(event)),
        ))
    }

    fn shard_leader(&self, shard: ShardId) -> Option<NodeId> {
        self.group_leader(group_id_for(shard))
    }

    fn leads_shard(&self, shard: ShardId) -> bool {
        self.group_is_leader(group_id_for(shard))
    }
}
