//! The `EntitySystem` trait: what an entity needs from its actor system.
//!
//! One object-friendly trait keeps the `Clock`/`Entropy`/`Spawner` parameters
//! of [`LocalSystem`] off `EntityRef`, `Entities`, and the host.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use actor::ActorSystem;
use actor::Clock;
use actor::Entropy;
use actor::Event;
use actor::LocalSystem;
use actor::NodeId;
use actor::Spawner;
use actor_cluster::ClusterSystem;
use actor_cluster::GroupId;
use actor_cluster::RaftConsensus;
use actor_cluster::Transport;

use crate::cluster::replica_store::ActorReplicaTransport;
use crate::cluster::replicator::Deadlines;
use crate::cluster::shard_map::LocalShardMap;
use crate::cluster::shard_map::RaftShardMap;
use crate::cluster::shard_map::ShardMapSource;
use crate::config::EntityConfig;
use crate::event::EntityEvent;
use crate::store::blocking::NodeStore;

/// A shard of one entity type's namespace (entity-storage §4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardId {
    /// The owning entity type, so shards of different types never share a group.
    pub entity_type: &'static str,
    /// `0..shards` for the founding partition; a split's child gets max + 1.
    pub index: u32,
}

impl std::fmt::Display for ShardId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.entity_type, self.index)
    }
}

/// FNV-1a. Name→shard and shard→group must agree on every node and across
/// replayed runs (actor §10), so a randomized hasher will not do.
fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// The shard index reserved for the per-type map group's id.
pub(crate) const MAP_SHARD_INDEX: u32 = u32::MAX;

/// An entity id's point in its type's 64-bit key space (entity §5.1).
///
/// The partition is by range, so the high bits pick the shard. Raw FNV-1a
/// barely moves them for short similar keys, hence the `fmix64` finalizer.
pub(crate) fn name_hash(entity_type: &str, key: &str) -> u64 {
    let mut hash =
        fnv1a(entity_type.as_bytes()).wrapping_mul(0x0000_0100_0000_01b3) ^ fnv1a(key.as_bytes());
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    hash ^= hash >> 33;
    hash
}

/// Whether `entity` hashes at or above `from`: the moving side of a split or
/// merge, and the sealed side of a shard (entity-storage §7).
pub(crate) fn name_at_or_above(entity: &crate::entity::EntityId, from: u64) -> bool {
    name_hash(entity.entity_type(), entity.key()) >= from
}

/// An inclusive range of the key-hash space: the keys a shard owns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KeyRange {
    /// The lowest hash in the range.
    pub start: u64,
    /// The highest hash in the range, inclusive so one range can cover the space.
    pub end: u64,
}

impl KeyRange {
    /// Whether `hash` falls in this range.
    pub fn contains(&self, hash: u64) -> bool {
        self.start <= hash && hash <= self.end
    }
}

/// The founding partition (entity §5.1): `shards` near-equal ranges covering the
/// whole space, with boundary `i` at `ceil(i·2^64/n)`.
pub(crate) fn initial_ranges(shards: usize) -> Vec<KeyRange> {
    let shards = shards.max(1);
    let boundary = |i: usize| ((i as u128) << 64).div_ceil(shards as u128);
    (0..shards)
        .map(|i| KeyRange {
            start: boundary(i) as u64,
            end: (boundary(i + 1) - 1) as u64,
        })
        .collect()
}

/// The founding shard of a name (entity §5.1). After a split or merge the
/// committed shard map is the authority; this is its fallback while it boots.
pub fn shard_for(entity_type: &'static str, key: &str, shards: usize) -> ShardId {
    ShardId {
        entity_type,
        index: founding_index(name_hash(entity_type, key), shards),
    }
}

/// `⌊hash·shards/2^64⌋`: the founding range holding `hash`. Every fallback
/// path calls this one formula so they agree.
pub(crate) fn founding_index(hash: u64, shards: usize) -> u32 {
    ((hash as u128 * shards.max(1) as u128) >> 64) as u32
}

/// A shard's consensus group (entity-storage §4).
pub(crate) fn group_id_for(shard: ShardId) -> GroupId {
    let id = fnv1a(shard.entity_type.as_bytes()).wrapping_mul(0x0000_0100_0000_01b3)
        ^ (shard.index as u64).wrapping_add(1);
    GroupId::application(id)
}

/// Maps a node to its failure domain (rack, zone) so a shard's voters spread
/// across domains (entity-storage §4).
///
/// Every node must map a given node to the same domain, or nodes propose
/// different replica sets (entity-storage §6). Derive it from static deployment
/// metadata, never from anything node-local.
pub type FailureDomains = Arc<dyn Fn(NodeId) -> u64 + Send + Sync>;

/// Split `members` into a shard's voters and learners (entity-storage §4).
///
/// Rendezvous order picks, so membership changes move few shards; a node is
/// skipped while its domain already holds `ceil(replicas / domains)` voters.
/// `None` puts every node in one domain. Every node must compute the same
/// split (entity-storage §6).
pub(crate) fn select_replicas(
    members: &[NodeId],
    group: GroupId,
    replicas: usize,
    domains: Option<&FailureDomains>,
) -> (Vec<NodeId>, Vec<NodeId>) {
    let domain = |node: NodeId| domains.map_or(0, |domains| domains(node));
    let ranked = actor_cluster::placement::top(members, &group.get().to_le_bytes(), members.len());
    let voter_count = replicas.clamp(1, members.len());
    let distinct: BTreeSet<u64> = members.iter().map(|&n| domain(n)).collect();
    let per_domain = voter_count.div_ceil(distinct.len().max(1));

    let mut taken: BTreeMap<u64, usize> = BTreeMap::new();
    let mut voters = Vec::with_capacity(voter_count);
    for &node in &ranked {
        if voters.len() == voter_count {
            break;
        }
        let slot = taken.entry(domain(node)).or_default();
        if *slot < per_domain {
            *slot += 1;
            voters.push(node);
        }
    }
    // Lopsided domains can leave the caps short. Fewer replicas than configured
    // is worse than an uneven spread, so fill from the rest.
    for &node in &ranked {
        if voters.len() == voter_count {
            break;
        }
        if !voters.contains(&node) {
            voters.push(node);
        }
    }
    let mut learners: Vec<NodeId> = ranked.into_iter().filter(|n| !voters.contains(n)).collect();
    voters.sort_unstable();
    learners.sort_unstable();
    (voters, learners)
}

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
            local,
            Arc::new(ActorReplicaTransport::new(self.clone(), entity_type)),
            Deadlines {
                quorum: config.quorum_timeout,
                recover: config.recover_timeout,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(ids: &[u64]) -> Vec<NodeId> {
        ids.iter().map(|&i| NodeId::new(i)).collect()
    }

    #[test]
    fn initial_ranges_tile_the_hash_space_exactly() {
        for shards in [1usize, 2, 3, 4, 7, 16, 100] {
            let ranges = initial_ranges(shards);
            assert_eq!(ranges.len(), shards);
            assert_eq!(ranges[0].start, 0, "the partition starts at 0");
            assert_eq!(
                ranges[shards - 1].end,
                u64::MAX,
                "the partition ends at u64::MAX"
            );
            for pair in ranges.windows(2) {
                assert_eq!(
                    pair[0].end.wrapping_add(1),
                    pair[1].start,
                    "adjacent ranges abut with no gap or overlap ({shards} shards)"
                );
            }
        }
    }

    #[test]
    fn sequential_keys_spread_across_the_range_partition() {
        // The partition is by key range (the hash's HIGH bits pick the shard),
        // and raw FNV-1a barely avalanches a short key's final bytes into the
        // high bits. Pinned with the least favorable input: short keys
        // differing only in a trailing counter.
        let shards = 8usize;
        let mut per_shard = vec![0usize; shards];
        for i in 0..800u64 {
            let key = format!("account/{i}");
            per_shard[shard_for("bank.Account", &key, shards).index as usize] += 1;
        }
        for (index, &count) in per_shard.iter().enumerate() {
            assert!(
                count >= 25, // a quarter of the uniform 100 per shard
                "shard {index} got only {count}/800 sequential keys ({per_shard:?}); \
                 the range partition's high bits are not avalanching"
            );
        }
    }

    #[test]
    fn shard_for_agrees_with_the_founding_partition() {
        // `shard_for` is the O(1) fallback while the shard map bootstraps; the
        // committed founding `Assign`s carry `initial_ranges`. The two MUST agree
        // on every name, or a caller routed by the fallback and one routed by the
        // map would resolve the same entity to different shards.
        for shards in [1usize, 2, 3, 4, 7, 16] {
            let ranges = initial_ranges(shards);
            for i in 0..500u64 {
                let key = format!("entity/{i}");
                let index = shard_for("bank.Account", &key, shards).index;
                let hash = name_hash("bank.Account", &key);
                assert!(
                    ranges[index as usize].contains(hash),
                    "shard_for({key}) = {index} but hash {hash} is outside that \
                     founding range ({shards} shards)"
                );
            }
            // The boundary hashes themselves resolve inside their range too.
            for (index, range) in ranges.iter().enumerate() {
                for hash in [range.start, range.end] {
                    let computed = founding_index(hash, shards) as usize;
                    assert_eq!(computed, index, "boundary {hash} of range {index}");
                }
            }
        }
    }

    #[test]
    fn select_replicas_bounds_voters_and_splits_the_rest_as_learners() {
        let members = nodes(&[1, 2, 3, 4, 5]);
        let (voters, learners) = select_replicas(&members, GroupId::application(7), 3, None);
        // Voter set is bounded to the replication factor; the rest are learners.
        assert_eq!(voters.len(), 3, "voters bounded to R, not the cluster size");
        assert_eq!(learners.len(), 2);
        // Disjoint, and together they are exactly the membership.
        let mut all: Vec<NodeId> = voters.iter().chain(learners.iter()).copied().collect();
        all.sort_unstable();
        assert_eq!(
            all, members,
            "every member is a voter or a learner, none both"
        );
    }

    #[test]
    fn select_replicas_is_deterministic_so_every_node_agrees() {
        // The split is a pure function of (members, group): every node computes the
        // identical voter/learner sets, so they form one consistent consensus group.
        let members = nodes(&[10, 20, 30, 40, 50]);
        let a = select_replicas(&members, GroupId::application(42), 3, None);
        let b = select_replicas(&members, GroupId::application(42), 3, None);
        assert_eq!(a, b);
        // A different shard (group) generally lands on a different voter set, so
        // shards spread their leadership/replication across the cluster.
        let other = select_replicas(&members, GroupId::application(43), 3, None);
        assert_eq!(other.0.len(), 3);
    }

    #[test]
    fn select_replicas_spreads_shards_across_the_cluster() {
        // `group_id_for` derives a type's shard groups as `BASE ^ (index+1)`,
        // differing only in the low ~4 bits, so this uses the *realistic* group
        // ids (not the far-apart literals the deterministic test uses): distinct
        // shards must land on more than one replica set, and every node must
        // replicate some shard, or the entity-storage §4 load-spreading premise is broken.
        let members = nodes(&[1, 2, 3, 4, 5]);
        let mut sets = std::collections::BTreeSet::new();
        let mut covered = std::collections::BTreeSet::new();
        for index in 0..16u32 {
            let group = group_id_for(ShardId {
                entity_type: "bank.Account",
                index,
            });
            let (voters, _) = select_replicas(&members, group, 3, None);
            for v in &voters {
                covered.insert(*v);
            }
            sets.insert(voters);
        }
        assert!(
            sets.len() > 1,
            "shards must not all collapse onto one replica set (got {} distinct sets)",
            sets.len(),
        );
        assert_eq!(
            covered.len(),
            5,
            "every node must replicate at least one shard, no idle nodes (covered {covered:?})",
        );
    }

    /// The property a zone loss depends on: R replicas of a shard must not all land
    /// in one failure domain. Domain-blind rendezvous can and does put them there:
    /// this checks the spread actually prevents it, across every shard, not on average.
    #[test]
    fn replicas_spread_across_failure_domains() {
        // Nine nodes, three per zone: the shape a three-AZ deployment has.
        let members: Vec<NodeId> = (1..=9).map(NodeId::new).collect();
        let zones: FailureDomains = Arc::new(|node: NodeId| (node.uid() - 1) % 3);
        let mut blind_concentrated = 0;
        for shard in 0..200u64 {
            let group = GroupId::application(shard);
            let (voters, _) = select_replicas(&members, group, 3, Some(&zones));
            let distinct: std::collections::BTreeSet<u64> =
                voters.iter().map(|&n| zones(n)).collect();
            assert_eq!(
                distinct.len(),
                3,
                "shard {shard}: voters {voters:?} must cover three zones, not {distinct:?}"
            );
            let (blind, _) = select_replicas(&members, group, 3, None);
            let blind_zones: std::collections::BTreeSet<u64> =
                blind.iter().map(|&n| zones(n)).collect();
            if blind_zones.len() < 3 {
                blind_concentrated += 1;
            }
        }
        assert!(
            blind_concentrated > 0,
            "the domain-blind split should concentrate some shards, or this test proves nothing"
        );
    }

    /// Lopsided domains must not leave a shard under-replicated: fewer replicas than
    /// configured is strictly worse than an imperfect spread.
    #[test]
    fn a_lopsided_domain_layout_still_yields_the_full_replica_count() {
        let members: Vec<NodeId> = (1..=5).map(NodeId::new).collect();
        // Four nodes in zone 0, one in zone 1: R=3 cannot be spread evenly.
        let zones: FailureDomains = Arc::new(|node: NodeId| u64::from(node.uid() == 5));
        for shard in 0..50u64 {
            let (voters, _) =
                select_replicas(&members, GroupId::application(shard), 3, Some(&zones));
            assert_eq!(
                voters.len(),
                3,
                "shard {shard} must still get three replicas"
            );
        }
    }

    /// The spread is a pure function every node computes identically: the
    /// property the consensus-agreed allocation rests on (entity-storage §6).
    #[test]
    fn the_spread_is_deterministic() {
        let members: Vec<NodeId> = (1..=6).map(NodeId::new).collect();
        let zones: FailureDomains = Arc::new(|node: NodeId| node.uid() % 3);
        let a = select_replicas(&members, GroupId::application(11), 3, Some(&zones));
        let b = select_replicas(&members, GroupId::application(11), 3, Some(&zones));
        assert_eq!(a, b);
    }

    #[test]
    fn select_replicas_clamps_when_replicas_exceeds_membership() {
        let members = nodes(&[1, 2, 3]);
        let (voters, learners) = select_replicas(&members, GroupId::application(1), 5, None);
        assert_eq!(voters.len(), 3, "cannot have more voters than members");
        assert!(learners.is_empty());
    }
}
