//! Shards: how an entity type's namespace is split and where each shard's
//! replicas sit (entity-storage §4, §7).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use actor::NodeId;
use actor_cluster::GroupId;

/// A shard of one entity type's namespace (entity-storage §4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardId {
    /// The owning entity type, so shards of different types never share a group.
    pub entity_type: &'static str,
    /// `0..shards` for the founding partition; a split's child gets the first index
    /// no shard of the type has ever had.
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

/// The key hash of `entity`.
pub(crate) fn entity_hash(entity: &crate::entity::EntityId) -> u64 {
    name_hash(entity.entity_type(), entity.key())
}

/// Whether `entity` hashes at or above `from`: the moving side of a split or
/// merge, and the sealed side of a shard (entity-storage §7).
pub(crate) fn name_at_or_above(entity: &crate::entity::EntityId, from: u64) -> bool {
    entity_hash(entity) >= from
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

/// Each shard's preferred leader: one of its live replicas, chosen so that every
/// node is preferred for as near an equal number of shards as the replica sets
/// allow (entity-storage §6). `shards` pairs each committed shard with its
/// current replicas, and `live` is the control group's voter set. A shard with
/// no live replica has no preference.
///
/// A pure function of committed state, so every node that has applied the same
/// map and sees the same voters computes the same answer, and a shard's
/// preference moves only when its replicas or the voters do. Each shard first
/// goes to its least-preferred candidate, ties to the rendezvous order; then a
/// shard moves to a candidate preferred for at least two fewer until none can.
/// Each move lowers the sum of squared counts, so the second pass ends.
pub(crate) fn preferred_leaders(
    entity_type: &'static str,
    shards: &[(u32, Vec<NodeId>)],
    live: &[NodeId],
) -> BTreeMap<u32, NodeId> {
    let candidates: Vec<(u32, Vec<NodeId>)> = shards
        .iter()
        .filter_map(|(index, replicas)| {
            let up: Vec<NodeId> = replicas
                .iter()
                .copied()
                .filter(|n| live.contains(n))
                .collect();
            let group = group_id_for(ShardId {
                entity_type,
                index: *index,
            });
            let ranked = actor_cluster::placement::top(&up, &group.get().to_le_bytes(), up.len());
            (!ranked.is_empty()).then_some((*index, ranked))
        })
        .collect();
    let mut count: BTreeMap<NodeId, usize> = BTreeMap::new();
    let load =
        |count: &BTreeMap<NodeId, usize>, node: &NodeId| count.get(node).copied().unwrap_or(0);
    // `min_by_key` keeps the first of equal keys: the rendezvous order breaks ties.
    let lightest = |count: &BTreeMap<NodeId, usize>, ranked: &[NodeId]| {
        *ranked
            .iter()
            .min_by_key(|n| load(count, n))
            .expect("a candidate list is never empty")
    };
    let mut preferred = BTreeMap::new();
    for (index, ranked) in &candidates {
        let node = lightest(&count, ranked);
        *count.entry(node).or_default() += 1;
        preferred.insert(*index, node);
    }
    loop {
        let mut moved = false;
        for (index, ranked) in &candidates {
            let from = preferred[index];
            let to = lightest(&count, ranked);
            if load(&count, &to) + 1 < load(&count, &from) {
                *count.entry(from).or_default() -= 1;
                *count.entry(to).or_default() += 1;
                preferred.insert(*index, to);
                moved = true;
            }
        }
        if !moved {
            return preferred;
        }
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

    /// The founding allocation of `shards` shards of `entity_type` over `members`.
    fn founding(
        entity_type: &'static str,
        shards: u32,
        members: &[NodeId],
    ) -> Vec<(u32, Vec<NodeId>)> {
        (0..shards)
            .map(|index| {
                let group = group_id_for(ShardId { entity_type, index });
                (index, select_replicas(members, group, 3, None).0)
            })
            .collect()
    }

    fn preferred_counts(preferred: &BTreeMap<u32, NodeId>) -> BTreeMap<NodeId, usize> {
        let mut counts = BTreeMap::new();
        for node in preferred.values() {
            *counts.entry(*node).or_insert(0) += 1;
        }
        counts
    }

    /// entity-storage §6: every live node is preferred for its share of the
    /// shards, to within one, and each preference is one of the shard's replicas.
    #[test]
    fn preferred_leaders_give_every_node_its_share() {
        for (nodes_up, shards) in [(6u64, 64u32), (6, 24), (5, 64), (3, 64), (12, 64), (32, 64)] {
            let members: Vec<NodeId> = (1..=nodes_up).map(NodeId::new).collect();
            let allocation = founding("agent.worker", shards, &members);
            let preferred = preferred_leaders("agent.worker", &allocation, &members);
            assert_eq!(
                preferred.len(),
                shards as usize,
                "every shard has a preference"
            );
            for (index, replicas) in &allocation {
                assert!(
                    replicas.contains(&preferred[index]),
                    "shard {index} prefers a replica"
                );
            }
            let counts = preferred_counts(&preferred);
            let fair = shards as usize / nodes_up as usize;
            let (lo, hi) = (
                members
                    .iter()
                    .map(|n| counts.get(n).copied().unwrap_or(0))
                    .min()
                    .unwrap(),
                counts.values().copied().max().unwrap(),
            );
            assert!(
                lo >= fair.saturating_sub(1) && hi <= fair + 2,
                "{nodes_up} nodes, {shards} shards: counts {counts:?}, fair {fair}",
            );
            if shards as u64 >= nodes_up {
                assert!(
                    lo >= 1,
                    "{nodes_up} nodes, {shards} shards: a node leads nothing"
                );
            }
        }
    }

    /// A down node is preferred for nothing, and a shard whose replicas are all
    /// down has no preference.
    #[test]
    fn preferred_leaders_skip_nodes_that_are_not_voters() {
        let members: Vec<NodeId> = (1..=6).map(NodeId::new).collect();
        let allocation = founding("agent.worker", 32, &members);
        let live: Vec<NodeId> = members.iter().copied().filter(|n| n.uid() != 4).collect();
        let preferred = preferred_leaders("agent.worker", &allocation, &live);
        assert!(preferred.values().all(|n| n.uid() != 4));
        assert_eq!(preferred.len(), 32, "every shard keeps a live replica");
        let none = preferred_leaders("agent.worker", &allocation, &[]);
        assert!(none.is_empty());
    }

    /// Every node computes the same preference from the same committed state,
    /// whatever order it lists the voters in.
    #[test]
    fn preferred_leaders_are_a_function_of_committed_state() {
        let members: Vec<NodeId> = (1..=6).map(NodeId::new).collect();
        let allocation = founding("agent.worker", 64, &members);
        let mut reversed = members.clone();
        reversed.reverse();
        assert_eq!(
            preferred_leaders("agent.worker", &allocation, &members),
            preferred_leaders("agent.worker", &allocation, &reversed),
        );
    }
}
