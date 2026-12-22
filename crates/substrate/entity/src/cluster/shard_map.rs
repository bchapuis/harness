//! The shard map: which nodes replicate each shard (entity-storage §6).
//!
//! A per-node view of membership would diverge with join order, so on the
//! `Quorum` level the map is a per-type consensus group whose committed log is the
//! allocation, and every node applies the same entries. The shard leaders'
//! driver loops commit migrations, splits, and merges (entity-storage §7) through the
//! same log.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::Weak;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::NodeId;
use actor_cluster::Committed;
use actor_cluster::GroupId;
use actor_cluster::RaftConsensus;
use async_channel::Receiver;
use async_channel::TryRecvError;
use serde::Deserialize;
use serde::Serialize;

use crate::cluster::moves::Moves;
use crate::cluster::moves::save_progress;
use crate::cluster::moves::stored_progress;
use crate::cluster::replica_store::ReplicaTransport;
use crate::cluster::replicator::Allocation;
use crate::cluster::replicator::InFlight;
use crate::cluster::replicator::MergeRole;
use crate::cluster::replicator::QuorumEntityJournal;
use crate::cluster::replicator::SplitPlan;
use crate::cluster::replicator::Timeouts;
use crate::entity::EntityId;
use crate::event::EntityEvent;
use crate::journal::DynEntityJournal;
use crate::journal::local::LocalEntityJournal;
use crate::shard::FailureDomains;
use crate::shard::KeyRange;
use crate::shard::MAP_SHARD_INDEX;
use crate::shard::ShardId;
use crate::shard::group_id_for;
use crate::shard::initial_ranges;
use crate::shard::preferred_leaders;
use crate::shard::select_replicas;
use crate::store::node::NodeStore;

/// Every lock here guards plain data, so a poisoned one means a bug elsewhere.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().expect("shard map lock poisoned")
}

/// The period of every driver loop but the size trigger.
const ALLOCATE_INTERVAL: Duration = Duration::from_millis(100);

/// A node's view of the shard map (entity-storage §6).
pub trait ShardMapSource: Send + Sync + 'static {
    /// The shard's replica set, or `None` until its allocation commits.
    fn replicas(&self, shard: u32) -> Option<Vec<NodeId>>;

    /// This node's store for the shard, if it replicates it.
    fn journal(&self, shard: u32) -> Option<Arc<dyn DynEntityJournal>>;

    /// The shard whose committed range holds `hash` (entity §5.1), or `None`
    /// while the map boots or on a routing-only client.
    fn shard_of(&self, hash: u64) -> Option<u32>;

    /// The committed shard indices, in order.
    fn shard_indices(&self) -> Vec<u32>;

    /// Which move of the key at `hash` this node's hold on it dates from, or
    /// `None` if `shard` does not serve the key here: it is another shard's, or
    /// a split or merge is moving it (entity-storage §7). Two equal answers mean
    /// the key was served from `shard` all the time between them.
    fn tenure(&self, _shard: u32, _hash: u64) -> Option<u64> {
        Some(0)
    }

    /// [`tenure`](Self::tenure) on a node that replicates `shard`, and `None` on
    /// one that does not: it drops its copy as it leaves the replica set, under
    /// whatever it still serves (entity-storage §6).
    fn replica_tenure(&self, shard: u32, hash: u64) -> Option<u64> {
        self.journal(shard)?;
        self.tenure(shard, hash)
    }

    /// The indices merges have retired, each with the shard that holds the
    /// first key it held.
    fn retired_shards(&self) -> Vec<(u32, u32)> {
        Vec::new()
    }

    /// What this node's replica store admits messages by.
    fn moves(&self) -> Arc<Moves> {
        Arc::default()
    }

    /// Queue a split of `shard` (entity-storage §7), with the contract of
    /// [`Entities::split_shard`](crate::Entities::split_shard). A no-op without
    /// a Raft map.
    fn request_split(&self, _shard: u32) {}

    /// Queue a merge of `left` with the shard above it, with the contract of
    /// [`Entities::merge_shards`](crate::Entities::merge_shards).
    fn request_merge(&self, _left: u32) {}

    /// Hand each shard this node leads to a caught-up replica, so a planned
    /// departure costs a round trip, not an election timeout. Returns how many
    /// shards it could not transfer.
    fn transfer_all_leadership(&self) -> BoxFuture<'_, usize> {
        Box::pin(std::future::ready(0))
    }
}

/// An entity key's shard (entity §5.1): the committed map, else the founding
/// partition while it boots. The two agree until the first split or merge.
pub(crate) fn resolve_shard(
    map: &dyn ShardMapSource,
    entity_type: &'static str,
    key: &str,
    shards: usize,
) -> ShardId {
    match map.shard_of(crate::shard::name_hash(entity_type, key)) {
        Some(index) => ShardId { entity_type, index },
        None => crate::shard::shard_for(entity_type, key, shards),
    }
}

fn shard_group_id(entity_type: &'static str, index: u32) -> GroupId {
    group_id_for(ShardId { entity_type, index })
}

/// A command in the map group's log (entity-storage §6, §7). Its encoding is
/// part of the committed log: do not change it.
#[derive(Serialize, Deserialize)]
enum ShardMapCommand {
    /// Founds `shard` with `range` on `replicas`, or, on an allocated shard,
    /// starts a migration toward `replicas`; a migration ignores `range`.
    Assign {
        shard: u32,
        replicas: Vec<NodeId>,
        range: KeyRange,
    },
    /// Every entity is on the target set, which becomes the current one.
    /// `started` is the entry that started the migration: this command can
    /// commit twice, and the late copy must not end the next one.
    Migrated { shard: u32, started: u64 },
    /// `parent` will split at `boundary`, the top half going to `child`, an
    /// index no shard has had. Freezes appends to the moving range.
    SplitStarted {
        parent: u32,
        child: u32,
        boundary: u64,
    },
    /// The moved entities are durable under `child`: routing flips now, and
    /// not before (entity-storage §7). `started` as in `Migrated`.
    SplitCommitted { parent: u32, started: u64 },
    /// The adjacent `right` will fold into `left`. Freezes `right`.
    MergeStarted { left: u32, right: u32 },
    /// `right`'s entities are durable under `left`: `left` takes its range and
    /// `right`'s group and index retire (**E7**).
    MergeCommitted { left: u32, right: u32 },
}

/// The stamp on each committed `ShardMapCommand` (compatibility §4). The Raft
/// log's version covers only its envelope, so without this a build skew would
/// read as corruption.
const SHARDMAP: compatibility::Stamp =
    compatibility::Stamp::new(b"ENSMAP", compatibility::Format::new("entity.shard_map", 2));

fn encode(command: &ShardMapCommand) -> Vec<u8> {
    SHARDMAP.stamp(&serde_json::to_vec(command).expect("a ShardMapCommand always serializes"))
}

/// Decode a committed observation (compatibility **V2**). `Ok(None)` carries
/// no command. `Err` is an entry this build cannot read; skipping it would
/// leave a gap where peers have a prefix, so [`apply_loop`] stops on it.
fn admit(
    observation: &Committed,
    entity_type: &'static str,
) -> Result<Option<(u64, ShardMapCommand)>, String> {
    // The map group never compacts, and a snapshot carries no command.
    let Committed::Apply { index, command } = observation else {
        return Ok(None);
    };
    let refusal = |what: String| {
        format!(
            "shard map {entity_type}: committed entry {index} is not a ShardMapCommand \
             this build can read ({what}), so this node stopped applying the map's log \
             rather than skip an entry its peers will apply"
        )
    };
    let body = SHARDMAP
        .unstamp(command)
        .map_err(|err| refusal(err.to_string()))?;
    serde_json::from_slice(body)
        .map(|command| Some((*index, command)))
        .map_err(|err| refusal(err.to_string()))
}

/// The `Local` level's map: this node replicates every shard, and the founding
/// partition never changes.
pub(crate) struct LocalShardMap {
    node: NodeId,
    journals: Vec<Arc<dyn DynEntityJournal>>,
}

impl LocalShardMap {
    pub(crate) fn new(node: NodeId, shards: usize, store: NodeStore) -> LocalShardMap {
        let journals = (0..shards)
            .map(|shard| {
                Arc::new(LocalEntityJournal::new(store.clone(), shard as u32))
                    as Arc<dyn DynEntityJournal>
            })
            .collect();
        LocalShardMap { node, journals }
    }
}

impl ShardMapSource for LocalShardMap {
    fn replicas(&self, shard: u32) -> Option<Vec<NodeId>> {
        (shard < self.journals.len() as u32).then(|| vec![self.node])
    }

    fn journal(&self, shard: u32) -> Option<Arc<dyn DynEntityJournal>> {
        self.journals.get(shard as usize).cloned()
    }

    fn shard_of(&self, hash: u64) -> Option<u32> {
        Some(crate::shard::founding_index(hash, self.journals.len()))
    }

    fn shard_indices(&self) -> Vec<u32> {
        (0..self.journals.len() as u32).collect()
    }
}

/// A routing-only client's map: it hosts nothing, so it knows nothing.
pub(crate) struct EmptyShardMap;

impl ShardMapSource for EmptyShardMap {
    fn replicas(&self, _shard: u32) -> Option<Vec<NodeId>> {
        None
    }

    fn journal(&self, _shard: u32) -> Option<Arc<dyn DynEntityJournal>> {
        None
    }

    fn shard_of(&self, _hash: u64) -> Option<u32> {
        None
    }

    fn shard_indices(&self) -> Vec<u32> {
        Vec::new()
    }
}

/// The committed allocation and the journals built from it.
#[derive(Default)]
struct Inner {
    /// Each shard's allocation, shared with its replicator so a commit applied
    /// here is the one every journal reads. Lock order: this map, then a shard.
    allocation: BTreeMap<u32, Arc<Mutex<Allocation>>>,
    /// This node's stores, for the shards it replicates or migrates to.
    journals: BTreeMap<u32, Arc<dyn DynEntityJournal>>,
    /// Node-local requests, not committed state: shards to split, and left
    /// shards to merge with their right neighbor.
    split_requests: BTreeSet<u32>,
    merge_requests: BTreeSet<u32>,
    /// The first key of each shard a merge retired. An index is used once: its
    /// Raft group, its fence and its bound outlive the shard on disk, and would
    /// be the next holder's.
    retired: BTreeMap<u32, u64>,
    moves: Arc<Moves>,
    /// Bumped per applied command, so the allocator can skip a pass when
    /// neither this nor the voters moved.
    allocation_generation: u64,
    /// Why [`apply_loop`] stopped. Set once and never cleared: a poisoned map
    /// routes by the prefix it applied, and serves nothing itself.
    poison: Option<String>,
}

impl Inner {
    /// The first reason wins: it is the cause, later ones are symptoms.
    fn poison(&mut self, why: String) {
        self.poison.get_or_insert(why);
        self.moves.stop();
    }

    fn poisoned(&self) -> bool {
        self.poison.is_some()
    }

    fn alloc(&self, shard: u32) -> Option<Allocation> {
        self.alloc_guard(shard).map(|alloc| alloc.clone())
    }

    /// The first shard whose allocation satisfies `pred`, cloning nothing:
    /// routing asks this per message.
    fn find_shard(&self, pred: impl Fn(&Allocation) -> bool) -> Option<u32> {
        self.allocation
            .iter()
            .find(|(_, alloc)| pred(&lock(alloc)))
            .map(|(&shard, _)| shard)
    }

    fn allocs(&self) -> Vec<(u32, Allocation)> {
        self.allocation
            .iter()
            .map(|(&shard, alloc)| (shard, lock(alloc).clone()))
            .collect()
    }

    fn alloc_guard(&self, shard: u32) -> Option<MutexGuard<'_, Allocation>> {
        self.allocation.get(&shard).map(|alloc| lock(alloc))
    }

    /// The highest index any shard has had, a split's child in flight included.
    fn highest_index(&self) -> Option<u32> {
        let children = self
            .allocs()
            .into_iter()
            .filter_map(|(_, alloc)| Some(alloc.split()?.child));
        let named = self.allocation.keys().chain(self.retired.keys()).copied();
        named.chain(children).max()
    }

    /// Set `shard`'s operation in flight, which entry `index` starts.
    fn start(&self, shard: u32, index: u64, operation: InFlight) {
        if let Some(mut alloc) = self.alloc_guard(shard) {
            alloc.in_flight = operation;
            alloc.started = index;
        }
    }
}

/// Puts shard events (§9) on the system's stream; the loops know only `R`.
type EmitEvent = Arc<dyn Fn(EntityEvent) + Send + Sync>;

/// The replicators of the shards this node hosts, typed, for the drivers.
type ShardHandles<R> = BTreeMap<u32, Arc<QuorumEntityJournal<R>>>;

/// The `Quorum` level's map over a per-type consensus group.
pub(crate) struct RaftShardMap {
    inner: Arc<Mutex<Inner>>,
    /// [`transfer_all`] with the engine captured, since this type is not
    /// generic over `R`.
    handoff: Arc<dyn Fn() -> BoxFuture<'static, usize> + Send + Sync>,
}

impl RaftShardMap {
    /// Join the type's map group and launch its apply and driver loops.
    #[allow(clippy::too_many_arguments)] // one call site, from `EntitySystem::shard_map`
    pub(crate) fn new<R: RaftConsensus + ActorSystem>(
        consensus: R,
        entity_type: &'static str,
        shards: usize,
        replicas: usize,
        split_threshold_bytes: u64,
        balance_interval: Duration,
        local: NodeStore,
        transport: Arc<dyn ReplicaTransport>,
        timeouts: Timeouts,
        domains: Option<FailureDomains>,
        emit: EmitEvent,
    ) -> RaftShardMap {
        let group = group_id_for(ShardId {
            entity_type,
            index: MAP_SHARD_INDEX,
        });
        let self_node = consensus.node();
        // Without a Raft engine no group elects, and every call would loop on
        // `NotLeader`: fail here instead.
        assert!(
            !consensus.configured_voters().is_empty(),
            "entity `Quorum` requires leader-based consensus, but the system reports \
             no configured Raft voters: start the node in MembershipMode::Leader \
             (the only mode that builds the Raft engine). Static, Registry, and \
             Gossip modes have no engine, so no shard can elect a leader and every \
             entity call would loop on NotLeader."
        );
        // The founding voters are the same on every node whenever it starts. A
        // later joiner forms the group as a non-member until the leader's
        // reconcile loop adds it.
        let commits = consensus.open_group(group, consensus.configured_voters());
        // A failed store serves nothing, so its node never counts as caught up.
        let stored = stored_progress(&local).unwrap_or(u64::MAX);
        let moves = Arc::new(Moves::new(stored));
        let inner = Arc::new(Mutex::new(Inner {
            moves: Arc::clone(&moves),
            ..Inner::default()
        }));
        let handles: Arc<Mutex<ShardHandles<R>>> = Arc::new(Mutex::new(BTreeMap::new()));

        consensus.launch(Box::pin(apply_loop(
            ShardApply {
                consensus: consensus.clone(),
                entity_type,
                self_node,
                inner: Arc::clone(&inner),
                handles: Arc::clone(&handles),
                moves,
                stored,
                local: local.clone(),
                transport,
                timeouts,
                emit: Arc::clone(&emit),
            },
            commits,
        )));
        consensus.launch(Box::pin(allocator_loop(
            consensus.clone(),
            entity_type,
            group,
            shards,
            replicas,
            domains,
            Arc::downgrade(&inner),
        )));
        consensus.launch(Box::pin(reconcile_loop(
            consensus.clone(),
            entity_type,
            group,
            Arc::downgrade(&inner),
        )));
        consensus.launch(Box::pin(migrate_loop(
            consensus.clone(),
            entity_type,
            group,
            Arc::downgrade(&inner),
            Arc::downgrade(&handles),
        )));
        consensus.launch(Box::pin(split_loop(
            consensus.clone(),
            entity_type,
            group,
            shards,
            Arc::downgrade(&inner),
            Arc::downgrade(&handles),
        )));
        consensus.launch(Box::pin(merge_loop(
            consensus.clone(),
            entity_type,
            group,
            Arc::downgrade(&inner),
            Arc::downgrade(&handles),
        )));
        consensus.launch(Box::pin(leader_watch_loop(
            consensus.clone(),
            entity_type,
            Arc::downgrade(&inner),
            emit,
        )));
        if !balance_interval.is_zero() {
            consensus.launch(Box::pin(balance_loop(
                consensus.clone(),
                entity_type,
                balance_interval,
                Arc::downgrade(&inner),
            )));
        }
        if split_threshold_bytes > 0 {
            consensus.launch(Box::pin(split_trigger_loop(
                consensus.clone(),
                entity_type,
                split_threshold_bytes,
                local,
                Arc::downgrade(&inner),
            )));
        }

        let handoff = {
            let consensus = consensus.clone();
            let inner = Arc::clone(&inner);
            Arc::new(move || {
                let consensus = consensus.clone();
                let inner = Arc::clone(&inner);
                Box::pin(transfer_all(consensus, entity_type, inner)) as BoxFuture<'static, usize>
            }) as Arc<dyn Fn() -> BoxFuture<'static, usize> + Send + Sync>
        };
        RaftShardMap { inner, handoff }
    }
}

/// Rounds [`transfer_all`] tries: enough for a lagging peer to catch up, after
/// which it is unreachable and waiting only delays the stop.
const HANDOFF_ROUNDS: usize = 10;

const HANDOFF_ROUND_WAIT: Duration = Duration::from_millis(50);

/// Hand each shard this node leads to another replica, one at a time so the
/// departing node does not flood its peers with elections. Returns how many it
/// still leads at the end (entity-storage §4, §5.2).
async fn transfer_all<R: RaftConsensus + ActorSystem>(
    consensus: R,
    entity_type: &'static str,
    inner: Arc<Mutex<Inner>>,
) -> usize {
    let self_node = consensus.node();
    for _ in 0..HANDOFF_ROUNDS {
        let allocation: Vec<(u32, Vec<NodeId>)> = lock(&inner)
            .allocs()
            .into_iter()
            .map(|(shard, alloc)| (shard, alloc.current))
            .collect();
        let mut remaining = 0;
        for (shard, replicas) in allocation {
            let group = shard_group_id(entity_type, shard);
            if !consensus.group_is_leader(group) {
                continue;
            }
            let mut moved = false;
            for target in replicas.into_iter().filter(|&n| n != self_node) {
                if consensus.transfer_leadership(group, target).await {
                    moved = true;
                    break;
                }
            }
            if !moved {
                remaining += 1;
            }
        }
        if remaining == 0 {
            return 0;
        }
        consensus.sleep(HANDOFF_ROUND_WAIT).await;
    }
    let allocation: Vec<u32> = lock(&inner).allocation.keys().copied().collect();
    allocation
        .into_iter()
        .filter(|&shard| consensus.group_is_leader(shard_group_id(entity_type, shard)))
        .count()
}

impl ShardMapSource for RaftShardMap {
    fn transfer_all_leadership(&self) -> BoxFuture<'_, usize> {
        (self.handoff)()
    }

    fn replicas(&self, shard: u32) -> Option<Vec<NodeId>> {
        lock(&self.inner)
            .alloc_guard(shard)
            .map(|alloc| alloc.current.clone())
    }

    fn journal(&self, shard: u32) -> Option<Arc<dyn DynEntityJournal>> {
        lock(&self.inner).journals.get(&shard).cloned()
    }

    fn shard_of(&self, hash: u64) -> Option<u32> {
        // A linear scan: shards number in the dozens (**E7**).
        lock(&self.inner).find_shard(|alloc| alloc.range.contains(hash))
    }

    fn shard_indices(&self) -> Vec<u32> {
        lock(&self.inner).allocation.keys().copied().collect()
    }

    fn tenure(&self, shard: u32, hash: u64) -> Option<u64> {
        let inner = lock(&self.inner);
        let serves = inner.moves.serves() && inner.alloc_guard(shard)?.accepts(hash);
        serves.then(|| inner.moves.tenure(hash))
    }

    fn retired_shards(&self) -> Vec<(u32, u32)> {
        let inner = lock(&self.inner);
        let heir = |start: u64| inner.find_shard(|alloc| alloc.range.contains(start));
        let retired = inner.retired.iter();
        retired
            .filter_map(|(&index, &start)| Some((index, heir(start)?)))
            .collect()
    }

    fn moves(&self) -> Arc<Moves> {
        Arc::clone(&lock(&self.inner).moves)
    }

    fn request_split(&self, shard: u32) {
        lock(&self.inner).split_requests.insert(shard);
    }

    fn request_merge(&self, left: u32) {
        lock(&self.inner).merge_requests.insert(left);
    }
}

/// The node-local effect of each committed map command (entity-storage §6, §7).
///
/// Every method runs on [`apply_loop`]'s one task, in commit order, and awaits
/// its store writes, so the store sees each command complete before the next.
/// A node leaving a set drops its journal; a live `Host` keeps its own `Arc`,
/// so an append in flight still ends cleanly.
struct ShardApply<R: RaftConsensus> {
    consensus: R,
    entity_type: &'static str,
    self_node: NodeId,
    inner: Arc<Mutex<Inner>>,
    handles: Arc<Mutex<ShardHandles<R>>>,
    moves: Arc<Moves>,
    /// The last entry the store was recorded to hold the effects of when this
    /// process opened it. The log is replayed whole at every start, and a
    /// removal repeated then would take what was written since.
    stored: u64,
    local: NodeStore,
    transport: Arc<dyn ReplicaTransport>,
    timeouts: Timeouts,
    emit: EmitEvent,
}

impl<R: RaftConsensus> ShardApply<R> {
    /// Start a shard's leader-election group over `voters`. Nothing is ever
    /// written to it (entity-storage §4), so its committed stream is dropped.
    fn elect(&self, shard_group: GroupId, voters: Vec<NodeId>) {
        drop(self.consensus.open_group(shard_group, voters));
    }

    /// Build and register this node's journal for `shard`.
    fn build(&self, shard: u32, allocation: Arc<Mutex<Allocation>>) {
        let shard_group = shard_group_id(self.entity_type, shard);
        let replicator = QuorumEntityJournal::new(
            self.consensus.clone(),
            self.self_node,
            shard_group,
            shard,
            allocation,
            self.local.clone(),
            Arc::clone(&self.transport),
            self.timeouts,
            Arc::clone(&self.moves),
        );
        lock(&self.handles).insert(shard, Arc::clone(&replicator));
        lock(&self.inner)
            .journals
            .insert(shard, Arc::new(replicator) as Arc<dyn DynEntityJournal>);
    }

    /// Whether this node hosts `shard`. Only this task changes the answer, so
    /// it holds across the store write that follows.
    fn hosts(&self, shard: u32) -> bool {
        lock(&self.handles).contains_key(&shard)
    }

    async fn apply(&self, index: u64, command: ShardMapCommand) {
        match command {
            ShardMapCommand::Assign {
                shard,
                replicas,
                range,
            } => self.assign(index, shard, replicas, range).await,
            ShardMapCommand::Migrated { shard, started } => {
                self.migrated(index, shard, started).await
            }
            ShardMapCommand::SplitStarted {
                parent,
                child,
                boundary,
            } => self.split_started(index, parent, child, boundary).await,
            ShardMapCommand::SplitCommitted { parent, started } => {
                self.split_committed(index, parent, started).await
            }
            ShardMapCommand::MergeStarted { left, right } => {
                self.merge_started(index, left, right).await
            }
            ShardMapCommand::MergeCommitted { left, right } => {
                self.merge_committed(index, left, right).await
            }
        }
    }

    async fn assign(&self, index: u64, shard: u32, replicas: Vec<NodeId>, range: KeyRange) {
        let Some((allocation, range, current)) = self.found(shard, &replicas, range) else {
            return self.moves.apply(index, None);
        };
        if index > self.stored {
            // Durable before this node answers for the migration. One that
            // forgot it would help a leader that missed it to a quorum of the
            // old set (**E14**).
            save_progress(&self.local, index).await;
        }
        let involved = [&replicas, &current]
            .iter()
            .any(|set| set.contains(&self.self_node));
        lock(&self.inner).start(shard, index, InFlight::Migrating(replicas));
        self.moves.migrate(index, shard, range, involved);
        // A new target member joins as a non-member over the current voters,
        // so it disrupts no election; reconcile promotes it.
        if involved && !self.hosts(shard) {
            self.elect(shard_group_id(self.entity_type, shard), current);
            self.build(shard, allocation);
        }
    }

    /// Found `shard` on `replicas` if it is new, and answer `None`. Else answer
    /// its allocation, range, and current set if it is to migrate to `replicas`.
    /// Only the apply loop's task changes these, so the answer holds across the
    /// store write that follows.
    fn found(
        &self,
        shard: u32,
        replicas: &[NodeId],
        range: KeyRange,
    ) -> Option<(Arc<Mutex<Allocation>>, KeyRange, Vec<NodeId>)> {
        let mut guard = lock(&self.inner);
        // Proposed before the merge that retired it.
        if guard.retired.contains_key(&shard) {
            return None;
        }
        let Some(allocation) = guard.allocation.get(&shard).map(Arc::clone) else {
            let founding = Allocation::founding(range, replicas.to_vec());
            let allocation = Arc::new(Mutex::new(founding));
            guard.allocation.insert(shard, Arc::clone(&allocation));
            drop(guard);
            if replicas.contains(&self.self_node) {
                self.elect(shard_group_id(self.entity_type, shard), replicas.to_vec());
                self.build(shard, allocation);
            }
            return None;
        };
        let alloc = lock(&allocation).clone();
        // Not a repeat, nor a busy shard (one operation at a time, entity-storage
        // §7): the allocator proposes again once it is idle.
        let migrates = alloc.idle() && alloc.current != replicas;
        migrates.then_some((allocation, alloc.range, alloc.current))
    }

    async fn migrated(&self, index: u64, shard: u32, started: u64) {
        let current = {
            let guard = lock(&self.inner);
            guard.alloc_guard(shard).and_then(|mut alloc| {
                // Not a late copy, of a migration that has ended.
                let target = alloc.target().filter(|_| alloc.started == started)?;
                alloc.current = target.to_vec();
                alloc.in_flight = InFlight::Idle;
                Some(alloc.current.clone())
            })
        };
        if current.is_some_and(|current| !current.contains(&self.self_node)) {
            // First, so nothing here serves the shard, or answers for it, once
            // its records are gone.
            self.moves.depart(shard);
            lock(&self.inner).journals.remove(&shard);
            let hosted = lock(&self.handles).remove(&shard).is_some();
            if hosted && index > self.stored {
                // The new set holds every committed record, snapshot, and blob,
                // or this would not have committed, and no quorum of the old
                // set answers a leader that does not know of the new one.
                self.local.remove_range(shard, 0).await;
                // The bound goes too: a merge that would lift it can pass while
                // this node is away, and it would refuse appends on its return.
                self.local.unseal(shard).await;
                save_progress(&self.local, index).await;
            }
        }
        self.moves.apply(index, None);
    }

    async fn split_started(&self, index: u64, parent: u32, child: u32, boundary: u64) {
        // Validated against committed state alone, so every node agrees; a
        // raced or stale proposal does nothing. Only this task changes that
        // state, so the answer holds across the writes below.
        let moving = {
            let guard = lock(&self.inner);
            let fresh = guard.highest_index().is_none_or(|used| child > used);
            guard
                .alloc(parent)
                .filter(|alloc| alloc.idle() && fresh && child != MAP_SHARD_INDEX)
                .filter(|alloc| alloc.range.start < boundary && boundary <= alloc.range.end)
                .map(|alloc| KeyRange {
                    start: boundary,
                    end: alloc.range.end,
                })
        };
        let Some(moving) = moving else {
            return self.moves.apply(index, None);
        };
        if index > self.stored {
            // The plan freezes the leader. The driver's majority seal is the real
            // barrier; this local seal only catches a replica up.
            if self.hosts(parent) {
                self.local.seal_range(parent, boundary).await;
            }
            save_progress(&self.local, index).await;
        }
        // Last, and together: from here the driver runs, and this node's
        // replica store takes the moving keys.
        let guard = lock(&self.inner);
        let plan = SplitPlan { child, boundary };
        guard.start(parent, index, InFlight::Splitting(plan));
        self.moves.apply(index, Some(moving));
    }

    async fn split_committed(&self, index: u64, parent: u32, started: u64) {
        let split = {
            let mut guard = lock(&self.inner);
            let allocation = guard.allocation.get(&parent).map(Arc::clone);
            allocation.and_then(|allocation| {
                let mut alloc = lock(&allocation);
                let plan = alloc.split().filter(|_| alloc.started == started)?;
                let child_range = KeyRange {
                    start: plan.boundary,
                    end: alloc.range.end,
                };
                // The shrunk range makes the leader refuse the moved keys.
                alloc.range.end = plan.boundary - 1;
                alloc.in_flight = InFlight::Idle;
                let current = alloc.current.clone();
                let child = Allocation::founding(child_range, current.clone());
                let child = Arc::new(Mutex::new(child));
                guard.allocation.insert(plan.child, Arc::clone(&child));
                Some((plan, child, current))
            })
        };
        let Some((plan, child, current)) = split else {
            return self.moves.apply(index, None);
        };
        if index > self.stored {
            // Seal before removing, so no append to the moved range lands after its
            // data is gone. The child copy is quorum-durable, or this would not
            // have committed.
            if self.hosts(parent) {
                self.local.seal_range(parent, plan.boundary).await;
                self.local.remove_range(parent, plan.boundary).await;
            }
            save_progress(&self.local, index).await;
        }
        self.moves.apply(index, None);
        // The child's group is created only now, so no child term existed
        // while the entities moved (entity-storage §7).
        if current.contains(&self.self_node) {
            let child_group = shard_group_id(self.entity_type, plan.child);
            self.elect(child_group, current.clone());
            self.build(plan.child, child);
        }
        (self.emit)(EntityEvent::ShardSplit {
            node: self.self_node,
            entity_type: self.entity_type,
            parent,
            child: plan.child,
            boundary: plan.boundary,
        });
    }

    async fn merge_started(&self, index: u64, left: u32, right: u32) {
        // Both idle and adjacent. Replica sets may differ: the transfer crosses
        // sets as a migration does.
        let moving = {
            let guard = lock(&self.inner);
            match (guard.alloc(left), guard.alloc(right)) {
                (Some(l), Some(r))
                    if l.idle()
                        && r.idle()
                        && l.range.end.checked_add(1) == Some(r.range.start) =>
                {
                    Some(r.range)
                }
                _ => None,
            }
        };
        let Some(moving) = moving else {
            return self.moves.apply(index, None);
        };
        if index > self.stored {
            if self.hosts(right) {
                self.local.seal_range(right, moving.start).await;
            }
            // Whatever `left` still holds of these keys, on a node that missed
            // the split that took them away, is older than what is coming, and
            // its stamps are higher than a transfer's.
            self.local.remove_range(left, moving.start).await;
            save_progress(&self.local, index).await;
        }
        // Last, and together, as for a split.
        let guard = lock(&self.inner);
        let merging = InFlight::Merging;
        guard.start(left, index, merging(MergeRole::Absorbing(right)));
        guard.start(right, index, merging(MergeRole::Absorbed(left)));
        self.moves.apply(index, Some(moving));
    }

    async fn merge_committed(&self, index: u64, left: u32, right: u32) {
        let merged = {
            let mut guard = lock(&self.inner);
            // A repeated or crossed commit finds another role, and does nothing.
            let absorbing = guard
                .alloc(left)
                .is_some_and(|l| matches!(l.merge(), Some(MergeRole::Absorbing(r)) if r == right));
            let absorbed = guard.allocation.get(&right).filter(|_| absorbing);
            absorbed.map(|r| lock(r).range).inspect(|range| {
                if let Some(mut l) = guard.alloc_guard(left) {
                    l.range.end = range.end;
                    l.in_flight = InFlight::Idle;
                }
                guard.allocation.remove(&right);
                guard.retired.insert(right, range.start);
            })
        };
        let Some(range) = merged else {
            return self.moves.apply(index, None);
        };
        let had_right = lock(&self.inner).journals.remove(&right).is_some();
        lock(&self.handles).remove(&right);
        if index > self.stored {
            // Re-seal just above the new range, so a stale leader of `left` can
            // never append past it (**E15**).
            if self.hosts(left) {
                self.local.unseal(left).await;
                if let Some(bound) = range.end.checked_add(1) {
                    self.local.seal_range(left, bound).await;
                }
            }
            if had_right {
                self.local.drop_shard(right).await;
            }
            save_progress(&self.local, index).await;
        }
        self.moves.apply(index, None);
        // `right`'s group holds no data (entity-storage §4), so each node retires it
        // as it applies this, with no consensus inside the group (**E7**).
        self.consensus
            .remove_group(shard_group_id(self.entity_type, right));
        (self.emit)(EntityEvent::ShardMerged {
            node: self.self_node,
            entity_type: self.entity_type,
            left,
            right,
        });
    }
}

/// Apply the map group's committed commands until its stream closes.
async fn apply_loop<R: RaftConsensus + ActorSystem>(
    apply: ShardApply<R>,
    commits: Receiver<Committed>,
) {
    while let Ok(observation) = commits.recv().await {
        let (index, command) = match admit(&observation, apply.entity_type) {
            Ok(Some(admitted)) => admitted,
            Ok(None) => continue,
            Err(why) => {
                // Stop for good (compatibility **V2**). As a replica, a frozen
                // prefix is a node merely behind. As a leader it is not: this node
                // would write to a set the entry may have changed, so it serves
                // nothing from here on. Panicking would kill this task and leave
                // the node leading its shards. It stays in the map group: the
                // entries are durable, and a build that reads them will apply them.
                lock(&apply.inner).poison(why);
                return stand_down(apply, commits).await;
            }
        };
        // Over-counting costs the allocator one pass; under-counting would hide
        // a drift.
        lock(&apply.inner).allocation_generation += 1;
        apply.apply(index, command).await;
    }
}

/// Keep a poisoned node out of the lead until its stream closes: it can win an
/// election at any time, and no one would serve the shard, or drive the map, while
/// it held on.
async fn stand_down<R: RaftConsensus + ActorSystem>(
    apply: ShardApply<R>,
    commits: Receiver<Committed>,
) {
    let consensus = &apply.consensus;
    let map = shard_group_id(apply.entity_type, MAP_SHARD_INDEX);
    loop {
        if consensus.group_is_leader(map) {
            for target in consensus.serving_members() {
                if target != apply.self_node && consensus.transfer_leadership(map, target).await {
                    break;
                }
            }
        }
        transfer_all(
            consensus.clone(),
            apply.entity_type,
            Arc::clone(&apply.inner),
        )
        .await;
        consensus.sleep(ALLOCATE_INTERVAL).await;
        // Not applied, and drained so that the stream does not fill.
        loop {
            match commits.try_recv() {
                Ok(_) => {}
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Closed) => return,
            }
        }
    }
}

/// Run `tick` every `interval` until the map is dropped or poisoned, but not
/// before the replay reaches what the store holds: until then the map shows
/// operations that have long ended.
///
/// A poisoned map is behind the log, and an allocator reading it would found
/// a shard it never learned of over the real one.
async fn driver_loop<R, D, Fut>(
    consensus: &R,
    interval: Duration,
    map: &Weak<Mutex<Inner>>,
    upgrade: impl Fn() -> Option<D>,
    mut tick: impl FnMut(D) -> Fut,
) where
    R: RaftConsensus + ActorSystem,
    Fut: std::future::Future<Output = ()>,
{
    loop {
        consensus.sleep(interval).await;
        let caught_up = match map.upgrade() {
            Some(inner) => {
                let inner = lock(&inner);
                if inner.poisoned() {
                    return;
                }
                inner.moves.caught_up()
            }
            None => return,
        };
        if !caught_up {
            continue;
        }
        let Some(deps) = upgrade() else {
            return;
        };
        tick(deps).await;
    }
}

/// On the map leader, propose an `Assign` for each shard whose committed set
/// differs from its rendezvous choice over the current voters (entity-storage
/// §6, §7), so shards follow membership changes.
async fn allocator_loop<R: RaftConsensus + ActorSystem>(
    consensus: R,
    entity_type: &'static str,
    group: GroupId,
    shards: usize,
    replicas: usize,
    domains: Option<FailureDomains>,
    inner: Weak<Mutex<Inner>>,
) {
    let consensus = &consensus;
    let domains = domains.as_ref();
    // The voters and generation of the last pass that found nothing to do.
    let last: Mutex<Option<(Vec<NodeId>, u64)>> = Mutex::new(None);
    let last = &last;
    driver_loop(
        consensus,
        ALLOCATE_INTERVAL,
        &inner,
        || inner.upgrade(),
        move |inner| async move {
            if !consensus.group_is_leader(group) {
                return;
            }
            let voters = consensus.cluster_voters();
            if voters.is_empty() {
                return;
            }
            let generation = lock(&inner).allocation_generation;
            if lock(last).as_ref() == Some(&(voters.clone(), generation)) {
                return;
            }
            // Unallocated founding shards, then every committed one, a split's
            // children included.
            let founding = initial_ranges(shards);
            let candidates: Vec<(u32, KeyRange)> = {
                let guard = lock(&inner);
                let mut candidates: Vec<(u32, KeyRange)> = founding
                    .iter()
                    .enumerate()
                    .filter(|(shard, _)| {
                        let shard = *shard as u32;
                        // A merged shard's keys are its neighbor's now.
                        !guard.allocation.contains_key(&shard)
                            && !guard.retired.contains_key(&shard)
                    })
                    .map(|(shard, &range)| (shard as u32, range))
                    .collect();
                candidates.extend(
                    guard
                        .allocs()
                        .into_iter()
                        .map(|(shard, alloc)| (shard, alloc.range)),
                );
                candidates
            };
            let mut proposed = false;
            for (shard, range) in candidates {
                let desired = select_replicas(
                    &voters,
                    shard_group_id(entity_type, shard),
                    replicas,
                    domains,
                )
                .0;
                // Never change a busy shard's target: `Migrated` would flip to a set the
                // driver never caught up.
                let proposable = match lock(&inner).alloc(shard) {
                    None => true,
                    Some(alloc) => alloc.idle() && alloc.current != desired,
                };
                if proposable {
                    proposed = true;
                    consensus
                        .propose_to(
                            group,
                            encode(&ShardMapCommand::Assign {
                                shard,
                                replicas: desired,
                                range,
                            }),
                        )
                        .await;
                }
            }
            // A proposal is not a commit, and a dropped one bumps no generation,
            // so only an idle pass may record the watermark.
            if !proposed {
                *lock(last) = Some((voters, generation));
            }
        },
    )
    .await;
}

/// Move the membership of each group this node leads toward its intent
/// (entity-storage §6, §7): the map group toward the cluster's voters, and each
/// shard group toward its allocation, current and target together while a
/// migration runs.
async fn reconcile_loop<R: RaftConsensus + ActorSystem>(
    consensus: R,
    entity_type: &'static str,
    map_group: GroupId,
    inner: Weak<Mutex<Inner>>,
) {
    let consensus = &consensus;
    driver_loop(
        consensus,
        ALLOCATE_INTERVAL,
        &inner,
        || inner.upgrade(),
        move |inner| async move {
            if consensus.group_is_leader(map_group) {
                let target = consensus.cluster_voters();
                if !target.is_empty() {
                    consensus.reconfigure_group(map_group, target);
                }
            }
            let allocation: Vec<(u32, Vec<NodeId>)> = lock(&inner)
                .allocs()
                .into_iter()
                .map(|(s, alloc)| (s, alloc.union()))
                .collect();
            for (shard, voters) in allocation {
                let shard_group = shard_group_id(entity_type, shard);
                if consensus.group_is_leader(shard_group) {
                    consensus.reconfigure_group(shard_group, voters);
                }
            }
        },
    )
    .await;
}

/// On a migrating shard's leader, catch every entity up on the target set,
/// then propose `Migrated` (entity-storage §6). Every step is idempotent, so a
/// failure or a new leader simply drives it again.
async fn migrate_loop<R: RaftConsensus + ActorSystem>(
    consensus: R,
    entity_type: &'static str,
    map_group: GroupId,
    inner: Weak<Mutex<Inner>>,
    handles: Weak<Mutex<ShardHandles<R>>>,
) {
    let consensus = &consensus;
    driver_loop(
        consensus,
        ALLOCATE_INTERVAL,
        &inner,
        || Some((inner.upgrade()?, handles.upgrade()?)),
        move |(inner, handles)| async move {
            let migrating: Vec<(u32, u64, u64)> = lock(&inner)
                .allocs()
                .into_iter()
                .filter(|(_, alloc)| alloc.target().is_some())
                .map(|(shard, alloc)| (shard, alloc.started, alloc.range.start))
                .collect();
            for (shard, started, first_key) in migrating {
                let shard_group = shard_group_id(entity_type, shard);
                if !consensus.group_is_leader(shard_group) {
                    continue;
                }
                let Some(replicator) = lock(&handles).get(&shard).cloned() else {
                    continue;
                };
                let Ok(entities) = replicator.moving_entities(first_key).await else {
                    continue;
                };
                let mut complete = true;
                for entity in entities {
                    if replicator.migrate_entity(&entity).await.is_err() {
                        complete = false;
                        break;
                    }
                }
                let still_migrating = lock(&inner)
                    .alloc(shard)
                    .is_some_and(|a| a.target().is_some() && a.started == started);
                if complete && still_migrating {
                    let migrated = ShardMapCommand::Migrated { shard, started };
                    consensus.propose_to(map_group, encode(&migrated)).await;
                }
            }
        },
    )
    .await;
}

/// One split or merge pass (entity-storage §7): seal from `seal_from` on a
/// majority, so no append to the moving range reaches a quorum (**E15**), then
/// transfer each entity `moves` keeps to `dest`. `false` means try again.
async fn transfer_pass<R: RaftConsensus>(
    replicator: &QuorumEntityJournal<R>,
    seal_from: u64,
    dest: u32,
    dest_replicas: &[NodeId],
    moves: impl Fn(&EntityId) -> bool,
) -> bool {
    if replicator.seal_shard(seal_from).await.is_err() {
        return false;
    }
    let Ok(entities) = replicator.moving_entities(seal_from).await else {
        return false;
    };
    for entity in entities {
        if moves(&entity)
            && replicator
                .transfer_entity(&entity, dest, dest_replicas)
                .await
                .is_err()
        {
            return false;
        }
    }
    true
}

/// Propose and drive splits (entity-storage §7).
///
/// Any node turns its queued requests into `SplitStarted` proposals at the
/// range midpoint, keeping each request until the plan commits, since a
/// proposal can be lost. The parent's leader runs [`transfer_pass`] and then
/// proposes `SplitCommitted`.
async fn split_loop<R: RaftConsensus + ActorSystem>(
    consensus: R,
    entity_type: &'static str,
    map_group: GroupId,
    shards: usize,
    inner: Weak<Mutex<Inner>>,
    handles: Weak<Mutex<ShardHandles<R>>>,
) {
    let consensus = &consensus;
    driver_loop(
        consensus,
        ALLOCATE_INTERVAL,
        &inner,
        || Some((inner.upgrade()?, handles.upgrade()?)),
        move |(inner, handles)| async move {
            let requests: Vec<u32> = lock(&inner).split_requests.iter().copied().collect();
            for shard in requests {
                let command = {
                    let mut guard = lock(&inner);
                    let alloc = match guard.alloc(shard) {
                        Some(alloc)
                            if alloc.split().is_none() && alloc.range.start < alloc.range.end =>
                        {
                            alloc
                        }
                        // Gone, started, or a single point: the request is done.
                        _ => {
                            guard.split_requests.remove(&shard);
                            continue;
                        }
                    };
                    if !alloc.idle() {
                        continue;
                    }
                    // Past every index ever used, and every founding one, which
                    // may not be allocated yet.
                    let highest = guard.highest_index().unwrap_or(0).max(shards as u32 - 1);
                    let range = alloc.range;
                    ShardMapCommand::SplitStarted {
                        parent: shard,
                        child: highest + 1,
                        boundary: range.start + (range.end - range.start) / 2 + 1,
                    }
                };
                consensus.propose_to(map_group, encode(&command)).await;
            }
            let splitting: Vec<(u32, SplitPlan, Allocation)> = lock(&inner)
                .allocs()
                .into_iter()
                .filter_map(|(shard, alloc)| alloc.split().map(|plan| (shard, plan, alloc)))
                .collect();
            for (parent, plan, alloc) in splitting {
                let started = alloc.started;
                if !consensus.group_is_leader(shard_group_id(entity_type, parent)) {
                    continue;
                }
                let Some(replicator) = lock(&handles).get(&parent).cloned() else {
                    continue;
                };
                let complete = transfer_pass(
                    &replicator,
                    plan.boundary,
                    plan.child,
                    &alloc.current,
                    |entity| crate::shard::name_at_or_above(entity, plan.boundary),
                )
                .await;
                if complete
                    && lock(&inner)
                        .alloc(parent)
                        .is_some_and(|alloc| alloc.split().is_some() && alloc.started == started)
                {
                    let committed = ShardMapCommand::SplitCommitted { parent, started };
                    consensus.propose_to(map_group, encode(&committed)).await;
                }
            }
        },
    )
    .await;
}

/// Propose and drive merges (entity-storage §7), the mirror of [`split_loop`].
/// The right shard's leader drives, since its term fences right's deposed
/// leaders.
async fn merge_loop<R: RaftConsensus + ActorSystem>(
    consensus: R,
    entity_type: &'static str,
    map_group: GroupId,
    inner: Weak<Mutex<Inner>>,
    handles: Weak<Mutex<ShardHandles<R>>>,
) {
    let consensus = &consensus;
    driver_loop(
        consensus,
        ALLOCATE_INTERVAL,
        &inner,
        || Some((inner.upgrade()?, handles.upgrade()?)),
        move |(inner, handles)| async move {
            let requests: Vec<u32> = lock(&inner).merge_requests.iter().copied().collect();
            for left in requests {
                let command = {
                    let mut guard = lock(&inner);
                    let pair = guard
                        .alloc(left)
                        .filter(|l| l.merge().is_none())
                        .and_then(|l| {
                            let start = l.range.end.checked_add(1)?;
                            Some((l, guard.find_shard(|r| r.range.start == start)?))
                        });
                    // Gone, started, or nothing above it: the request is done.
                    let Some((l, right)) = pair else {
                        guard.merge_requests.remove(&left);
                        continue;
                    };
                    if !(l.idle() && guard.alloc(right).is_some_and(|r| r.idle())) {
                        continue;
                    }
                    ShardMapCommand::MergeStarted { left, right }
                };
                consensus.propose_to(map_group, encode(&command)).await;
            }
            let merging: Vec<(u32, u32, Vec<NodeId>)> = {
                let guard = lock(&inner);
                guard
                    .allocs()
                    .into_iter()
                    .filter_map(|(right, alloc)| match alloc.merge() {
                        Some(MergeRole::Absorbed(left)) => {
                            let left_replicas = guard.alloc(left)?.current;
                            Some((right, left, left_replicas))
                        }
                        _ => None,
                    })
                    .collect()
            };
            for (right, left, left_replicas) in merging {
                if !consensus.group_is_leader(shard_group_id(entity_type, right)) {
                    continue;
                }
                let Some(right_start) = lock(&inner).alloc(right).map(|a| a.range.start) else {
                    continue;
                };
                let Some(replicator) = lock(&handles).get(&right).cloned() else {
                    continue;
                };
                let complete =
                    transfer_pass(&replicator, right_start, left, &left_replicas, |_| true).await;
                if complete
                    && lock(&inner)
                        .alloc(right)
                        .is_some_and(|alloc| alloc.merge().is_some())
                {
                    consensus
                        .propose_to(
                            map_group,
                            encode(&ShardMapCommand::MergeCommitted { left, right }),
                        )
                        .await;
                }
            }
        },
    )
    .await;
}

/// Slow because measuring walks every entity in the shard, and a split takes
/// far longer than this anyway.
const SPLIT_TRIGGER_INTERVAL: Duration = Duration::from_secs(30);

/// On each idle shard this node leads, request a split once its local
/// footprint passes `threshold_bytes` (entity-storage §7).
async fn split_trigger_loop<R: RaftConsensus + ActorSystem>(
    consensus: R,
    entity_type: &'static str,
    threshold_bytes: u64,
    local: NodeStore,
    inner: Weak<Mutex<Inner>>,
) {
    let consensus = &consensus;
    let local = &local;
    driver_loop(
        consensus,
        SPLIT_TRIGGER_INTERVAL,
        &inner,
        || inner.upgrade(),
        move |inner| async move {
            let candidates: Vec<u32> = lock(&inner)
                .allocs()
                .into_iter()
                .filter(|(_, alloc)| alloc.idle() && alloc.range.start < alloc.range.end)
                .map(|(shard, _)| shard)
                .collect();
            for shard in candidates {
                if !consensus.group_is_leader(shard_group_id(entity_type, shard)) {
                    continue;
                }
                if local.shard_bytes(shard) > threshold_bytes {
                    lock(&inner).split_requests.insert(shard);
                }
            }
        },
    )
    .await;
}

/// Balancer ticks with an unchanged view (voters and applied map) before the
/// balancer acts: a join, a departure, or a migration settles first, so no
/// node hands leadership on a view its peers have not reached.
const BALANCE_SETTLE_TICKS: u32 = 3;

/// The shards this node should hand off, in the order to try, each with the
/// node to hand it to (entity-storage §6). Empty unless this node leads more
/// shards than [`preferred_leaders`] gives it; then every idle shard it leads
/// whose preferred leader is another node.
///
/// Each handoff puts a shard on its preferred leader, and a shard on its
/// preferred leader is never handed off, so under a steady view the handoffs
/// end. Where they end, no node leads more than its preference count, and since
/// those counts sum to the shards, every node leads exactly its count.
fn balance_moves(
    entity_type: &'static str,
    self_node: NodeId,
    allocs: &[(u32, Allocation)],
    voters: &[NodeId],
    leads: impl Fn(u32) -> bool,
) -> Vec<(u32, NodeId)> {
    let replicas: Vec<(u32, Vec<NodeId>)> = allocs
        .iter()
        .map(|(shard, alloc)| (*shard, alloc.current.clone()))
        .collect();
    let preferred = preferred_leaders(entity_type, &replicas, voters);
    let share = preferred.values().filter(|&&n| n == self_node).count();
    let led: Vec<&(u32, Allocation)> = allocs.iter().filter(|(shard, _)| leads(*shard)).collect();
    if led.len() <= share {
        return Vec::new();
    }
    led.into_iter()
        .filter(|(_, alloc)| alloc.idle())
        .filter_map(|(shard, _)| {
            let to = *preferred.get(shard)?;
            (to != self_node).then_some((*shard, to))
        })
        .collect()
}

/// The voters and map generation the balancer last saw, and for how many of
/// its ticks they have held.
#[derive(Default)]
struct BalanceView {
    seen: Option<(Vec<NodeId>, u64)>,
    ticks: u32,
}

/// Balance shard leadership (entity-storage §6): a shard's leader hosts its
/// entities, so leadership left where elections put it piles onto the nodes
/// that outlived the others. Every node runs this for itself and hands at most
/// one shard per tick, to that shard's preferred leader, and only once its view
/// has held still for [`BALANCE_SETTLE_TICKS`]. A target not caught up refuses,
/// and the next candidate is tried.
async fn balance_loop<R: RaftConsensus + ActorSystem>(
    consensus: R,
    entity_type: &'static str,
    interval: Duration,
    inner: Weak<Mutex<Inner>>,
) {
    let consensus = &consensus;
    let self_node = consensus.node();
    // A `Mutex`, so the tick future stays `Send`.
    let view: Mutex<BalanceView> = Mutex::new(BalanceView::default());
    let view = &view;
    driver_loop(
        consensus,
        interval,
        &inner,
        || inner.upgrade(),
        move |inner| async move {
            let voters = consensus.cluster_voters();
            let serving = consensus.serving_members();
            let (generation, allocs) = {
                let guard = lock(&inner);
                (guard.allocation_generation, guard.allocs())
            };
            {
                let mut view = lock(view);
                // A voter out of reach holds the balance where failover put it:
                // a handoff then moves entities that already moved once, and
                // one to the missing voter would go nowhere.
                if !voters.iter().all(|v| serving.contains(v)) {
                    *view = BalanceView::default();
                    return;
                }
                let seen = Some((voters.clone(), generation));
                if view.seen != seen {
                    *view = BalanceView { seen, ticks: 0 };
                }
                view.ticks = view.ticks.saturating_add(1);
                if view.ticks <= BALANCE_SETTLE_TICKS {
                    return;
                }
            }
            let moves = balance_moves(entity_type, self_node, &allocs, &voters, |shard| {
                consensus.group_is_leader(shard_group_id(entity_type, shard))
            });
            for (shard, target) in moves {
                if consensus
                    .transfer_leadership(shard_group_id(entity_type, shard), target)
                    .await
                {
                    return;
                }
            }
        },
    )
    .await;
}

/// Emit `LeaderChanged` once per shard and term this node wins (entity §9).
async fn leader_watch_loop<R: RaftConsensus + ActorSystem>(
    consensus: R,
    entity_type: &'static str,
    inner: Weak<Mutex<Inner>>,
    emit: EmitEvent,
) {
    let consensus = &consensus;
    let emit = &emit;
    let self_node = consensus.node();
    // A `Mutex`, not a `RefCell`, so the tick future stays `Send`.
    let last: Mutex<BTreeMap<u32, u64>> = Mutex::new(BTreeMap::new());
    let last = &last;
    driver_loop(
        consensus,
        ALLOCATE_INTERVAL,
        &inner,
        || inner.upgrade(),
        move |inner| async move {
            let shards: Vec<u32> = lock(&inner).allocation.keys().copied().collect();
            for shard in shards {
                let group = shard_group_id(entity_type, shard);
                if let Some(term) = consensus.leading_term(group) {
                    let seen = lock(last).insert(shard, term);
                    if seen != Some(term) {
                        emit(EntityEvent::LeaderChanged {
                            node: self_node,
                            entity_type,
                            shard,
                            term: crate::journal::Term::new(term),
                        });
                    }
                }
            }
        },
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::replicator::tests::AlwaysLeading;
    use crate::cluster::replicator::tests::Shard;

    /// A committed observation carrying `command` at `index`.
    fn applied(index: u64, command: Vec<u8>) -> Committed {
        Committed::Apply { index, command }
    }

    /// A map whose state is `inner` and whose handoff does nothing: enough to
    /// read the [`ShardMapSource`] surface without a consensus engine behind it.
    fn map_over(inner: Inner) -> RaftShardMap {
        RaftShardMap {
            inner: Arc::new(Mutex::new(inner)),
            handoff: Arc::new(|| Box::pin(std::future::ready(0usize)) as BoxFuture<'static, usize>),
        }
    }

    /// The writer emits the stamped form, and this build reads back what it
    /// writes. Both halves matter: a writer that stopped stamping would leave every
    /// new command unreadable, and a stamp the reader did not accept would stop the
    /// node on its own output.
    #[test]
    fn a_command_is_written_stamped() {
        let bytes = encode(&ShardMapCommand::SplitCommitted {
            parent: 7,
            started: 5,
        });
        assert!(
            bytes.starts_with(SHARDMAP.magic()),
            "commands must go on the wire stamped, or the stamp names nothing",
        );
        assert!(
            matches!(
                admit(&applied(1, bytes), "acct").expect("its own form decodes"),
                Some((
                    _,
                    ShardMapCommand::SplitCommitted {
                        parent: 7,
                        started: 5,
                    }
                ))
            ),
            "the writer's own form did not survive a round trip through `admit`",
        );
    }

    #[test]
    fn an_unstamped_command_is_refused_rather_than_decoded() {
        // Bare JSON for a known variant would decode, and reading it anyway is the
        // misparse the stamp exists to stop.
        let command = ShardMapCommand::SplitCommitted {
            parent: 7,
            started: 5,
        };
        let bare = serde_json::to_vec(&command).expect("encode a command");
        let why = match admit(&applied(1, bare), "acct") {
            Err(why) => why,
            Ok(_) => panic!("a bare payload was admitted"),
        };
        assert!(
            why.contains("entity.shard_map"),
            "the refusal must name the format: {why}",
        );
    }

    #[test]
    fn a_stamped_command_from_another_version_is_refused_by_name() {
        // The whole point of the stamp: a payload this build cannot read stops it
        // on a *version*, not on a parse failure that reads like corruption. Note
        // the body is valid JSON for a known variant (only the version differs),
        // so nothing but the stamp can be doing the refusing.
        let mut future = SHARDMAP.magic().to_vec();
        future.extend_from_slice(&3u16.to_le_bytes());
        future.extend_from_slice(
            &serde_json::to_vec(&ShardMapCommand::SplitCommitted {
                parent: 7,
                started: 5,
            })
            .expect("encode a command"),
        );
        let why = match admit(&applied(9, future), "acct") {
            Err(why) => why,
            Ok(_) => panic!("a version this build does not accept was admitted"),
        };
        assert!(
            why.contains("entity.shard_map") && why.contains("v3") && why.contains("v2"),
            "the refusal names neither the format nor the versions: {why}",
        );
    }

    /// This build's stamp ahead of an arbitrary JSON body.
    fn encode_body(body: &[u8]) -> Vec<u8> {
        SHARDMAP.stamp(body)
    }

    #[test]
    fn a_command_this_build_knows_is_admitted() {
        let command = ShardMapCommand::SplitCommitted {
            parent: 7,
            started: 5,
        };
        let admitted = admit(&applied(4, encode(&command)), "acct").expect("a known command");
        assert!(
            matches!(
                admitted,
                Some((
                    _,
                    ShardMapCommand::SplitCommitted {
                        parent: 7,
                        started: 5,
                    }
                ))
            ),
            "a command this build encodes did not come back from `admit`",
        );
    }

    #[test]
    fn a_committed_command_this_build_cannot_decode_is_refused() {
        // A committed entry whose body names a variant this build has never
        // heard of, under this build's own stamp.
        let from_a_later_build = encode_body(br#"{"Retired":{"shard":3}}"#);
        let why = match admit(&applied(9, from_a_later_build), "acct") {
            Err(why) => why,
            Ok(_) => panic!("a command from a later build was admitted rather than refused"),
        };
        assert!(
            why.contains("acct") && why.contains('9'),
            "the refusal names neither the map nor the entry it stopped on: {why}",
        );
    }

    #[test]
    fn a_snapshot_observation_is_not_a_refusal() {
        // The map group never compacts, so this is a shape that does not arise,
        // but "no allocation in it" and "unreadable" must stay different answers,
        // or a snapshot would poison the node that installed it.
        let observation = Committed::Snapshot {
            index: 2,
            snapshot: vec![0xff, 0xff],
        };
        assert!(
            admit(&observation, "acct")
                .expect("a snapshot is not unreadable")
                .is_none(),
            "a snapshot install was mistaken for a command",
        );
    }

    /// What node 1, the only replica, does as the map's log is applied to
    /// `store`: a process over a disk, so a second one is a restart.
    fn node_over(store: &NodeStore) -> ShardApply<AlwaysLeading> {
        node_on(AlwaysLeading(NodeId::new(1), 1), NodeId::new(1), store)
    }

    fn node_on<R: RaftConsensus>(
        consensus: R,
        self_node: NodeId,
        store: &NodeStore,
    ) -> ShardApply<R> {
        let stored = stored_progress(store).expect("the store reads");
        let moves = Arc::new(Moves::new(stored));
        ShardApply {
            consensus,
            entity_type: "t",
            self_node,
            inner: Arc::new(Mutex::new(Inner {
                moves: Arc::clone(&moves),
                ..Inner::default()
            })),
            handles: Arc::default(),
            moves,
            stored,
            local: store.clone(),
            transport: Shard::new(),
            timeouts: Timeouts {
                quorum_timeout: Duration::from_secs(1),
                recovery_timeout: Duration::from_secs(1),
            },
            emit: Arc::new(|_| {}),
        }
    }

    /// Apply `log`, whose first entry is `first`, as the committed stream would.
    fn apply(node: &ShardApply<AlwaysLeading>, first: u64, log: &[ShardMapCommand]) {
        futures::executor::block_on(async {
            for (index, command) in (first..).zip(log) {
                let copy = serde_json::to_vec(command).unwrap();
                node.apply(index, serde_json::from_slice(&copy).unwrap())
                    .await;
            }
        });
    }

    const HALF: u64 = 1 << 63;

    fn found() -> ShardMapCommand {
        ShardMapCommand::Assign {
            shard: 0,
            replicas: vec![NodeId::new(1)],
            range: KeyRange {
                start: 0,
                end: u64::MAX,
            },
        }
    }

    fn split(child: u32) -> ShardMapCommand {
        ShardMapCommand::SplitStarted {
            parent: 0,
            child,
            boundary: HALF,
        }
    }

    fn split_done(started: u64) -> ShardMapCommand {
        ShardMapCommand::SplitCommitted { parent: 0, started }
    }

    const MERGE: ShardMapCommand = ShardMapCommand::MergeStarted { left: 0, right: 1 };
    const MERGE_DONE: ShardMapCommand = ShardMapCommand::MergeCommitted { left: 0, right: 1 };

    fn memory_store() -> NodeStore {
        NodeStore::new(
            "t",
            Arc::new(crate::store::MemoryEntityStore::new()),
            Arc::new(crate::store::blocking::InlineIo),
        )
    }

    /// entity-storage §6: a replay changes the map and not the store, and the
    /// node leads nothing and tells nothing of the map until it has caught up.
    #[test]
    fn a_replay_repeats_no_effect_and_serves_nothing_until_it_ends() {
        let store = memory_store();
        let log = [found(), split(1), split_done(2), MERGE, MERGE_DONE];
        apply(&node_over(&store), 1, &log);
        // Any key at or above the boundary: it moved to shard 1 and back.
        let moved = (0..)
            .map(|n| crate::entity::EntityId::new("t", format!("k{n}")))
            .find(|id| crate::shard::entity_hash(id) >= HALF)
            .unwrap();
        let write = store.append_records(
            0,
            &moved,
            crate::journal::Seq::ZERO,
            crate::journal::Stamp::new(crate::journal::Term::new(1), 1),
            vec![b"after the merge".to_vec()],
            crate::store::WriteKind::Append,
        );
        let written = crate::store::StoreAck::Stored(crate::journal::Seq::new(1));
        assert_eq!(futures::executor::block_on(write), written);

        let node = node_over(&store);
        let leads = |shard| lock(&node.handles)[&shard].leadership_term().is_some();
        apply(&node, 1, &log[..4]);
        assert!(!leads(0) && !node.moves.admits(HALF, 4));
        apply(&node, 5, &log[4..]);
        assert!(leads(0) && node.moves.admits(HALF, 4));
        assert_eq!(store.entities(0), [moved], "the replay removed a live key");
    }

    /// entity-storage §6, §7: a commit can land twice, and an index names one
    /// shard for good.
    #[test]
    fn a_late_commit_and_a_used_index_change_nothing() {
        let node = node_over(&memory_store());
        let shards = || -> Vec<u32> { lock(&node.inner).allocation.keys().copied().collect() };
        let log = [found(), split(1), split_done(2), MERGE, MERGE_DONE];
        apply(&node, 1, &log);
        assert_eq!(shards(), [0]);
        // The merged shard's index, for a child and for a founding.
        let refounded = ShardMapCommand::Assign {
            shard: 1,
            replicas: vec![NodeId::new(1)],
            range: KeyRange {
                start: HALF,
                end: u64::MAX,
            },
        };
        apply(&node, 6, &[split(1), refounded]);
        assert_eq!(shards(), [0]);
        assert!(lock(&node.inner).alloc(0).unwrap().idle());

        apply(&node, 8, &[split(2), split_done(2)]);
        assert_eq!(shards(), [0], "the first split's commit ended the second");
        apply(&node, 10, &[split_done(8)]);
        assert_eq!(shards(), [0, 2]);

        let to = |n: u64| ShardMapCommand::Assign {
            shard: 0,
            replicas: vec![NodeId::new(n)],
            range: KeyRange { start: 0, end: 0 },
        };
        let done = |started| ShardMapCommand::Migrated { shard: 0, started };
        let current = || lock(&node.inner).alloc(0).unwrap().current;
        apply(&node, 11, &[to(2), done(11), to(3), done(11)]);
        assert_eq!(
            current(),
            [NodeId::new(2)],
            "a late flip ended the next migration"
        );
        apply(&node, 15, &[done(13)]);
        assert_eq!(current(), [NodeId::new(3)]);
    }

    fn move_to(nodes: &[u64]) -> ShardMapCommand {
        ShardMapCommand::Assign {
            shard: 0,
            replicas: nodes.iter().map(|&n| NodeId::new(n)).collect(),
            range: KeyRange { start: 0, end: 0 },
        }
    }

    /// entity-storage §6: a replica that forgot a migration would answer a leader
    /// that missed it, and make up a quorum of the old set (**E14**).
    #[test]
    fn a_restarted_replica_admits_nobody_until_it_knows_its_migration_again() {
        let store = memory_store();
        let log = [found(), move_to(&[1, 2])];
        let node = node_over(&store);
        apply(&node, 1, &log);
        assert!(node.moves.admits(7, 2) && !node.moves.admits(7, 0));

        let node = node_over(&store);
        apply(&node, 1, &log[..1]);
        assert!(!node.moves.admits(7, 0), "it forgot the migration");
        apply(&node, 2, &log[1..]);
        assert!(node.moves.admits(7, 2));
    }

    /// entity-storage §6: a node drops its copy of a shard as it leaves the
    /// replica set, once: a replay must not take what it holds after a return.
    #[test]
    fn a_node_that_leaves_a_shard_drops_its_copy_once() {
        use crate::entity::EntityId;
        let store = memory_store();
        let write = || {
            let write = store.append_records(
                0,
                &EntityId::new("t", "k"),
                crate::journal::Seq::ZERO,
                crate::journal::Stamp::new(crate::journal::Term::new(1), 1),
                vec![b"r".to_vec()],
                crate::store::WriteKind::Append,
            );
            let stored = crate::store::StoreAck::Stored(crate::journal::Seq::new(1));
            assert_eq!(futures::executor::block_on(write), stored);
        };
        let done = |started| ShardMapCommand::Migrated { shard: 0, started };
        let log = [found(), move_to(&[2]), done(2), move_to(&[1, 2]), done(4)];
        let node = node_over(&store);
        let map = RaftShardMap {
            inner: Arc::clone(&node.inner),
            ..map_over(Inner::default())
        };
        write();
        futures::executor::block_on(store.seal_range(0, 1));
        apply(&node, 1, &log[..2]);
        assert_eq!(store.entities(0).len(), 1, "dropped before the flip");
        let held = map.replica_tenure(0, 7);
        assert!(held.is_some());
        apply(&node, 3, &log[2..3]);
        assert_eq!(store.entities(0), []);
        assert!(map.replica_tenure(0, 7).is_none() && map.tenure(0, 7).is_some());

        apply(&node, 4, &log[3..]);
        let back = map.replica_tenure(0, 7);
        assert!(
            back.is_some() && back != held,
            "an activation outlived its records"
        );
        write();
        apply(&node_over(&store), 1, &log);
        assert_eq!(store.entities(0).len(), 1, "the replay dropped it again");
    }

    /// compatibility **V2**: the entry it could not read may have changed who holds
    /// the key, so the node neither serves it nor leads its shard, and stays a
    /// replica.
    #[test]
    fn a_node_that_met_an_unreadable_entry_serves_nothing_and_still_replicates() {
        let node = node_over(&memory_store());
        apply(&node, 1, &[found()]);
        let map = RaftShardMap {
            inner: Arc::clone(&node.inner),
            ..map_over(Inner::default())
        };
        let leads = || lock(&node.handles)[&0].leadership_term().is_some();
        assert!(leads() && map.tenure(0, 7).is_some());
        lock(&node.inner).poison("entry 2".into());
        assert!(!leads() && map.tenure(0, 7).is_none());
        assert!(node.moves.admits(7, 0));
    }

    /// The shard and map groups elect whom they will, and a poisoned node that
    /// wins once more would hold a lead it cannot use.
    #[test]
    fn a_node_that_met_an_unreadable_entry_hands_back_every_lead_it_wins() {
        use actor::Spawner;
        use actor_cluster::DowningPolicy;
        use actor_simulation::SimNetwork;
        use actor_simulation::Simulation;

        let sim = Simulation::new(11);
        let voters = [1, 2, 3].map(NodeId::new);
        let net = SimNetwork::new(&sim).leader(
            actor_simulation::swim_config(),
            actor_simulation::raft_config(voters.to_vec()),
            DowningPolicy::Conservative,
        );
        let systems = voters.map(|node| net.join(node));
        sim.run_for(Duration::from_secs(2));
        let founded = ShardMapCommand::Assign {
            shard: 0,
            replicas: voters.to_vec(),
            range: KeyRange {
                start: 0,
                end: u64::MAX,
            },
        };
        let map = shard_group_id("t", MAP_SHARD_INDEX);
        let shard = shard_group_id("t", 0);
        let logs = systems.each_ref().map(|system| {
            drop(system.open_group(map, voters.to_vec()));
            let (log, commits) = async_channel::unbounded();
            log.try_send(applied(1, encode(&founded))).unwrap();
            let node = node_on(system.clone(), system.node(), &memory_store());
            system.launch(Box::pin(apply_loop(node, commits)));
            log
        });
        sim.run_for(Duration::from_secs(3));
        let leader = |group| systems.iter().position(|s| s.group_is_leader(group));

        let at = leader(shard).expect("the shard elected a leader");
        logs[at]
            .try_send(applied(2, b"unreadable".to_vec()))
            .unwrap();
        sim.run_for(Duration::from_secs(3));
        for group in [shard, map] {
            let holder = leader(group).expect("the group has a leader");
            assert_ne!(holder, at, "{group:?} stayed with the poisoned node");
            let (from, to) = (systems[holder].clone(), systems[at].node());
            let won = Arc::new(Mutex::new(false));
            let took = Arc::clone(&won);
            sim.spawner().launch(Box::pin(async move {
                *lock(&took) = from.transfer_leadership(group, to).await;
            }));
            sim.run_for(Duration::from_secs(4));
            assert!(*lock(&won), "the test handed {group:?} back");
            assert!(
                leader(group).is_some_and(|holder| holder != at),
                "{group:?}"
            );
        }
    }

    fn three_shards_on(nodes: &[u64]) -> Vec<(u32, Allocation)> {
        let replicas: Vec<NodeId> = nodes.iter().map(|&n| NodeId::new(n)).collect();
        initial_ranges(3)
            .into_iter()
            .enumerate()
            .map(|(i, range)| (i as u32, Allocation::founding(range, replicas.clone())))
            .collect()
    }

    /// entity-storage §6: a node over its share offers every idle shard it leads
    /// whose preferred leader is another node, each to that node; a node at its
    /// share offers none; and a busy shard is never offered.
    #[test]
    fn a_node_over_its_share_offers_its_shards_to_their_preferred_leaders() {
        let voters: Vec<NodeId> = [1, 2, 3].map(NodeId::new).to_vec();
        let mut allocs = three_shards_on(&[1, 2, 3]);
        let one = NodeId::new(1);
        let replicas: Vec<(u32, Vec<NodeId>)> = allocs
            .iter()
            .map(|(s, a)| (*s, a.current.clone()))
            .collect();
        let preferred = preferred_leaders("acct", &replicas, &voters);
        assert_eq!(
            preferred.values().collect::<BTreeSet<_>>().len(),
            3,
            "three shards over three nodes: one each"
        );

        let moves = balance_moves("acct", one, &allocs, &voters, |_| true);
        let expected: Vec<(u32, NodeId)> = preferred
            .iter()
            .filter(|(_, n)| **n != one)
            .map(|(s, n)| (*s, *n))
            .collect();
        assert_eq!(
            moves, expected,
            "leading all three, it offers the two not its own"
        );

        let mine = preferred.iter().find(|(_, n)| **n == one).map(|(s, _)| *s);
        let at_share = balance_moves("acct", one, &allocs, &voters, |s| Some(s) == mine);
        assert!(at_share.is_empty(), "at its share it offers nothing");

        let busy = expected[0].0;
        alloc_mut(&mut allocs, busy).in_flight = InFlight::Migrating(voters.clone());
        let moves = balance_moves("acct", one, &allocs, &voters, |_| true);
        assert!(
            moves.iter().all(|(s, _)| *s != busy),
            "a migrating shard is not handed off: {moves:?}"
        );
    }

    fn alloc_mut(allocs: &mut [(u32, Allocation)], shard: u32) -> &mut Allocation {
        &mut allocs
            .iter_mut()
            .find(|(s, _)| *s == shard)
            .expect("the shard")
            .1
    }

    #[test]
    fn a_poisoned_map_reports_the_first_reason_and_keeps_it() {
        let mut inner = Inner::default();
        assert!(!inner.poisoned(), "a fresh map is not poisoned");
        inner.poison("the cause".into());
        inner.poison("a later symptom".into());
        assert_eq!(
            inner.poison.as_deref(),
            Some("the cause"),
            "the poison is not one-way: a later reason overwrote the cause",
        );
    }

    #[test]
    fn a_poisoned_map_keeps_answering_from_the_prefix_it_applied() {
        // The property that makes stopping safe: what the
        // node already applied stays readable and stays *correct*, because it is a
        // prefix of the committed log rather than a gap in it. A poisoned map that
        // went blank instead would look to every caller like one still
        // bootstrapping, and routing would fall back to the founding partition:
        // the wrong answer, arrived at silently.
        let mut inner = Inner::default();
        inner.allocation.insert(
            0,
            Arc::new(Mutex::new(Allocation::founding(
                KeyRange {
                    start: 0,
                    end: u64::MAX,
                },
                vec![NodeId::new(1)],
            ))),
        );
        inner.poison("stopped at entry 9".into());
        let map = map_over(inner);
        assert_eq!(map.replicas(0), Some(vec![NodeId::new(1)]));
        assert_eq!(map.shard_of(1234), Some(0));
        assert_eq!(map.shard_indices(), vec![0]);
    }
}
