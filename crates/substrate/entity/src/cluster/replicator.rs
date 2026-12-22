//! The `Quorum` level's journal (entity-storage §5.1, §5): one [`QuorumEntityJournal`] per
//! shard appends each entity's records to a quorum of the shard's replicas, fenced
//! by the shard term, and a new leader recovers each entity's head by read-repair
//! before it serves the entity (**E14**). The `Local` level needs none of this.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::BoxFuture;
use actor::CallError;
use actor::NodeId;
use actor_cluster::GroupId;
use actor_cluster::RaftConsensus;
use futures::StreamExt;
use futures::future::join_all;
use futures::stream::FuturesUnordered;

use crate::blob::BlobId;
use crate::blob::take_range;
use crate::cluster::moves::Moves;
use crate::cluster::replica_store::AppendRecords;
use crate::cluster::replica_store::CollectBlobs;
use crate::cluster::replica_store::GetBlob;
use crate::cluster::replica_store::HasBlob;
use crate::cluster::replica_store::ListBlobs;
use crate::cluster::replica_store::ListEntities;
use crate::cluster::replica_store::Prepare;
use crate::cluster::replica_store::PutBlob;
use crate::cluster::replica_store::ReplicaTransport;
use crate::cluster::replica_store::SaveSnapshot;
use crate::cluster::replica_store::SealAck;
use crate::cluster::replica_store::SealRange;
use crate::cluster::replica_store::list_blobs;
use crate::cluster::replica_store::list_entities;
use crate::cluster::replica_store::seal;
use crate::entity::EntityId;
use crate::journal::AppendOutcome;
use crate::journal::EntityJournal;
use crate::journal::EntityJournalError;
use crate::journal::RecordPage;
use crate::journal::RecoveredHead;
use crate::journal::Seq;
use crate::journal::Stamp;
use crate::journal::Term;
use crate::shard::entity_hash;
use crate::store::BlobAck;
use crate::store::ReadOutcome;
use crate::store::ReadReply;
use crate::store::StoreAck;
use crate::store::StoreError;
use crate::store::WriteKind;
use crate::store::node::NodeStore;

type StoreAckFuture = BoxFuture<'static, (NodeId, Result<StoreAck, CallError>)>;

/// This node's own in-flight store call; see [`local_store_ack`].
type LocalWrite = futures::future::Shared<BoxFuture<'static, StoreAck>>;

/// This node's own store as one more replica's ack, started with the peer fan-out
/// so a commit costs `max(local, RTT)`, not `local + RTT`. A `NodeStore` write is
/// submitted on first poll, and the quorum polls in insertion order, so pushing
/// this last puts the peer asks on the wire first.
///
/// The caller must await the [`LocalWrite`] before it returns: `BlockingIo` does
/// not order jobs, so this keeps one store call in flight per entity.
fn local_store_ack(
    node: NodeId,
    write: impl Future<Output = StoreAck> + Send + 'static,
) -> (StoreAckFuture, LocalWrite) {
    let write = futures::FutureExt::shared(Box::pin(write) as BoxFuture<'static, _>);
    let ack: StoreAckFuture = {
        let write = write.clone();
        Box::pin(async move { (node, Ok(write.await)) })
    };
    (ack, write)
}

/// How many of the destination replicas must hold every blob before a copy is
/// done. A migration needs them all, since `Migrated` drops the replicas that
/// held it (**E17**). A split or a merge needs a majority, as it does for the
/// records: a shard cannot migrate while it splits, so waiting for a dead
/// replica would freeze the moving keys until it returned (**E18** heals the rest).
#[derive(Clone, Copy, PartialEq)]
enum Copies {
    All,
    Majority,
}

/// A replicator's timeouts, from [`EntityConfig`](crate::EntityConfig). No
/// `Default`: the defaults live once, in the config.
#[derive(Clone, Copy, Debug)]
pub struct Timeouts {
    /// An append, a snapshot, a blob put, or any other message outside recovery.
    pub quorum_timeout: Duration,
    /// A recovery's fenced reads and write-back.
    pub recovery_timeout: Duration,
}

/// The quorum domain of one operation: a majority of `current`, and of `target`
/// too while a migration is in flight (entity-storage §6).
struct ReplicaSets {
    current: Vec<NodeId>,
    target: Option<Vec<NodeId>>,
}

impl ReplicaSets {
    fn union(&self) -> Vec<NodeId> {
        let mut nodes = self.current.clone();
        for node in self.target.iter().flatten() {
            if !nodes.contains(node) {
                nodes.push(*node);
            }
        }
        nodes
    }
}

/// One shard's committed allocation (entity-storage §6, §7). The shard map's apply loop
/// writes it in commit order and the replicator reads it once per operation, so a
/// committed change reaches every in-flight journal with no second copy.
#[derive(Clone)]
pub(crate) struct Allocation {
    pub(crate) range: crate::shard::KeyRange,
    pub(crate) current: Vec<NodeId>,
    pub(crate) in_flight: InFlight,
    /// The map entry that started the last operation, which its commit names.
    pub(crate) started: u64,
}

/// The one operation in flight on a shard (entity-storage §7).
#[derive(Clone)]
pub(crate) enum InFlight {
    Idle,
    /// Toward this target set, under the joint quorum until `Migrated` commits.
    Migrating(Vec<NodeId>),
    /// On the parent, between `SplitStarted` and `SplitCommitted`.
    Splitting(SplitPlan),
    /// On both shards, between `MergeStarted` and `MergeCommitted`.
    Merging(MergeRole),
}

#[derive(Clone, Copy)]
pub(crate) struct SplitPlan {
    pub(crate) child: u32,
    pub(crate) boundary: u64,
}

/// A shard's side of a merge, carrying the other shard's index.
#[derive(Clone, Copy)]
pub(crate) enum MergeRole {
    /// The left shard, absorbing the right.
    Absorbing(u32),
    /// The right shard: frozen, and driving the merge.
    Absorbed(u32),
}

impl Allocation {
    pub(crate) fn founding(range: crate::shard::KeyRange, current: Vec<NodeId>) -> Allocation {
        Allocation {
            range,
            current,
            in_flight: InFlight::Idle,
            started: 0,
        }
    }

    pub(crate) fn idle(&self) -> bool {
        matches!(self.in_flight, InFlight::Idle)
    }

    pub(crate) fn target(&self) -> Option<&[NodeId]> {
        match &self.in_flight {
            InFlight::Migrating(target) => Some(target),
            _ => None,
        }
    }

    pub(crate) fn split(&self) -> Option<SplitPlan> {
        match self.in_flight {
            InFlight::Splitting(plan) => Some(plan),
            _ => None,
        }
    }

    pub(crate) fn merge(&self) -> Option<MergeRole> {
        match self.in_flight {
            InFlight::Merging(role) => Some(role),
            _ => None,
        }
    }

    /// Every node involved in the shard right now: `current ∪ target`.
    pub(crate) fn union(&self) -> Vec<NodeId> {
        self.sets().union()
    }

    fn sets(&self) -> ReplicaSets {
        ReplicaSets {
            current: self.current.clone(),
            target: self.target().map(<[NodeId]>::to_vec),
        }
    }

    /// Whether the shard takes appends for an entity at `hash`. A split or merge
    /// freezes the moving range here, as a fast path: the replicas' durable append
    /// bound is the barrier (entity-storage §7).
    pub(crate) fn accepts(&self, hash: u64) -> bool {
        let frozen_from = match self.in_flight {
            InFlight::Splitting(plan) => Some(plan.boundary),
            InFlight::Merging(MergeRole::Absorbed(_)) => Some(self.range.start),
            _ => None,
        };
        self.range.contains(hash) && frozen_from.is_none_or(|from| hash < from)
    }
}

fn majority(n: usize) -> usize {
    n / 2 + 1
}

/// Acks toward a joint quorum: a node's ack counts toward every set holding it.
struct JointCount<'a> {
    sets: &'a ReplicaSets,
    current: usize,
    target: usize,
}

impl<'a> JointCount<'a> {
    fn new(sets: &'a ReplicaSets) -> JointCount<'a> {
        JointCount {
            sets,
            current: 0,
            target: 0,
        }
    }

    fn ack(&mut self, node: NodeId) {
        if self.sets.current.contains(&node) {
            self.current += 1;
        }
        if let Some(target) = &self.sets.target
            && target.contains(&node)
        {
            self.target += 1;
        }
    }

    fn satisfied(&self) -> bool {
        self.current >= majority(self.sets.current.len())
            && self
                .sets
                .target
                .as_ref()
                .is_none_or(|target| self.target >= majority(target.len()))
    }
}

/// A stored snapshot: its seq, its stamp, and the state.
type Snapshot = (Seq, Stamp, Vec<u8>);

enum QuorumOutcome {
    Committed,
    Fenced,
    Stale,
    /// A replica's append bound refused the key (entity-storage §7).
    Sealed,
    Unavailable,
}

/// One shard's `Quorum` journal (entity-storage §5.1, §5). The leader is itself a
/// replica, so it writes its own [`NodeStore`] and asks the others over the
/// [`ReplicaTransport`].
pub(crate) struct QuorumEntityJournal<R: RaftConsensus> {
    /// The shard's leader-election group: who may write, and the term that
    /// fences every append (entity-storage §5). `shard_map` reconfigures it; this
    /// only reads it.
    consensus: R,
    group: GroupId,
    local: NodeStore,
    transport: Arc<dyn ReplicaTransport>,
    allocation: Arc<Mutex<Allocation>>,
    shard: u32,
    self_node: NodeId,
    timeouts: Timeouts,
    moves: Arc<Moves>,
    /// The last attempt stamped. In memory only: a process that restarts leads
    /// again only under a new term.
    attempts: AtomicU64,
    /// Whose recovery is running; see [`Recovering`].
    recovering: Mutex<HashMap<EntityId, Turn>>,
}

type Turn = Arc<futures::lock::Mutex<()>>;

/// One entity's turn to recover. An activation, a warm-up, a migration, and a
/// blob collection each recover it, and two at once could write back different
/// logs, the later stamp ending the log an activation already serves.
struct Recovering<'a> {
    turns: &'a Mutex<HashMap<EntityId, Turn>>,
    entity: &'a EntityId,
    turn: Option<futures::lock::OwnedMutexGuard<()>>,
}

impl Drop for Recovering<'_> {
    fn drop(&mut self) {
        self.turn = None;
        let mut turns = self.turns.lock().expect("recoveries poisoned");
        // The map's own handle is the last one: nobody waits.
        if turns
            .get(self.entity)
            .is_some_and(|t| Arc::strong_count(t) == 1)
        {
            turns.remove(self.entity);
        }
    }
}

impl<R: RaftConsensus> QuorumEntityJournal<R> {
    #[allow(clippy::too_many_arguments)] // one call site, `ShardApply::build`
    pub(crate) fn new(
        consensus: R,
        self_node: NodeId,
        group: GroupId,
        shard: u32,
        allocation: Arc<Mutex<Allocation>>,
        local: NodeStore,
        transport: Arc<dyn ReplicaTransport>,
        timeouts: Timeouts,
        moves: Arc<Moves>,
    ) -> Arc<QuorumEntityJournal<R>> {
        Arc::new(QuorumEntityJournal {
            consensus,
            group,
            local,
            transport,
            allocation,
            shard,
            self_node,
            timeouts,
            moves,
            attempts: AtomicU64::new(0),
            recovering: Mutex::default(),
        })
    }

    /// A stamp above every one this journal has given under `term`.
    fn stamp(&self, term: Term) -> Stamp {
        Stamp::new(term, self.attempts.fetch_add(1, Ordering::Relaxed) + 1)
    }

    async fn recovering<'a>(&'a self, entity: &'a EntityId) -> Recovering<'a> {
        let turn = {
            let mut turns = self.recovering.lock().expect("recoveries poisoned");
            Arc::clone(turns.entry(entity.clone()).or_default())
        };
        Recovering {
            turns: &self.recovering,
            entity,
            turn: Some(turn.lock_owned().await),
        }
    }

    /// One snapshot per operation, so its ack counting stays coherent if the
    /// allocation commits meanwhile.
    fn sets(&self) -> ReplicaSets {
        self.allocation
            .lock()
            .expect("shard allocation poisoned")
            .sets()
    }

    /// The redirect names the believed leader, else this node while an election
    /// settles.
    fn not_leader(&self) -> AppendOutcome {
        AppendOutcome::NotLeader(
            self.consensus
                .group_leader(self.group)
                .unwrap_or(self.self_node),
        )
    }

    /// `None` too until the map's replay reaches what this node's store holds:
    /// before that the shard's range is an old one. And `None` for good once the
    /// map met an entry it cannot read ([`Moves::serves`]).
    pub(crate) fn leadership_term(&self) -> Option<Term> {
        if !self.moves.serves() {
            return None;
        }
        self.consensus.leading_term(self.group).map(Term::new)
    }

    /// What every message about `entity` carries ([`Moves::admits`]), and the
    /// replicas to send it to.
    fn view(&self, entity: &EntityId) -> (u64, ReplicaSets) {
        self.view_at(entity_hash(entity))
    }

    /// [`view`](Self::view), for the key at `hash`. The move is read first, so
    /// the sets are never older than the move named: replicas that agree on the
    /// move would then make up a quorum of a set it replaced.
    fn view_at(&self, hash: u64) -> (u64, ReplicaSets) {
        let moved = self.moves.moved(hash);
        (moved, self.sets())
    }

    /// This node's own answer to a message naming `moved`, or `refusal` if the
    /// key has moved by the time the answer is ready. The leader counts itself
    /// as one more replica, so it is held to what [`Moves::admits`] asks of the
    /// others, at the end as well: whoever drives the move then finds here
    /// whatever this answer was counted for.
    fn own<T: Send + 'static>(
        &self,
        hash: u64,
        moved: u64,
        refusal: T,
        answer: impl Future<Output = T> + Send + 'static,
    ) -> impl Future<Output = T> + Send + 'static {
        let moves = Arc::clone(&self.moves);
        async move {
            let answer = answer.await;
            if moves.admits(hash, moved) {
                answer
            } else {
                refusal
            }
        }
    }

    fn peers_of(&self, sets: &ReplicaSets) -> Vec<NodeId> {
        sets.union()
            .into_iter()
            .filter(|&n| n != self.self_node)
            .collect()
    }

    /// Append `events` after `after` on a quorum, under the shard term (spec
    /// entity-storage §5.1). A record's identity is its slot, so an append that times out
    /// and lands later is applied once, with no dedup token.
    pub(crate) async fn append(
        &self,
        entity: &EntityId,
        after: Seq,
        events: Vec<Vec<u8>>,
    ) -> AppendOutcome {
        let Some(term) = self.leadership_term() else {
            return self.not_leader();
        };
        // A key this shard no longer owns, or one frozen mid-split, is refused before
        // any store attempt, so the command provably never ran (entity-storage §7).
        let hash = entity_hash(entity);
        let moved = self.moves.moved(hash);
        // After the move, as in [`view_at`](Self::view_at).
        let sets = {
            let allocation = self.allocation.lock().expect("shard allocation poisoned");
            if !allocation.accepts(hash) {
                return self.not_leader();
            }
            allocation.sets()
        };
        let stamp = self.stamp(term);
        let events_len = events.len();
        // The peers clone the batch and the local write moves it: R-1 copies, not R.
        let mut replicas = self.fan(self.peers_of(&sets), |node| {
            self.transport.append_records(
                node,
                AppendRecords {
                    shard: self.shard,
                    entity: entity.clone(),
                    moved,
                    after,
                    stamp,
                    records: events.clone(),
                    kind: WriteKind::Append,
                },
                self.timeouts.quorum_timeout,
            )
        });
        let write =
            self.local
                .append_records(self.shard, entity, after, stamp, events, WriteKind::Append);
        let (local, local_write) = local_store_ack(
            self.self_node,
            self.own(hash, moved, StoreAck::Failed, write),
        );
        replicas.push(local);
        let (outcome, pending) = self.collect_store_quorum(&sets, replicas).await;
        // This node's write lands before anything acts on the outcome, the rollback
        // below included.
        let _counted = local_write.await;
        if matches!(outcome, QuorumOutcome::Committed) {
            self.drain(pending);
        } else {
            // Roll back the local copy, so a recovery short of a quorum never folds an
            // uncommitted record. Only this batch: any other record above `after`
            // survives (entity-storage §5.1, **E14**). Awaited, so a retry cannot race it.
            self.local.truncate(self.shard, entity, after, stamp).await;
        }
        match outcome {
            QuorumOutcome::Committed => {
                AppendOutcome::Committed(Seq::new(after.value() + events_len as u64))
            }
            QuorumOutcome::Fenced => self.not_leader(),
            QuorumOutcome::Stale => AppendOutcome::Unavailable("stale head; reactivating".into()),
            // Ambiguous, not `NotLeader`: an unsealed replica may hold the record and
            // the transfer can adopt it, so a retry could apply it twice.
            QuorumOutcome::Sealed => {
                AppendOutcome::Unavailable("shard sealed for a split/merge".into())
            }
            QuorumOutcome::Unavailable => {
                AppendOutcome::Unavailable("append did not reach a write quorum".into())
            }
        }
    }

    /// Recover an entity's head by read-repair (entity-storage §5.2, **E14**):
    /// fence-read a quorum, merge the replies ([`merge`]), and write the merged
    /// tail back under this term, leaving it in the local store for `load`.
    /// Short of a confirmed quorum it answers this node's own replica, without
    /// write-back, unless `require_quorum`, which every path that moves data sets.
    async fn recover(
        &self,
        entity: &EntityId,
        require_quorum: bool,
    ) -> Result<RecoveredHead, EntityJournalError> {
        let _turn = self.recovering(entity).await;
        let Some(term) = self.leadership_term() else {
            return Err(EntityJournalError("shard electing".into()));
        };
        // Taken before the read, so below any append that starts after it.
        let stamp = self.stamp(term);
        let (moved, sets) = self.view(entity);
        let (replies, confirmed) = self.fence_read(entity, term, moved, &sets).await?;
        if require_quorum && !confirmed {
            return Err(EntityJournalError(
                "recovery did not reach a read quorum".into(),
            ));
        }
        if !confirmed {
            // This node's own replica alone, since that is what `load` reads. It
            // can be stale, and can end in a record a crash left between a
            // failed append and its rollback, so the host has the head confirmed
            // before it reads, commits, or snapshots on it (entity §7).
            let local = merge(replies.iter().take(1).map(|(_, reply)| reply));
            return Ok(local.recovered(false, false));
        }
        let unanimous = replies.len() == self.peers_of(&sets).len() + 1 && one_snapshot(&replies);
        let merged = merge(replies.iter().map(|(_, reply)| reply));
        let recovered = merged.recovered(true, unanimous);
        // Whether the log is on a write quorum, this node included, under our
        // term. One an earlier recovery adopted and failed to write back is not:
        // an append above it would commit over a gap.
        let mut holders = JointCount::new(&sets);
        for (node, reply) in &replies {
            if merged.held_by(reply) {
                holders.ack(*node);
            }
        }
        let written = holders.satisfied()
            && merged.held_by(&replies[0].1)
            && merged.tail.iter().all(|(held, _)| held.term == term);
        // Skipped on a stable re-activation, but never during a migration: the
        // write-back is how a target replica receives the records (entity-storage §6).
        let skip =
            !merged.dead_past && (merged.tail.is_empty() || written && sets.target.is_none());
        // The whole tail goes back under one stamp, no higher than the last
        // batch this term wrote: a record that commits past it while this
        // recovery runs, as during a migration, must keep the higher one.
        let write_back = match (merged.tail.last(), &merged.snapshot) {
            (Some((last, _)), _) if last.term == term => *last,
            (Some(_), _) => stamp,
            (None, Some((_, saved, _))) if saved.term == term => *saved,
            (None, _) => Stamp::new(term, 0),
        };
        let Merged {
            base,
            tail,
            snapshot,
            ..
        } = merged;
        // Cached locally before the tail lands above it, under its own stamp. Its
        // ack is not read: the records stay the authority, so a refusal costs a
        // longer replay, no more.
        if let Some((at, saved, state)) = snapshot {
            let _cached = self
                .local
                .save_snapshot(self.shard, entity, at, saved, state, WriteKind::Repair)
                .await;
        }
        if skip {
            return Ok(recovered);
        }
        let records: Vec<Vec<u8>> = tail.into_iter().map(|(_, bytes)| bytes).collect();
        let write = self.local.append_records(
            self.shard,
            entity,
            base,
            write_back,
            records.clone(),
            WriteKind::Repair,
        );
        let hash = entity_hash(entity);
        let local = self.own(hash, moved, StoreAck::Failed, write).await;
        let mut replicas = self.fan(self.peers_of(&sets), |node| {
            self.transport.append_records(
                node,
                AppendRecords {
                    shard: self.shard,
                    entity: entity.clone(),
                    moved,
                    after: base,
                    stamp: write_back,
                    records: records.clone(),
                    kind: WriteKind::Repair,
                },
                self.timeouts.recovery_timeout,
            )
        });
        replicas.push(Box::pin(std::future::ready((self.self_node, Ok(local)))));
        match self.collect_store_quorum(&sets, replicas).await {
            (QuorumOutcome::Committed, pending) => {
                self.drain(pending);
                Ok(recovered)
            }
            (QuorumOutcome::Fenced, _) => Err(EntityJournalError("fenced by a higher term".into())),
            _ => Err(EntityJournalError(
                "recovery write-back did not reach a quorum".into(),
            )),
        }
    }

    /// Fence-read this node's store and every peer, awaiting them all, and say
    /// whether the replies make a joint read quorum. The first reply is this node's.
    async fn fence_read(
        &self,
        entity: &EntityId,
        term: Term,
        moved: u64,
        sets: &ReplicaSets,
    ) -> Result<(Vec<(NodeId, ReadReply)>, bool), EntityJournalError> {
        let local_reply = match self.local.prepare(self.shard, entity, term).await {
            ReadOutcome::Prepared(reply) => reply,
            // Our own fence above our term means it outran the shard's group, so no
            // leader of it can read again: unlike a peer's, worth both numbers.
            ReadOutcome::Fenced(fence) => {
                return Err(EntityJournalError(format!(
                    "local store fenced shard {} at {fence:?}, above our {term:?}",
                    self.shard
                )));
            }
            // A leader on a dead disk must not serve: the shard elects around it.
            ReadOutcome::Failed => {
                return Err(EntityJournalError(format!(
                    "local store for shard {} is unusable",
                    self.shard
                )));
            }
        };
        // As [`own`](Self::own) does, but a leader reads its own replica or none.
        if !self.moves.admits(entity_hash(entity), moved) {
            return Err(EntityJournalError("the shard began to move".into()));
        }
        let peers = self.peers_of(sets);
        let reads = peers.iter().map(|&node| {
            self.transport.prepare(
                node,
                Prepare {
                    shard: self.shard,
                    entity: entity.clone(),
                    moved,
                    term,
                },
                self.timeouts.recovery_timeout,
            )
        });
        let mut count = JointCount::new(sets);
        count.ack(self.self_node);
        let mut replies = vec![(self.self_node, local_reply)];
        for (node, result) in peers.iter().copied().zip(join_all(reads).await) {
            match result {
                Ok(ReadOutcome::Prepared(reply)) => {
                    count.ack(node);
                    replies.push((node, reply));
                }
                Ok(ReadOutcome::Fenced(_)) => {
                    return Err(EntityJournalError("fenced by a higher term".into()));
                }
                // A failed store promised nothing, so it counts as unreachable.
                Ok(ReadOutcome::Failed) | Err(_) => {}
            }
        }
        Ok((replies, count.satisfied()))
    }

    /// The refusal of a local read: a failed store's records are out of reach,
    /// not absent.
    fn local_unusable(&self, _: StoreError) -> EntityJournalError {
        EntityJournalError(format!("local store for shard {} is unusable", self.shard))
    }

    /// A verified blob, or a verified range of it: from the local copy, else
    /// from the first peer whose answer hashes to `id` (entity-storage §9). A
    /// peer sends only the chunks covering a range and their proof. A whole
    /// blob fetched from a peer is kept locally for the next read; a range is
    /// not a copy, so a range read heals nothing. `Unavailable` when copies
    /// exist but none verifies.
    pub(crate) async fn get_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        range: Option<Range<u64>>,
    ) -> Result<Option<Vec<u8>>, EntityJournalError> {
        Ok(self.find_blob(entity, id, range).await?.0)
    }

    /// [`get_blob`](Self::get_blob), and whether every replica asked has answered:
    /// without that, a blob not found can still be on one that did not.
    async fn find_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        range: Option<Range<u64>>,
    ) -> Result<(Option<Vec<u8>>, bool), EntityJournalError> {
        let mut all_answered = true;
        let mut corrupt = false;
        if let Some(bytes) = self.local.get_blob(self.shard, entity, id) {
            if id.verifies(&bytes) {
                return Ok((Some(take_range(bytes, range.as_ref())), all_answered));
            }
            // Evicted so a whole read's backfill can replace it: a put of an id
            // already on disk writes nothing.
            corrupt = true;
            self.local.delete_blob(self.shard, entity, id).await;
        }
        for node in self.peers_of(&self.sets()) {
            let fetch = GetBlob {
                shard: self.shard,
                entity: entity.clone(),
                id,
                range: range.clone(),
            };
            let answer = self
                .transport
                .get_blob(node, fetch, self.timeouts.quorum_timeout)
                .await;
            all_answered &= answer.is_ok();
            let Ok(Some(slice)) = answer else {
                continue;
            };
            let Some(at) = slice.verify(id, range.as_ref()) else {
                corrupt = true;
                continue;
            };
            if slice.is_whole() {
                // Unread: a copy this replica failed to keep costs a fetch, no more.
                let _backfilled = self
                    .local
                    .put_blob(self.shard, entity, id, slice.bytes.clone())
                    .await;
            }
            let mut bytes = slice.bytes;
            bytes.truncate(at.end);
            bytes.drain(..at.start);
            return Ok((Some(bytes), all_answered));
        }
        if corrupt {
            Err(EntityJournalError(format!(
                "blob {id} failed verification on every reachable replica"
            )))
        } else {
            Ok((None, all_answered))
        }
    }

    async fn collect_on_peers(&self, entity: &EntityId, term: Term, retain: Option<Vec<BlobId>>) {
        let (moved, sets) = self.view(entity);
        let collections = self.peers_of(&sets).into_iter().map(|node| {
            self.transport.collect_blobs(
                node,
                CollectBlobs {
                    shard: self.shard,
                    entity: entity.clone(),
                    moved,
                    term,
                    retain: retain.clone(),
                },
                self.timeouts.quorum_timeout,
            )
        });
        let _ = join_all(collections).await;
    }

    /// Store a snapshot of the entity's head on a quorum under the shard term
    /// (entity-storage §8).
    pub(crate) async fn save_snapshot(
        &self,
        entity: &EntityId,
        at: Seq,
        state: Vec<u8>,
    ) -> AppendOutcome {
        let Some(term) = self.leadership_term() else {
            return self.not_leader();
        };
        let snapshot = (at, self.stamp(term), state);
        self.store_snapshot(entity, snapshot, WriteKind::Append)
            .await
    }

    async fn store_snapshot(
        &self,
        entity: &EntityId,
        (at, stamp, state): Snapshot,
        kind: WriteKind,
    ) -> AppendOutcome {
        let (moved, sets) = self.view(entity);
        let mut replicas = self.fan(self.peers_of(&sets), |node| {
            self.transport.save_snapshot(
                node,
                SaveSnapshot {
                    shard: self.shard,
                    entity: entity.clone(),
                    moved,
                    at,
                    stamp,
                    state: state.clone(),
                    kind,
                },
                self.timeouts.quorum_timeout,
            )
        });
        let write = self
            .local
            .save_snapshot(self.shard, entity, at, stamp, state, kind);
        let (local, local_write) = local_store_ack(
            self.self_node,
            self.own(entity_hash(entity), moved, StoreAck::Failed, write),
        );
        replicas.push(local);
        let (outcome, pending) = self.collect_store_quorum(&sets, replicas).await;
        let _counted = local_write.await;
        match outcome {
            QuorumOutcome::Committed => {
                self.drain(pending);
                AppendOutcome::Committed(at)
            }
            QuorumOutcome::Fenced => self.not_leader(),
            QuorumOutcome::Stale | QuorumOutcome::Sealed | QuorumOutcome::Unavailable => {
                AppendOutcome::Unavailable("snapshot did not reach a quorum".into())
            }
        }
    }

    /// The entities a move of the keys from `from` up must take: the union of the
    /// replicas' lists, once a joint quorum has given one, where every committed
    /// entity lives (entity-storage §6). One outside the shard's range is left
    /// from a move that a replica missed, and is another shard's now.
    ///
    /// Each replica that gave a list knows of the move and follows this term, so
    /// from here on no leader that knows of neither can reach a quorum, even in
    /// a shard whose list is empty.
    pub(crate) async fn moving_entities(
        &self,
        from: u64,
    ) -> Result<Vec<EntityId>, EntityJournalError> {
        let Some(term) = self.leadership_term() else {
            return Err(EntityJournalError("shard electing".into()));
        };
        let (moved, sets) = self.view_at(from);
        let range = self
            .allocation
            .lock()
            .expect("shard allocation poisoned")
            .range;
        let mut lists = self.fan(self.peers_of(&sets), |node| {
            let list = ListEntities {
                shard: self.shard,
                from,
                moved,
                term,
            };
            self.transport
                .entities(node, list, self.timeouts.quorum_timeout)
        });
        let (store, shard) = (self.local.clone(), self.shard);
        let list = async move { list_entities(&store, shard, term).await };
        let own = self.own(from, moved, None, list).await;
        lists.push(Box::pin(std::future::ready((self.self_node, Ok(own)))));
        let ids = heard_lists(&sets, join_all(lists).await);
        let ids = ids.ok_or_else(|| {
            EntityJournalError("entity enumeration did not reach a read quorum".into())
        })?;
        Ok(ids
            .into_iter()
            .filter(|entity| range.contains(entity_hash(entity)))
            .collect())
    }

    /// Catch one entity up on the migration target (entity-storage §6): recover it under
    /// the joint quorum, whose write-back lands its records there, store its
    /// snapshot again on the joint quorum, then copy its blob area.
    pub(crate) async fn migrate_entity(&self, entity: &EntityId) -> Result<(), EntityJournalError> {
        self.recover(entity, true).await?;
        let stored = self.local.read(self.shard, entity);
        // Under the stamp it was saved with: records past it may have committed
        // since, and a snapshot's stamp is below theirs.
        if let Some(snapshot) = stored
            .map_err(|failed| self.local_unusable(failed))?
            .snapshot
            && let AppendOutcome::NotLeader(_) | AppendOutcome::Unavailable(_) = self
                .store_snapshot(entity, snapshot, WriteKind::Repair)
                .await
        {
            return Err(EntityJournalError(
                "snapshot did not reach the joint quorum".into(),
            ));
        }
        let sets = self.sets();
        let Some(target) = sets.target.clone() else {
            return Ok(());
        };
        let current_peers = sets
            .current
            .iter()
            .copied()
            .filter(|&n| n != self.self_node)
            .collect();
        self.copy_blob_area(entity, self.shard, &target, current_peers, Copies::All)
            .await
    }

    /// Durably bound appends at `from` on a majority of the shard's replicas, at
    /// any term (entity-storage §7, **E15**): after this no append to the moving range
    /// can assemble a write quorum.
    pub(crate) async fn seal_shard(&self, from: u64) -> Result<(), EntityJournalError> {
        let (moved, sets) = self.view_at(from);
        // Durable before this node counts itself: a forgotten seal would let a stale
        // leader assemble a quorum for the moved range.
        let sealed = seal(&self.local, self.shard, from).await == SealAck::Sealed;
        let pending = self
            .fan(self.peers_of(&sets), |node| {
                let seal = SealRange {
                    shard: self.shard,
                    from,
                    moved,
                };
                self.transport
                    .seal_range(node, seal, self.timeouts.quorum_timeout)
            })
            .into_iter()
            .collect();
        // An answer is not an acknowledgment: a failed store answers too.
        let (satisfied, pending) = self
            .accumulate_quorum(&sets, sealed, pending, |_, result| {
                matches!(result, Ok(SealAck::Sealed))
            })
            .await;
        if satisfied {
            self.drain(pending);
            Ok(())
        } else {
            Err(EntityJournalError("seal did not reach a quorum".into()))
        }
    }

    /// Copy one moved entity's committed prefix to shard `dest` on `dest_replicas`
    /// (entity-storage §7): recovered under a confirmed quorum, then written as unfenced
    /// transfers on a majority, the snapshot first so the destination's base
    /// aligns, and the blobs ([`Copies::Majority`]).
    pub(crate) async fn transfer_entity(
        &self,
        entity: &EntityId,
        dest: u32,
        dest_replicas: &[NodeId],
    ) -> Result<(), EntityJournalError> {
        self.recover(entity, true).await?;
        let reply = self.local.read(self.shard, entity);
        let reply = reply.map_err(|failed| self.local_unusable(failed))?;
        let head = reply.head();
        let base = reply.snapshot.as_ref().map_or(Seq::ZERO, |(s, _, _)| *s);
        // Up to the recovered head, never the uncommitted tail beyond it.
        let records: Vec<Vec<u8>> = reply
            .slots
            .iter()
            .filter(|(seq, _, _)| seq.value() > base.value() && seq.value() <= head.value())
            .map(|(_, _, bytes)| bytes.clone())
            .collect();
        let (moved, _) = self.view(entity);
        let is_dest = dest_replicas.contains(&self.self_node);
        if let Some((at, _, state)) = reply.snapshot {
            let local_stored = is_dest
                && matches!(
                    self.local
                        .save_snapshot(
                            dest,
                            entity,
                            at,
                            Stamp::ZERO,
                            state.clone(),
                            WriteKind::Transfer
                        )
                        .await,
                    StoreAck::Stored(_)
                );
            let peers = self.fan(dest_replicas.iter().copied(), |node| {
                self.transport.save_snapshot(
                    node,
                    SaveSnapshot {
                        shard: dest,
                        entity: entity.clone(),
                        moved,
                        at,
                        stamp: Stamp::ZERO,
                        state: state.clone(),
                        kind: WriteKind::Transfer,
                    },
                    self.timeouts.quorum_timeout,
                )
            });
            if !self
                .transfer_to_majority(dest_replicas, local_stored, peers)
                .await
            {
                return Err(EntityJournalError(
                    "transfer snapshot did not reach a majority of the destination".into(),
                ));
            }
        }
        if !records.is_empty() {
            let local_stored = is_dest
                && matches!(
                    self.local
                        .append_records(
                            dest,
                            entity,
                            base,
                            Stamp::ZERO,
                            records.clone(),
                            WriteKind::Transfer
                        )
                        .await,
                    StoreAck::Stored(_)
                );
            let peers = self.fan(dest_replicas.iter().copied(), |node| {
                self.transport.append_records(
                    node,
                    AppendRecords {
                        shard: dest,
                        entity: entity.clone(),
                        moved,
                        after: base,
                        stamp: Stamp::ZERO,
                        records: records.clone(),
                        kind: WriteKind::Transfer,
                    },
                    self.timeouts.quorum_timeout,
                )
            });
            if !self
                .transfer_to_majority(dest_replicas, local_stored, peers)
                .await
            {
                return Err(EntityJournalError(
                    "transfer records did not reach a majority of the destination".into(),
                ));
            }
        }
        let sets = self.sets();
        self.copy_blob_area(
            entity,
            dest,
            dest_replicas,
            self.peers_of(&sets),
            Copies::Majority,
        )
        .await
    }

    async fn transfer_to_majority(
        &self,
        dest: &[NodeId],
        local_stored: bool,
        peers: Vec<StoreAckFuture>,
    ) -> bool {
        let sets = ReplicaSets {
            current: dest.to_vec(),
            target: None,
        };
        let (satisfied, pending) = self
            .accumulate_quorum(
                &sets,
                local_stored,
                peers.into_iter().collect(),
                |_, reply| matches!(reply, Ok(StoreAck::Stored(_))),
            )
            .await;
        if satisfied {
            self.drain(pending);
        }
        satisfied
    }

    /// Send one call to each of `nodes` but this one, tagging each reply with its
    /// node.
    fn fan<T: Send + 'static>(
        &self,
        nodes: impl IntoIterator<Item = NodeId>,
        mk: impl Fn(NodeId) -> BoxFuture<'static, T>,
    ) -> Vec<BoxFuture<'static, (NodeId, T)>> {
        nodes
            .into_iter()
            .filter(|&n| n != self.self_node)
            .map(|node| {
                let ack = mk(node);
                Box::pin(async move { (node, ack.await) }) as BoxFuture<'static, (NodeId, T)>
            })
            .collect()
    }

    /// Copy every blob the source replicas list to each of `dest_nodes` lacking
    /// it, under shard `dest`, through the verifying [`get_blob`](Self::get_blob).
    /// A blob no replica holds any more was swept mid-copy and is skipped. Once
    /// this returns, every other blob is on as many of the targets as `copies`
    /// asks: a majority of the current replicas has said what it holds, which
    /// finds each blob a quorum ever acknowledged, and each put was acknowledged.
    async fn copy_blob_area(
        &self,
        entity: &EntityId,
        dest: u32,
        dest_nodes: &[NodeId],
        source_peers: Vec<NodeId>,
        copies: Copies,
    ) -> Result<(), EntityJournalError> {
        let (moved, sets) = self.view(entity);
        let mut lists = self.fan(source_peers, |node| {
            let list = ListBlobs {
                shard: self.shard,
                entity: entity.clone(),
                moved,
            };
            self.transport
                .blob_ids(node, list, self.timeouts.quorum_timeout)
        });
        let own = list_blobs(&self.local, self.shard, entity);
        lists.push(Box::pin(std::future::ready((self.self_node, Ok(own)))));
        // Only the current replicas are asked.
        let sets = ReplicaSets {
            current: sets.current,
            target: None,
        };
        let ids = heard_lists(&sets, join_all(lists).await);
        let ids = ids.ok_or_else(|| {
            EntityJournalError("blob enumeration did not reach a read quorum".into())
        })?;
        let needed = match copies {
            Copies::All => dest_nodes.len(),
            Copies::Majority => majority(dest_nodes.len()),
        };
        let mut missed = dest_nodes.len() - needed;
        for &node in dest_nodes {
            if let Err(why) = self.copy_blobs_to(node, entity, dest, moved, &ids).await {
                missed = missed.checked_sub(1).ok_or(why)?;
            }
        }
        Ok(())
    }

    /// Put each of `ids` that `node` lacks under shard `dest` there.
    async fn copy_blobs_to(
        &self,
        node: NodeId,
        entity: &EntityId,
        dest: u32,
        moved: u64,
        ids: &BTreeSet<BlobId>,
    ) -> Result<(), EntityJournalError> {
        let held = if node == self.self_node {
            list_blobs(&self.local, dest, entity)
        } else {
            let list = ListBlobs {
                shard: dest,
                entity: entity.clone(),
                moved,
            };
            self.transport
                .blob_ids(node, list, self.timeouts.quorum_timeout)
                .await
                .unwrap_or(None)
        };
        let held = held.ok_or_else(|| EntityJournalError("target replica unreachable".into()))?;
        for &id in ids.iter().filter(|id| !held.contains(id)) {
            let (found, all_answered) = self.find_blob(entity, id, None).await?;
            let Some(bytes) = found else {
                if all_answered {
                    continue;
                }
                return Err(EntityJournalError(format!("no replica sent blob {id}")));
            };
            let stored = if node == self.self_node {
                Ok(self.local.put_blob(dest, entity, id, bytes).await)
            } else {
                let put = PutBlob {
                    shard: dest,
                    entity: entity.clone(),
                    moved,
                    id,
                    bytes,
                };
                self.transport
                    .put_blob(node, put, self.timeouts.quorum_timeout)
                    .await
            };
            // An answer is not an acknowledgment: a failed store answers too.
            if !matches!(stored, Ok(BlobAck::Stored)) {
                return Err(EntityJournalError("blob copy to target failed".into()));
            }
        }
        Ok(())
    }

    /// Poll `pending` until a joint quorum has acked, returning at once so a
    /// commit waits on the quorum, not the slowest replica. The stragglers come
    /// back for [`drain`](Self::drain); short of a quorum there are none.
    async fn accumulate_quorum<Reply>(
        &self,
        sets: &ReplicaSets,
        local_acked: bool,
        mut pending: FuturesUnordered<BoxFuture<'static, (NodeId, Reply)>>,
        mut is_ack: impl FnMut(NodeId, &Reply) -> bool,
    ) -> (bool, FuturesUnordered<BoxFuture<'static, (NodeId, Reply)>>) {
        let mut count = JointCount::new(sets);
        if local_acked {
            count.ack(self.self_node);
        }
        if count.satisfied() {
            return (true, pending);
        }
        while let Some((node, reply)) = pending.next().await {
            if is_ack(node, &reply) {
                count.ack(node);
            }
            if count.satisfied() {
                return (true, pending);
            }
        }
        (false, pending)
    }

    /// Count store acks toward a quorum (entity-storage §5.1). A quorum that stored
    /// wins even beside a higher term: had a newer leader prepared a quorum, the
    /// intersection would have fenced this store (entity-storage §5).
    ///
    /// Short of a quorum, `Fenced` is reported only when every peer refused. A peer
    /// that stored, or did not answer, may hold a copy a new leader's recovery
    /// adopts, and `NotLeader` would invite the caller to issue the command twice.
    async fn collect_store_quorum(
        &self,
        sets: &ReplicaSets,
        replicas: Vec<StoreAckFuture>,
    ) -> (QuorumOutcome, FuturesUnordered<StoreAckFuture>) {
        let mut fenced = false;
        let mut stale = false;
        let mut sealed = false;
        let mut peer_may_hold = false;
        let this_node = self.self_node;
        let pending = replicas.into_iter().collect();
        let (satisfied, pending) = self
            .accumulate_quorum(sets, false, pending, |node, reply| match reply {
                Ok(StoreAck::Stored(_)) => {
                    peer_may_hold |= node != this_node;
                    true
                }
                Ok(StoreAck::Fenced(_)) => {
                    fenced = true;
                    false
                }
                Ok(StoreAck::Stale(_)) => {
                    stale = true;
                    false
                }
                Ok(StoreAck::Sealed) => {
                    sealed = true;
                    false
                }
                // A failed store decided nothing: it is simply absent.
                Ok(StoreAck::Failed) => false,
                // No answer is not a refusal: the message may still land.
                Err(_) => {
                    peer_may_hold |= node != this_node;
                    false
                }
            })
            .await;
        if satisfied {
            return (QuorumOutcome::Committed, pending);
        }
        let outcome = if fenced && !peer_may_hold {
            QuorumOutcome::Fenced
        } else if fenced {
            QuorumOutcome::Unavailable
        } else if sealed {
            QuorumOutcome::Sealed
        } else if stale {
            QuorumOutcome::Stale
        } else {
            QuorumOutcome::Unavailable
        };
        (outcome, pending)
    }

    /// Drive a committed quorum's leftover asks to completion off the hot path, so
    /// every issued ask still resolves.
    fn drain<F>(&self, mut pending: FuturesUnordered<F>)
    where
        F: Future + Send + 'static,
    {
        if pending.is_empty() {
            return;
        }
        self.transport.launch(Box::pin(
            async move { while pending.next().await.is_some() {} },
        ));
    }
}

/// One replica's answer to a request for a list.
type Listed<T> = Result<Option<Vec<T>>, CallError>;

/// The union of the lists, once a joint quorum has given one. A replica that did not answer, or could not vouch for its list, gave none.
fn heard_lists<T: Ord>(sets: &ReplicaSets, lists: Vec<(NodeId, Listed<T>)>) -> Option<BTreeSet<T>> {
    let mut heard = JointCount::new(sets);
    let mut union = BTreeSet::new();
    for (node, list) in lists {
        if let Ok(Some(list)) = list {
            heard.ack(node);
            union.extend(list);
        }
    }
    heard.satisfied().then_some(union)
}

/// Whether the replies hold one snapshot, by position and bytes, or none. The
/// stamp is not compared: a compaction saves a snapshot again at one head, and
/// the bytes, so the blobs they name, are the same.
fn one_snapshot(replies: &[(NodeId, ReadReply)]) -> bool {
    fn held(reply: &ReadReply) -> Option<(Seq, &[u8])> {
        reply
            .snapshot
            .as_ref()
            .map(|(s, _, state)| (*s, &state[..]))
    }
    replies
        .windows(2)
        .all(|pair| held(&pair[0].1) == held(&pair[1].1))
}

/// The log recovery reads out of its replies (entity-storage §5.2).
struct Merged {
    /// The best snapshot's position, which the tail starts above.
    base: Seq,
    snapshot: Option<Snapshot>,
    /// The records above `base`, gap-free, each with its batch's stamp.
    tail: Vec<(Stamp, Vec<u8>)>,
    /// Whether a reply holds a dead record past the tail.
    dead_past: bool,
}

impl Merged {
    fn recovered(&self, confirmed: bool, unanimous: bool) -> RecoveredHead {
        let mut digest = blake3::Hasher::new();
        digest.update(&self.base.value().to_le_bytes());
        for (_, bytes) in &self.tail {
            digest.update(&(bytes.len() as u64).to_le_bytes());
            digest.update(bytes);
        }
        RecoveredHead {
            head: Seq::new(self.base.value() + self.tail.len() as u64),
            confirmed,
            unanimous,
            digest: *digest.finalize().as_bytes(),
        }
    }

    /// Whether `reply` holds every record of the tail, from the same batches.
    fn held_by(&self, reply: &ReadReply) -> bool {
        let above = reply.slots.iter().filter(|(seq, _, _)| *seq > self.base);
        let mut held = (self.base.value() + 1..).zip(above);
        self.tail.iter().all(|(stamp, _)| {
            held.next()
                .is_some_and(|(slot, (seq, s, _))| seq.value() == slot && s == stamp)
        })
    }
}

/// Merge recovery reads: the best snapshot, and above it the highest stamp in
/// each slot, up to the first slot no reply fills or whose stamp is below the
/// one before it (entity-storage §5.2).
///
/// Neither end cuts a committed record. A gap never commits. And whoever wrote a
/// slot had recovered every record committed past it, and wrote them back under
/// a stamp at least as high, so a lower one past it is the rest of a batch that
/// failed. A replica stores a batch whole and no two share a stamp, so what is
/// kept never holds part of one.
fn merge<'a>(replies: impl Iterator<Item = &'a ReadReply>) -> Merged {
    let mut best: BTreeMap<Seq, (Stamp, &[u8])> = BTreeMap::new();
    let mut snapshot: Option<&Snapshot> = None;
    for reply in replies {
        for (seq, stamp, bytes) in &reply.slots {
            let slot = best.entry(*seq).or_insert((*stamp, bytes));
            if slot.0 < *stamp {
                *slot = (*stamp, bytes);
            }
        }
        if let Some(held) = &reply.snapshot
            && snapshot.is_none_or(|(seq, stamp, _)| (held.0, held.1) > (*seq, *stamp))
        {
            snapshot = Some(held);
        }
    }
    // A snapshot is taken only at a committed head, so starting above it never
    // drops a committed record (entity-storage §8), and its stamp counts as the
    // stamp of the record it covers last.
    let base = snapshot.map_or(Seq::ZERO, |(seq, _, _)| *seq);
    let mut last = snapshot.map_or(Stamp::ZERO, |(_, stamp, _)| *stamp);
    let mut tail = Vec::new();
    let mut past = best.range(Seq::new(base.value() + 1)..).peekable();
    while let Some((_, (stamp, bytes))) = past.next_if(|(seq, (stamp, _))| {
        seq.value() == base.value() + tail.len() as u64 + 1 && *stamp >= last
    }) {
        tail.push((*stamp, bytes.to_vec()));
        last = *stamp;
    }
    Merged {
        base,
        dead_past: past.any(|(_, (stamp, _))| *stamp < last),
        snapshot: snapshot.cloned(),
        tail,
    }
}

/// On `Arc` because a journal clones per activation. On this level `head` is the
/// rehydration barrier: it recovers the entity (entity-storage §5.2).
impl<R: RaftConsensus> EntityJournal for Arc<QuorumEntityJournal<R>> {
    async fn append(&self, entity: &EntityId, after: Seq, events: Vec<Vec<u8>>) -> AppendOutcome {
        (**self).append(entity, after, events).await
    }

    /// From the local store: recovery already backfilled it, so a replay costs no
    /// round trips.
    async fn load(
        &self,
        entity: &EntityId,
        from: Seq,
        limit: usize,
    ) -> Result<RecordPage, EntityJournalError> {
        let page = self.local.read_from(self.shard, entity, from, limit);
        page.map_err(|failed| self.local_unusable(failed))
    }

    async fn head(&self, entity: &EntityId) -> Result<RecoveredHead, EntityJournalError> {
        self.recover(entity, false).await
    }

    fn term(&self) -> Option<Term> {
        self.leadership_term()
    }

    fn leased(&self, term: Term) -> bool {
        self.consensus.leased_term(self.group) == Some(term.value())
    }

    /// The shard group's lease, else one quorum round (actor-cluster §3.5.1). A
    /// higher term than `term` is a loss too: this node lost the shard and won
    /// it back, and another leader may have appended in between.
    async fn confirm_term(&self, term: Term) -> Result<(), NodeId> {
        match self.consensus.confirm_leadership(self.group).await {
            Some(led) if led == term.value() => Ok(()),
            _ => Err(self
                .consensus
                .group_leader(self.group)
                .unwrap_or(self.self_node)),
        }
    }

    async fn save_snapshot(&self, entity: &EntityId, at: Seq, state: Vec<u8>) -> AppendOutcome {
        (**self).save_snapshot(entity, at, state).await
    }

    async fn load_snapshot(
        &self,
        entity: &EntityId,
    ) -> Result<Option<(Seq, Vec<u8>)>, EntityJournalError> {
        let snapshot = self.local.load_snapshot(self.shard, entity);
        snapshot.map_err(|failed| self.local_unusable(failed))
    }

    /// Stored on a quorum that includes this node's copy (entity-storage §9, **E18**),
    /// so a later get is local. Unconditional, with no `has` round first: blob
    /// areas are per entity, so the round would find nothing the facets missed.
    async fn put_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        bytes: Vec<u8>,
    ) -> Result<(), EntityJournalError> {
        let (moved, sets) = self.view(entity);
        let pending = self
            .fan(self.peers_of(&sets), |node| {
                self.transport.put_blob(
                    node,
                    PutBlob {
                        shard: self.shard,
                        entity: entity.clone(),
                        moved,
                        id,
                        bytes: bytes.clone(),
                    },
                    self.timeouts.quorum_timeout,
                )
            })
            .into_iter()
            .collect();
        let write = self.local.put_blob(self.shard, entity, id, bytes);
        let own = self.own(entity_hash(entity), moved, BlobAck::Failed, write);
        if own.await == BlobAck::Failed {
            self.drain(pending);
            return Err(EntityJournalError(
                "this node did not persist the blob, or its shard began to move".into(),
            ));
        }
        let (satisfied, pending) = self
            .accumulate_quorum(&sets, true, pending, |_, result| {
                matches!(result, Ok(BlobAck::Stored))
            })
            .await;
        if satisfied {
            self.drain(pending);
            Ok(())
        } else {
            Err(EntityJournalError(
                "blob did not reach a write quorum".into(),
            ))
        }
    }

    async fn get_blob(
        &self,
        entity: &EntityId,
        id: BlobId,
        range: Option<Range<u64>>,
    ) -> Result<Option<Vec<u8>>, EntityJournalError> {
        (**self).get_blob(entity, id, range).await
    }

    /// Whether any reachable replica holds the blob: presence, not durability.
    async fn has_blob(&self, entity: &EntityId, id: BlobId) -> Result<bool, EntityJournalError> {
        if self.local.has_blob(self.shard, entity, id) {
            return Ok(true);
        }
        for node in self.peers_of(&self.sets()) {
            let probe = HasBlob {
                shard: self.shard,
                entity: entity.clone(),
                id,
            };
            if let Ok(true) = self
                .transport
                .has_blob(node, probe, self.timeouts.quorum_timeout)
                .await
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// A recovery a quorum confirmed, so an activation rebuilt from an
    /// unconfirmed view (entity-storage §5.2) learns it is behind.
    async fn confirm_head(&self, entity: &EntityId) -> Option<(RecoveredHead, Term)> {
        let term = self.leadership_term()?;
        let head = self.recover(entity, true).await.ok()?;
        (self.leadership_term() == Some(term)).then_some((head, term))
    }

    async fn retain_blobs(&self, entity: &EntityId, term: Term, retain: Vec<BlobId>) {
        if !self.local.fence(self.shard, term).await {
            return;
        }
        self.local
            .retain_blobs(self.shard, entity, retain.iter().copied().collect())
            .await;
        self.collect_on_peers(entity, term, Some(retain)).await;
    }

    async fn delete_blobs(&self, entity: &EntityId, term: Term) {
        if !self.local.fence(self.shard, term).await {
            return;
        }
        self.local.delete_blobs(self.shard, entity).await;
        self.collect_on_peers(entity, term, None).await;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Mutex;

    use futures::FutureExt;

    use super::*;
    use crate::blob::BlobSlice;
    use crate::store::blocking::DeferredIo;
    use crate::testing::StaticEntityStore;

    /// A store that acknowledges every write, its writes on `io`.
    fn stored_store(io: Arc<dyn crate::store::blocking::BlockingIo>) -> NodeStore {
        NodeStore::new(
            "t",
            Arc::new(StaticEntityStore::new(StoreAck::Stored(Seq::new(1)))),
            io,
        )
    }

    fn one_record(store: &NodeStore) -> impl Future<Output = StoreAck> + Send + use<> {
        store.append_records(
            0,
            &EntityId::new("t", "k"),
            Seq::new(0),
            Stamp::new(Term::new(1), 1),
            vec![vec![7]],
            WriteKind::Append,
        )
    }

    #[test]
    fn the_local_write_reaches_the_pool_when_the_quorum_polls_it_and_not_before() {
        // The write is submitted on the first poll, so the peer asks are on the
        // wire before it.
        let io = Arc::new(DeferredIo::default());
        let store = stored_store(io.clone());
        let (ack, write) = local_store_ack(NodeId::new(1), one_record(&store));
        assert_eq!(
            io.submitted(),
            0,
            "building the local ack submitted the write: it would run before the peer \
             asks are on the wire",
        );

        // The first poll is the quorum's, and it is what submits.
        assert!(
            write.clone().now_or_never().is_none(),
            "the write completed without the pool having run it",
        );
        assert_eq!(io.submitted(), 1, "the first poll must reach the pool");

        io.run_queued();
        assert_eq!(
            ack.now_or_never(),
            Some((NodeId::new(1), Ok(StoreAck::Stored(Seq::new(1))))),
            "the quorum's copy must see the store's answer",
        );
    }

    #[test]
    fn the_callers_handle_observes_the_same_write_the_quorum_counted() {
        // `append` awaits this handle to keep an entity's writes ordered, which works
        // only if it tracks the very write the quorum counted.
        let io = Arc::new(DeferredIo::default());
        let store = stored_store(io.clone());
        let (ack, write) = local_store_ack(NodeId::new(2), one_record(&store));

        // Drive it the way the quorum does, then release the device.
        assert!(ack.now_or_never().is_none());
        assert_eq!(io.submitted(), 1);
        assert!(
            write.clone().now_or_never().is_none(),
            "the caller's handle must still be waiting on the same unfinished write",
        );
        io.run_queued();

        assert_eq!(
            io.submitted(),
            1,
            "the two handles started two writes: the caller would be awaiting one the \
             quorum never counted, and the entity would have two stores in flight",
        );
        assert_eq!(
            write.now_or_never(),
            Some(StoreAck::Stored(Seq::new(1))),
            "the caller's handle did not observe the completed write",
        );
    }

    // The migration barrier (entity-storage §6, E14).

    /// A consensus that always leads: placement is not what these tests exercise.
    #[derive(Clone)]
    pub(crate) struct AlwaysLeading(pub(crate) NodeId, pub(crate) u64);

    impl RaftConsensus for AlwaysLeading {
        fn cluster_voters(&self) -> Vec<NodeId> {
            Vec::new()
        }
        fn configured_voters(&self) -> Vec<NodeId> {
            Vec::new()
        }
        fn reconfigure_group(&self, _: GroupId, _: Vec<NodeId>) {}
        fn open_group(
            &self,
            _: GroupId,
            _: Vec<NodeId>,
        ) -> async_channel::Receiver<actor_cluster::Committed> {
            async_channel::bounded(1).1
        }
        fn remove_group(&self, _: GroupId) {}
        async fn propose_to(&self, _: GroupId, _: Vec<u8>) {}
        async fn transfer_leadership(&self, _: GroupId, _: NodeId) -> bool {
            false
        }
        fn group_is_leader(&self, _: GroupId) -> bool {
            true
        }
        fn leading_term(&self, _: GroupId) -> Option<u64> {
            Some(self.1)
        }
        fn group_leader(&self, _: GroupId) -> Option<NodeId> {
            Some(self.0)
        }
        fn leased_term(&self, _: GroupId) -> Option<u64> {
            Some(self.1)
        }
        async fn confirm_leadership(&self, _: GroupId) -> Option<u64> {
            Some(self.1)
        }
    }

    /// Empty peers that answer everything at once, except the recovery read on
    /// `unreadable`, which times out while their blob listing still answers.
    struct PeersWithSlowReads {
        unreadable: Vec<NodeId>,
        /// Each listed peer's answer to a record store; an unlisted peer stores.
        record_replies: Vec<(NodeId, Result<StoreAck, actor::CallError>)>,
        /// Each listed peer's own store, which answers its blob gets; an
        /// unlisted peer holds no blob.
        blob_stores: Vec<(NodeId, NodeStore)>,
        /// Each blob get answered, and the bytes its reply took on the wire.
        blob_replies: Mutex<Vec<(NodeId, usize)>>,
    }

    impl ReplicaTransport for PeersWithSlowReads {
        fn append_records(
            &self,
            node: NodeId,
            msg: AppendRecords,
            _: Duration,
        ) -> actor::BoxFuture<'static, Result<StoreAck, actor::CallError>> {
            let head = Seq::new(msg.after.value() + msg.records.len() as u64);
            let reply = self
                .record_replies
                .iter()
                .find(|(peer, _)| *peer == node)
                .map_or(Ok(StoreAck::Stored(head)), |(_, reply)| reply.clone());
            Box::pin(async move { reply })
        }
        fn prepare(
            &self,
            node: NodeId,
            _: Prepare,
            _: Duration,
        ) -> actor::BoxFuture<'static, Result<ReadOutcome, actor::CallError>> {
            let answers = !self.unreadable.contains(&node);
            Box::pin(async move {
                if answers {
                    Ok(ReadOutcome::Prepared(crate::store::ReadReply::default()))
                } else {
                    Err(actor::CallError::Timeout)
                }
            })
        }
        fn save_snapshot(
            &self,
            _: NodeId,
            msg: SaveSnapshot,
            _: Duration,
        ) -> actor::BoxFuture<'static, Result<StoreAck, actor::CallError>> {
            Box::pin(async move { Ok(StoreAck::Stored(msg.at)) })
        }
        fn seal_range(
            &self,
            _: NodeId,
            _: SealRange,
            _: Duration,
        ) -> actor::BoxFuture<'static, Result<SealAck, actor::CallError>> {
            Box::pin(async { Ok(SealAck::Sealed) })
        }
        fn put_blob(
            &self,
            _: NodeId,
            _: PutBlob,
            _: Duration,
        ) -> actor::BoxFuture<'static, Result<BlobAck, actor::CallError>> {
            Box::pin(async { Ok(BlobAck::Stored) })
        }
        fn get_blob(
            &self,
            node: NodeId,
            msg: GetBlob,
            _: Duration,
        ) -> actor::BoxFuture<'static, Result<Option<BlobSlice>, actor::CallError>> {
            let reply = self
                .blob_stores
                .iter()
                .find(|(peer, _)| *peer == node)
                .and_then(|(_, store)| msg.serve(store));
            let wire = actor_serialization::Codec::Postcard.encode(&reply).unwrap();
            self.blob_replies.lock().unwrap().push((node, wire.len()));
            Box::pin(async move { Ok(reply) })
        }
        fn has_blob(
            &self,
            _: NodeId,
            _: HasBlob,
            _: Duration,
        ) -> actor::BoxFuture<'static, Result<bool, actor::CallError>> {
            Box::pin(async { Ok(false) })
        }
        fn collect_blobs(
            &self,
            _: NodeId,
            _: CollectBlobs,
            _: Duration,
        ) -> actor::BoxFuture<'static, Result<(), actor::CallError>> {
            Box::pin(async { Ok(()) })
        }
        fn entities(
            &self,
            _: NodeId,
            _: ListEntities,
            _: Duration,
        ) -> actor::BoxFuture<'static, Result<Option<Vec<EntityId>>, actor::CallError>> {
            Box::pin(async { Ok(Some(Vec::new())) })
        }
        fn blob_ids(
            &self,
            _: NodeId,
            _: ListBlobs,
            _: Duration,
        ) -> actor::BoxFuture<'static, Result<Option<Vec<BlobId>>, actor::CallError>> {
            Box::pin(async { Ok(Some(Vec::new())) })
        }
        fn launch(&self, _: actor::BoxFuture<'static, ()>) {}
    }

    /// A migrating shard led by `a`: `current` {a, b, c}, `target` {a, d, e}.
    fn migrating_replicator(unreadable: Vec<NodeId>) -> Arc<QuorumEntityJournal<AlwaysLeading>> {
        let [a, b, c, d, e] = [1, 2, 3, 4, 5].map(NodeId::new);
        let allocation = Arc::new(Mutex::new(Allocation {
            range: crate::shard::KeyRange {
                start: 0,
                end: u64::MAX,
            },
            current: vec![a, b, c],
            in_flight: InFlight::Migrating(vec![a, d, e]),
            started: 0,
        }));
        QuorumEntityJournal::new(
            AlwaysLeading(a, 3),
            a,
            GroupId::application(7),
            0,
            allocation,
            stored_store(Arc::new(crate::store::blocking::InlineIo)),
            Arc::new(PeersWithSlowReads {
                unreadable,
                record_replies: Vec::new(),
                blob_stores: Vec::new(),
                blob_replies: Mutex::default(),
            }),
            Timeouts {
                quorum_timeout: Duration::from_secs(1),
                recovery_timeout: Duration::from_secs(1),
            },
            Arc::default(),
        )
    }

    #[test]
    fn a_migration_pass_short_of_the_joint_read_quorum_fails_instead_of_completing() {
        // entity-storage §6, E14: with the target majority (d, e) not answering the read,
        // the joint read quorum is unconfirmed, so the pass must fail and not
        // complete with the records on no target replica.
        let [d, e] = [4, 5].map(NodeId::new);
        let replicator = migrating_replicator(vec![d, e]);
        let outcome = replicator
            .migrate_entity(&EntityId::new("t", "k"))
            .now_or_never()
            .expect("every peer answers immediately");
        assert!(
            matches!(outcome, Err(EntityJournalError(_))),
            "a pass whose joint read quorum was not confirmed completed: {outcome:?}",
        );

        // The same pass completes once the targets answer the read, so the failure
        // above is the quorum's and not the fixture's.
        let replicator = migrating_replicator(Vec::new());
        let outcome = replicator
            .migrate_entity(&EntityId::new("t", "k"))
            .now_or_never()
            .expect("every peer answers immediately");
        assert!(
            outcome.is_ok(),
            "a pass with the joint read quorum confirmed failed: {outcome:?}",
        );
    }

    // What a refused append reports (entity-storage §5).

    /// A shard {a, b, c} led by `a`, whose own store fences every write (a newer
    /// leader reached it), and whose peers answer a record store as listed.
    fn deposed_replicator(
        record_replies: Vec<(NodeId, Result<StoreAck, actor::CallError>)>,
    ) -> Arc<QuorumEntityJournal<AlwaysLeading>> {
        let [a, b, c] = [1, 2, 3].map(NodeId::new);
        let allocation = Arc::new(Mutex::new(Allocation {
            range: crate::shard::KeyRange {
                start: 0,
                end: u64::MAX,
            },
            current: vec![a, b, c],
            in_flight: InFlight::Idle,
            started: 0,
        }));
        QuorumEntityJournal::new(
            AlwaysLeading(a, 3),
            a,
            GroupId::application(7),
            0,
            allocation,
            NodeStore::new(
                "t",
                Arc::new(StaticEntityStore::fenced()),
                Arc::new(crate::store::blocking::InlineIo),
            ),
            Arc::new(PeersWithSlowReads {
                unreadable: Vec::new(),
                record_replies,
                blob_stores: Vec::new(),
                blob_replies: Mutex::default(),
            }),
            Timeouts {
                quorum_timeout: Duration::from_secs(1),
                recovery_timeout: Duration::from_secs(1),
            },
            Arc::default(),
        )
    }

    fn append_one(replicator: &QuorumEntityJournal<AlwaysLeading>) -> AppendOutcome {
        replicator
            .append(&EntityId::new("t", "k"), Seq::ZERO, vec![vec![7]])
            .now_or_never()
            .expect("every replica answers immediately")
    }

    #[test]
    fn a_fenced_append_no_peer_holds_is_not_leader() {
        // Every replica refused, so nothing can be adopted and the command never ran.
        let fenced = Ok(StoreAck::Fenced(Term::new(9)));
        let replicator = deposed_replicator(vec![
            (NodeId::new(2), fenced.clone()),
            (NodeId::new(3), fenced),
        ]);
        let outcome = append_one(&replicator);
        assert!(
            matches!(outcome, AppendOutcome::NotLeader(_)),
            "an append every replica refused must be NotLeader: {outcome:?}",
        );
    }

    #[test]
    fn a_fenced_append_a_peer_may_hold_is_ambiguous() {
        // A peer that stored or did not answer may hold a copy a recovery adopts.
        let fenced = (NodeId::new(2), Ok(StoreAck::Fenced(Term::new(9))));
        for other in [
            Ok(StoreAck::Stored(Seq::new(1))),
            Err(actor::CallError::Timeout),
        ] {
            let replicator =
                deposed_replicator(vec![fenced.clone(), (NodeId::new(3), other.clone())]);
            let outcome = append_one(&replicator);
            assert!(
                matches!(outcome, AppendOutcome::Unavailable(_)),
                "a fenced append with peer {other:?} must be Unavailable: {outcome:?}",
            );
        }
    }

    // Recovery over what failed appends leave behind (entity-storage §5.2, E14).

    /// How a peer treats what a leader sends it.
    #[derive(Clone, Copy, PartialEq)]
    enum Link {
        Up,
        /// Nothing arrives.
        Down,
        /// Everything takes effect, and no reply comes back.
        Mute,
        /// Reads are answered, and no write arrives.
        ReadOnly,
        /// Everything takes effect, and the replies wait for the link to change.
        Held,
        /// The disk refuses every blob, and says so.
        RefusesBlobs,
        /// No list of blobs is answered.
        ListsNoBlob,
        /// Blobs are listed, and no get is answered.
        SendsNoBlob,
    }

    /// One shard on {1, 2, 3}, each replica a memory store of its own, and
    /// whichever node a test names as its leader. Nodes 4 and 5 are there to
    /// migrate to.
    pub(crate) struct Shard {
        stores: BTreeMap<NodeId, NodeStore>,
        links: Mutex<BTreeMap<NodeId, Link>>,
        this: std::sync::Weak<Shard>,
    }

    /// A file store whose volume is gone: it refuses every read and write, and
    /// still answers each seal and list.
    fn failed_store() -> NodeStore {
        let dir = tempfile::tempdir().unwrap();
        let codec = actor_serialization::Codec::Json;
        let store = crate::store::FileEntityStore::open(dir.path(), codec).unwrap();
        std::fs::remove_dir_all(dir.path().join("segments")).unwrap();
        let io = Arc::new(crate::store::blocking::InlineIo);
        let store = NodeStore::new("t", Arc::new(store), io);
        let refused = one_record(&store).now_or_never();
        assert_eq!(refused, Some(StoreAck::Failed));
        store
    }

    impl Shard {
        pub(crate) fn new() -> Arc<Shard> {
            Shard::with_failed(&[])
        }

        /// A shard on which the stores of these nodes have failed.
        fn with_failed(failed: &[u64]) -> Arc<Shard> {
            let store = |n| {
                if failed.contains(&n) {
                    return failed_store();
                }
                NodeStore::new(
                    "t",
                    Arc::new(crate::store::MemoryEntityStore::new()),
                    Arc::new(crate::store::blocking::InlineIo),
                )
            };
            Arc::new_cyclic(|this| Shard {
                stores: [1, 2, 3, 4, 5].map(|n| (NodeId::new(n), store(n))).into(),
                links: Mutex::default(),
                this: this.clone(),
            })
        }

        /// The links to nodes 1, 2, and on, from now on. The rest are up.
        fn links<const N: usize>(&self, links: [Link; N]) {
            *self.links.lock().unwrap() = (1..).map(NodeId::new).zip(links).collect();
        }

        /// The journal of `node` leading the shard under `term`.
        fn leader(self: &Arc<Shard>, node: u64, term: u64) -> Leader {
            let node = NodeId::new(node);
            QuorumEntityJournal::new(
                AlwaysLeading(node, term),
                node,
                GroupId::application(7),
                0,
                Arc::new(Mutex::new(Allocation::founding(
                    crate::shard::KeyRange {
                        start: 0,
                        end: u64::MAX,
                    },
                    [1, 2, 3].map(NodeId::new).to_vec(),
                ))),
                self.stores[&node].clone(),
                Arc::clone(self) as Arc<dyn ReplicaTransport>,
                Timeouts {
                    quorum_timeout: Duration::from_secs(1),
                    recovery_timeout: Duration::from_secs(1),
                },
                Arc::default(),
            )
        }

        fn link(&self, node: NodeId) -> Link {
            let link = self.links.lock().unwrap().get(&node).copied();
            link.unwrap_or(Link::Up)
        }

        fn deliver<T: Send + 'static>(
            &self,
            node: NodeId,
            write: bool,
            call: impl FnOnce(&NodeStore) -> BoxFuture<'static, T>,
        ) -> BoxFuture<'static, Result<T, CallError>> {
            let link = self.link(node);
            if link == Link::Down || (write && link == Link::ReadOnly) {
                return Box::pin(async { Err(CallError::Timeout) });
            }
            let done = call(&self.stores[&node]);
            let shard = self.this.upgrade().expect("the shard");
            Box::pin(async move {
                let reply = done.await;
                if link == Link::Held {
                    futures::future::poll_fn(|_| match shard.link(node) {
                        Link::Held => std::task::Poll::Pending,
                        _ => std::task::Poll::Ready(()),
                    })
                    .await;
                }
                if link == Link::Mute {
                    return Err(CallError::Timeout);
                }
                Ok(reply)
            })
        }
    }

    impl ReplicaTransport for Shard {
        fn append_records(
            &self,
            node: NodeId,
            m: AppendRecords,
            _: Duration,
        ) -> BoxFuture<'static, Result<StoreAck, CallError>> {
            self.deliver(node, true, |store| {
                Box::pin(
                    store.append_records(m.shard, &m.entity, m.after, m.stamp, m.records, m.kind),
                )
            })
        }
        fn prepare(
            &self,
            node: NodeId,
            m: Prepare,
            _: Duration,
        ) -> BoxFuture<'static, Result<ReadOutcome, CallError>> {
            self.deliver(node, false, |store| {
                Box::pin(store.prepare(m.shard, &m.entity, m.term))
            })
        }
        fn save_snapshot(
            &self,
            node: NodeId,
            m: SaveSnapshot,
            _: Duration,
        ) -> BoxFuture<'static, Result<StoreAck, CallError>> {
            self.deliver(node, true, |store| {
                Box::pin(store.save_snapshot(m.shard, &m.entity, m.at, m.stamp, m.state, m.kind))
            })
        }
        fn seal_range(
            &self,
            node: NodeId,
            m: SealRange,
            _: Duration,
        ) -> BoxFuture<'static, Result<SealAck, CallError>> {
            self.deliver(node, true, |store| {
                let store = store.clone();
                Box::pin(async move { seal(&store, m.shard, m.from).await })
            })
        }
        fn put_blob(
            &self,
            node: NodeId,
            m: PutBlob,
            _: Duration,
        ) -> BoxFuture<'static, Result<BlobAck, CallError>> {
            if self.link(node) == Link::RefusesBlobs {
                return Box::pin(async { Ok(BlobAck::Failed) });
            }
            self.deliver(node, true, |store| {
                Box::pin(store.put_blob(m.shard, &m.entity, m.id, m.bytes))
            })
        }
        fn get_blob(
            &self,
            node: NodeId,
            m: GetBlob,
            _: Duration,
        ) -> BoxFuture<'static, Result<Option<BlobSlice>, CallError>> {
            if self.link(node) == Link::SendsNoBlob {
                return Box::pin(async { Err(CallError::Timeout) });
            }
            self.deliver(node, false, |store| {
                let slice = m.serve(store);
                Box::pin(async { slice })
            })
        }
        fn has_blob(
            &self,
            _: NodeId,
            _: HasBlob,
            _: Duration,
        ) -> BoxFuture<'static, Result<bool, CallError>> {
            unimplemented!("no test here has a blob")
        }
        fn collect_blobs(
            &self,
            _: NodeId,
            _: CollectBlobs,
            _: Duration,
        ) -> BoxFuture<'static, Result<(), CallError>> {
            unimplemented!("no test here collects blobs")
        }
        fn entities(
            &self,
            node: NodeId,
            m: ListEntities,
            _: Duration,
        ) -> BoxFuture<'static, Result<Option<Vec<EntityId>>, CallError>> {
            self.deliver(node, false, |store| {
                let store = store.clone();
                Box::pin(async move { list_entities(&store, m.shard, m.term).await })
            })
        }
        fn blob_ids(
            &self,
            node: NodeId,
            m: ListBlobs,
            _: Duration,
        ) -> BoxFuture<'static, Result<Option<Vec<BlobId>>, CallError>> {
            if self.link(node) == Link::ListsNoBlob {
                return Box::pin(async { Err(CallError::Timeout) });
            }
            self.deliver(node, false, |store| {
                let ids = list_blobs(store, m.shard, &m.entity);
                Box::pin(async { ids })
            })
        }
        fn launch(&self, task: BoxFuture<'static, ()>) {
            task.now_or_never().expect("a store answers at once");
        }
    }

    type Leader = Arc<QuorumEntityJournal<AlwaysLeading>>;

    fn subject() -> EntityId {
        EntityId::new("t", "k")
    }

    /// Append `batch` after `after`; whether it committed.
    fn commits(leader: &Leader, after: u64, batch: &[&str]) -> bool {
        let records = batch.iter().map(|r| r.as_bytes().to_vec()).collect();
        let outcome = QuorumEntityJournal::append(leader, &subject(), Seq::new(after), records)
            .now_or_never()
            .expect("a store answers at once");
        matches!(outcome, AppendOutcome::Committed(_))
    }

    /// The head an activation on `leader` recovers from a quorum.
    fn recovered(leader: &Leader) -> Result<u64, EntityJournalError> {
        leader
            .recover(&subject(), true)
            .now_or_never()
            .expect("a store answers at once")
            .map(|recovered| recovered.head.value())
    }

    /// What an activation on `leader` replays above its snapshot.
    fn replayed(leader: &Leader) -> Vec<String> {
        recovered(leader).expect("a confirmed recovery");
        let page = leader.local.read_from(0, &subject(), Seq::ZERO, 100);
        let records = page.expect("the store reads").records;
        records
            .into_iter()
            .map(|(_, bytes)| String::from_utf8(bytes).unwrap())
            .collect()
    }

    /// Node 1 leads term 3. Its batch `failed` reaches only node 2, whose reply
    /// is lost; then `kept` commits at the same slot on nodes 1 and 3.
    fn a_slot_used_twice(failed: &[&str], kept: &[&str]) -> (Arc<Shard>, Leader) {
        let shard = Shard::new();
        let one = shard.leader(1, 3);
        assert_eq!(recovered(&one), Ok(0));
        shard.links([Link::Up, Link::Mute, Link::Down]);
        assert!(!commits(&one, 0, failed));
        shard.links([Link::Up, Link::Down, Link::Up]);
        assert_eq!(recovered(&one), Ok(0));
        assert!(commits(&one, 0, kept));
        (shard, one)
    }

    #[test]
    fn a_failed_append_never_replaces_the_one_acknowledged_in_its_slot() {
        let (shard, _) = a_slot_used_twice(&["failed"], &["kept"]);
        shard.links([Link::Down, Link::Up, Link::Up]);
        assert_eq!(replayed(&shard.leader(2, 4)), ["kept"]);
    }

    #[test]
    fn a_recovery_never_joins_the_rest_of_a_failed_batch_to_a_newer_record() {
        let (shard, _) = a_slot_used_twice(&["f1", "f2", "f3"], &["kept"]);
        shard.links([Link::Down, Link::Up, Link::Up]);
        assert_eq!(replayed(&shard.leader(2, 4)), ["kept"]);
    }

    #[test]
    fn a_later_terms_record_ends_an_earlier_terms_failed_batch() {
        let shard = Shard::new();
        shard.links([Link::Up, Link::Mute, Link::Down]);
        assert!(!commits(&shard.leader(1, 3), 0, &["f1", "f2", "f3"]));
        shard.links([Link::Up, Link::Down, Link::Up]);
        let three = shard.leader(3, 4);
        assert_eq!(recovered(&three), Ok(0));
        assert!(commits(&three, 0, &["kept"]));
        shard.links([Link::Down, Link::Up, Link::Up]);
        assert_eq!(replayed(&shard.leader(2, 5)), ["kept"]);
    }

    #[test]
    fn a_snapshot_ends_a_failed_batch_as_its_last_record_does() {
        let (shard, one) = a_slot_used_twice(&["f1", "f2", "f3"], &["kept"]);
        let saved = one
            .save_snapshot(&subject(), Seq::new(1), b"state".to_vec())
            .now_or_never();
        assert_eq!(saved, Some(AppendOutcome::Committed(Seq::new(1))));
        shard.links([Link::Down, Link::Up, Link::Up]);
        let two = shard.leader(2, 4);
        assert_eq!(recovered(&two), Ok(1));
        assert!(replayed(&two).is_empty());
    }

    /// The dead tail of a failed batch must not refuse appends for good.
    #[test]
    fn a_replica_holding_a_failed_batch_serves_the_next_append() {
        let (shard, one) = a_slot_used_twice(&["f1", "f2", "f3"], &["kept"]);
        shard.links([Link::Up, Link::Up, Link::Down]);
        assert_eq!(replayed(&one), ["kept"]);
        assert!(commits(&one, 1, &["next"]));
        assert_eq!(replayed(&shard.leader(2, 4)), ["kept", "next"]);
    }

    /// A write-back that failed leaves the record on the leader alone, stamped
    /// with its own term. The next recovery must still write it back: an append
    /// above it would otherwise commit over a gap.
    #[test]
    fn a_recovery_finishes_the_write_back_an_earlier_one_did_not() {
        let shard = Shard::new();
        shard.links([Link::Mute, Link::Up, Link::Down]);
        assert!(!commits(&shard.leader(2, 2), 0, &["adopted"]));
        let one = shard.leader(1, 3);
        shard.links([Link::Up, Link::Down, Link::ReadOnly]);
        assert!(recovered(&one).is_err(), "no quorum took the write-back");
        shard.links([Link::Up, Link::Down, Link::Up]);
        assert_eq!(recovered(&one), Ok(1));
        assert!(commits(&one, 1, &["acknowledged"]));
        shard.links([Link::Down, Link::Up, Link::Up]);
        assert_eq!(replayed(&shard.leader(3, 4)), ["adopted", "acknowledged"]);
    }

    /// A migration's recovery runs beside a live activation. What it writes back
    /// must not end the log below a record committed after its read.
    #[test]
    fn a_record_committed_during_a_migrations_recovery_outlives_its_write_back() {
        let shard = Shard::new();
        let one = shard.leader(1, 3);
        assert_eq!(recovered(&one), Ok(0));
        assert!(commits(&one, 0, &["before"]));
        let replicas = [1, 2, 3].map(NodeId::new).to_vec();
        one.allocation.lock().unwrap().in_flight = InFlight::Migrating(replicas);

        shard.links([Link::Up, Link::Held, Link::Held]);
        let entity = subject();
        let mut migration = Box::pin(one.recover(&entity, true));
        assert!((&mut migration).now_or_never().is_none(), "read, and held");
        shard.links([Link::Up; 3]);
        assert!(commits(&one, 1, &["during"]));
        let head = migration.now_or_never().expect("released").map(|r| r.head);
        assert_eq!(head, Ok(Seq::new(1)), "it read before the append");

        shard.links([Link::Down, Link::Up, Link::Up]);
        assert_eq!(replayed(&shard.leader(2, 4)), ["before", "during"]);
    }

    /// An activation rebuilt from a leader's own replica can hold a failed record
    /// where a quorum holds the acknowledged one, both at one head.
    #[test]
    fn a_confirmation_tells_two_logs_with_one_head_apart() {
        let (shard, _) = a_slot_used_twice(&["failed"], &["kept"]);
        let head = |leader: &Leader| {
            let recovery = EntityJournal::head(leader, &subject()).now_or_never();
            recovery.expect("a store answers at once").unwrap()
        };
        let confirm = |leader: &Leader| {
            let confirmed = leader.confirm_head(&subject()).now_or_never();
            confirmed.expect("a store answers at once").unwrap().0
        };
        for (node, same) in [(2, false), (3, true)] {
            let leader = shard.leader(node, 3 + node);
            shard.links([Link::Down; 3]);
            let alone = head(&leader);
            assert!(!alone.confirmed);
            shard.links([Link::Up; 3]);
            let confirmed = confirm(&leader);
            assert_eq!(alone.head, confirmed.head);
            assert_eq!(alone.digest == confirmed.digest, same, "node {node}");
        }
    }

    // The blob area a migration copies (entity-storage §9).

    /// Node 1 leads a migration to {1, 4, 5}. A blob lies on nodes 2 and 3, the
    /// quorum that acknowledged it to an earlier leader.
    struct Migration {
        shard: Arc<Shard>,
        leader: Leader,
        blob: BlobId,
    }

    impl Migration {
        fn new() -> Migration {
            let shard = Shard::new();
            let leader = shard.leader(1, 3);
            leader.allocation.lock().unwrap().in_flight =
                InFlight::Migrating([1, 4, 5].map(NodeId::new).to_vec());
            let blob = BlobId::of(b"blob");
            for node in [2, 3].map(NodeId::new) {
                let put = shard.stores[&node].put_blob(0, &subject(), blob, b"blob".to_vec());
                assert_eq!(put.now_or_never(), Some(BlobAck::Stored));
            }
            Migration {
                shard,
                leader,
                blob,
            }
        }

        /// Whether a pass under `links` completes, so that the flip may commit.
        fn completes(&self, links: [Link; 4]) -> bool {
            self.shard.links(links);
            let pass = self.leader.migrate_entity(&subject()).now_or_never();
            pass.expect("a store answers at once").is_ok()
        }

        fn arrived(&self) -> bool {
            let targets = [1, 4, 5].map(NodeId::new);
            let holds = |n| self.shard.stores[n].has_blob(0, &subject(), self.blob);
            targets.iter().all(holds)
        }
    }

    #[test]
    fn a_migration_waits_for_a_target_that_refuses_a_blob() {
        use Link::*;
        let migration = Migration::new();
        assert!(!migration.completes([Up, Up, Up, RefusesBlobs]));
        assert!(migration.completes([Up; 4]));
        assert!(migration.arrived());
    }

    /// The leader is a target too, and may lack a blob the others hold.
    #[test]
    fn a_migration_copies_a_blob_to_the_leader_itself() {
        let migration = Migration::new();
        for node in [4, 5].map(NodeId::new) {
            let store = &migration.shard.stores[&node];
            let put = store.put_blob(0, &subject(), migration.blob, b"blob".to_vec());
            assert_eq!(put.now_or_never(), Some(BlobAck::Stored));
        }
        assert!(migration.completes([Link::Up; 4]));
        assert!(migration.arrived());
    }

    #[test]
    fn a_migration_waits_until_a_majority_lists_its_blobs() {
        use Link::*;
        let migration = Migration::new();
        assert!(!migration.completes([Up, ListsNoBlob, ListsNoBlob, Up]));
        // Any majority holds one replica of the quorum the blob was put on.
        assert!(migration.completes([Up, ListsNoBlob, Up, Up]));
        assert!(migration.arrived());
    }

    #[test]
    fn a_migration_waits_for_a_listed_blob_its_holders_did_not_send() {
        use Link::*;
        let migration = Migration::new();
        assert!(!migration.completes([Up, SendsNoBlob, SendsNoBlob, Up]));
        assert!(migration.completes([Up, SendsNoBlob, Up, Up]));
        assert!(migration.arrived());
    }

    /// The pass a split or merge makes over one entity, to shard 1 on `dest`.
    fn transfers(leader: &Leader, dest: [u64; 3]) -> bool {
        let dest = dest.map(NodeId::new);
        let pass = leader
            .transfer_entity(&subject(), 1, &dest)
            .now_or_never()
            .expect("a store answers at once");
        pass.is_ok()
    }

    /// The commit deletes the source, so by then each blob must be where any
    /// later majority finds it, and need not be on a replica that is down.
    #[test]
    fn a_split_waits_until_a_majority_holds_every_blob() {
        use Link::*;
        let Migration {
            shard,
            leader,
            blob,
        } = Migration::new();
        leader.allocation.lock().unwrap().in_flight = InFlight::Idle;
        let copies = |of: [u64; 3]| {
            let holds = |n: &u64| shard.stores[&NodeId::new(*n)].has_blob(1, &subject(), blob);
            of.iter().filter(|n| holds(n)).count()
        };
        shard.links([Up, SendsNoBlob, SendsNoBlob]);
        assert!(!transfers(&leader, [1, 4, 5]), "a blob nobody sent");
        shard.links([Up, RefusesBlobs, RefusesBlobs]);
        assert!(!transfers(&leader, [1, 2, 3]), "one copy is no majority");
        shard.links([Up, ListsNoBlob, ListsNoBlob]);
        assert!(!transfers(&leader, [1, 4, 5]), "one list is no majority");
        shard.links([Up, Up, Up, Up, RefusesBlobs]);
        assert!(transfers(&leader, [1, 4, 5]));
        assert_eq!(copies([1, 4, 5]), 2);
        shard.links([Up, Up, Down]);
        assert!(
            transfers(&leader, [1, 2, 3]),
            "a dead replica holds up nothing"
        );
        assert_eq!(copies([1, 2, 3]), 2);
    }

    // Answers that are no acknowledgment (entity-storage §7, §10).

    #[test]
    fn a_failed_store_counts_toward_no_seal_and_no_list() {
        let failures: [(&[u64], bool); 4] = [
            (&[], true),
            (&[2], true),
            (&[1, 2], false),
            (&[2, 3], false),
        ];
        for (failed, quorum) in failures {
            let leader = Shard::with_failed(failed).leader(1, 3);
            let sealed = leader.seal_shard(9).now_or_never();
            let sealed = sealed.expect("a store answers at once");
            assert_eq!(sealed.is_ok(), quorum, "sealed with {failed:?} failed");
            let listed = leader.moving_entities(0).now_or_never();
            let listed = listed.expect("a store answers at once");
            assert_eq!(listed.is_ok(), quorum, "listed with {failed:?} failed");
        }
    }

    /// entity-storage §6: an empty shard migrates on the strength of its lists
    /// alone, so they must end the leaders of earlier terms.
    #[test]
    fn a_list_for_a_move_fences_a_quorum_of_both_sets() {
        use Link::*;
        let migration = Migration::new();
        let (shard, new) = (&migration.shard, &migration.leader);
        let old = shard.leader(2, 2);
        assert_eq!(recovered(&old), Ok(0));
        let listed = |links: [Link; 5]| {
            shard.links(links);
            let listed = new.moving_entities(0).now_or_never();
            listed.expect("a store answers at once").is_ok()
        };
        assert!(
            !listed([Up, Up, Up, Down, Down]),
            "no quorum of the new set"
        );
        assert!(
            !listed([Up, Down, Down, Up, Up]),
            "no quorum of the old set"
        );
        assert!(listed([Up; 5]));
        assert!(!commits(&old, 0, &["late"]));
        assert!(old.moving_entities(0).now_or_never().unwrap().is_err());
    }

    /// entity-storage §6: the leader is a replica too. Its own copy counts only
    /// if it was made before the leader learned of a move, as a peer's does.
    #[test]
    fn a_leaders_own_answer_counts_for_nothing_once_its_shard_moves() {
        let leader = Shard::new().leader(1, 3);
        let answer = |moves: bool| {
            let known = Arc::clone(&leader.moves);
            let write = async move {
                if moves {
                    let everything = crate::shard::KeyRange {
                        start: 0,
                        end: u64::MAX,
                    };
                    known.migrate(4, 0, everything, true);
                }
                StoreAck::Stored(Seq::new(1))
            };
            let own = leader.own(7, 0, StoreAck::Failed, write);
            own.now_or_never().expect("the write is done")
        };
        assert_eq!(answer(false), StoreAck::Stored(Seq::new(1)));
        assert_eq!(answer(true), StoreAck::Failed);
    }

    // Ranged blob reads (entity-storage §9, E17).

    /// A shard {a, b, c} led by `a`, each replica's store a memory store
    /// holding the copy of a blob listed for it, if any.
    struct BlobShard {
        replicator: Arc<QuorumEntityJournal<AlwaysLeading>>,
        transport: Arc<PeersWithSlowReads>,
        local: Arc<crate::store::MemoryEntityStore>,
    }

    const BLOB_ENTITY: (&str, &str) = ("t", "blob");

    fn blob_shard(id: BlobId, copies: [Option<Vec<u8>>; 3]) -> BlobShard {
        use crate::store::EntityStore;
        let nodes = [1, 2, 3].map(NodeId::new);
        let entity = EntityId::new(BLOB_ENTITY.0, BLOB_ENTITY.1);
        let shard = crate::shard::ShardId {
            entity_type: "t",
            index: 0,
        };
        let stores: Vec<_> = copies
            .into_iter()
            .map(|copy| {
                let memory = Arc::new(crate::store::MemoryEntityStore::new());
                if let Some(bytes) = copy {
                    let _ = memory.put_blob(shard, &entity, id, bytes);
                }
                memory
            })
            .collect();
        let node_store = |memory: &Arc<crate::store::MemoryEntityStore>| {
            NodeStore::new(
                "t",
                memory.clone(),
                Arc::new(crate::store::blocking::InlineIo),
            )
        };
        let transport = Arc::new(PeersWithSlowReads {
            unreadable: Vec::new(),
            record_replies: Vec::new(),
            blob_stores: vec![
                (nodes[1], node_store(&stores[1])),
                (nodes[2], node_store(&stores[2])),
            ],
            blob_replies: Mutex::default(),
        });
        let allocation = Arc::new(Mutex::new(Allocation {
            range: crate::shard::KeyRange {
                start: 0,
                end: u64::MAX,
            },
            current: nodes.to_vec(),
            in_flight: InFlight::Idle,
            started: 0,
        }));
        let replicator = QuorumEntityJournal::new(
            AlwaysLeading(nodes[0], 3),
            nodes[0],
            GroupId::application(7),
            0,
            allocation,
            node_store(&stores[0]),
            transport.clone(),
            Timeouts {
                quorum_timeout: Duration::from_secs(1),
                recovery_timeout: Duration::from_secs(1),
            },
            Arc::default(),
        );
        BlobShard {
            replicator,
            transport,
            local: stores[0].clone(),
        }
    }

    impl BlobShard {
        fn get(
            &self,
            id: BlobId,
            range: Option<Range<u64>>,
        ) -> Result<Option<Vec<u8>>, EntityJournalError> {
            let entity = EntityId::new(BLOB_ENTITY.0, BLOB_ENTITY.1);
            self.replicator
                .get_blob(&entity, id, range)
                .now_or_never()
                .expect("every replica answers at once")
        }

        /// The peers asked, and what each answer cost on the wire, since the last call.
        fn replies(&self) -> Vec<(NodeId, usize)> {
            std::mem::take(&mut *self.transport.blob_replies.lock().unwrap())
        }

        fn holds_locally(&self, id: BlobId) -> bool {
            use crate::store::EntityStore;
            let shard = crate::shard::ShardId {
                entity_type: "t",
                index: 0,
            };
            self.local
                .has_blob(shard, &EntityId::new(BLOB_ENTITY.0, BLOB_ENTITY.1), id)
        }
    }

    fn big_blob() -> Vec<u8> {
        (0..1usize << 20)
            .map(|i| (i * 7 + i / 1024) as u8)
            .collect()
    }

    /// A ranged get from a peer moves the range, rounded out to 1 KiB chunks,
    /// and a proof of two chaining values per tree level at most; a whole get
    /// moves the blob. Neither is returned unverified.
    #[test]
    fn a_remote_ranged_get_costs_the_range_and_its_proof() {
        let bytes = big_blob();
        let id = BlobId::of(&bytes);
        let shard = blob_shard(id, [None, Some(bytes.clone()), None]);
        let b = NodeId::new(2);
        let levels = (bytes.len() / 1024).ilog2() as usize;
        for range in [300_001..304_097u64, 4096..8192, 0..1, 1_048_575..1_048_576] {
            let got = shard.get(id, Some(range.clone())).unwrap();
            assert_eq!(
                got.as_deref(),
                Some(&bytes[range.start as usize..range.end as usize])
            );
            let [(node, wire)] = shard.replies()[..] else {
                panic!("one peer answers")
            };
            assert_eq!(node, b);
            let bound = (range.end - range.start) as usize + 2 * 1023 + 2 * levels * 32 + 16;
            assert!(
                wire <= bound,
                "a {}-byte range cost {wire} bytes on the wire, above {bound}",
                range.end - range.start
            );
        }
        assert!(
            !shard.holds_locally(id),
            "a range is no copy: nothing was backfilled"
        );

        assert_eq!(shard.get(id, None).unwrap(), Some(bytes.clone()));
        let [(_, wire)] = shard.replies()[..] else {
            panic!("one peer answers")
        };
        assert!(wire >= bytes.len(), "a whole get moves the blob");
        assert!(
            shard.holds_locally(id),
            "a whole get backfills the local copy"
        );

        // Now served locally, and nothing crosses the wire.
        assert_eq!(
            shard.get(id, Some(10..20)).unwrap().as_deref(),
            Some(&bytes[10..20])
        );
        assert!(shard.replies().is_empty());
    }

    /// A peer whose copy is corrupt inside the range answers a slice that
    /// fails, and the get falls through to the next peer. So does one corrupt
    /// outside the range: its proof is recomputed from the corrupt copy.
    #[test]
    fn a_range_a_peer_corrupted_falls_through_to_the_next_peer() {
        let bytes = big_blob();
        let id = BlobId::of(&bytes);
        let range = 500_000..500_100u64;
        for flipped in [500_050, 10, 1_000_000] {
            let mut corrupt = bytes.clone();
            corrupt[flipped] ^= 0x40;
            let shard = blob_shard(id, [None, Some(corrupt), Some(bytes.clone())]);
            assert_eq!(
                shard.get(id, Some(range.clone())).unwrap().as_deref(),
                Some(&bytes[500_000..500_100]),
                "flip at {flipped}"
            );
            let asked: Vec<NodeId> = shard.replies().into_iter().map(|(n, _)| n).collect();
            assert_eq!(asked, [NodeId::new(2), NodeId::new(3)], "flip at {flipped}");
        }

        // With every copy corrupt the range is unavailable, never wrong bytes.
        let mut corrupt = bytes.clone();
        corrupt[500_050] ^= 0x40;
        let shard = blob_shard(
            id,
            [Some(corrupt.clone()), Some(corrupt.clone()), Some(corrupt)],
        );
        assert!(shard.get(id, Some(range)).is_err());
        assert!(
            !shard.holds_locally(id),
            "the corrupt local copy is evicted for a later whole get to replace"
        );
    }
}
