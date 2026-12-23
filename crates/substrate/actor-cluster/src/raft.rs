//! A deterministic multi-group Raft (actor-cluster §5.4.3, §3.5): elections,
//! replication, quorum commit, single-server voter changes, learners,
//! snapshots, leadership transfer, and the leader lease (actor-cluster §3.5.1).
//! A group's entries carry opaque application bytes; membership is the group
//! `GroupId::CONTROL`. Time and jitter come from the caller, so a group replays
//! under simulation.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use actor::Entropy;
use actor::Instant;
use actor::NodeId;
use serde::Deserialize;
use serde::Serialize;

/// The longest command a group's log takes: a leader refuses a longer one, so
/// no store has to (actor-cluster §3.4).
pub const MAX_COMMAND_BYTES: usize = 1024 * 1024;

/// Names one consensus group on every node of a cluster.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct GroupId(u64);

impl GroupId {
    /// The membership control group.
    pub const CONTROL: GroupId = GroupId(0);

    /// A group of a layer above, named by `id`. Never the control group: the id
    /// that would name it names the next group instead.
    pub const fn application(id: u64) -> GroupId {
        GroupId(if id == 0 { 1 } else { id })
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

/// `group-N`: a stored group's directory name, so an on-disk format.
impl std::fmt::Display for GroupId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "group-{}", self.0)
    }
}

/// One log entry's payload. Only `App` reaches the caller; the group applies the
/// others itself.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum EntryPayload {
    /// The entry a new leader commits to open its term.
    Noop,
    AddVoter(NodeId),
    RemoveVoter(NodeId),
    App(#[serde(with = "serde_bytes")] Vec<u8>),
}

impl EntryPayload {
    fn changes_voters(&self) -> bool {
        matches!(
            self,
            EntryPayload::AddVoter(_) | EntryPayload::RemoveVoter(_)
        )
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct RaftEntry {
    pub term: u64,
    pub payload: EntryPayload,
}

/// A voter's durable state (actor-cluster §3.4). `log` holds the entries after
/// `snapshot_index`, so entry `i` (1-based) is `log[i - snapshot_index - 1]`.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct PersistedRaft {
    pub term: u64,
    pub voted_for: Option<NodeId>,
    pub log: Vec<RaftEntry>,
    pub snapshot_index: u64,
    pub snapshot_term: u64,
    pub snapshot: Option<Vec<u8>>,
    /// `None` until the voter applies its first voter change: it then counts
    /// the set its group was opened with.
    pub voters: Option<AppliedVoters>,
}

/// The voter set one node has applied. A restarted voter counts this set and
/// not the founding one: the two can be many changes apart, and only adjacent
/// sets always share a quorum (actor-cluster §3.5).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct AppliedVoters {
    /// The entry that made the set. A replay of the log skips the voter changes
    /// through it.
    pub index: u64,
    pub voters: Vec<NodeId>,
    /// Whether this node applied its own removal and no addition since: it
    /// grants no vote.
    pub removed: bool,
}

/// How each [`RaftStorage`] write folds into the state `load` returns, shared by
/// every store.
impl PersistedRaft {
    pub fn apply_term_and_vote(&mut self, term: u64, voted_for: Option<NodeId>) {
        self.term = term;
        self.voted_for = voted_for;
    }

    /// Truncate at absolute `from_index` and append `entries` there.
    pub fn apply_append(&mut self, from_index: u64, entries: &[RaftEntry]) {
        self.log
            .truncate(from_index.saturating_sub(self.snapshot_index) as usize);
        self.log.extend_from_slice(entries);
    }

    /// Drop the prefix through `index` and record the snapshot. A stale one drops
    /// nothing.
    pub fn apply_snapshot(&mut self, index: u64, term: u64, data: &[u8]) {
        let drop = index
            .saturating_sub(self.snapshot_index)
            .min(self.log.len() as u64);
        self.log.drain(..drop as usize);
        self.snapshot_index = index;
        self.snapshot_term = term;
        self.snapshot = Some(data.to_vec());
    }

    pub fn apply_voters(&mut self, voters: &AppliedVoters) {
        self.voters = Some(voters.clone());
    }
}

/// Whether a [`RaftStorage::flush`] reached stable storage.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[must_use = "a voter that cannot persist must stop voting (actor-cluster §5.4.3 item 2)"]
pub enum StorageAck {
    Persisted,
    /// Not on stable storage: the store refuses every later write.
    Failed,
}

/// One voter's durable state for one group (actor-cluster §3.4). A write is
/// durable once a later `flush` returns `Persisted`, and the engine announces it
/// only then. Between the two, a store can gather the writes of all its node's
/// groups and make them durable together: an election of every group at once
/// then costs a node what the election of one does. A failed write shows at the
/// `flush` and never panics: an unwind could leave the node up and counted in
/// quorums with its durability gone.
pub trait RaftStorage: Send + Sync + 'static {
    /// The fold of every write, those not yet durable included.
    fn load(&self) -> PersistedRaft;

    fn save_term_and_vote(&self, term: u64, voted_for: Option<NodeId>);

    /// Truncate at absolute `from_index` and append `entries` there.
    fn append(&self, from_index: u64, entries: &[RaftEntry]);

    /// Record a snapshot at `index` and drop the prefix it subsumes.
    fn save_snapshot(&self, index: u64, term: u64, data: &[u8]);

    /// Replace the applied voter set.
    fn save_voters(&self, voters: &AppliedVoters);

    /// Whether this group has a write that no `flush` has made durable.
    fn unsaved(&self) -> bool;

    /// Make every write this group made before the call durable.
    fn flush(&self) -> StorageAck;

    /// Why the store stopped accepting writes, if it did. One-way.
    fn failure(&self) -> Option<String>;
}

/// A [`RaftStorage`] in memory, for simulation.
#[derive(Default)]
pub struct MemoryRaftStorage {
    state: Mutex<PersistedRaft>,
}

impl MemoryRaftStorage {
    pub fn new() -> MemoryRaftStorage {
        MemoryRaftStorage::default()
    }

    fn write(&self, fold: impl FnOnce(&mut PersistedRaft)) {
        fold(&mut self.state.lock().expect("raft storage poisoned"));
    }
}

impl RaftStorage for MemoryRaftStorage {
    fn load(&self) -> PersistedRaft {
        self.state.lock().expect("raft storage poisoned").clone()
    }

    fn save_term_and_vote(&self, term: u64, voted_for: Option<NodeId>) {
        self.write(|state| state.apply_term_and_vote(term, voted_for))
    }

    fn append(&self, from_index: u64, entries: &[RaftEntry]) {
        self.write(|state| state.apply_append(from_index, entries))
    }

    fn save_snapshot(&self, index: u64, term: u64, data: &[u8]) {
        self.write(|state| state.apply_snapshot(index, term, data))
    }

    fn save_voters(&self, voters: &AppliedVoters) {
        self.write(|state| state.apply_voters(voters))
    }

    fn unsaved(&self) -> bool {
        false
    }

    fn flush(&self) -> StorageAck {
        StorageAck::Persisted
    }

    fn failure(&self) -> Option<String> {
        None
    }
}

/// The leader-based control plane's configuration: the control group's voters,
/// the engine's timing, and the store of every group.
#[derive(Clone)]
pub struct RaftConfig {
    /// The founding voters, identical on every node.
    pub voters: Vec<NodeId>,
    /// The base timeout; each wait adds jitter in `[0, base)`.
    pub election_timeout: Duration,
    /// Well under the election timeout.
    pub heartbeat_interval: Duration,
    /// The clock-drift bound (actor-cluster §3.5.1): over any span of one
    /// election timeout, no node's clock runs ahead of another's by this much.
    /// A leader's lease lasts the election timeout less this bound.
    pub clock_drift: Duration,
    /// Each `(group, node)`'s store. Calling it again MUST return the same durable
    /// state, or a restarted voter forgets the vote it cast.
    pub storage: Arc<dyn Fn(GroupId, NodeId) -> Arc<dyn RaftStorage> + Send + Sync>,
}

impl RaftConfig {
    /// A 1 s election timeout, 250 ms heartbeats, a 100 ms clock-drift bound,
    /// and one in-memory store per `(group, node)`, kept as long as the config is.
    pub fn new(voters: Vec<NodeId>) -> RaftConfig {
        let stores: Mutex<BTreeMap<(GroupId, NodeId), Arc<dyn RaftStorage>>> = Mutex::default();
        RaftConfig {
            voters,
            election_timeout: Duration::from_secs(1),
            heartbeat_interval: Duration::from_millis(250),
            clock_drift: Duration::from_millis(100),
            storage: Arc::new(move |group, node| {
                let mut stores = stores.lock().expect("raft stores poisoned");
                Arc::clone(
                    stores
                        .entry((group, node))
                        .or_insert_with(|| Arc::new(MemoryRaftStorage::new())),
                )
            }),
        }
    }
}

/// One node's groups, keyed and ticked in [`GroupId`] order.
pub(crate) struct MultiRaft {
    node: NodeId,
    election_timeout: Duration,
    heartbeat_interval: Duration,
    clock_drift: Duration,
    storage: Arc<dyn Fn(GroupId, NodeId) -> Arc<dyn RaftStorage> + Send + Sync>,
    groups: Mutex<BTreeMap<GroupId, Arc<RaftGroup>>>,
}

impl MultiRaft {
    pub(crate) fn new(node: NodeId, config: &RaftConfig) -> MultiRaft {
        MultiRaft {
            node,
            election_timeout: config.election_timeout,
            heartbeat_interval: config.heartbeat_interval,
            clock_drift: config.clock_drift,
            storage: Arc::clone(&config.storage),
            groups: Mutex::default(),
        }
    }

    fn groups(&self) -> MutexGuard<'_, BTreeMap<GroupId, Arc<RaftGroup>>> {
        self.groups.lock().expect("raft groups poisoned")
    }

    /// Create or replace `group`, reloading its store. Returns it with the
    /// snapshot it reloaded: the engine never re-emits applied state, so whoever
    /// follows the group's commits needs the compacted prefix from here. The
    /// first arm of the election timer draws no entropy, so the draw order does
    /// not depend on how many groups exist.
    pub(crate) fn create_group(
        &self,
        group: GroupId,
        voters: Vec<NodeId>,
        learners: Vec<NodeId>,
        now: Instant,
    ) -> (Arc<RaftGroup>, Option<Committed>) {
        let storage = (self.storage)(group, self.node);
        let persisted = storage.load();
        let reloaded = persisted
            .snapshot
            .clone()
            .filter(|_| persisted.snapshot_index > 0)
            .map(|snapshot| Committed::Snapshot {
                index: persisted.snapshot_index,
                snapshot,
            });
        // The set this node applied, when it applied one; the caller's is the
        // founding set.
        let (voters, voters_index, removed) = match persisted.voters {
            Some(applied) => (applied.voters, applied.index, applied.removed),
            None => (voters, 0, false),
        };
        let (voters, learners) = normalize(voters, learners);
        let pristine =
            persisted.term == 0 && persisted.log.is_empty() && persisted.snapshot_index == 0;
        let first_election = if pristine {
            first_election_delay(
                group,
                self.node,
                &voters,
                self.election_timeout,
                self.heartbeat_interval,
            )
        } else {
            self.election_timeout
        };
        let state = RaftState {
            role: Role::Follower,
            term: persisted.term,
            voted_for: persisted.voted_for,
            log: persisted.log,
            snapshot_index: persisted.snapshot_index,
            snapshot_term: persisted.snapshot_term,
            snapshot: persisted.snapshot,
            commit: persisted.snapshot_index,
            applied: persisted.snapshot_index,
            untaken: Vec::new(),
            retired_at: now,
            voters,
            voters_index,
            learners,
            leader: None,
            votes: BTreeSet::new(),
            next: BTreeMap::new(),
            matched: BTreeMap::new(),
            election_deadline: now + first_election,
            storage_failed: storage.failure().is_some(),
            // A voter that restarts has forgotten when it last heard a leader,
            // so it grants no ordinary vote for one timeout, as if it just had:
            // a lease it granted before the restart may still run. A pristine
            // group has had no leader, so no lease to protect.
            heard: (!pristine).then_some(now),
            acked: BTreeMap::new(),
            lease_revoked: false,
            wakers: Vec::new(),
            removed,
        };
        let raft = Arc::new(RaftGroup {
            node: self.node,
            election_timeout: self.election_timeout,
            clock_drift: self.clock_drift,
            storage,
            state: Mutex::new(state),
        });
        self.groups().insert(group, Arc::clone(&raft));
        (raft, reloaded)
    }

    pub(crate) fn group(&self, group: GroupId) -> Option<Arc<RaftGroup>> {
        self.groups().get(&group).cloned()
    }

    pub(crate) fn election_timeout(&self) -> Duration {
        self.election_timeout
    }

    /// Stop running `group`. Its store stays on disk.
    pub(crate) fn remove_group(&self, group: GroupId) {
        self.groups().remove(&group);
    }

    /// Tick every group, and return what each may announce: all of them write
    /// before the first flush, so a store that shares it pays for one.
    pub(crate) fn tick_all<E: Entropy>(
        &self,
        now: Instant,
        entropy: &E,
    ) -> Vec<(GroupId, RaftOutput)> {
        let groups: Vec<_> = self
            .groups()
            .iter()
            .map(|(&id, raft)| (id, Arc::clone(raft)))
            .collect();
        let ticked: Vec<_> = groups
            .into_iter()
            .map(|(id, raft)| {
                let out = raft.tick(now, entropy);
                (id, raft, out)
            })
            .collect();
        ticked
            .into_iter()
            .map(|(id, raft, out)| (id, raft.save(out)))
            .collect()
    }
}

/// How long a group that has never had a leader waits before its first
/// campaign: two heartbeats, so a leader that exists is heard from first, plus
/// one slot per voter ranked ahead of this node. The full timeout detects a
/// leader that stopped, and a pristine group has none to detect. A pristine
/// candidate campaigns at term 1, so it cannot depose a live leader, and the
/// slots keep voters from splitting the vote. The ranking hashes
/// `(group, node)`, so leadership spreads across nodes, and draws no entropy,
/// so the draw order does not depend on how many groups exist.
fn first_election_delay(
    group: GroupId,
    node: NodeId,
    voters: &[NodeId],
    election_timeout: Duration,
    heartbeat_interval: Duration,
) -> Duration {
    let mix = |x: u64| crate::placement::mix64(x.wrapping_add(0x9e37_79b9_7f4a_7c15));
    let key = |n: NodeId| mix(group.0 ^ mix(n.uid()));
    let ours = key(node);
    let rank = voters.iter().filter(|&&n| key(n) < ours).count() as u32;
    heartbeat_interval.saturating_mul(2) + election_timeout / 10 * rank
}

/// Sorted, deduplicated, and disjoint: a node is a voter or a learner.
fn normalize(mut voters: Vec<NodeId>, mut learners: Vec<NodeId>) -> (Vec<NodeId>, Vec<NodeId>) {
    voters.sort();
    voters.dedup();
    learners.sort();
    learners.dedup();
    learners.retain(|n| !voters.contains(n));
    (voters, learners)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Role {
    Follower,
    Candidate,
    Leader,
    /// A leader that applied its own removal. It leads nothing more, but keeps
    /// replicating until a quorum of the new set can know of the commit
    /// (actor-cluster §3.5).
    Retiring,
    /// A retiring leader that met a higher term first. It stands again, on the
    /// votes of the new set alone, to finish.
    RetiringCandidate,
}

/// One item of a group's committed stream, in commit order.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Committed {
    /// The command committed at this 1-based index.
    Apply { index: u64, command: Vec<u8> },
    /// Replace your state with this snapshot, which subsumes every command
    /// through `index`.
    Snapshot { index: u64, snapshot: Vec<u8> },
}

/// A message between two members of one group. The group travels beside it, in
/// `Frame::Raft`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum RaftMessage {
    Vote {
        term: u64,
        candidate: NodeId,
        last_index: u64,
        last_term: u64,
        /// Stood on the leader's invitation (`TimeoutNow`), whose lease the
        /// invitation ended, so a voter grants it inside the lease it gave.
        transfer: bool,
    },
    VoteReply {
        term: u64,
        granted: bool,
    },
    /// The entries after `prev_index`; none for a heartbeat. `sent` is the
    /// leader's clock when it sent this, opaque to every other node.
    Append {
        term: u64,
        leader: NodeId,
        prev_index: u64,
        prev_term: u64,
        entries: Vec<RaftEntry>,
        commit: u64,
        sent: u64,
    },
    /// Answers an `Append` or an `InstallSnapshot`. On a mismatch `match_index` is
    /// a back-off hint. `sent` echoes the message's when this node accepted its
    /// sender as its term's leader, which promises no ordinary vote for one
    /// election timeout (actor-cluster §3.5.1); `0` when it did not.
    AppendReply {
        term: u64,
        ok: bool,
        match_index: u64,
        sent: u64,
    },
    /// The leader's snapshot, for a follower behind its compacted prefix.
    InstallSnapshot {
        term: u64,
        leader: NodeId,
        snapshot_index: u64,
        snapshot_term: u64,
        voters: Vec<NodeId>,
        learners: Vec<NodeId>,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
        sent: u64,
    },
    /// Stand for election now (leadership transfer).
    TimeoutNow {
        term: u64,
        leader: NodeId,
    },
}

/// What one step produced: messages to send, and the term won if the step
/// elected this node. What it committed waits in the group for
/// [`RaftGroup::take_committed`].
#[derive(Default)]
pub(crate) struct RaftOutput {
    pub messages: Vec<(NodeId, RaftMessage)>,
    pub elected: Option<u64>,
}

/// What one step would announce, held back until [`RaftGroup::save`] has made
/// the writes behind it durable. A caller with several of them takes every step
/// before the first save, because one flush can serve them all.
#[must_use = "a step announces nothing until it is saved"]
pub(crate) struct Unsaved {
    out: RaftOutput,
    pending: bool,
}

impl Unsaved {
    /// Whether saving it waits for the disk.
    pub(crate) fn pending(&self) -> bool {
        self.pending
    }
}

struct RaftState {
    role: Role,
    term: u64,
    voted_for: Option<NodeId>,
    /// The entries after `snapshot_index`.
    log: Vec<RaftEntry>,
    snapshot_index: u64,
    snapshot_term: u64,
    snapshot: Option<Vec<u8>>,
    commit: u64,
    applied: u64,
    /// What this node applied and no one has taken yet, in commit order.
    untaken: Vec<Committed>,
    /// On a retiring leader, when it applied its own removal.
    retired_at: Instant,
    voters: Vec<NodeId>,
    /// The entry that made `voters`, 0 for the founding set. It can lie past
    /// `applied` after a restart, which replays the log from its start.
    voters_index: u64,
    learners: Vec<NodeId>,
    leader: Option<NodeId>,
    votes: BTreeSet<NodeId>,
    /// On the leader, each member's next index to send and highest index matched.
    next: BTreeMap<NodeId, u64>,
    matched: BTreeMap<NodeId, u64>,
    election_deadline: Instant,
    /// Set by the first failed write and never cleared: the node stays a member
    /// but never votes, leads, or acknowledges again (actor-cluster §5.4.3 item 2).
    storage_failed: bool,
    /// When this node last accepted a leader of its term, or led: it grants no
    /// ordinary vote until one election timeout has passed since (actor-cluster
    /// §3.5.1). In memory only; a restart sets it to the restart.
    heard: Option<Instant>,
    /// On the leader, the latest send stamp each member echoed in this term.
    acked: BTreeMap<NodeId, u64>,
    /// Set once this leader invited a successor: no lease for the rest of its
    /// term, since the invitation lets voters grant inside the lease.
    lease_revoked: bool,
    /// Confirmations waiting on the next acknowledgment; each re-checks and
    /// re-registers. Dropped when the role or term changes.
    wakers: Vec<async_channel::Sender<()>>,
    /// Set when this node applies its own removal, cleared when it applies its
    /// own addition: a removed voter grants no vote. Its log can be ahead of a
    /// voter that holds the removal uncommitted and so still counts the old
    /// set, and its grant would elect that voter beside the new set's leader.
    removed: bool,
}

impl RaftState {
    fn last_index(&self) -> u64 {
        self.snapshot_index + self.log.len() as u64
    }

    /// The slot of absolute `index`, which must be past the snapshot.
    fn slot(&self, index: u64) -> usize {
        (index - self.snapshot_index) as usize - 1
    }

    /// The term at `index`: `0` before the log, the snapshot's at its base.
    fn term_at(&self, index: u64) -> u64 {
        if index == 0 {
            0
        } else if index == self.snapshot_index {
            self.snapshot_term
        } else {
            self.log[self.slot(index)].term
        }
    }

    fn suffix_from(&self, first: u64) -> &[RaftEntry] {
        &self.log[self.slot(first)..]
    }

    fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    fn members(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.voters.iter().chain(&self.learners).copied()
    }
}

/// One group on this node, all its state behind one lock.
pub(crate) struct RaftGroup {
    node: NodeId,
    election_timeout: Duration,
    clock_drift: Duration,
    storage: Arc<dyn RaftStorage>,
    state: Mutex<RaftState>,
}

impl RaftGroup {
    fn lock(&self) -> MutexGuard<'_, RaftState> {
        self.state.lock().expect("raft state poisoned")
    }

    pub(crate) fn has_voter(&self, node: NodeId) -> bool {
        self.lock().voters.contains(&node)
    }

    pub(crate) fn voters(&self) -> Vec<NodeId> {
        self.lock().voters.clone()
    }

    pub(crate) fn is_leader(&self) -> bool {
        self.lock().role == Role::Leader
    }

    pub(crate) fn leading_term(&self) -> Option<u64> {
        let state = self.lock();
        (state.role == Role::Leader).then_some(state.term)
    }

    #[cfg(test)]
    fn term(&self) -> u64 {
        self.lock().term
    }

    /// Everything committed since the last call, in commit order. Steps run on
    /// several tasks, so commits are taken from the group and not returned by
    /// the step: two callers that each held their own could deliver them
    /// swapped. A caller that delivers them MUST hold one lock from before the
    /// take until after the delivery.
    pub(crate) fn take_committed(&self) -> Vec<Committed> {
        std::mem::take(&mut self.lock().untaken)
    }

    /// Whether this node leads and a quorum of voters has answered it within
    /// the last election timeout. Unlike the lease it survives a handoff that
    /// failed: it says whom the leader can reach, not that it alone leads.
    pub(crate) fn hears_quorum(&self, now: Instant) -> bool {
        let state = self.lock();
        state.role == Role::Leader
            && self
                .quorum_stamp(&state, now)
                .is_some_and(|oldest| now < Instant::from_nanos(oldest) + self.election_timeout)
    }

    /// This node itself when leading, else the sender of the last accepted append.
    pub(crate) fn leader_hint(&self) -> Option<NodeId> {
        self.lock().leader
    }

    /// The term this node leads in while its lease holds (actor-cluster §3.5.1):
    /// a quorum of voters, this node counted at `now`, acknowledged heartbeats
    /// sent less than the lease period ago. Every such voter grants no ordinary
    /// vote until one election timeout after it heard them, so no other leader
    /// can be elected before the lease ends, whatever the drift within its bound.
    pub(crate) fn leased_term(&self, now: Instant) -> Option<u64> {
        let mut state = self.lock();
        if state.role != Role::Leader || state.lease_revoked || state.storage_failed {
            return None;
        }
        // Leading is hearing from itself: it votes for no one while it serves.
        state.heard = Some(now);
        let oldest = self.quorum_stamp(&state, now)?;
        let period = self.election_timeout.saturating_sub(self.clock_drift);
        (now < Instant::from_nanos(oldest) + period).then_some(state.term)
    }

    /// The oldest send stamp among the quorum of voters that acknowledged most
    /// recently, this node standing for `now`; `None` while this node is no voter
    /// or no quorum has acknowledged in this term.
    fn quorum_stamp(&self, state: &RaftState, now: Instant) -> Option<u64> {
        if !state.voters.contains(&self.node) {
            return None;
        }
        let mut stamps: Vec<u64> = state
            .voters
            .iter()
            .map(|&voter| {
                if voter == self.node {
                    now.as_nanos()
                } else {
                    state.acked.get(&voter).copied().unwrap_or(0)
                }
            })
            .collect();
        stamps.sort_unstable_by(|a, b| b.cmp(a));
        let stamp = stamps[state.quorum() - 1];
        (stamp > 0).then_some(stamp)
    }

    /// Start a confirmation round (actor-cluster §3.5.1): a heartbeat to every
    /// member, stamped `now`. Returns the term it confirms and the messages to
    /// send, or `None` while this node does not lead.
    pub(crate) fn begin_confirm(&self, now: Instant) -> Option<(u64, RaftOutput)> {
        let mut state = self.lock();
        if state.role != Role::Leader || state.storage_failed {
            return None;
        }
        state.heard = Some(now);
        let mut out = RaftOutput::default();
        self.replicate(&mut state, &mut out, now);
        Some((state.term, out))
    }

    /// Where a confirmation of `term` begun at `since` stands. While pending it
    /// returns a receiver that wakes at the next acknowledgment or when this
    /// node's role or term changes.
    pub(crate) fn confirm_status(&self, term: u64, since: Instant) -> Confirmation {
        let mut state = self.lock();
        if state.role != Role::Leader || state.term != term || state.storage_failed {
            return Confirmation::Lost;
        }
        // This node stands for `since`, so only the peers' stamps decide.
        if self
            .quorum_stamp(&state, since)
            .is_some_and(|stamp| stamp >= since.as_nanos().max(1))
        {
            return Confirmation::Confirmed;
        }
        let (wake, wait) = async_channel::bounded(1);
        state.wakers.push(wake);
        Confirmation::Pending(wait)
    }

    /// Wrap what a step of this group announces. `stopped` is whether its store
    /// had failed before the step: the refusals it answers then promise nothing.
    fn unsaved(&self, stopped: bool, out: RaftOutput) -> Unsaved {
        Unsaved {
            pending: !stopped && self.storage.unsaved(),
            out,
        }
    }

    /// Make this group's writes durable, and return what `step` announces. A
    /// failure stops the group and announces nothing: a vote or an entry the
    /// disk may not hold is no promise to give.
    pub(crate) fn save(&self, step: Unsaved) -> RaftOutput {
        if step.pending && self.storage.flush() == StorageAck::Failed {
            self.wal_failed(&mut self.lock());
            return RaftOutput::default();
        }
        step.out
    }

    fn save_term(&self, state: &RaftState) {
        self.storage.save_term_and_vote(state.term, state.voted_for);
    }

    /// Stop for good, but stay visible: peers elect around a node that refuses,
    /// rather than waiting out its silence.
    fn wal_failed(&self, state: &mut RaftState) {
        state.storage_failed = true;
        state.role = Role::Follower;
        state.leader = None;
        state.votes.clear();
        state.next.clear();
        state.matched.clear();
        state.acked.clear();
        state.wakers.clear();
    }

    fn become_follower<E: Entropy>(
        &self,
        state: &mut RaftState,
        term: u64,
        now: Instant,
        entropy: &E,
    ) {
        if term > state.term {
            state.term = term;
            state.voted_for = None;
            self.save_term(state);
        }
        state.role = Role::Follower;
        state.votes.clear();
        state.acked.clear();
        state.wakers.clear();
        self.rearm_election(state, now, entropy);
    }

    /// Follow a higher `term` that a message other than a leader's carried. No
    /// leader is known in it, so a retiring leader has still told no one of its
    /// removal, and stands at the next tick.
    fn follow_term<E: Entropy>(&self, state: &mut RaftState, term: u64, now: Instant, entropy: &E) {
        let retiring = matches!(state.role, Role::Retiring | Role::RetiringCandidate);
        self.become_follower(state, term, now, entropy);
        if retiring && !state.storage_failed {
            state.role = Role::RetiringCandidate;
            state.election_deadline = now;
        }
    }

    fn rearm_election<E: Entropy>(&self, state: &mut RaftState, now: Instant, entropy: &E) {
        let span = self.election_timeout.as_nanos() as u64;
        let jitter = Duration::from_nanos(entropy.next_u64() % span.max(1));
        state.election_deadline = now + self.election_timeout + jitter;
    }

    /// Invite `target` to stand now, returning whether the invitation went out.
    /// Only to a voter that has matched this leader's last entry: any other would
    /// lose the election it was invited to. This leader does not step down;
    /// `target` winning a higher term is what ends its term. It does give up its
    /// lease for the rest of the term: the invitation lets voters grant `target`
    /// their vote inside the lease they gave this node (actor-cluster §3.5.1).
    pub(crate) fn transfer_leadership(&self, target: NodeId) -> (bool, RaftOutput) {
        let mut out = RaftOutput::default();
        let mut state = self.lock();
        let ready = state.role == Role::Leader
            && target != self.node
            && state.voters.contains(&target)
            && state.matched.get(&target).copied().unwrap_or(0) >= state.last_index();
        if ready {
            state.lease_revoked = true;
            out.messages.push((
                target,
                RaftMessage::TimeoutNow {
                    term: state.term,
                    leader: self.node,
                },
            ));
        }
        (ready, out)
    }

    /// One inbound message from `from`.
    pub(crate) fn handle<E: Entropy>(
        &self,
        from: NodeId,
        message: RaftMessage,
        now: Instant,
        entropy: &E,
    ) -> Unsaved {
        let mut state = self.lock();
        let stopped = state.storage_failed;
        let out = self.step(&mut state, from, message, now, entropy);
        self.unsaved(stopped, out)
    }

    fn step<E: Entropy>(
        &self,
        state: &mut RaftState,
        from: NodeId,
        message: RaftMessage,
        now: Instant,
        entropy: &E,
    ) -> RaftOutput {
        match message {
            RaftMessage::Vote {
                term,
                candidate,
                last_index,
                last_term,
                transfer,
            } => self.handle_vote(
                state,
                candidate,
                (term, last_index, last_term),
                transfer,
                now,
                entropy,
            ),
            RaftMessage::VoteReply { term, granted } => {
                self.handle_vote_reply(state, from, term, granted, now, entropy)
            }
            RaftMessage::Append {
                term,
                leader,
                prev_index,
                prev_term,
                entries,
                commit,
                sent,
            } => self.handle_append(
                state,
                leader,
                term,
                (prev_index, prev_term),
                entries,
                (commit, sent),
                now,
                entropy,
            ),
            RaftMessage::AppendReply {
                term,
                ok,
                match_index,
                sent,
            } => self.handle_append_reply(state, from, term, (ok, match_index, sent), now, entropy),
            RaftMessage::InstallSnapshot {
                term,
                leader,
                snapshot_index,
                snapshot_term,
                voters,
                learners,
                data,
                sent,
            } => self.handle_install_snapshot(
                state,
                leader,
                term,
                (snapshot_index, snapshot_term),
                (voters, learners),
                (data, sent),
                now,
                entropy,
            ),
            RaftMessage::TimeoutNow { term, leader } => {
                let mut out = RaftOutput::default();
                // Only from the leader of our term, and only to a voter.
                if term == state.term
                    && state.leader == Some(leader)
                    && state.voters.contains(&self.node)
                    && state.role != Role::Leader
                {
                    self.start_election(state, now, entropy, &mut out, true);
                    self.drain_committed(state, now, entropy);
                }
                out
            }
        }
    }

    /// Campaign when the election timer fires; replicate when leading or
    /// retiring. A learner and a poisoned voter do neither.
    pub(crate) fn tick<E: Entropy>(&self, now: Instant, entropy: &E) -> Unsaved {
        let mut out = RaftOutput::default();
        let mut state = self.lock();
        let stopped = state.storage_failed;
        let retiring = matches!(state.role, Role::Retiring | Role::RetiringCandidate);
        if stopped || !(retiring || state.voters.contains(&self.node)) {
            return self.unsaved(stopped, out);
        }
        match state.role {
            Role::Retiring => self.replicate(&mut state, &mut out, now),
            Role::Follower | Role::Candidate | Role::RetiringCandidate
                if now >= state.election_deadline =>
            {
                self.start_election(&mut state, now, entropy, &mut out, false)
            }
            Role::Leader => {
                state.heard = Some(now);
                self.replicate(&mut state, &mut out, now)
            }
            _ => {}
        }
        self.drain_committed(&mut state, now, entropy);
        self.unsaved(stopped, out)
    }

    /// Campaign for the next term; `transfer` when invited by the leader.
    fn start_election<E: Entropy>(
        &self,
        state: &mut RaftState,
        now: Instant,
        entropy: &E,
        out: &mut RaftOutput,
        transfer: bool,
    ) {
        if state.role != Role::RetiringCandidate {
            state.role = Role::Candidate;
        }
        state.term += 1;
        state.voted_for = Some(self.node);
        state.leader = None;
        // Its own vote counts only while it is a voter (invariant #22).
        state.votes = state
            .voters
            .iter()
            .copied()
            .filter(|&voter| voter == self.node)
            .collect();
        self.save_term(state);
        self.rearm_election(state, now, entropy);
        if state.votes.len() >= state.quorum() {
            self.become_leader(state, out, now);
            return;
        }
        let request = RaftMessage::Vote {
            term: state.term,
            candidate: self.node,
            last_index: state.last_index(),
            last_term: state.term_at(state.last_index()),
            transfer,
        };
        for &voter in state.voters.iter().filter(|&&v| v != self.node) {
            out.messages.push((voter, request.clone()));
        }
    }

    fn become_leader(&self, state: &mut RaftState, out: &mut RaftOutput, now: Instant) {
        let retiring = state.role == Role::RetiringCandidate;
        state.heard = Some(now);
        state.acked.clear();
        state.lease_revoked = false;
        let next = state.last_index() + 1;
        let members: Vec<NodeId> = state.members().collect();
        state.next = members.iter().map(|&n| (n, next)).collect();
        state.matched = members.iter().map(|&n| (n, 0)).collect();
        // Back only to spread the commit it holds: it announces no election and
        // opens no term with an entry.
        if retiring {
            state.role = Role::Retiring;
            state.retired_at = now;
            return;
        }
        state.role = Role::Leader;
        state.leader = Some(self.node);
        out.elected = Some(state.term);
        let term = state.term;
        self.append_entry(
            state,
            RaftEntry {
                term,
                payload: EntryPayload::Noop,
            },
        );
        // A lone voter elects itself and commits with no message for the save to
        // hold back. Its vote and this entry are durable before the lock opens,
        // or a restart could win this term again.
        if state.quorum() == 1 && self.storage.flush() == StorageAck::Failed {
            self.wal_failed(state);
            out.elected = None;
            return;
        }
        self.replicate(state, out, now);
    }

    fn append_entry(&self, state: &mut RaftState, entry: RaftEntry) {
        let from = state.last_index();
        state.log.push(entry);
        self.storage.append(from, &state.log[state.log.len() - 1..]);
    }

    /// On the leader, append `payload` unless an identical one is still
    /// uncommitted, so re-proposing is idempotent. Returns whether it is in the
    /// log.
    ///
    /// A voter change is refused while another is uncommitted, and until an
    /// entry of this term has committed: the proposer retries. Voters apply a
    /// change on commit, so two pending changes let a follower's view trail the
    /// leader's by two, and those two sets need not share a quorum
    /// (actor-cluster §3.5). A command past [`MAX_COMMAND_BYTES`] is refused:
    /// it can come from any member, and a store that refused it would stop
    /// this voter for good.
    pub(crate) fn propose(&self, payload: EntryPayload) -> bool {
        if matches!(&payload, EntryPayload::App(command) if command.len() > MAX_COMMAND_BYTES) {
            return false;
        }
        let mut state = self.lock();
        if state.role != Role::Leader || state.storage_failed {
            return false;
        }
        let pending = state.suffix_from(state.commit + 1);
        if pending.iter().any(|e| e.payload == payload) {
            return true;
        }
        if payload.changes_voters()
            && (pending.iter().any(|e| e.payload.changes_voters())
                || state.term_at(state.commit) != state.term)
        {
            return false;
        }
        let term = state.term;
        self.append_entry(&mut state, RaftEntry { term, payload });
        // Durable before the lock opens: this leader counts itself toward the
        // entry's quorum, and any step may commit it.
        if self.storage.flush() == StorageAck::Failed {
            state.log.pop();
            self.wal_failed(&mut state);
            return false;
        }
        true
    }

    /// Compact the log through applied `index` against the caller's snapshot of
    /// it. No production caller yet; the install path it feeds is tested here.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn compact(&self, index: u64, snapshot: Vec<u8>) {
        let mut state = self.lock();
        if index <= state.snapshot_index || index > state.applied {
            return;
        }
        let term = state.term_at(index);
        self.storage.save_snapshot(index, term, &snapshot);
        // Durable before the prefix leaves memory, so a refusal leaves it whole.
        if self.storage.flush() == StorageAck::Failed {
            self.wal_failed(&mut state);
            return;
        }
        let slot = state.slot(index);
        state.log.drain(..=slot);
        state.snapshot_index = index;
        state.snapshot_term = term;
        state.snapshot = Some(snapshot);
    }

    /// Send each member what it misses (the snapshot, if that is behind the
    /// compacted prefix), then advance the commit index.
    fn replicate(&self, state: &mut RaftState, out: &mut RaftOutput, now: Instant) {
        let sent = now.as_nanos();
        let peers: Vec<NodeId> = state.members().filter(|&n| n != self.node).collect();
        for peer in peers {
            let next = state
                .next
                .get(&peer)
                .copied()
                .unwrap_or(state.last_index() + 1);
            let prev_index = next - 1;
            let message = if prev_index < state.snapshot_index {
                RaftMessage::InstallSnapshot {
                    term: state.term,
                    leader: self.node,
                    snapshot_index: state.snapshot_index,
                    snapshot_term: state.snapshot_term,
                    voters: state.voters.clone(),
                    learners: state.learners.clone(),
                    data: state.snapshot.clone().unwrap_or_default(),
                    sent,
                }
            } else {
                RaftMessage::Append {
                    term: state.term,
                    leader: self.node,
                    prev_index,
                    prev_term: state.term_at(prev_index),
                    entries: state.suffix_from(next).to_vec(),
                    commit: state.commit,
                    sent,
                }
            };
            out.messages.push((peer, message));
        }
        self.advance_commit(state);
    }

    /// Commit the highest entry of the current term a quorum of voters matched.
    /// The leader counts itself only while it is a voter: a leader that committed
    /// its own removal must not reach quorum on a phantom vote (invariant #22).
    fn advance_commit(&self, state: &mut RaftState) {
        let own = usize::from(state.voters.contains(&self.node));
        for index in (state.commit + 1..=state.last_index()).rev() {
            if state.term_at(index) != state.term {
                continue;
            }
            let matched = state
                .voters
                .iter()
                .filter(|&&v| {
                    v != self.node && state.matched.get(&v).copied().unwrap_or(0) >= index
                })
                .count();
            if own + matched >= state.quorum() {
                state.commit = index;
                break;
            }
        }
    }

    fn save_voters(&self, state: &RaftState) {
        self.storage.save_voters(&AppliedVoters {
            index: state.voters_index,
            voters: state.voters.clone(),
            removed: state.removed,
        });
    }

    /// Apply newly committed entries: voter changes here, application commands
    /// to `untaken`. A leader that commits its own removal retires.
    ///
    /// A new voter set is written here, so it is durable before any vote or
    /// campaign that counts it is announced. A replay skips the changes it already holds.
    fn drain_committed<E: Entropy>(&self, state: &mut RaftState, now: Instant, entropy: &E) {
        while state.applied < state.commit {
            state.applied += 1;
            let index = state.applied;
            let payload = state.log[state.slot(index)].payload.clone();
            if payload.changes_voters() && index <= state.voters_index {
                continue;
            }
            match payload {
                EntryPayload::AddVoter(node) if !state.voters.contains(&node) => {
                    if node == self.node {
                        state.removed = false;
                    }
                    state.voters.push(node);
                    state.voters.sort();
                    if state.role == Role::Leader {
                        let next = state.last_index() + 1;
                        state.next.entry(node).or_insert(next);
                        state.matched.entry(node).or_insert(0);
                    }
                    state.voters_index = index;
                    self.save_voters(state);
                }
                EntryPayload::RemoveVoter(node) => {
                    if node == self.node {
                        state.removed = true;
                    }
                    state.voters.retain(|&v| v != node);
                    state.next.remove(&node);
                    state.matched.remove(&node);
                    state.voters_index = index;
                    self.save_voters(state);
                    if node == self.node && state.role == Role::Leader {
                        state.role = Role::Retiring;
                        state.retired_at = now;
                        state.leader = None;
                        // A pending confirmation re-checks, and finds it lost.
                        state.wakers.clear();
                        self.finish_retiring(state, now, entropy);
                    }
                }
                EntryPayload::App(command) => {
                    state.untaken.push(Committed::Apply { index, command })
                }
                EntryPayload::Noop | EntryPayload::AddVoter(_) => {}
            }
        }
    }

    /// End a retirement once a quorum of the voters left has echoed a stamp
    /// later than the removal, and holds the removal: a voter whose log did not
    /// match echoes the stamp too, and learns nothing. The append carried the
    /// commit index, so those voters count the new set and can elect among
    /// themselves. Before that, each could need the vote of this node, which
    /// grants none.
    fn finish_retiring<E: Entropy>(&self, state: &mut RaftState, now: Instant, entropy: &E) {
        let since = state.retired_at.as_nanos();
        let told = state
            .voters
            .iter()
            .filter(|&voter| {
                state.acked.get(voter).is_some_and(|&sent| sent > since)
                    && state.matched.get(voter) >= Some(&state.voters_index)
            })
            .count();
        if state.role == Role::Retiring && (state.voters.is_empty() || told >= state.quorum()) {
            let term = state.term;
            self.become_follower(state, term, now, entropy);
        }
    }

    /// Grant iff the term is current, this node has not voted for another, and the
    /// candidate's log is as up to date. No check that this
    /// node is a voter: configurations apply on commit, so views lag, and refusing
    /// on a stale view can leave a group unable to elect. A candidate counts only
    /// the voters it asked, so this inflates no quorum.
    ///
    /// Within one election timeout of hearing a leader, an ordinary request is
    /// refused without adopting its term: that is the lease this node granted
    /// (actor-cluster §3.5.1). Only a candidate the leader invited is heard.
    fn handle_vote<E: Entropy>(
        &self,
        state: &mut RaftState,
        from: NodeId,
        (term, last_index, last_term): (u64, u64, u64),
        transfer: bool,
        now: Instant,
        entropy: &E,
    ) -> RaftOutput {
        let leased = state
            .heard
            .is_some_and(|heard| now < heard + self.election_timeout);
        if leased && !transfer {
            let mut out = RaftOutput::default();
            out.messages.push((
                from,
                RaftMessage::VoteReply {
                    term: state.term,
                    granted: false,
                },
            ));
            return out;
        }
        if term > state.term {
            self.follow_term(state, term, now, entropy);
        }
        let ours = (state.term_at(state.last_index()), state.last_index());
        let granted = !state.storage_failed
            && !state.removed
            && term == state.term
            && state.voted_for.is_none_or(|v| v == from)
            && (last_term, last_index) >= ours;
        if granted {
            state.voted_for = Some(from);
            self.save_term(state);
            self.rearm_election(state, now, entropy);
        }
        let mut out = RaftOutput::default();
        out.messages.push((
            from,
            RaftMessage::VoteReply {
                term: state.term,
                granted,
            },
        ));
        out
    }

    fn handle_vote_reply<E: Entropy>(
        &self,
        state: &mut RaftState,
        from: NodeId,
        term: u64,
        granted: bool,
        now: Instant,
        entropy: &E,
    ) -> RaftOutput {
        let mut out = RaftOutput::default();
        if term > state.term {
            self.follow_term(state, term, now, entropy);
            return out;
        }
        // A voter that kept its lower term has a leader, which tells the rest.
        if state.role == Role::RetiringCandidate && term < state.term && !granted {
            let own = state.term;
            self.become_follower(state, own, now, entropy);
            return out;
        }
        let standing = matches!(state.role, Role::Candidate | Role::RetiringCandidate);
        if standing && term == state.term && granted {
            state.votes.insert(from);
            if state.votes.len() >= state.quorum() {
                self.become_leader(state, &mut out, now);
            }
        }
        self.drain_committed(state, now, entropy);
        out
    }

    /// Adopt the leader, resolve conflicts by truncating, append, and follow its
    /// commit index. A poisoned node refuses out loud, so the leader stops
    /// counting it at once.
    #[allow(clippy::too_many_arguments)]
    fn handle_append<E: Entropy>(
        &self,
        state: &mut RaftState,
        from: NodeId,
        term: u64,
        (prev_index, prev_term): (u64, u64),
        entries: Vec<RaftEntry>,
        (commit, sent): (u64, u64),
        now: Instant,
        entropy: &E,
    ) -> RaftOutput {
        if term < state.term || state.storage_failed {
            return append_reply(state, from, false, 0, 0);
        }
        self.become_follower(state, term, now, entropy);
        state.leader = Some(from);
        state.heard = Some(now);
        // The prefix through the snapshot is committed, so it always matches.
        if prev_index >= state.snapshot_index
            && (prev_index > state.last_index() || state.term_at(prev_index) != prev_term)
        {
            let hint = state.last_index().min(prev_index.saturating_sub(1));
            return append_reply(state, from, false, hint, sent);
        }
        // `entries[i]` is index `prev_index + 1 + i`; find the first one new here.
        let mut new_from = entries.len();
        for (i, entry) in entries.iter().enumerate() {
            let index = prev_index + 1 + i as u64;
            if index <= state.snapshot_index {
                continue;
            }
            if index > state.last_index() {
                new_from = i;
                break;
            }
            if state.term_at(index) != entry.term {
                let slot = state.slot(index);
                state.log.truncate(slot);
                new_from = i;
                break;
            }
        }
        if new_from < entries.len() {
            let base = state.last_index();
            state.log.extend_from_slice(&entries[new_from..]);
            self.storage.append(base, &entries[new_from..]);
        }
        let match_index = (prev_index + entries.len() as u64).max(state.snapshot_index);
        state.commit = state.commit.max(commit.min(state.last_index()));
        self.drain_committed(state, now, entropy);
        append_reply(state, from, true, match_index, sent)
    }

    /// Install a snapshot that carries this node past its commit point: persist
    /// it, clear the stored log, adopt its membership, and hand it to the caller.
    #[allow(clippy::too_many_arguments)]
    fn handle_install_snapshot<E: Entropy>(
        &self,
        state: &mut RaftState,
        from: NodeId,
        term: u64,
        (index, index_term): (u64, u64),
        (voters, learners): (Vec<NodeId>, Vec<NodeId>),
        (data, sent): (Vec<u8>, u64),
        now: Instant,
        entropy: &E,
    ) -> RaftOutput {
        if term < state.term || state.storage_failed {
            return append_reply(state, from, false, 0, 0);
        }
        self.become_follower(state, term, now, entropy);
        state.leader = Some(from);
        state.heard = Some(now);
        if index > state.commit {
            // The voters first: a crash between the two writes then leaves a
            // committed set ahead of the log, never a log that lost its changes.
            // A replay can meet a snapshot older than the set already applied.
            if index >= state.voters_index {
                let was_voter = state.voters.contains(&self.node);
                (state.voters, state.learners) = normalize(voters, learners);
                state.voters_index = index;
                state.removed = !state.voters.contains(&self.node) && (state.removed || was_voter);
                self.save_voters(state);
            }
            self.storage.save_snapshot(index, index_term, &data);
            self.storage.append(index, &[]);
            state.log.clear();
            state.snapshot_index = index;
            state.snapshot_term = index_term;
            state.snapshot = Some(data.clone());
            state.commit = index;
            state.applied = index;
            state.untaken.push(Committed::Snapshot {
                index,
                snapshot: data,
            });
        }
        // Through the snapshot and no further: an entry held past it was
        // matched against no leader of this term.
        append_reply(state, from, true, index, sent)
    }

    fn handle_append_reply<E: Entropy>(
        &self,
        state: &mut RaftState,
        from: NodeId,
        term: u64,
        (ok, match_index, sent): (bool, u64, u64),
        now: Instant,
        entropy: &E,
    ) -> RaftOutput {
        let out = RaftOutput::default();
        if term > state.term {
            self.follow_term(state, term, now, entropy);
            return out;
        }
        if !matches!(state.role, Role::Leader | Role::Retiring) || term != state.term {
            return out;
        }
        // Accepted as this term's leader, a mismatch included: a lease grant.
        if sent > 0 {
            let acked = state.acked.entry(from).or_insert(0);
            *acked = (*acked).max(sent);
            for waker in state.wakers.drain(..) {
                let _ = waker.try_send(());
            }
        }
        if ok {
            state.matched.insert(from, match_index);
            state.next.insert(from, match_index + 1);
            self.advance_commit(state);
        } else {
            let next = state.next.entry(from).or_insert(1);
            *next = (*next - 1).clamp(1, match_index + 1);
        }
        self.drain_committed(state, now, entropy);
        self.finish_retiring(state, now, entropy);
        out
    }
}

/// Where a confirmation (actor-cluster §3.5.1) stands.
pub(crate) enum Confirmation {
    Confirmed,
    /// Wakes at the next acknowledgment, or closes on a change of role or term.
    Pending(async_channel::Receiver<()>),
    /// This node no longer leads in the term being confirmed.
    Lost,
}

fn append_reply(
    state: &RaftState,
    to: NodeId,
    ok: bool,
    match_index: u64,
    sent: u64,
) -> RaftOutput {
    RaftOutput {
        messages: vec![(
            to,
            RaftMessage::AppendReply {
                term: state.term,
                ok,
                match_index,
                sent,
            },
        )],
        ..RaftOutput::default()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;

    use super::*;

    const TIMEOUT: Duration = Duration::from_millis(100);
    const G: GroupId = GroupId(1);
    const N1: NodeId = NodeId::new(1);
    const N2: NodeId = NodeId::new(2);
    const N3: NodeId = NodeId::new(3);
    const N4: NodeId = NodeId::new(4);
    const N5: NodeId = NodeId::new(5);

    /// A per-node LCG, so nodes draw distinct jitter and votes do not split forever.
    struct TestEntropy(AtomicU64);

    impl Entropy for TestEntropy {
        fn next_u64(&self) -> u64 {
            let next = self
                .0
                .load(Ordering::Relaxed)
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0.store(next, Ordering::Relaxed);
            next
        }
    }

    fn entropy(seed: u64) -> TestEntropy {
        TestEntropy(AtomicU64::new(seed))
    }

    impl RaftGroup {
        /// [`RaftGroup::tick`], saved.
        fn ticked<E: Entropy>(&self, now: Instant, entropy: &E) -> RaftOutput {
            self.save(self.tick(now, entropy))
        }

        /// [`RaftGroup::handle`], saved.
        fn handled<E: Entropy>(
            &self,
            from: NodeId,
            message: RaftMessage,
            now: Instant,
            entropy: &E,
        ) -> RaftOutput {
            self.save(self.handle(from, message, now, entropy))
        }
    }

    /// One node's disk, shared by the stores of its groups: it holds a write
    /// from the first flush after it, until it is broken.
    #[derive(Default)]
    struct Disk {
        unsaved: Mutex<BTreeSet<GroupId>>,
        broken: AtomicBool,
        syncs: AtomicU64,
    }

    impl Disk {
        fn store(self: &Arc<Disk>, group: GroupId) -> Arc<DiskStore> {
            Arc::new(DiskStore {
                disk: Arc::clone(self),
                group,
                written: MemoryRaftStorage::new(),
            })
        }
    }

    struct DiskStore {
        disk: Arc<Disk>,
        group: GroupId,
        written: MemoryRaftStorage,
    }

    impl DiskStore {
        fn write(&self, write: impl FnOnce(&MemoryRaftStorage)) {
            write(&self.written);
            self.disk.unsaved.lock().unwrap().insert(self.group);
        }
    }

    impl RaftStorage for DiskStore {
        fn load(&self) -> PersistedRaft {
            self.written.load()
        }

        fn save_term_and_vote(&self, term: u64, voted_for: Option<NodeId>) {
            self.write(|store| store.save_term_and_vote(term, voted_for));
        }

        fn append(&self, from_index: u64, entries: &[RaftEntry]) {
            self.write(|store| store.append(from_index, entries));
        }

        fn save_snapshot(&self, index: u64, term: u64, data: &[u8]) {
            self.write(|store| store.save_snapshot(index, term, data));
        }

        fn save_voters(&self, voters: &AppliedVoters) {
            self.write(|store| store.save_voters(voters));
        }

        fn unsaved(&self) -> bool {
            self.disk.unsaved.lock().unwrap().contains(&self.group)
        }

        fn flush(&self) -> StorageAck {
            if self.failure().is_some() {
                return StorageAck::Failed;
            }
            if self.unsaved() {
                self.disk.unsaved.lock().unwrap().clear();
                self.disk.syncs.fetch_add(1, Ordering::Relaxed);
            }
            StorageAck::Persisted
        }

        fn failure(&self) -> Option<String> {
            let broken = self.disk.broken.load(Ordering::Relaxed);
            broken.then(|| "broken".into())
        }
    }

    /// `group` on `node` over `wal`, with heartbeats at a quarter of `timeout`.
    fn group_on(
        node: NodeId,
        group: GroupId,
        voters: &[NodeId],
        learners: &[NodeId],
        timeout: Duration,
        wal: Arc<dyn RaftStorage>,
    ) -> Arc<RaftGroup> {
        group_at(node, group, voters, learners, timeout, wal, Instant::ZERO)
    }

    fn group_at(
        node: NodeId,
        group: GroupId,
        voters: &[NodeId],
        learners: &[NodeId],
        timeout: Duration,
        wal: Arc<dyn RaftStorage>,
        now: Instant,
    ) -> Arc<RaftGroup> {
        let mut config = RaftConfig::new(Vec::new());
        config.election_timeout = timeout;
        config.heartbeat_interval = timeout / 4;
        config.clock_drift = timeout / 10;
        config.storage = Arc::new(move |_, _| Arc::clone(&wal));
        MultiRaft::new(node, &config)
            .create_group(group, voters.to_vec(), learners.to_vec(), now)
            .0
    }

    fn on_disk(voters: &[NodeId]) -> (Arc<RaftGroup>, Arc<Disk>) {
        let disk = Arc::new(Disk::default());
        let group = group_on(voters[0], G, voters, &[], TIMEOUT, disk.store(G));
        (group, disk)
    }

    type Queue = VecDeque<(NodeId, NodeId, GroupId, RaftMessage)>;

    /// Groups on several nodes, joined by a lossless network that can isolate one
    /// node, checking election safety on every step.
    struct Net {
        nodes: Vec<NodeId>,
        /// The founding voters and learners, which a restart opens a group with.
        founding: (Vec<NodeId>, Vec<NodeId>),
        stores: BTreeMap<(GroupId, NodeId), Arc<MemoryRaftStorage>>,
        groups: BTreeMap<(GroupId, NodeId), Arc<RaftGroup>>,
        entropy: BTreeMap<NodeId, TestEntropy>,
        now: Instant,
        isolated: BTreeSet<NodeId>,
        committed: BTreeMap<(GroupId, NodeId), Vec<Vec<u8>>>,
        snapshots: BTreeMap<NodeId, (u64, Vec<u8>)>,
        winners: BTreeMap<(GroupId, u64), NodeId>,
    }

    impl Net {
        fn new(ids: &[GroupId], voters: &[NodeId], learners: &[NodeId]) -> Net {
            let nodes: Vec<NodeId> = voters.iter().chain(learners).copied().collect();
            let mut groups = BTreeMap::new();
            let mut stores = BTreeMap::new();
            for &group in ids {
                for &node in &nodes {
                    let wal = Arc::new(MemoryRaftStorage::new());
                    stores.insert((group, node), Arc::clone(&wal));
                    groups.insert(
                        (group, node),
                        group_on(node, group, voters, learners, TIMEOUT, wal),
                    );
                }
            }
            let entropy = (1..)
                .zip(&nodes)
                .map(|(i, &node)| (node, entropy(i * 0x9e37_79b9)))
                .collect();
            Net {
                nodes,
                founding: (voters.to_vec(), learners.to_vec()),
                stores,
                groups,
                entropy,
                now: Instant::ZERO,
                isolated: BTreeSet::new(),
                committed: BTreeMap::new(),
                snapshots: BTreeMap::new(),
                winners: BTreeMap::new(),
            }
        }

        /// End `node`'s process and start another over its stores, with the
        /// founding set every opening is given.
        fn restart(&mut self, node: NodeId) {
            let (voters, learners) = self.founding.clone();
            for (&(group, at), store) in &self.stores {
                if at == node {
                    let wal = Arc::clone(store) as Arc<dyn RaftStorage>;
                    let raft = group_at(node, group, &voters, &learners, TIMEOUT, wal, self.now);
                    self.groups.insert((group, node), raft);
                }
            }
        }

        /// Remove `voter` through the leader, and run until that has committed.
        fn remove_voter(&mut self, group: GroupId, voter: NodeId) {
            let leader = self.group(group, self.leader(group).expect("a leader"));
            for _ in 0..10 {
                if !leader.has_voter(voter) {
                    return;
                }
                leader.propose(EntryPayload::RemoveVoter(voter));
                self.round();
            }
            panic!("the removal of {voter:?} never committed");
        }

        fn group(&self, group: GroupId, node: NodeId) -> Arc<RaftGroup> {
            Arc::clone(&self.groups[&(group, node)])
        }

        fn leader(&self, group: GroupId) -> Option<NodeId> {
            self.nodes
                .iter()
                .copied()
                .find(|&n| self.groups[&(group, n)].is_leader())
        }

        fn record(&mut self, group: GroupId, src: NodeId, out: RaftOutput, queue: &mut Queue) {
            if let Some(term) = out.elected {
                let winner = *self.winners.entry((group, term)).or_insert(src);
                assert_eq!(winner, src, "two leaders for {group:?} term {term}");
                // Lease safety (actor-cluster §3.5.1): no other node holds a
                // lease when a leader is elected. One clock, so no drift here.
                for &other in self.nodes.iter().filter(|&&n| n != src) {
                    let held = self.groups[&(group, other)].leased_term(self.now);
                    assert_eq!(
                        held, None,
                        "{other:?} leased {group:?} as {src:?} won {term}"
                    );
                }
            }
            for observation in self.groups[&(group, src)].take_committed() {
                match observation {
                    Committed::Apply { command, .. } => self
                        .committed
                        .entry((group, src))
                        .or_default()
                        .push(command),
                    Committed::Snapshot { index, snapshot } => {
                        self.snapshots.insert(src, (index, snapshot));
                    }
                }
            }
            queue.extend(out.messages.into_iter().map(|(to, m)| (src, to, group, m)));
        }

        /// Deliver `out`, and everything it causes, without moving the clock.
        fn settle(&mut self, group: GroupId, src: NodeId, out: RaftOutput) {
            let mut queue = Queue::new();
            self.record(group, src, out, &mut queue);
            self.deliver(queue);
        }

        fn deliver(&mut self, mut queue: Queue) {
            let mut steps = 0;
            while let Some((from, to, group, message)) = queue.pop_front() {
                steps += 1;
                assert!(steps < 100_000, "consensus did not settle");
                if self.isolated.contains(&from) || self.isolated.contains(&to) {
                    continue;
                }
                let out =
                    self.group(group, to)
                        .handled(from, message, self.now, &self.entropy[&to]);
                self.record(group, to, out, &mut queue);
            }
        }

        /// Advance 40 ms, tick everything, and deliver until quiet.
        fn round(&mut self) {
            self.now = self.now + Duration::from_millis(40);
            let mut queue = Queue::new();
            let groups: Vec<_> = self
                .groups
                .iter()
                .map(|(&k, g)| (k, Arc::clone(g)))
                .collect();
            for ((group, node), raft) in groups {
                let out = raft.ticked(self.now, &self.entropy[&node]);
                self.record(group, node, out, &mut queue);
            }
            self.deliver(queue);
        }

        /// Run rounds until every group in `ids` has a leader.
        fn elect(&mut self, ids: &[GroupId]) {
            for _ in 0..30 {
                if ids.iter().all(|&g| self.leader(g).is_some()) {
                    return;
                }
                self.round();
            }
            panic!("no leader elected");
        }

        fn propose(&self, group: GroupId, commands: &[&str]) {
            let leader = self.group(group, self.leader(group).expect("a leader"));
            for command in commands {
                assert!(leader.propose(EntryPayload::App(command.as_bytes().to_vec())));
            }
        }

        fn log(&self, group: GroupId, node: NodeId) -> Vec<Vec<u8>> {
            self.committed
                .get(&(group, node))
                .cloned()
                .unwrap_or_default()
        }
    }

    fn bytes(commands: &[&str]) -> Vec<Vec<u8>> {
        commands.iter().map(|c| c.as_bytes().to_vec()).collect()
    }

    #[test]
    fn two_groups_on_the_same_nodes_run_independently() {
        let (g1, g2) = (GroupId(1), GroupId(2));
        let mut net = Net::new(&[g1, g2], &[N1, N2, N3], &[]);
        net.elect(&[g1, g2]);
        net.propose(g1, &["g1-a", "g1-b"]);
        net.propose(g2, &["g2-x"]);
        for _ in 0..10 {
            net.round();
        }
        for node in [N1, N2, N3] {
            assert_eq!(net.log(g1, node), bytes(&["g1-a", "g1-b"]));
            assert_eq!(net.log(g2, node), bytes(&["g2-x"]));
        }
    }

    /// The `G × (R-1)` empty appends per heartbeat that `Frame::RaftHeartbeats`
    /// collapses to one frame per follower.
    #[test]
    fn a_tick_emits_one_empty_append_per_group_per_follower() {
        let ids: Vec<GroupId> = (1..=8).map(GroupId).collect();
        let mut net = Net::new(&ids, &[N1, N2, N3], &[]);
        net.elect(&ids);
        net.now = net.now + Duration::from_millis(40);
        let mut per_pair: BTreeMap<(NodeId, NodeId), usize> = BTreeMap::new();
        let mut led: BTreeMap<NodeId, usize> = BTreeMap::new();
        for &group in &ids {
            let leader = net.leader(group).expect("a leader");
            *led.entry(leader).or_default() += 1;
            let out = net
                .group(group, leader)
                .ticked(net.now, &net.entropy[&leader]);
            for (to, message) in out.messages {
                if matches!(&message, RaftMessage::Append { entries, .. } if entries.is_empty()) {
                    *per_pair.entry((leader, to)).or_default() += 1;
                }
            }
        }
        assert_eq!(per_pair.values().sum::<usize>(), ids.len() * 2);
        for ((leader, _), beats) in &per_pair {
            assert_eq!(*beats, led[leader]);
        }
        assert!(
            per_pair.values().any(|&n| n > 1),
            "no node leads two groups"
        );
    }

    /// The clock never moves past the handoff, so no election timer can have
    /// fired: only the invitation can move leadership.
    #[test]
    fn a_handoff_moves_leadership_without_an_election_timeout() {
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        net.elect(&[G]);
        net.propose(G, &["before"]);
        for _ in 0..5 {
            net.round();
        }
        let leader = net.leader(G).expect("a leader");
        let target = [N1, N2, N3]
            .into_iter()
            .find(|&n| n != leader)
            .expect("a peer");
        let (started, out) = net.group(G, leader).transfer_leadership(target);
        assert!(started);
        net.settle(G, leader, out);
        assert!(net.group(G, target).is_leader());
        assert!(!net.group(G, leader).is_leader());
        assert_eq!(net.log(G, target), bytes(&["before"]));
    }

    #[test]
    fn a_handoff_goes_only_to_a_caught_up_voter() {
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        assert!(!net.group(G, N1).transfer_leadership(N2).0, "no leader yet");
        net.elect(&[G]);
        let leader = net.group(G, net.leader(G).expect("a leader"));
        assert!(
            !leader.transfer_leadership(NodeId::new(99)).0,
            "not a voter"
        );
        assert!(!leader.transfer_leadership(leader.node).0, "itself");
        let lagging = [N1, N2, N3]
            .into_iter()
            .find(|&n| n != leader.node)
            .expect("a peer");
        net.isolated.insert(lagging);
        net.propose(G, &["missed"]);
        net.round();
        assert!(!leader.transfer_leadership(lagging).0, "a lagging voter");
    }

    /// A group opened over a compacted store hands back the snapshot: its
    /// commits resume past it, so a new follower of them needs the prefix.
    #[test]
    fn a_group_created_over_a_snapshot_returns_it() {
        let wal = Arc::new(MemoryRaftStorage::new());
        let mut config = RaftConfig::new(Vec::new());
        let store = Arc::clone(&wal);
        config.storage = Arc::new(move |_, _| Arc::clone(&store) as Arc<dyn RaftStorage>);
        let engine = MultiRaft::new(N1, &config);

        let (_, pristine) = engine.create_group(G, vec![N1], Vec::new(), Instant::ZERO);
        assert_eq!(pristine, None);

        wal.save_snapshot(3, 1, b"state");
        let (_, reloaded) = engine.create_group(G, vec![N1], Vec::new(), Instant::ZERO);
        assert_eq!(
            reloaded,
            Some(Committed::Snapshot {
                index: 3,
                snapshot: b"state".to_vec(),
            }),
        );
    }

    #[test]
    fn a_learner_replicates_but_never_leads() {
        let mut net = Net::new(&[G], &[N1, N2], &[N3]);
        net.elect(&[G]);
        net.propose(G, &["x", "y"]);
        for _ in 0..100 {
            net.round();
        }
        assert!(net.winners.values().all(|&w| w != N3), "the learner led");
        assert_eq!(net.log(G, N3), bytes(&["x", "y"]));
        assert_eq!(net.log(G, N1), bytes(&["x", "y"]));
    }

    /// The commit arithmetic itself, past the tick guard that keeps such a leader
    /// dormant (invariant #22).
    #[test]
    fn a_self_removed_leader_does_not_count_its_own_vote() {
        let raft = group_on(
            N1,
            G,
            &[N1, N2, N3],
            &[],
            TIMEOUT,
            Arc::new(MemoryRaftStorage::new()),
        );
        let mut state = raft.lock();
        state.role = Role::Leader;
        state.term = 5;
        state.voters = vec![N2, N3];
        state.log = vec![RaftEntry {
            term: 5,
            payload: EntryPayload::App(b"evict".to_vec()),
        }];
        state.matched.insert(N2, 1);
        state.matched.insert(N3, 0);
        raft.advance_commit(&mut state);
        assert_eq!(state.commit, 0, "committed on a phantom vote");
        state.voters = vec![N1, N2, N3];
        raft.advance_commit(&mut state);
        assert_eq!(state.commit, 1, "a voting leader's own vote counts");
    }

    /// Without the last appends, the voter left would hold the removal
    /// uncommitted, need the removed leader's vote, and never get it.
    #[test]
    fn a_leader_that_removes_itself_leaves_a_group_that_elects() {
        for (voters, down) in [(&[N1, N2][..], 0), (&[N1, N2, N3, N4][..], 1)] {
            let mut net = Net::new(&[G], voters, &[]);
            let removed = settled_leader(&mut net);
            let others = voters.iter().copied().filter(|&n| n != removed);
            net.isolated.extend(others.take(down));
            net.remove_voter(G, removed);
            assert!(!net.group(G, removed).is_leader(), "it leads nothing more");
            net.elect(&[G]);
            net.propose(G, &["after"]);
            for _ in 0..3 {
                net.round();
            }
            let successor = net.leader(G).expect("a leader");
            assert_ne!(successor, removed);
            assert_eq!(net.log(G, successor), bytes(&["after"]));
            assert_eq!(net.group(G, removed).lock().role, Role::Follower);
        }
    }

    #[test]
    fn a_leader_that_applied_its_own_removal_leads_nothing() {
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        let removed = settled_leader(&mut net);
        net.remove_voter(G, removed);
        let group = net.group(G, removed);
        assert_eq!(group.lock().role, Role::Retiring);
        assert_eq!(group.leader_hint(), None);
        assert_eq!(group.leased_term(net.now), None);
        assert!(!group.propose(EntryPayload::App(b"late".to_vec())));
        net.round();
        assert_eq!(group.lock().role, Role::Follower, "a quorum was told");
    }

    /// Cut off as the removal commits, the voter left campaigns at higher and
    /// higher terms, which the removed leader's appends are too old for.
    #[test]
    fn a_removed_leader_finishes_after_a_partition_outlasts_an_election() {
        for voters in [&[N1, N2][..], &[N1, N2, N3]] {
            let mut net = Net::new(&[G], voters, &[]);
            let removed = settled_leader(&mut net);
            net.remove_voter(G, removed);
            net.isolated.insert(removed);
            for _ in 0..20 {
                net.round();
            }
            net.isolated.clear();
            for _ in 0..30 {
                net.round();
            }
            let successor = net.leader(G).expect("a leader");
            assert_ne!(successor, removed);
            for &voter in voters.iter().filter(|&&n| n != removed) {
                assert!(!net.group(G, voter).has_voter(removed), "{voter:?}");
            }
            assert_eq!(net.group(G, removed).lock().role, Role::Follower);
            let term = net.group(G, successor).term();
            for _ in 0..30 {
                net.round();
            }
            assert_eq!(net.group(G, successor).term(), term, "undisturbed");
        }
    }

    #[test]
    fn a_retiring_leader_does_not_count_a_voter_whose_log_did_not_match() {
        let raft = leading_term_5(&[5, 5]);
        let mut state = raft.lock();
        state.log[1].payload = EntryPayload::RemoveVoter(N1);
        state.commit = 2;
        raft.drain_committed(&mut state, Instant::ZERO, &entropy(1));
        drop(state);
        let answer = |voter, ok, match_index| {
            let reply = RaftMessage::AppendReply {
                term: 5,
                ok,
                match_index,
                sent: 1,
            };
            raft.handled(voter, reply, Instant::ZERO, &entropy(1));
            raft.lock().role
        };
        assert_eq!(answer(N2, true, 2), Role::Retiring);
        assert_eq!(answer(N3, false, 1), Role::Retiring);
        assert_eq!(answer(N3, true, 2), Role::Follower);
    }

    #[test]
    fn a_leader_refuses_a_command_no_store_would_take() {
        let raft = leading_term_5(&[5]);
        let command = |len| EntryPayload::App(vec![0; len]);
        assert!(!raft.propose(command(MAX_COMMAND_BYTES + 1)));
        assert_eq!(raft.lock().log.len(), 1);
        assert!(raft.propose(command(MAX_COMMAND_BYTES)));
    }

    #[test]
    fn a_leader_hears_a_quorum_only_while_one_answers() {
        let mut net = Net::new(&[G], &[N1, N2], &[]);
        let leader = settled_leader(&mut net);
        let group = net.group(G, leader);
        let peer = if leader == N1 { N2 } else { N1 };
        assert!(group.hears_quorum(net.now));
        assert!(!net.group(G, peer).hears_quorum(net.now), "a follower");
        // A handoff that fails costs the lease, not the contact.
        assert!(group.transfer_leadership(peer).0);
        assert!(group.hears_quorum(net.now));
        net.isolated.insert(peer);
        for _ in 0..3 {
            net.round();
        }
        assert!(group.is_leader() && !group.hears_quorum(net.now));
    }

    /// N1 leading term 5 over three voters, holding one entry per term in
    /// `terms`, the first of them committed.
    fn leading_term_5(terms: &[u64]) -> Arc<RaftGroup> {
        let raft = group_on(
            N1,
            G,
            &[N1, N2, N3],
            &[],
            TIMEOUT,
            Arc::new(MemoryRaftStorage::new()),
        );
        let mut state = raft.lock();
        state.role = Role::Leader;
        state.leader = Some(N1);
        state.term = 5;
        state.log = terms
            .iter()
            .map(|&term| RaftEntry {
                term,
                payload: EntryPayload::Noop,
            })
            .collect();
        state.commit = 1;
        state.applied = 1;
        drop(state);
        raft
    }

    /// Two removals in flight let a follower still counting the founding set
    /// win the term the leader won alone: the sets were two changes apart and
    /// shared no quorum.
    #[test]
    fn a_leader_takes_one_voter_change_at_a_time() {
        let raft = leading_term_5(&[5]);
        assert!(raft.propose(EntryPayload::RemoveVoter(N2)));
        assert!(!raft.propose(EntryPayload::RemoveVoter(N3)), "one pending");
        assert!(raft.propose(EntryPayload::RemoveVoter(N2)), "re-proposed");
        assert!(raft.propose(EntryPayload::App(b"write".to_vec())));
        assert_eq!(raft.lock().log.len(), 3);

        raft.lock().commit = 2;
        assert!(raft.propose(EntryPayload::RemoveVoter(N3)), "committed");
    }

    #[test]
    fn a_new_leader_changes_no_voter_before_its_term_commits() {
        let raft = leading_term_5(&[4, 5]);
        assert!(!raft.propose(EntryPayload::RemoveVoter(N3)));
        assert!(raft.propose(EntryPayload::App(b"write".to_vec())));
        raft.lock().commit = 2;
        assert!(raft.propose(EntryPayload::RemoveVoter(N3)));
    }

    /// A learner partitioned while the leader compacts comes back behind the
    /// compacted prefix, and catches up by one snapshot rather than the log.
    #[test]
    fn a_compacted_leader_catches_up_a_lagging_replica_by_snapshot() {
        const WRITES: usize = 30;
        let mut net = Net::new(&[G], &[N1, N2], &[N3]);
        net.isolated.insert(N3);
        net.elect(&[G]);
        let writes: Vec<String> = (0..WRITES).map(|i| format!("e{i}")).collect();
        net.propose(G, &writes.iter().map(String::as_str).collect::<Vec<_>>());
        for _ in 0..5 {
            net.round();
        }
        let leader = net.group(G, net.leader(G).expect("a leader"));
        let commit = leader.lock().commit;
        assert!(commit > WRITES as u64);
        leader.compact(commit, b"shard-snapshot".to_vec());
        assert!(leader.lock().log.len() < WRITES, "the log stays bounded");

        net.isolated.clear();
        for _ in 0..5 {
            net.round();
        }
        assert_eq!(
            net.snapshots.get(&N3),
            Some(&(commit, b"shard-snapshot".to_vec()))
        );
        assert_eq!(net.group(G, N3).lock().commit, leader.lock().commit);
    }

    /// A follower's entries past the snapshot can conflict with the leader's:
    /// acknowledging them would commit what it does not hold.
    #[test]
    fn a_snapshot_reply_acknowledges_only_the_snapshot() {
        let wal = Arc::new(MemoryRaftStorage::new());
        let stale = |tag| RaftEntry {
            term: 1,
            payload: EntryPayload::App(vec![tag]),
        };
        wal.save_term_and_vote(1, None);
        wal.append(0, &[stale(1), stale(2), stale(3)]);
        let follower = group_on(N2, G, &[N1, N2, N3], &[], TIMEOUT, wal);
        let entropy = entropy(1);
        // Committed through 1, so a snapshot of index 1 has nothing to install.
        let commit = RaftMessage::Append {
            term: 1,
            leader: N1,
            prev_index: 1,
            prev_term: 1,
            entries: Vec::new(),
            commit: 1,
            sent: 1,
        };
        follower.handled(N1, commit, Instant::ZERO, &entropy);
        let install = RaftMessage::InstallSnapshot {
            term: 2,
            leader: N3,
            snapshot_index: 1,
            snapshot_term: 1,
            voters: vec![N1, N2, N3],
            learners: Vec::new(),
            data: b"state".to_vec(),
            sent: 2,
        };
        let out = follower.handled(N3, install, Instant::ZERO, &entropy);
        assert!(matches!(
            out.messages[..],
            [(
                N3,
                RaftMessage::AppendReply {
                    ok: true,
                    match_index: 1,
                    ..
                }
            )]
        ));
    }

    #[test]
    fn a_pristine_group_campaigns_before_the_election_timeout() {
        let timeout = Duration::from_secs(20);
        let raft = group_on(
            N1,
            G,
            &[N1],
            &[],
            timeout,
            Arc::new(MemoryRaftStorage::new()),
        );
        let heartbeat = timeout / 4;
        assert!(
            raft.ticked(Instant::ZERO + heartbeat, &entropy(3))
                .elected
                .is_none()
        );
        assert!(
            raft.ticked(Instant::ZERO + (timeout - heartbeat), &entropy(3))
                .elected
                .is_some()
        );
    }

    /// A restarted voter rejoins a group that has a leader: its timer has a job.
    #[test]
    fn a_group_with_persisted_state_waits_the_full_timeout() {
        let timeout = Duration::from_secs(20);
        let wal = Arc::new(MemoryRaftStorage::new());
        wal.save_term_and_vote(7, Some(N2));
        let raft = group_on(N1, G, &[N1], &[], timeout, wal);
        let early = Instant::ZERO + (timeout - Duration::from_millis(1));
        assert!(raft.ticked(early, &entropy(5)).elected.is_none());
        assert!(
            raft.ticked(Instant::ZERO + timeout, &entropy(5))
                .elected
                .is_some()
        );
    }

    /// Each voter gets a slot of its own inside one timeout, or the first
    /// campaigns would tie; and different groups put different voters first.
    #[test]
    fn the_first_campaign_is_staggered_per_group() {
        let timeout = Duration::from_secs(20);
        let heartbeat = Duration::from_secs(4);
        let voters: Vec<NodeId> = (1..=5).map(NodeId::new).collect();
        for group in [GroupId(0), GroupId(1), GroupId(7711844766215661656)] {
            let delays: BTreeSet<Duration> = voters
                .iter()
                .map(|&n| first_election_delay(group, n, &voters, timeout, heartbeat))
                .collect();
            assert_eq!(delays.len(), voters.len());
            assert!(delays.iter().all(|&d| d <= timeout));
        }
        let firsts: BTreeSet<NodeId> = (0..64)
            .map(|g| {
                *voters[..3]
                    .iter()
                    .min_by_key(|&&n| {
                        first_election_delay(GroupId(g), n, &voters[..3], timeout, heartbeat)
                    })
                    .expect("a voter")
            })
            .collect();
        assert_eq!(firsts.len(), 3, "every voter leads some group first");
    }

    // The leader lease (actor-cluster §3.5.1).

    /// The node leading `G`, after a few rounds so every follower has answered.
    fn settled_leader(net: &mut Net) -> NodeId {
        net.elect(&[G]);
        for _ in 0..3 {
            net.round();
        }
        net.leader(G).expect("a leader")
    }

    #[test]
    fn a_leader_holds_its_lease_while_a_quorum_answers() {
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        let leader = settled_leader(&mut net);
        let term = net.group(G, leader).term();
        assert_eq!(net.group(G, leader).leased_term(net.now), Some(term));
        for &follower in [N1, N2, N3].iter().filter(|&&n| n != leader) {
            assert_eq!(net.group(G, follower).leased_term(net.now), None);
        }
    }

    #[test]
    fn an_isolated_leader_loses_its_lease_before_a_successor_wins() {
        // `record` asserts the safety half at the election; this pins that the
        // lease ends on its own, within the lease period of the last answer.
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        let leader = settled_leader(&mut net);
        let old = net.group(G, leader);
        let answered = net.now;
        net.isolated.insert(leader);
        let period = TIMEOUT - TIMEOUT / 10;
        assert!(old.leased_term(net.now).is_some());
        while net.now < answered + period {
            net.round();
        }
        assert_eq!(
            old.leased_term(net.now),
            None,
            "the lease outlived its period"
        );
        for _ in 0..30 {
            net.round();
            if net.leader(G).is_some_and(|n| n != leader) {
                break;
            }
        }
        let successor = net.leader(G).filter(|&n| n != leader);
        assert!(successor.is_some(), "the majority elected no one");
        assert!(
            old.is_leader(),
            "isolated, the old leader has heard of no newer term"
        );
        assert_eq!(old.leased_term(net.now), None);
    }

    #[test]
    fn a_voter_inside_a_lease_refuses_an_ordinary_vote_without_adopting_its_term() {
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        let leader = settled_leader(&mut net);
        let [voter, candidate] = <[NodeId; 2]>::try_from(
            [N1, N2, N3]
                .into_iter()
                .filter(|&n| n != leader)
                .collect::<Vec<_>>(),
        )
        .expect("two followers");
        let group = net.group(G, voter);
        let term = group.term();
        let ask = |transfer: bool, now: Instant| {
            group.handled(
                candidate,
                RaftMessage::Vote {
                    term: term + 1,
                    candidate,
                    last_index: 100,
                    last_term: term + 1,
                    transfer,
                },
                now,
                &entropy(3),
            )
        };
        let granted = |out: RaftOutput| {
            matches!(
                out.messages[0].1,
                RaftMessage::VoteReply { granted: true, .. }
            )
        };
        assert!(!granted(ask(false, net.now)));
        assert_eq!(group.term(), term, "a refused vote adopts no term");
        assert!(granted(ask(false, net.now + TIMEOUT)), "the grant expires");
    }

    #[test]
    fn a_handoff_ends_the_old_leaders_lease_and_the_invited_voter_wins_inside_it() {
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        let leader = settled_leader(&mut net);
        let old = net.group(G, leader);
        assert!(old.leased_term(net.now).is_some());
        let target = [N1, N2, N3]
            .into_iter()
            .find(|&n| n != leader)
            .expect("a peer");
        let (started, out) = old.transfer_leadership(target);
        assert!(started);
        assert_eq!(
            old.leased_term(net.now),
            None,
            "the invitation ends the lease"
        );
        // Every voter heard the old leader this instant, so only the
        // invitation's flag can carry the election.
        net.settle(G, leader, out);
        assert!(net.group(G, target).is_leader());
    }

    #[test]
    fn a_failed_handoff_leaves_the_leader_without_a_lease_for_its_term() {
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        let leader = settled_leader(&mut net);
        let old = net.group(G, leader);
        let target = [N1, N2, N3]
            .into_iter()
            .find(|&n| n != leader)
            .expect("a peer");
        // The invitation is lost.
        let (started, _lost) = old.transfer_leadership(target);
        assert!(started);
        for _ in 0..3 {
            net.round();
        }
        assert!(old.is_leader());
        assert_eq!(old.leased_term(net.now), None);
    }

    #[test]
    fn a_confirmation_needs_a_quorum_to_answer_after_it_began() {
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        let leader = settled_leader(&mut net);
        let group = net.group(G, leader);
        net.now = net.now + Duration::from_millis(5);
        let since = net.now;
        let (term, out) = group.begin_confirm(since).expect("leading");
        assert!(matches!(
            group.confirm_status(term, since),
            Confirmation::Pending(_)
        ));
        net.settle(G, leader, out);
        assert!(matches!(
            group.confirm_status(term, since),
            Confirmation::Confirmed
        ));
        // A round no one answers stays pending, and a lost term reports so.
        net.now = net.now + Duration::from_millis(5);
        let later = net.now;
        let (_, unanswered) = group.begin_confirm(later).expect("leading");
        drop(unanswered);
        let Confirmation::Pending(wait) = group.confirm_status(term, later) else {
            panic!("confirmed without an answer");
        };
        let mut state = group.lock();
        group.become_follower(&mut state, term + 1, later, &entropy(5));
        drop(state);
        assert!(wait.try_recv().is_err() && wait.is_closed());
        assert!(matches!(
            group.confirm_status(term, later),
            Confirmation::Lost
        ));
    }

    #[test]
    fn a_voter_that_applied_its_own_removal_grants_no_vote() {
        // A leader that removes itself applies the removal; a voter that holds
        // it uncommitted still counts the old set, with a log no longer than
        // the removed node's, so a grant would elect it beside the new set's
        // leader.
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        let removed = settled_leader(&mut net);
        assert!(
            net.group(G, removed)
                .propose(EntryPayload::RemoveVoter(removed))
        );
        for _ in 0..3 {
            net.round();
        }
        let group = net.group(G, removed);
        assert!(!group.has_voter(removed), "the removal applied");
        assert!(!group.is_leader());
        let other = [N1, N2, N3]
            .into_iter()
            .find(|&n| n != removed)
            .expect("a peer");
        let later = net.now + TIMEOUT * 2;
        let out = group.handled(
            other,
            RaftMessage::Vote {
                term: group.term() + 1,
                candidate: other,
                last_index: 1000,
                last_term: group.term() + 1,
                transfer: false,
            },
            later,
            &entropy(13),
        );
        assert!(matches!(
            out.messages[0].1,
            RaftMessage::VoteReply { granted: false, .. }
        ));
    }

    /// Five founding voters shrunk one at a time to the leader and one other:
    /// the net, that pair, and the three removed, last removed first.
    fn shrunk_to_two() -> (Net, [NodeId; 2], [NodeId; 3]) {
        let all = [N1, N2, N3, N4, N5];
        let mut net = Net::new(&[G], &all, &[]);
        let leader = settled_leader(&mut net);
        let others: Vec<NodeId> = all.into_iter().filter(|&n| n != leader).collect();
        for &voter in others[1..].iter().rev() {
            net.remove_voter(G, voter);
        }
        net.round();
        (net, [leader, others[0]], [others[1], others[2], others[3]])
    }

    /// The removed voters hold each other's votes under the founding set, so a
    /// restart that forgot the removals elects one of them beside the leader of
    /// the current set. `Net::record` checks for that on every election.
    #[test]
    fn removed_voters_that_restart_elect_no_second_leader() {
        let (mut net, [leader, _], removed) = shrunk_to_two();
        for node in removed {
            net.restart(node);
        }
        for _ in 0..50 {
            net.round();
        }
        for node in removed {
            assert!(!net.group(G, node).is_leader(), "{node:?} leads");
        }
        assert!(net.group(G, leader).is_leader());
    }

    /// The current set has its quorum, and the founding set does not.
    #[test]
    fn a_shrunk_group_elects_after_all_its_voters_restart() {
        let (mut net, kept, removed) = shrunk_to_two();
        net.isolated.extend(removed);
        for node in kept {
            net.restart(node);
            assert_eq!(net.group(G, node).voters().len(), 2, "{node:?} forgot");
        }
        net.elect(&[G]);
        net.propose(G, &["after"]);
        for _ in 0..3 {
            net.round();
        }
        for node in kept {
            assert_eq!(net.log(G, node), bytes(&["after"]));
        }
    }

    /// A restart replays the log from its start, over a set that already holds
    /// its voter changes: a node removed and added back must not flicker.
    #[test]
    fn a_replay_skips_the_voter_changes_already_applied() {
        let mut net = Net::new(&[G], &[N1, N2, N3], &[]);
        let leader = settled_leader(&mut net);
        let readded = [N1, N2, N3]
            .into_iter()
            .find(|&n| n != leader)
            .expect("a peer");
        net.remove_voter(G, readded);
        net.group(G, leader)
            .propose(EntryPayload::AddVoter(readded));
        for _ in 0..3 {
            net.round();
        }
        for node in [N1, N2, N3] {
            net.restart(node);
        }
        for _ in 0..30 {
            for node in [N1, N2, N3] {
                assert_eq!(net.group(G, node).voters(), [N1, N2, N3], "{node:?}");
            }
            net.round();
        }
        assert!(net.leader(G).is_some());
    }

    #[test]
    fn a_voter_that_cannot_persist_its_voter_set_stops_voting() {
        let (voter, disk) = on_disk(&[N1, N2]);
        let append = |prev_index, payload: Option<EntryPayload>, commit| RaftMessage::Append {
            term: 1,
            leader: N2,
            prev_index,
            prev_term: prev_index,
            entries: payload
                .map(|payload| RaftEntry { term: 1, payload })
                .into_iter()
                .collect(),
            commit,
            sent: 1,
        };
        let add = append(0, Some(EntryPayload::AddVoter(N3)), 0);
        voter.handled(N2, add, Instant::ZERO, &entropy(17));
        disk.broken.store(true, Ordering::Relaxed);
        let commit = append(1, None, 1);
        let out = voter.handled(N2, commit, Instant::ZERO, &entropy(17));
        assert!(out.messages.is_empty(), "it answered for a set it may lose");
        let state = voter.lock();
        assert!(state.storage_failed);
        assert_eq!(state.role, Role::Follower);
    }

    #[test]
    fn a_restarted_voter_grants_no_ordinary_vote_for_one_timeout() {
        let wal: Arc<dyn RaftStorage> = Arc::new(MemoryRaftStorage::new());
        wal.save_term_and_vote(3, None);
        let group = group_on(N1, G, &[N1, N2, N3], &[], TIMEOUT, Arc::clone(&wal));
        let ask = |now: Instant| {
            group.handled(
                N2,
                RaftMessage::Vote {
                    term: 4,
                    candidate: N2,
                    last_index: 0,
                    last_term: 0,
                    transfer: false,
                },
                now,
                &entropy(9),
            )
        };
        let granted = |out: RaftOutput| {
            matches!(
                out.messages[0].1,
                RaftMessage::VoteReply { granted: true, .. }
            )
        };
        assert!(!granted(ask(Instant::ZERO)));
        assert!(granted(ask(Instant::ZERO + TIMEOUT)));
    }

    // The failed-persistence policy (actor-cluster §5.4.3 item 2).

    /// The vote that was not saved is never announced, and every later one is
    /// refused.
    #[test]
    fn a_voter_that_cannot_persist_grants_no_vote() {
        let (voter, disk) = on_disk(&[N1, N2, N3]);
        let ask = |candidate, term| {
            let vote = RaftMessage::Vote {
                term,
                candidate,
                last_index: 0,
                last_term: 0,
                transfer: false,
            };
            let out = voter.handled(candidate, vote, Instant::ZERO, &entropy(7));
            out.messages
                .first()
                .map(|(_, reply)| matches!(reply, RaftMessage::VoteReply { granted: true, .. }))
        };
        assert_eq!(ask(N2, 1), Some(true));
        disk.broken.store(true, Ordering::Relaxed);
        assert_eq!(ask(N3, 2), None);
        assert_eq!(ask(N2, 3), Some(false));
    }

    #[test]
    fn a_poisoned_replica_refuses_appends_out_loud() {
        let (follower, wal) = on_disk(&[N1, N2, N3]);
        let entries = vec![RaftEntry {
            term: 1,
            payload: EntryPayload::Noop,
        }];
        let ok = |out: RaftOutput| {
            out.messages
                .first()
                .map(|(_, reply)| matches!(reply, RaftMessage::AppendReply { ok: true, .. }))
        };
        let append = |prev: u64| RaftMessage::Append {
            term: 1,
            leader: N2,
            prev_index: prev,
            prev_term: prev,
            entries: entries.clone(),
            commit: 0,
            sent: 1,
        };
        let answer = |prev| {
            let out = follower.handled(N2, append(prev), Instant::ZERO, &entropy(11));
            ok(out)
        };
        assert_eq!(answer(0), Some(true));
        wal.broken.store(true, Ordering::Relaxed);
        assert_eq!(answer(1), None, "the entry it could not save");
        assert_eq!(answer(1), Some(false));
    }

    /// Its own vote elects a lone voter, so nothing stands between a vote it could
    /// not save and its lead.
    #[test]
    fn a_lone_voter_that_cannot_save_its_vote_does_not_lead() {
        let (voter, wal) = on_disk(&[N1]);
        wal.broken.store(true, Ordering::Relaxed);
        let out = voter.ticked(Instant::ZERO + TIMEOUT, &entropy(23));
        assert!(out.elected.is_none() && out.messages.is_empty());
        assert!(!voter.is_leader());
    }

    /// The term stops where the failure was found: a node spinning its term while
    /// unable to persist would force elections on every peer it later reached.
    #[test]
    fn a_poisoned_voter_never_campaigns() {
        let (voter, wal) = on_disk(&[N1, N2, N3]);
        wal.broken.store(true, Ordering::Relaxed);
        for i in 1..=20 {
            assert!(
                voter
                    .ticked(Instant::ZERO + TIMEOUT * i, &entropy(13))
                    .messages
                    .is_empty()
            );
        }
        assert!(!voter.is_leader());
        assert_eq!(voter.term(), 1);
    }

    #[test]
    fn a_leader_that_cannot_persist_drops_the_entry_and_steps_down() {
        let (leader, wal) = on_disk(&[N1]);
        assert!(
            leader
                .ticked(Instant::ZERO + TIMEOUT, &entropy(17))
                .elected
                .is_some()
        );
        let commit = leader.lock().commit;
        wal.broken.store(true, Ordering::Relaxed);
        assert!(!leader.propose(EntryPayload::App(vec![1, 2, 3])));
        assert!(!leader.is_leader());
        assert_eq!(leader.lock().commit, commit);
    }

    // Saving in batches (actor-cluster §3.4).

    /// A vote, a campaign, or an acknowledged entry that left before its write
    /// was durable is a promise a crash forgets.
    #[test]
    fn a_step_that_wrote_waits_for_its_flush() {
        let (voter, disk) = on_disk(&[N1, N2, N3]);
        let campaign = voter.tick(Instant::ZERO + TIMEOUT, &entropy(3));
        assert!(campaign.pending());
        assert_eq!(disk.syncs.load(Ordering::Relaxed), 0);
        assert_eq!(voter.save(campaign).messages.len(), 2);
        assert_eq!(disk.syncs.load(Ordering::Relaxed), 1);

        let refusal = RaftMessage::VoteReply {
            term: 1,
            granted: false,
        };
        let step = voter.handle(N2, refusal, Instant::ZERO + TIMEOUT, &entropy(3));
        assert!(!step.pending(), "it wrote nothing");
    }

    /// Between a step and its save another task can fail the store: what the
    /// step promised must still not leave.
    #[test]
    fn a_store_that_fails_before_the_save_takes_the_vote_back() {
        let (voter, disk) = on_disk(&[N1, N2, N3]);
        let vote = RaftMessage::Vote {
            term: 1,
            candidate: N2,
            last_index: 0,
            last_term: 0,
            transfer: false,
        };
        let step = voter.handle(N2, vote, Instant::ZERO, &entropy(5));
        disk.broken.store(true, Ordering::Relaxed);
        voter.wal_failed(&mut voter.lock());
        assert!(voter.save(step).messages.is_empty());
    }

    /// Each group's save took a sync of its own, one after another. On a slow
    /// disk that outlasted the election timeout, so every election expired
    /// before its votes were asked for, and all of them began again for good.
    #[test]
    fn an_election_of_every_group_at_once_takes_one_sync() {
        const GROUPS: u64 = 200;
        let disk = Arc::new(Disk::default());
        let mut config = RaftConfig::new(vec![N1, N2, N3]);
        config.election_timeout = TIMEOUT;
        config.heartbeat_interval = TIMEOUT / 4;
        let shared = Arc::clone(&disk);
        config.storage = Arc::new(move |group, _| shared.store(group));
        let engine = MultiRaft::new(N1, &config);
        for id in 0..GROUPS {
            engine.create_group(GroupId(id), vec![N1, N2, N3], Vec::new(), Instant::ZERO);
        }
        let outputs = engine.tick_all(Instant::ZERO + TIMEOUT * 2, &entropy(7));
        let standing = outputs.iter().filter(|(_, out)| out.messages.len() == 2);
        assert_eq!(standing.count() as u64, GROUPS);
        assert_eq!(disk.syncs.load(Ordering::Relaxed), 1);
    }
}
