//! The membership view (actor-cluster §5, §6): each member's state, reachability,
//! incarnation, and authority stamp, with the merge rule every mode shares. The
//! mode (actor-cluster §5.4) decides who writes it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::Entropy;
use actor::Event;
use actor::EventSink;
use actor::Instant;
use actor::NodeId;
use serde::Deserialize;
use serde::Serialize;

use crate::raft::RaftConfig;
use crate::registry::RegistryClient;

/// How long a member stays down before it becomes a tombstone, and how long the
/// tombstone stays before it is pruned: long enough for each to spread.
const TOMBSTONE_AFTER: Duration = Duration::from_secs(30);
const PRUNE_AFTER: Duration = Duration::from_secs(30);

/// A member's state (actor-cluster §5.1). The declaration order is the wire format.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum MemberStatus {
    Joining,
    Up,
    /// The reversible cordon. It shares up's rank, so the authority stamp alone
    /// orders moves in and out of it.
    Draining,
    Leaving,
    Down,
    Removed,
}

impl MemberStatus {
    /// The rank on the ladder; the higher wins a merge at equal stamp.
    fn rank(self) -> u8 {
        match self {
            MemberStatus::Joining => 0,
            MemberStatus::Up | MemberStatus::Draining => 1,
            MemberStatus::Leaving => 2,
            MemberStatus::Down => 3,
            MemberStatus::Removed => 4,
        }
    }

    fn is_terminal(self) -> bool {
        matches!(self, MemberStatus::Down | MemberStatus::Removed)
    }
}

/// The detector's verdict (actor-cluster §6), ordered by severity: at equal
/// incarnation the more severe claim wins.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub enum Reachability {
    Reachable,
    Suspect,
    Unreachable,
}

/// How an unreachable member becomes down. Conservative never downs it, so a
/// partition alone evicts no one (invariant #16).
#[derive(Clone, Copy, Debug)]
pub enum DowningPolicy {
    Conservative,
    Timeout(Duration),
}

/// The detector's parameters (actor-cluster §6).
#[derive(Clone, Copy, Debug)]
pub struct SwimConfig {
    pub probe_interval: Duration,
    pub rtt: Duration,
    /// Scaled by `log2` of the cluster size.
    pub suspect_timeout: Duration,
    /// Helpers asked to probe indirectly; `0` disables indirect probing.
    pub indirect_count: usize,
}

impl Default for SwimConfig {
    fn default() -> Self {
        SwimConfig {
            probe_interval: Duration::from_secs(1),
            rtt: Duration::from_millis(200),
            suspect_timeout: Duration::from_secs(3),
            indirect_count: 3,
        }
    }
}

/// Registry-based mode (actor-cluster §5.4.2). The detector only observes.
#[derive(Clone)]
pub struct RegistryMode {
    pub swim: SwimConfig,
    pub client: Arc<dyn RegistryClient>,
    pub sync_interval: Duration,
}

/// Leader-based mode (actor-cluster §5.4.3). The control group's leader commits every
/// transition, downs included.
#[derive(Clone)]
pub struct LeaderMode {
    pub swim: SwimConfig,
    pub raft: RaftConfig,
    pub downing: DowningPolicy,
}

/// Gossip-based mode (actor-cluster §5.4.4). The coordinator admits, finalizes
/// leaves, and downs.
#[derive(Clone, Copy)]
pub struct GossipMode {
    pub swim: SwimConfig,
    pub downing: DowningPolicy,
}

/// Who holds the member set (actor-cluster §5.4). Every node of a cluster runs the
/// same one.
#[derive(Clone)]
pub enum MembershipMode {
    /// A fixed roster; `detector` adds an observe-only detector.
    Static {
        detector: Option<SwimConfig>,
    },
    Registry(RegistryMode),
    Leader(LeaderMode),
    Gossip(GossipMode),
}

impl MembershipMode {
    /// The detector's parameters, or `None` when no detector runs.
    pub(crate) fn detector(&self) -> Option<SwimConfig> {
        match self {
            MembershipMode::Static { detector } => *detector,
            MembershipMode::Registry(mode) => Some(mode.swim),
            MembershipMode::Leader(mode) => Some(mode.swim),
            MembershipMode::Gossip(mode) => Some(mode.swim),
        }
    }
}

/// A transition committed to the control group (actor-cluster §5.4.3 item 1).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum MembershipCommand {
    Admit(NodeId),
    Drain(NodeId),
    Resume(NodeId),
    Leave(NodeId),
    Down(NodeId),
}

/// Why an operator's command did not take (actor-cluster §5.4). A command whose
/// effect already holds succeeds, so none of these means "already done".
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum MembershipError {
    /// This mode has no authority that takes the command: static and gossip
    /// modes take none, and only leader mode has voters to change.
    NoAuthority,
    /// Only the control group's leader changes its voters, and this node does
    /// not lead it. `leader` is the one it knows of: ask there.
    NotLeader { leader: Option<NodeId> },
    /// This node's view holds no such member to drain or resume.
    UnknownNode,
    /// The node is down, which is terminal (invariant #15): it comes back
    /// only under a new id.
    NodeDown,
    /// The authority did not confirm in time: the registry did not answer, or
    /// this node saw no commit. The change may still land; asking again is safe.
    Unavailable,
}

impl std::fmt::Display for MembershipError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MembershipError::NoAuthority => {
                f.write_str("this membership mode has no authority for the command")
            }
            MembershipError::NotLeader {
                leader: Some(leader),
            } => {
                write!(f, "not the control group's leader; {leader} is")
            }
            MembershipError::NotLeader { leader: None } => {
                f.write_str("not the control group's leader, and none is known")
            }
            MembershipError::UnknownNode => f.write_str("no such member in this node's view"),
            MembershipError::NodeDown => f.write_str("the node is down, which is terminal"),
            MembershipError::Unavailable => {
                f.write_str("the membership authority did not confirm in time")
            }
        }
    }
}

impl std::error::Error for MembershipError {}

/// The control group's payload format (compatibility §4). The stamp tells a
/// transition from another build apart from a damaged entry.
const MEMBERSHIP: compatibility::Stamp =
    compatibility::Stamp::new(b"ACMEMB", compatibility::Format::new("actor.membership", 1));

impl MembershipCommand {
    /// The member it moves, and the state it moves it to.
    pub(crate) fn effect(self) -> (NodeId, MemberStatus) {
        match self {
            MembershipCommand::Admit(n) | MembershipCommand::Resume(n) => (n, MemberStatus::Up),
            MembershipCommand::Drain(n) => (n, MemberStatus::Draining),
            MembershipCommand::Leave(n) | MembershipCommand::Down(n) => (n, MemberStatus::Down),
        }
    }

    /// The stamp, a tag, and the node's id. One value has one encoding, so the
    /// leader's byte-equality dedup holds.
    pub(crate) fn encode(self) -> Vec<u8> {
        let (tag, node) = match self {
            MembershipCommand::Admit(n) => (0, n),
            MembershipCommand::Drain(n) => (1, n),
            MembershipCommand::Resume(n) => (2, n),
            MembershipCommand::Leave(n) => (3, n),
            MembershipCommand::Down(n) => (4, n),
        };
        let mut body = vec![tag];
        body.extend_from_slice(&node.uid().to_le_bytes());
        MEMBERSHIP.stamp(&body)
    }

    /// Read a committed payload, or say why this build cannot: another version,
    /// or a transition it has no name for.
    pub fn decode(bytes: &[u8]) -> Result<MembershipCommand, String> {
        let body = MEMBERSHIP.unstamp(bytes).map_err(|err| err.to_string())?;
        MembershipCommand::parse(body).ok_or_else(|| {
            format!(
                "{} bytes, tag {:?}, is not a transition this build can name",
                body.len(),
                body.first(),
            )
        })
    }

    fn parse(body: &[u8]) -> Option<MembershipCommand> {
        let uid = u64::from_le_bytes(body.get(1..9)?.try_into().ok()?);
        let node = NodeId::new(uid);
        Some(match body[0] {
            0 => MembershipCommand::Admit(node),
            1 => MembershipCommand::Drain(node),
            2 => MembershipCommand::Resume(node),
            3 => MembershipCommand::Leave(node),
            4 => MembershipCommand::Down(node),
            _ => return None,
        })
    }
}

/// One node's view of one member, as gossip carries it (actor-cluster §5.2).
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct MemberDigest {
    pub node: NodeId,
    pub status: MemberStatus,
    pub reachability: Reachability,
    pub incarnation: u64,
    /// The registry revision or commit index behind `status`; `0` where the mode
    /// stamps nothing.
    pub stamp: u64,
}

struct Member {
    status: MemberStatus,
    reachability: Reachability,
    incarnation: u64,
    stamp: u64,
    /// When `reachability` or `status` last changed: the timers run from here.
    changed_at: Instant,
}

impl Member {
    fn new(status: MemberStatus, incarnation: u64, now: Instant) -> Member {
        Member {
            status,
            reachability: Reachability::Reachable,
            incarnation,
            stamp: 0,
            changed_at: now,
        }
    }
}

type Roster = BTreeMap<NodeId, Member>;

/// What the coordinator waits on to hold still: each member's state and reachability.
type View = Vec<(NodeId, MemberStatus, Reachability)>;

/// One node's view of the cluster (actor-cluster §3.2). This node is not in its own
/// roster: its state, incarnation, and stamp are kept apart.
pub struct Membership {
    node: NodeId,
    /// The downing policy this view applies itself: the gossip coordinator's.
    /// Elsewhere the leader applies it through the log, or nobody does.
    downing: DowningPolicy,
    suspect_timeout: Duration,
    coordinator_driven: bool,
    /// How long the view must hold still before the coordinator acts.
    stability_window: Duration,
    stable_view: Mutex<Option<(View, Instant)>>,
    members: Mutex<Roster>,
    /// The members pruned from the roster, each with the stamp of its down.
    /// Down is terminal (invariant #15), so a pruned id is still refused: its
    /// process may be running, and still count itself up.
    buried: Mutex<BTreeMap<NodeId, u64>>,
    self_status: Mutex<MemberStatus>,
    incarnation: AtomicU64,
    self_stamp: AtomicU64,
    /// Why this node stopped applying the control group's log. One-way.
    stopped: Mutex<Option<String>>,
    events: Arc<dyn EventSink>,
}

impl Membership {
    /// `joining` starts this node joining where admission is an in-cluster
    /// decision; everywhere else it starts up.
    pub(crate) fn new(
        node: NodeId,
        mode: &MembershipMode,
        events: Arc<dyn EventSink>,
        joining: bool,
    ) -> Membership {
        let joining =
            joining && matches!(mode, MembershipMode::Gossip(_) | MembershipMode::Leader(_));
        let swim = mode.detector().unwrap_or_default();
        Membership {
            node,
            downing: match mode {
                MembershipMode::Gossip(gossip) => gossip.downing,
                _ => DowningPolicy::Conservative,
            },
            suspect_timeout: swim.suspect_timeout,
            coordinator_driven: matches!(mode, MembershipMode::Gossip(_)),
            stability_window: 2 * swim.probe_interval,
            stable_view: Mutex::new(None),
            members: Mutex::new(BTreeMap::new()),
            buried: Mutex::default(),
            self_status: Mutex::new(if joining {
                MemberStatus::Joining
            } else {
                MemberStatus::Up
            }),
            incarnation: AtomicU64::new(0),
            self_stamp: AtomicU64::new(0),
            stopped: Mutex::new(None),
            events,
        }
    }

    fn roster(&self) -> MutexGuard<'_, Roster> {
        self.members.lock().expect("members poisoned")
    }

    /// Taken after the roster where both are held.
    fn buried(&self) -> MutexGuard<'_, BTreeMap<NodeId, u64>> {
        self.buried.lock().expect("buried poisoned")
    }

    fn is_buried(&self, node: NodeId) -> bool {
        self.buried().contains_key(&node)
    }

    fn select(&self, keep: impl Fn(NodeId, &Member) -> bool) -> Vec<NodeId> {
        self.roster()
            .iter()
            .filter(|(node, m)| keep(**node, m))
            .map(|(node, _)| *node)
            .collect()
    }

    fn read<R>(&self, node: NodeId, read: impl Fn(&Member) -> R) -> Option<R> {
        self.roster().get(&node).map(read)
    }

    /// Stop applying the control group's log for good. The first reason stays.
    pub(crate) fn stop_applying(&self, why: String) {
        self.stopped
            .lock()
            .expect("stopped poisoned")
            .get_or_insert(why);
    }

    /// Why this node stopped applying committed transitions, if it did. It still
    /// gossips, so peers can still tell it what the log decided, but not a
    /// transition it cannot name: it needs replacing.
    pub fn failure(&self) -> Option<String> {
        self.stopped.lock().expect("stopped poisoned").clone()
    }

    pub fn self_status(&self) -> MemberStatus {
        *self.self_status.lock().expect("self status poisoned")
    }

    /// `node`'s state, this node's own and a pruned member's included.
    pub(crate) fn state_of(&self, node: NodeId) -> Option<MemberStatus> {
        if node == self.node {
            return Some(self.self_status());
        }
        self.status(node)
            .or_else(|| self.is_buried(node).then_some(MemberStatus::Removed))
    }

    pub fn self_incarnation(&self) -> u64 {
        self.incarnation.load(Ordering::Relaxed)
    }

    /// Announce leaving. The mode's authority finalizes it.
    pub(crate) fn begin_leaving(&self) {
        let mut status = self.self_status.lock().expect("self status poisoned");
        if status.rank() < MemberStatus::Leaving.rank() {
            *status = MemberStatus::Leaving;
        }
    }

    /// Add `node` up. Never revives a member already known.
    pub(crate) fn add_member(&self, node: NodeId, now: Instant) {
        let mut roster = self.roster();
        if node != self.node && !self.is_buried(node) {
            roster
                .entry(node)
                .or_insert_with(|| Member::new(MemberStatus::Up, 0, now));
        }
    }

    /// Whether `node` is down, a tombstone, or pruned after being one.
    pub fn is_down(&self, node: NodeId) -> bool {
        self.read(node, |m| m.status.is_terminal())
            .unwrap_or_else(|| self.is_buried(node))
    }

    /// Every live peer.
    pub fn members(&self) -> Vec<NodeId> {
        self.select(|_, m| !m.status.is_terminal())
    }

    /// The serving set (actor-cluster §3.2): up and not confirmed unreachable, this node
    /// included, in id order. A suspect stays: suspicion is refutable noise.
    pub fn serving_members(&self) -> Vec<NodeId> {
        let mut serving = self.select(|_, m| {
            m.status == MemberStatus::Up && m.reachability != Reachability::Unreachable
        });
        if self.self_status() == MemberStatus::Up {
            serving.push(self.node);
            serving.sort_unstable();
        }
        serving
    }

    pub fn reachability(&self, node: NodeId) -> Option<Reachability> {
        self.read(node, |m| m.reachability)
    }

    /// `node`'s state in the view, or `None` once a tombstone is pruned:
    /// [`Self::is_down`] still remembers it.
    pub fn status(&self, node: NodeId) -> Option<MemberStatus> {
        self.read(node, |m| m.status)
    }

    pub fn stamp(&self, node: NodeId) -> Option<u64> {
        self.read(node, |m| m.stamp)
    }

    /// Whether discovery hands out `node`'s actors: not down, not draining.
    pub fn in_rotation(&self, node: NodeId) -> bool {
        self.state_of(node)
            .is_none_or(|s| !s.is_terminal() && s != MemberStatus::Draining)
    }

    /// A live peer to probe. Suspects are probed too, so a recovery is seen.
    pub(crate) fn pick_probe_target<E: Entropy>(&self, entropy: &E) -> Option<NodeId> {
        let candidates = self.members();
        Some(candidates[entropy.pick_index(candidates.len())?])
    }

    /// Up to `k` distinct reachable peers other than `target`, to probe it.
    pub(crate) fn pick_helpers<E: Entropy>(
        &self,
        k: usize,
        target: NodeId,
        entropy: &E,
    ) -> Vec<NodeId> {
        let mut candidates = self.select(|node, m| {
            node != target && !m.status.is_terminal() && m.reachability == Reachability::Reachable
        });
        let mut chosen = Vec::new();
        while chosen.len() < k && !candidates.is_empty() {
            match entropy.pick_index(candidates.len()) {
                Some(i) => chosen.push(candidates.swap_remove(i)),
                None => break,
            }
        }
        chosen
    }

    /// We exchanged a probe with `node` at `incarnation`: it is reachable. A node
    /// never seen before enters joining: liveness is not admission. A down node
    /// stays down, however alive.
    pub(crate) fn mark_alive_direct(&self, node: NodeId, incarnation: u64, now: Instant) {
        let mut roster = self.roster();
        if self.is_buried(node) {
            return;
        }
        let m = roster
            .entry(node)
            .or_insert_with(|| Member::new(MemberStatus::Joining, incarnation, now));
        if m.status.is_terminal() {
            return;
        }
        m.incarnation = m.incarnation.max(incarnation);
        if m.reachability != Reachability::Reachable {
            m.reachability = Reachability::Reachable;
            m.changed_at = now;
            self.events.emit(Event::Reachable {
                observer: self.node,
                node,
            });
        }
    }

    /// A probe failed: suspect `node`, unless already suspected.
    pub(crate) fn mark_suspect(&self, node: NodeId, now: Instant) {
        if let Some(m) = self.roster().get_mut(&node)
            && !m.status.is_terminal()
            && m.reachability == Reachability::Reachable
        {
            m.reachability = Reachability::Suspect;
            m.changed_at = now;
            self.events.emit(Event::Suspected {
                observer: self.node,
                node,
            });
        }
    }

    /// The gossip coordinator (actor-cluster §5.4.4): the lowest id that is
    /// reachable and neither terminal nor leaving, joiners and this node included.
    pub(crate) fn coordinator(&self) -> Option<NodeId> {
        self.coordinator_in(&self.roster())
    }

    fn coordinator_in(&self, roster: &Roster) -> Option<NodeId> {
        let own = self.self_status();
        let eligible = |s: MemberStatus| !s.is_terminal() && s != MemberStatus::Leaving;
        let peers = roster
            .iter()
            .filter(|(_, m)| eligible(m.status) && m.reachability == Reachability::Reachable)
            .map(|(node, _)| *node);
        eligible(own)
            .then_some(self.node)
            .into_iter()
            .chain(peers)
            .min()
    }

    /// Fold `(stamp, status)` into `m` by the merge rule (actor-cluster §5.2): down is
    /// absorbing, then the higher stamp wins, then the higher rank. Returns the
    /// event to emit and whether `m` just went down.
    fn fold_status(
        &self,
        node: NodeId,
        m: &mut Member,
        status: MemberStatus,
        stamp: u64,
        now: Instant,
    ) -> (Option<Event>, bool) {
        if m.status.is_terminal() {
            if status.rank() > m.status.rank() {
                m.status = status;
                m.changed_at = now;
            }
            return (None, false);
        }
        if (stamp, status.rank()) <= (m.stamp, m.status.rank()) {
            return (None, false);
        }
        m.stamp = m.stamp.max(stamp);
        if m.status == status {
            return (None, false);
        }
        let prev = m.status;
        m.status = status;
        m.changed_at = now;
        (
            self.transition(node, Some(prev), status),
            // A tombstone counts: it is how a node cut off while the member
            // was down first hears of it.
            status.is_terminal(),
        )
    }

    /// Apply an authority's decision: a registry entry at its revision, or a
    /// committed entry at its index. Returns whether `node` just went down.
    pub(crate) fn apply_stamped(
        &self,
        node: NodeId,
        status: MemberStatus,
        stamp: u64,
        now: Instant,
    ) -> bool {
        if node == self.node {
            if stamp > self.self_stamp.load(Ordering::Relaxed) {
                self.self_stamp.store(stamp, Ordering::Relaxed);
                self.set_self_status(status);
            }
            return false;
        }
        let (event, downed) = {
            let mut roster = self.roster();
            if self.is_buried(node) {
                return false;
            }
            let m = roster
                .entry(node)
                .or_insert_with(|| Member::new(MemberStatus::Joining, 0, now));
            self.fold_status(node, m, status, stamp, now)
        };
        if let Some(event) = event {
            self.events.emit(event);
        }
        downed
    }

    /// The event announcing a peer's move to `new`. At first sight (`prev` is
    /// `None`) a peer already up is learned silently.
    fn transition(
        &self,
        node: NodeId,
        prev: Option<MemberStatus>,
        new: MemberStatus,
    ) -> Option<Event> {
        let observer = self.node;
        Some(match (prev, new) {
            (_, MemberStatus::Joining) => Event::MemberJoining { observer, node },
            (Some(MemberStatus::Draining), MemberStatus::Up) => {
                Event::MemberResumed { observer, node }
            }
            (Some(_), MemberStatus::Up) => Event::MemberUp { observer, node },
            (_, MemberStatus::Draining) => Event::MemberDraining { observer, node },
            (_, MemberStatus::Down | MemberStatus::Removed) => Event::NodeDown { observer, node },
            _ => return None,
        })
    }

    /// Set this node's own state. A node announces its own up and drain, never
    /// its own down: observers do.
    fn set_self_status(&self, status: MemberStatus) {
        let mut own = self.self_status.lock().expect("self status poisoned");
        let prev = std::mem::replace(&mut *own, status);
        if prev != status
            && matches!(status, MemberStatus::Up | MemberStatus::Draining)
            && let Some(event) = self.transition(self.node, Some(prev), status)
        {
            self.events.emit(event);
        }
    }

    /// One detector tick (actor-cluster §6, §5.4.4): reachability timeouts, the
    /// coordinator's transitions, and tombstones. Returns the nodes it downed.
    pub(crate) fn tick(&self, now: Instant) -> Vec<NodeId> {
        let mut downed = Vec::new();
        let mut roster = self.roster();
        self.advance_reachability(&mut roster, now, &mut downed);
        let stable = self.view_stable(&roster, now);
        self.advance_lifecycle(&mut roster, now, stable, &mut downed);
        for m in roster.values_mut() {
            if m.status == MemberStatus::Down && now.duration_since(m.changed_at) >= TOMBSTONE_AFTER
            {
                m.status = MemberStatus::Removed;
                m.changed_at = now;
            }
        }
        let mut buried = self.buried();
        roster.retain(|&node, m| {
            let keep =
                m.status != MemberStatus::Removed || now.duration_since(m.changed_at) < PRUNE_AFTER;
            if !keep {
                buried.insert(node, m.stamp);
            }
            keep
        });
        downed
    }

    /// Whether the view has held still for the stability window, checked once a
    /// tick.
    fn view_stable(&self, roster: &Roster, now: Instant) -> bool {
        let mut view: View = roster
            .iter()
            .map(|(node, m)| (*node, m.status, m.reachability))
            .collect();
        view.push((self.node, self.self_status(), Reachability::Reachable));
        let mut stable = self.stable_view.lock().expect("stable view poisoned");
        match stable.as_ref() {
            Some((seen, since)) if *seen == view => {
                now.duration_since(*since) >= self.stability_window
            }
            _ => {
                *stable = Some((view, now));
                false
            }
        }
    }

    /// A suspicion past the scaled timeout becomes unreachable, and the gossip
    /// coordinator downs an unreachable member under its policy. Downing waits for
    /// no stable view: the member being downed is unreachable by definition.
    fn advance_reachability(&self, roster: &mut Roster, now: Instant, downed: &mut Vec<NodeId>) {
        let coordinating = self.coordinator_in(roster) == Some(self.node);
        let size = (roster.len() + 1) as u32;
        let suspect_timeout = self.suspect_timeout * size.max(1).ilog2().max(1);
        for (&node, m) in roster.iter_mut() {
            if m.status.is_terminal() {
                continue;
            }
            if m.reachability == Reachability::Suspect
                && now.duration_since(m.changed_at) >= suspect_timeout
            {
                m.reachability = Reachability::Unreachable;
                m.changed_at = now;
                self.events.emit(Event::Unreachable {
                    observer: self.node,
                    node,
                });
            }
            if coordinating
                && m.reachability == Reachability::Unreachable
                && let DowningPolicy::Timeout(after) = self.downing
                && now.duration_since(m.changed_at) >= after
            {
                self.advance(node, m, MemberStatus::Down, now, downed);
            }
        }
    }

    /// The gossip coordinator admits joiners and finalizes leaves, but only on a
    /// stable, fully reachable view. Two transient coordinators cannot conflict:
    /// their decisions merge on the ladder.
    fn advance_lifecycle(
        &self,
        roster: &mut Roster,
        now: Instant,
        stable: bool,
        downed: &mut Vec<NodeId>,
    ) {
        let converged = roster
            .values()
            .all(|m| m.status.is_terminal() || m.reachability == Reachability::Reachable);
        if !(self.coordinator_driven
            && converged
            && stable
            && self.coordinator_in(roster) == Some(self.node))
        {
            return;
        }
        for (&node, m) in roster.iter_mut() {
            match m.status {
                MemberStatus::Joining if m.reachability == Reachability::Reachable => {
                    self.advance(node, m, MemberStatus::Up, now, downed)
                }
                MemberStatus::Leaving => self.advance(node, m, MemberStatus::Down, now, downed),
                _ => {}
            }
        }
        // Bootstrapping: a lone joiner coordinates, and admits itself.
        if self.self_status() == MemberStatus::Joining {
            self.set_self_status(MemberStatus::Up);
        }
    }

    fn advance(
        &self,
        node: NodeId,
        m: &mut Member,
        new: MemberStatus,
        now: Instant,
        downed: &mut Vec<NodeId>,
    ) {
        let prev = std::mem::replace(&mut m.status, new);
        m.changed_at = now;
        if let Some(event) = self.transition(node, Some(prev), new) {
            self.events.emit(event);
        }
        if new == MemberStatus::Down {
            downed.push(node);
        }
    }

    /// This node's view for gossip, itself included.
    pub(crate) fn digest(&self) -> Vec<MemberDigest> {
        let mut digest: Vec<MemberDigest> = self
            .roster()
            .iter()
            .map(|(&node, m)| MemberDigest {
                node,
                status: m.status,
                reachability: m.reachability,
                incarnation: m.incarnation,
                stamp: m.stamp,
            })
            .collect();
        digest.push(MemberDigest {
            node: self.node,
            status: self.self_status(),
            reachability: Reachability::Reachable,
            incarnation: self.self_incarnation(),
            stamp: self.self_stamp.load(Ordering::Relaxed),
        });
        digest
    }

    /// The tombstones a peer has missed: one for each member its `view` holds
    /// live and this node pruned. A digest leaves pruned members out, so without
    /// these a node cut off for longer than a tombstone lasts, the downed one
    /// included, would never learn of the down.
    pub(crate) fn missed_downs(&self, view: &[MemberDigest]) -> Vec<MemberDigest> {
        let buried = self.buried();
        view.iter()
            .filter(|d| !d.status.is_terminal())
            .filter_map(|d| {
                Some(MemberDigest {
                    node: d.node,
                    status: MemberStatus::Removed,
                    reachability: Reachability::Unreachable,
                    incarnation: d.incarnation,
                    stamp: *buried.get(&d.node)?,
                })
            })
            .collect()
    }

    /// Merge a peer's view (actor-cluster §5.2): state by the merge rule, reachability
    /// by incarnation then severity. Returns the nodes it downed.
    pub(crate) fn merge(&self, incoming: Vec<MemberDigest>, now: Instant) -> Vec<NodeId> {
        let mut downed = Vec::new();
        let mut events = Vec::new();
        {
            let mut roster = self.roster();
            for d in incoming {
                if d.node == self.node {
                    self.merge_self(d);
                } else if self.merge_peer(&mut roster, d, now, &mut events) {
                    downed.push(d.node);
                }
            }
        }
        for event in events {
            self.events.emit(event);
        }
        downed
    }

    /// Returns whether the merge downed `d.node`.
    fn merge_peer(
        &self,
        roster: &mut Roster,
        d: MemberDigest,
        now: Instant,
        events: &mut Vec<Event>,
    ) -> bool {
        let Some(m) = roster.get_mut(&d.node) else {
            // Pruned here, whatever the peer still holds.
            if self.is_buried(d.node) {
                return false;
            }
            roster.insert(
                d.node,
                Member {
                    status: d.status,
                    reachability: d.reachability,
                    incarnation: d.incarnation,
                    stamp: d.stamp,
                    changed_at: now,
                },
            );
            events.extend(self.transition(d.node, None, d.status));
            return d.status.is_terminal();
        };
        let (event, downed) = self.fold_status(d.node, m, d.status, d.stamp, now);
        events.extend(event);
        if !m.status.is_terminal()
            && (d.incarnation, d.reachability) > (m.incarnation, m.reachability)
        {
            m.incarnation = m.incarnation.max(d.incarnation);
            if m.reachability != d.reachability {
                m.reachability = d.reachability;
                m.changed_at = now;
                let (observer, node) = (self.node, d.node);
                events.push(match d.reachability {
                    Reachability::Reachable => Event::Reachable { observer, node },
                    Reachability::Suspect => Event::Suspected { observer, node },
                    Reachability::Unreachable => Event::Unreachable { observer, node },
                });
            }
        }
        downed
    }

    /// A claim about this node: adopt an authority's decision (a higher stamp),
    /// refute a suspicion by raising the incarnation (actor-cluster §6 item 4), and
    /// adopt a move up the ladder.
    fn merge_self(&self, d: MemberDigest) {
        if d.stamp > self.self_stamp.load(Ordering::Relaxed) {
            self.self_stamp.store(d.stamp, Ordering::Relaxed);
            self.set_self_status(d.status);
            return;
        }
        if (d.reachability != Reachability::Reachable || d.status == MemberStatus::Down)
            && d.incarnation >= self.self_incarnation()
        {
            self.incarnation.store(d.incarnation + 1, Ordering::Relaxed);
        }
        if d.status.rank() > self.self_status().rank() {
            self.set_self_status(d.status);
        }
    }

    /// Joiners the Raft leader should admit.
    pub(crate) fn admission_candidates(&self) -> Vec<NodeId> {
        self.select(|_, m| {
            m.status == MemberStatus::Joining && m.reachability == Reachability::Reachable
        })
    }

    /// The leaves the Raft leader should finalize, its own included: a leaving
    /// leader commits its own departure and does not wait for a successor to.
    pub(crate) fn leaving_members(&self) -> Vec<NodeId> {
        let mut leaving = self.select(|_, m| m.status == MemberStatus::Leaving);
        if self.self_status() == MemberStatus::Leaving {
            leaving.push(self.node);
        }
        leaving
    }

    /// The members `policy` would down. The Raft leader proposes each, so downing
    /// stays quorum-gated (invariant #22).
    ///
    /// `quorum_since` is when the leader's unbroken contact with a quorum began,
    /// and a member's time unreachable counts from there at the earliest. What a
    /// side without a quorum saw is no ground for a down (actor-cluster §5.4.3
    /// item 4): not then, and not once the partition heals and it can commit.
    pub(crate) fn downing_candidates(
        &self,
        policy: DowningPolicy,
        quorum_since: Option<Instant>,
        now: Instant,
    ) -> Vec<NodeId> {
        let Some(quorum_since) = quorum_since else {
            return Vec::new();
        };
        let DowningPolicy::Timeout(after) = policy else {
            return Vec::new();
        };
        self.select(|_, m| {
            !m.status.is_terminal()
                && m.reachability == Reachability::Unreachable
                && now.duration_since(m.changed_at.max(quorum_since)) >= after
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const B: NodeId = NodeId::new(2);

    const ALL: [MembershipCommand; 5] = [
        MembershipCommand::Admit(B),
        MembershipCommand::Drain(B),
        MembershipCommand::Resume(B),
        MembershipCommand::Leave(B),
        MembershipCommand::Down(B),
    ];

    fn body(tag: u8) -> Vec<u8> {
        let mut body = vec![tag];
        body.extend_from_slice(&B.uid().to_le_bytes());
        body
    }

    #[test]
    fn a_transition_is_written_stamped_and_reads_back() {
        for command in ALL {
            let bytes = command.encode();
            assert!(bytes.starts_with(MEMBERSHIP.magic()));
            assert_eq!(MembershipCommand::decode(&bytes), Ok(command));
        }
        // The bytes of version 1: a change to them is a new version
        // (compatibility §3.2).
        let tagged = |tag| [b"ACMEMB\x01\x00", &[tag][..], &[2, 0, 0, 0, 0, 0, 0, 0]].concat();
        assert_eq!(
            ALL.map(MembershipCommand::encode),
            [0, 1, 2, 3, 4].map(tagged)
        );
    }

    #[test]
    fn an_unknown_or_short_body_does_not_parse() {
        assert_eq!(MembershipCommand::parse(&body(5)), None);
        assert_eq!(MembershipCommand::parse(&[0, 1, 2]), None);
    }

    #[test]
    fn a_refusal_names_what_is_wrong() {
        let bare = MembershipCommand::decode(&body(4)).expect_err("an unstamped body");
        assert!(bare.contains("actor.membership"), "{bare}");

        let mut later = MEMBERSHIP.magic().to_vec();
        later.extend_from_slice(&2u16.to_le_bytes());
        later.extend_from_slice(&body(4));
        let skew = MembershipCommand::decode(&later).expect_err("version 2");
        assert!(skew.contains("v2") && skew.contains("v1"), "{skew}");

        let unnamed = MembershipCommand::decode(&MEMBERSHIP.stamp(&body(5))).expect_err("tag 5");
        assert!(
            unnamed.contains("tag") && !unnamed.contains("actor.membership"),
            "{unnamed}"
        );
    }

    const A: NodeId = NodeId::new(1);

    fn gossip_view(node: NodeId) -> Membership {
        let mode = MembershipMode::Gossip(GossipMode {
            swim: SwimConfig::default(),
            downing: DowningPolicy::Conservative,
        });
        Membership::new(node, &mode, Arc::new(()), false)
    }

    fn claim(node: NodeId, status: MemberStatus, stamp: u64) -> MemberDigest {
        MemberDigest {
            node,
            status,
            reachability: Reachability::Reachable,
            incarnation: 0,
            stamp,
        }
    }

    /// A's view after it downed B at `stamp` and pruned the tombstone, and the
    /// time it is then.
    fn pruned(stamp: u64) -> (Membership, Instant) {
        let view = gossip_view(A);
        view.add_member(B, Instant::ZERO);
        assert!(view.apply_stamped(B, MemberStatus::Down, stamp, Instant::ZERO));
        let removed = Instant::ZERO + TOMBSTONE_AFTER;
        view.tick(removed);
        assert_eq!(view.status(B), Some(MemberStatus::Removed));
        let now = removed + PRUNE_AFTER;
        view.tick(now);
        assert_eq!(view.status(B), None, "pruned from the view");
        (view, now)
    }

    /// Invariant #15 past the tombstone: B was cut off for all of it, still
    /// runs, and still counts itself up.
    #[test]
    fn a_pruned_node_never_comes_back() {
        let (view, now) = pruned(0);
        view.mark_alive_direct(B, 7, now);
        view.merge(vec![claim(B, MemberStatus::Up, 0)], now);
        view.apply_stamped(B, MemberStatus::Up, 99, now);
        view.add_member(B, now);
        assert!(view.is_down(B));
        assert!(!view.in_rotation(B));
        assert_eq!(view.members(), []);
        assert_eq!(view.state_of(B), Some(MemberStatus::Removed));
        let seen_again = view.merge(vec![claim(B, MemberStatus::Removed, 0)], now);
        assert_eq!(seen_again, [], "a down is told once");
    }

    /// The nodes cut off with B, and B itself, learn of the down they missed.
    #[test]
    fn a_peer_that_missed_a_down_is_told_after_the_tombstone_is_pruned() {
        for stamp in [0, 9] {
            let (view, now) = pruned(stamp);
            let b = gossip_view(B);
            b.merge(view.missed_downs(&b.digest()), now);
            assert_eq!(b.self_status(), MemberStatus::Removed);

            let c = gossip_view(NodeId::new(3));
            c.add_member(B, Instant::ZERO);
            assert_eq!(c.merge(view.missed_downs(&c.digest()), now), [B]);
            assert_eq!(view.missed_downs(&c.digest()).len(), 0, "told");
        }
    }

    /// Down is spread for a while only: a node cut off meanwhile hears of it
    /// first as a tombstone, whether or not it knew the member.
    #[test]
    fn a_down_first_heard_of_as_removed_is_still_a_down() {
        struct Downs(Mutex<Vec<NodeId>>);
        impl EventSink for Downs {
            fn emit(&self, event: Event) {
                if let Event::NodeDown { node, .. } = event {
                    self.0.lock().expect("downs").push(node);
                }
            }
        }
        for known in [true, false] {
            let downs = Arc::new(Downs(Mutex::default()));
            let events = Arc::clone(&downs) as Arc<dyn EventSink>;
            let view =
                Membership::new(A, &MembershipMode::Static { detector: None }, events, false);
            if known {
                view.add_member(B, Instant::ZERO);
            }
            let tombstone = || vec![claim(B, MemberStatus::Removed, 0)];
            assert_eq!(view.merge(tombstone(), Instant::ZERO), [B], "{known}");
            assert_eq!(view.merge(tombstone(), Instant::ZERO), [], "told once");
            assert_eq!(*downs.0.lock().expect("downs"), [B]);
        }
    }

    /// Actor-cluster §5.4.3 item 4: the time a side spent without a quorum
    /// counts for nothing once the partition heals.
    #[test]
    fn a_leader_downs_only_for_the_time_it_heard_a_quorum() {
        let after = Duration::from_secs(5);
        let policy = DowningPolicy::Timeout(after);
        let view = gossip_view(A);
        view.add_member(B, Instant::ZERO);
        let gone = MemberDigest {
            reachability: Reachability::Unreachable,
            ..claim(B, MemberStatus::Up, 0)
        };
        view.merge(vec![gone], Instant::ZERO);
        let healed = Instant::ZERO + 10 * after;
        assert_eq!(view.downing_candidates(policy, None, healed), []);
        assert_eq!(view.downing_candidates(policy, Some(healed), healed), []);
        let later = healed + after;
        assert_eq!(view.downing_candidates(policy, Some(healed), later), [B]);
    }

    /// A stopped node keeps its first reason, and still adopts an outcome a peer
    /// gossips.
    #[test]
    fn a_stopped_view_keeps_its_reason_and_still_merges() {
        let view = Membership::new(
            NodeId::new(1),
            &MembershipMode::Static { detector: None },
            Arc::new(()),
            false,
        );
        view.stop_applying("the cause".into());
        view.stop_applying("a later symptom".into());
        assert_eq!(view.failure().as_deref(), Some("the cause"));

        let gossip = MemberDigest {
            node: B,
            status: MemberStatus::Down,
            reachability: Reachability::Reachable,
            incarnation: 0,
            stamp: 9,
        };
        assert_eq!(view.merge(vec![gossip], Instant::ZERO), vec![B]);
        assert_eq!(view.status(B), Some(MemberStatus::Down));
    }
}
