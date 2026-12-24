//! `ClusterSystem`: the local actor host (`LocalHost`) plus the network. It
//! carries envelopes and replies over a [`Transport`], runs the SWIM detector
//! (actor-cluster §6) and the node-down cascade (actor-cluster §5.5), runs the membership mode
//! (actor-cluster §5.4), and keeps the receptionist and remote watches converged by
//! anti-entropy.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::Actor;
use actor::ActorId;
use actor::ActorRef;
use actor::ActorSystem;
use actor::BoxFuture;
use actor::CallError;
use actor::Clock;
use actor::Codec;
use actor::Entropy;
use actor::Event;
use actor::EventSink;
use actor::Instant;
use actor::Mailbox;
use actor::Manifest;
use actor::NodeId;
use actor::Registration;
use actor::ReplyResult;
use actor::Spawner;
use actor::Terminated;
use actor::host::ActorFactory;
use actor::host::ActorHost;
use actor::host::LocalHost;
use actor::host::ReceptionistState;
use actor::host::WatchDelivery;
use async_channel::Receiver;
use async_channel::Sender;
use futures::channel::oneshot;

use crate::consensus::RaftConsensus;
use crate::membership::LeaderMode;
use crate::membership::MemberDigest;
use crate::membership::MemberStatus;
use crate::membership::Membership;
use crate::membership::MembershipCommand;
use crate::membership::MembershipError;
use crate::membership::MembershipMode;
use crate::membership::SwimConfig;
use crate::placement::mix64;
use crate::protocol::CallId;
use crate::protocol::Frame;
use crate::protocol::RaftBeat;
use crate::protocol::RaftBeatReply;
use crate::protocol::Transport;
use crate::raft::Committed;
use crate::raft::Confirmation;
use crate::raft::EntryPayload;
use crate::raft::GroupId;
use crate::raft::MultiRaft;
use crate::raft::RaftGroup;
use crate::raft::RaftMessage;
use crate::raft::RaftOutput;
use crate::raft::Unsaved;
use crate::registry::RegistryClient;
use crate::registry::RegistryError;
use crate::registry::RegistryState;
use crate::singleton::Managers;

/// The probe intervals `leave` waits for its own down. Told at once, the
/// leader commits within a few heartbeats and the gossip coordinator once its
/// view has held still, about three intervals; the rest is margin.
const LEAVE_ROUNDS: u32 = 8;

/// The most consensus steps one flush waits to gather, so a queue that never
/// empties still answers its peers.
const MAX_UNSAVED: usize = 1024;

/// Consensus steps whose writes no flush has made durable yet.
type UnsavedSteps = Vec<(GroupId, Arc<RaftGroup>, Unsaved)>;

/// Authorizes each inbound envelope (actor-cluster §3.6) before it is decoded.
pub trait Authorizer: Send + Sync + 'static {
    fn authorize(&self, peer: NodeId, recipient: &ActorId, manifest: &str) -> bool;
}

pub struct ClusterConfig {
    pub codec: Codec,
    pub mailbox_capacity: usize,
    pub events: Arc<dyn EventSink>,
    pub membership: MembershipMode,
    /// Start joining, to be admitted by the mode's authority (actor-cluster §5.3).
    /// Only gossip and leader modes admit; elsewhere a node starts up.
    pub joining: bool,
    /// `None` permits every envelope that clears the transport handshake.
    pub authorizer: Option<Arc<dyn Authorizer>>,
    /// This process's incarnation, stamped on every actor id. It MUST differ
    /// from any earlier process's under the same node id, or a ref from before a
    /// restart resolves to whatever now holds its path.
    pub incarnation: u64,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        ClusterConfig {
            codec: Codec::Json,
            mailbox_capacity: 64,
            events: Arc::new(()),
            membership: MembershipMode::Static { detector: None },
            joining: false,
            authorizer: None,
            incarnation: 0,
        }
    }
}

/// Requests awaiting an answer, under ids drawn in sequence from a start of
/// this process's own. A peer can answer the process that held this node id
/// before: from a common start, its late answer would carry the id of a request
/// this one just made, and complete it (actor-cluster §4 item 4).
struct Waiters<V> {
    next: AtomicU64,
    waiting: Mutex<BTreeMap<u64, V>>,
}

impl<V> Waiters<V> {
    /// Scattered from `incarnation`, which differs between processes but may
    /// differ by one.
    fn new(incarnation: u64) -> Waiters<V> {
        Waiters {
            next: AtomicU64::new(mix64(incarnation)),
            waiting: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<u64, V>> {
        self.waiting.lock().expect("waiters poisoned")
    }

    fn register(&self, waiter: V) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.lock().insert(id, waiter);
        id
    }

    fn take(&self, id: u64) -> Option<V> {
        self.lock().remove(&id)
    }

    /// Take the waiter of `id` if it `expects` this answer.
    fn take_if(&self, id: u64, expects: impl FnOnce(&V) -> bool) -> Option<V> {
        let mut waiting = self.lock();
        waiting.get(&id).filter(|waiter| expects(waiter))?;
        waiting.remove(&id)
    }
}

struct Inner<C, E, S, T> {
    clock: C,
    entropy: E,
    spawner: S,
    transport: T,
    codec: Codec,
    host: LocalHost,
    membership: Membership,
    mode: MembershipMode,
    /// The consensus engine, in leader mode only.
    raft: Option<Arc<MultiRaft>>,
    swim: SwimConfig,
    events: Arc<dyn EventSink>,
    /// Asks awaiting a reply, each with its target node for the cascade.
    calls: Waiters<(NodeId, oneshot::Sender<ReplyResult>)>,
    /// Probes awaiting an ack, completed with the target's incarnation.
    pings: Waiters<oneshot::Sender<u64>>,
    receptionist: Arc<ReceptionistState>,
    /// Each open application group's committed stream.
    commit_sinks: Mutex<BTreeMap<GroupId, Sender<Committed>>>,
    /// Held while the control group's commits are taken and applied, so they
    /// apply in commit order whichever tasks bring them.
    applying: Mutex<()>,
    stopped: AtomicBool,
    /// The singleton managers, which the stop wakes (cluster-utilities §5 item 5).
    singleton_managers: Arc<Managers>,
    authorizer: Option<Arc<dyn Authorizer>>,
}

/// A networked actor system. Clones share one node.
pub struct ClusterSystem<C, E, S, T> {
    inner: Arc<Inner<C, E, S, T>>,
}

impl<C, E, S, T> Clone for ClusterSystem<C, E, S, T> {
    fn clone(&self) -> Self {
        ClusterSystem {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// The membership view's way to the event stream. A member that leaves or
/// rejoins the rotation changes the listings it is in, so the receptionist
/// hears of it too (actor §3.7).
struct RotationSink {
    events: Arc<dyn EventSink>,
    receptionist: Arc<ReceptionistState>,
}

impl EventSink for RotationSink {
    fn emit(&self, event: Event) {
        let moved = match event {
            Event::MemberDraining { node, .. }
            | Event::MemberResumed { node, .. }
            | Event::NodeDown { node, .. } => Some(node),
            _ => None,
        };
        self.events.emit(event);
        if let Some(node) = moved {
            self.receptionist.rotation_changed(node);
        }
    }
}

impl<C, E, S, T> ClusterSystem<C, E, S, T>
where
    C: Clock,
    E: Entropy,
    S: Spawner,
    T: Transport,
{
    /// Start a node that reads its inbound frames from `inbound`.
    pub fn start(
        node: NodeId,
        clock: C,
        entropy: E,
        spawner: S,
        transport: T,
        inbound: Receiver<(NodeId, Frame)>,
        config: ClusterConfig,
    ) -> ClusterSystem<C, E, S, T> {
        let mode = config.membership;
        let swim = mode.detector().unwrap_or_default();
        let host = LocalHost::new(
            node,
            Arc::clone(&config.events),
            config.mailbox_capacity,
            config.incarnation,
        );
        let receptionist = Arc::<ReceptionistState>::default();
        let told = Arc::new(RotationSink {
            events: Arc::clone(&config.events),
            receptionist: Arc::clone(&receptionist),
        });
        let membership = Membership::new(node, &mode, told, config.joining);
        let raft = match &mode {
            MembershipMode::Leader(leader) => {
                let engine = Arc::new(MultiRaft::new(node, &leader.raft));
                // The control group reloads no snapshot: it never compacts.
                engine.create_group(
                    GroupId::CONTROL,
                    leader.raft.voters.clone(),
                    Vec::new(),
                    clock.now(),
                );
                Some(engine)
            }
            _ => None,
        };
        let system = ClusterSystem {
            inner: Arc::new(Inner {
                clock,
                entropy,
                spawner,
                transport,
                codec: config.codec,
                host,
                membership,
                mode: mode.clone(),
                raft,
                swim,
                events: config.events,
                calls: Waiters::new(config.incarnation),
                pings: Waiters::new(config.incarnation),
                receptionist,
                commit_sinks: Mutex::default(),
                applying: Mutex::default(),
                stopped: AtomicBool::new(false),
                singleton_managers: Arc::default(),
                authorizer: config.authorizer,
            }),
        };
        let launch = |task: BoxFuture<'static, ()>| system.inner.spawner.launch(task);
        launch(Box::pin(system.clone().receive_loop(inbound)));
        if mode.detector().is_some() {
            launch(Box::pin(system.clone().detector()));
            // Anti-entropy runs only with a detector, so a detector-less system
            // stays quiescent.
            launch(Box::pin(system.clone().anti_entropy(swim.probe_interval)));
        }
        match &mode {
            MembershipMode::Registry(registry) => launch(Box::pin(
                system
                    .clone()
                    .registry_sync(Arc::clone(&registry.client), registry.sync_interval),
            )),
            MembershipMode::Leader(leader) => {
                launch(Box::pin(system.clone().raft_driver(leader.clone())))
            }
            _ => {}
        }
        system
    }

    pub fn node(&self) -> NodeId {
        self.inner.host.node()
    }

    pub fn entropy(&self) -> &E {
        &self.inner.entropy
    }

    /// This node's membership view, read-only: only the mode's loops write it.
    pub fn membership(&self) -> &Membership {
        &self.inner.membership
    }

    /// Add `node` to this node's view as an up member (actor-cluster §5.3).
    pub fn add_member(&self, node: NodeId) {
        self.inner
            .membership
            .add_member(node, self.inner.clock.now());
    }

    /// Leave the cluster for good (actor-cluster §5.3): announce it, and return
    /// once the departure has spread. Where a member finalizes it, this id never
    /// rejoins, so a node that will restart calls only [`Self::stop`]. The caller then drains what it still holds and
    /// calls [`Self::stop`].
    ///
    /// Where a member finalizes a leave (leader and gossip modes), it has spread
    /// when this node sees its own down, and the wait is bounded for when that
    /// authority cannot act. Elsewhere it has spread once every member was
    /// told. Alone, or without a detector to carry it, this returns at once.
    pub async fn leave(&self) {
        let inner = &self.inner;
        inner.membership.begin_leaving();
        if inner.mode.detector().is_none() || inner.membership.members().is_empty() {
            return;
        }
        let finalizes = matches!(
            inner.mode,
            MembershipMode::Leader(_) | MembershipMode::Gossip(_)
        );
        let deadline = inner.clock.now() + LEAVE_ROUNDS * inner.swim.probe_interval;
        loop {
            self.gossip_to_all().await;
            let left = self.is_terminal(self.node());
            if !finalizes || left || inner.clock.now() >= deadline {
                return;
            }
            inner.clock.sleep(inner.swim.rtt).await;
        }
    }

    /// Probe every member at once, and wait one round trip for the first
    /// answer. Each probe carries this node's view and each answer the
    /// member's, so both spread now and not at one random probe a round.
    async fn gossip_to_all(&self) {
        let membership = &self.inner.membership;
        let incarnation = membership.self_incarnation();
        let digest = membership.digest();
        self.probe(|seq| {
            membership
                .members()
                .into_iter()
                .map(|member| {
                    let ping = Frame::Ping {
                        seq,
                        incarnation,
                        digest: digest.clone(),
                    };
                    (member, ping)
                })
                .collect()
        })
        .await;
    }

    /// Admit `node` up through the mode's authority (actor-cluster §5.4).
    ///
    /// This and the three below succeed once the change holds: the registry
    /// acknowledged it, or this node saw it committed. One that already holds
    /// succeeds at once, and any node of the cluster can be asked.
    pub async fn admit(&self, node: NodeId) -> Result<(), MembershipError> {
        self.command(MembershipCommand::Admit(node)).await
    }

    /// Cordon `node`, reversibly (actor-cluster §5.1).
    pub async fn drain(&self, node: NodeId) -> Result<(), MembershipError> {
        self.command(MembershipCommand::Drain(node)).await
    }

    pub async fn resume(&self, node: NodeId) -> Result<(), MembershipError> {
        self.command(MembershipCommand::Resume(node)).await
    }

    /// Down `node` for good (invariant #15), running the cascade on every node.
    pub async fn decommission(&self, node: NodeId) -> Result<(), MembershipError> {
        self.command(MembershipCommand::Down(node)).await
    }

    async fn command(&self, command: MembershipCommand) -> Result<(), MembershipError> {
        match &self.inner.mode {
            MembershipMode::Registry(registry) => {
                self.can_land(command)?;
                let client = &registry.client;
                let written = match command {
                    MembershipCommand::Admit(node) => client.register(node).await,
                    MembershipCommand::Drain(node) => {
                        client.set_state(node, RegistryState::Draining).await
                    }
                    MembershipCommand::Resume(node) => {
                        client.set_state(node, RegistryState::Up).await
                    }
                    MembershipCommand::Leave(node) | MembershipCommand::Down(node) => {
                        client.deregister(node).await
                    }
                };
                match written {
                    Ok(_) => Ok(()),
                    Err(RegistryError::Unavailable) => Err(MembershipError::Unavailable),
                }
            }
            MembershipMode::Leader(leader) => {
                self.can_land(command)?;
                self.propose_and_wait(leader, command).await
            }
            _ => Err(MembershipError::NoAuthority),
        }
    }

    /// Refuse what this node's view already rules out. Down is terminal, so
    /// only a down still lands on a down node; and the cordon needs a member,
    /// where admitting is how a node becomes one.
    fn can_land(&self, command: MembershipCommand) -> Result<(), MembershipError> {
        let (node, status) = command.effect();
        if status == MemberStatus::Down {
            return Ok(());
        }
        if self.is_terminal(node) {
            return Err(MembershipError::NodeDown);
        }
        let admits = matches!(command, MembershipCommand::Admit(_));
        if !admits && self.inner.membership.state_of(node).is_none() {
            return Err(MembershipError::UnknownNode);
        }
        Ok(())
    }

    /// Whether `node`, this one included, is down or a tombstone.
    fn is_terminal(&self, node: NodeId) -> bool {
        matches!(
            self.inner.membership.state_of(node),
            Some(MemberStatus::Down | MemberStatus::Removed)
        )
    }

    /// Re-propose `command` every heartbeat until this node sees its effect, for
    /// at most ten election timeouts. Re-proposing survives a lost frame or a
    /// leader change; the leader dedups, and applying twice changes nothing.
    async fn propose_and_wait(
        &self,
        leader: &LeaderMode,
        command: MembershipCommand,
    ) -> Result<(), MembershipError> {
        let (node, status) = command.effect();
        let deadline = self.inner.clock.now() + 10 * leader.raft.election_timeout;
        loop {
            // A tombstone still counts as the down it came from.
            let down = self.is_terminal(node);
            if status == MemberStatus::Down && down
                || self.inner.membership.state_of(node) == Some(status)
            {
                return Ok(());
            }
            // Down while it waited: the transition asked for can no longer land.
            if down {
                return Err(MembershipError::NodeDown);
            }
            if self.inner.clock.now() >= deadline {
                return Err(MembershipError::Unavailable);
            }
            self.propose_or_forward(GroupId::CONTROL, command.encode(), &leader.raft.voters)
                .await;
            self.inner.clock.sleep(leader.raft.heartbeat_interval).await;
        }
    }

    /// Make `node` a voter of the control group (actor-cluster §5.4.3 item 2). Only
    /// its leader can, so elsewhere this is [`MembershipError::NotLeader`].
    pub async fn add_voter(&self, node: NodeId) -> Result<(), MembershipError> {
        self.voter_change(node, true).await
    }

    pub async fn remove_voter(&self, node: NodeId) -> Result<(), MembershipError> {
        self.voter_change(node, false).await
    }

    async fn voter_change(&self, node: NodeId, add: bool) -> Result<(), MembershipError> {
        let MembershipMode::Leader(leader) = &self.inner.mode else {
            return Err(MembershipError::NoAuthority);
        };
        let Some(control) = self.group(GroupId::CONTROL).filter(|c| c.is_leader()) else {
            return Err(MembershipError::NotLeader {
                leader: self.leader(),
            });
        };
        if control.has_voter(node) == add {
            return Ok(());
        }
        let change = if add {
            EntryPayload::AddVoter(node)
        } else {
            EntryPayload::RemoveVoter(node)
        };
        // Re-proposed each beat: the log refuses a voter change while another
        // is pending.
        let deadline = self.inner.clock.now() + 10 * leader.raft.election_timeout;
        while self.inner.clock.now() < deadline {
            if control.has_voter(node) == add {
                return Ok(());
            }
            control.propose(change.clone());
            self.inner.clock.sleep(leader.raft.heartbeat_interval).await;
        }
        Err(MembershipError::Unavailable)
    }

    /// Append `command` when leading `group`; else forward it to the known
    /// leader; else, knowing none, send it to every one of `voters`, which
    /// forward it to theirs.
    async fn propose_or_forward(&self, group: GroupId, command: Vec<u8>, voters: &[NodeId]) {
        let Some(raft) = self.group(group) else {
            return;
        };
        if raft.is_leader() {
            raft.propose(EntryPayload::App(command));
            return;
        }
        if let Some(target) = raft.leader_hint() {
            let frame = Frame::RaftPropose {
                group,
                command,
                forwarded: true,
            };
            let _ = self.inner.transport.send(target, frame).await;
            return;
        }
        for &voter in voters.iter().filter(|&&v| v != self.node()) {
            let frame = Frame::RaftPropose {
                group,
                command: command.clone(),
                forwarded: false,
            };
            let _ = self.inner.transport.send(voter, frame).await;
        }
    }

    pub(crate) fn group(&self, group: GroupId) -> Option<Arc<RaftGroup>> {
        self.inner.raft.as_ref()?.group(group)
    }

    /// The election timeout, in leader-based mode.
    fn election_timeout(&self) -> Option<Duration> {
        Some(self.inner.raft.as_ref()?.election_timeout())
    }

    fn commit_sinks(&self) -> MutexGuard<'_, BTreeMap<GroupId, Sender<Committed>>> {
        self.inner
            .commit_sinks
            .lock()
            .expect("commit sinks poisoned")
    }

    /// The membership authority as this node sees it: the control group's leader,
    /// or the gossip coordinator. `None` in static and registry modes.
    pub fn leader(&self) -> Option<NodeId> {
        match &self.inner.mode {
            MembershipMode::Gossip(_) => self.inner.membership.coordinator(),
            MembershipMode::Leader(_) => self.group(GroupId::CONTROL)?.leader_hint(),
            _ => None,
        }
    }

    /// The placement owner of `key` among this node's serving members
    /// (cluster-utilities §4), so converged nodes agree.
    pub fn place(&self, key: &[u8]) -> Option<NodeId> {
        crate::placement::owner(&self.inner.membership.serving_members(), key)
    }

    /// Stop this node: its loops end and the transport is released. Frames
    /// already queued are dropped, so a successor can take over its durable state.
    /// Idempotent.
    pub fn stop(&self) {
        self.inner.stopped.store(true, Ordering::Relaxed);
        self.inner.singleton_managers.stop();
        self.inner.transport.stop();
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.inner.stopped.load(Ordering::Relaxed)
    }

    /// Resolve once this node is stopped and every singleton manager it ran
    /// has ended, each after its instance terminated (cluster-utilities §5
    /// item 5). A node that hosts no singleton resolves at its stop. The wait
    /// has no bound of its own: an instance that ignores its stop message
    /// holds it, so the caller bounds it.
    pub async fn wait_stopped(&self) {
        self.inner.singleton_managers.drained().await;
    }

    /// The node's singleton managers, which each running one joins.
    pub(crate) fn singleton_managers(&self) -> Arc<Managers> {
        Arc::clone(&self.inner.singleton_managers)
    }

    /// The detector's probe interval, the cadence other loops reuse.
    pub(crate) fn probe_interval(&self) -> Duration {
        self.inner.swim.probe_interval
    }

    /// Send the frames `build` makes for a fresh seq and wait one round trip for
    /// the ack. Returns the acked incarnation.
    async fn probe(&self, build: impl FnOnce(u64) -> Vec<(NodeId, Frame)>) -> Option<u64> {
        let (tx, rx) = oneshot::channel();
        let seq = self.inner.pings.register(tx);
        for (to, frame) in build(seq) {
            let _ = self.inner.transport.send(to, frame).await;
        }
        let acked = self.inner.clock.timeout(self.inner.swim.rtt, rx).await;
        self.inner.pings.take(seq);
        acked.and_then(Result::ok)
    }

    /// The node-down cascade (actor-cluster §5.5): fail every ask to `node`
    /// `Unreachable`, and tell local watchers of its actors.
    async fn node_down_cascade(&self, node: NodeId) {
        let failed: Vec<_> = {
            let mut calls = self.inner.calls.lock();
            let ids: Vec<u64> = calls
                .iter()
                .filter(|(_, (target, _))| *target == node)
                .map(|(&id, _)| id)
                .collect();
            ids.into_iter().filter_map(|id| calls.remove(&id)).collect()
        };
        for (_, waiter) in failed {
            let _ = waiter.send(Err(CallError::Unreachable));
        }
        self.inner.host.synthesize_node_down(node).await;
    }

    /// Apply the control group's commits as membership transitions, each stamped
    /// with its index (actor-cluster §5.2).
    ///
    /// Fails closed (compatibility V2): an entry this node skips is one its peers
    /// apply, leaving a gap in its member set while it still votes. So on an entry
    /// it cannot read, or a snapshot (the control group never compacts), it stops
    /// applying for good. It keeps gossiping, so peers still deliver the outcome of
    /// every transition it can name, and keeps acknowledging appends, which are
    /// about durability; `raft_driver` hands its leadership away.
    ///
    /// Returns the nodes the commits downed, for the caller to run the cascade.
    fn apply_membership_commits(&self) -> Vec<NodeId> {
        let mut downed = Vec::new();
        let _applying = self.inner.applying.lock().expect("applying poisoned");
        let committed = self
            .group(GroupId::CONTROL)
            .map(|control| control.take_committed())
            .unwrap_or_default();
        let membership = &self.inner.membership;
        if membership.failure().is_some() {
            return downed;
        }
        for observation in committed {
            let (index, bytes) = match observation {
                Committed::Apply { index, command } => (index, command),
                Committed::Snapshot { index, .. } => {
                    membership.stop_applying(format!(
                        "control group: a snapshot through index {index} was committed, \
                         which this build cannot install, so this node stopped applying \
                         membership transitions rather than skip the ones it subsumes",
                    ));
                    return downed;
                }
            };
            let command = match MembershipCommand::decode(&bytes) {
                Ok(command) => command,
                Err(why) => {
                    membership.stop_applying(format!(
                        "control group: committed entry {index} is not a MembershipCommand \
                         this build can read ({why}), so this node stopped applying \
                         membership transitions rather than skip one its peers will apply",
                    ));
                    return downed;
                }
            };
            let (node, status) = command.effect();
            if membership.apply_stamped(node, status, index, self.inner.clock.now()) {
                downed.push(node);
            }
        }
        downed
    }

    /// Move an application group's commits to its stream. The sinks stay locked
    /// from the take to the last send, so commit order holds.
    fn route_commits(&self, group: GroupId) {
        let mut sinks = self.commit_sinks();
        let Some(raft) = self.group(group) else {
            return;
        };
        let committed = raft.take_committed();
        let dropped = sinks.get(&group).is_some_and(|sink| {
            committed
                .into_iter()
                .any(|observation| sink.try_send(observation).is_err())
        });
        // The caller wanted only the election (`open_group`).
        if dropped {
            sinks.remove(&group);
        }
    }

    fn send_later(&self, to: NodeId, frame: Frame) {
        let transport = self.inner.transport.clone();
        self.inner.spawner.launch(Box::pin(async move {
            let _ = transport.send(to, frame).await;
        }));
    }
}

impl<C, E, S, T> ActorSystem for ClusterSystem<C, E, S, T>
where
    C: Clock,
    E: Entropy,
    S: Spawner,
    T: Transport,
{
    fn node(&self) -> NodeId {
        self.inner.host.node()
    }

    type Clock = C;

    fn clock(&self) -> &C {
        &self.inner.clock
    }

    fn launch(&self, task: BoxFuture<'static, ()>) {
        self.inner.spawner.launch(task);
    }

    fn emit(&self, event: Event) {
        self.inner.events.emit(event);
    }

    fn next_random(&self) -> u64 {
        self.inner.entropy.next_u64()
    }

    fn codec(&self) -> Codec {
        self.inner.codec
    }
}

impl<C, E, S, T> ActorHost for ClusterSystem<C, E, S, T>
where
    C: Clock,
    E: Entropy,
    S: Spawner,
    T: Transport,
{
    fn spawn_factory<A: Actor<System = Self>>(
        &self,
        factory: ActorFactory<A>,
        parent: Option<ActorId>,
    ) -> ActorRef<A> {
        self.inner.host.spawn_actor(self.clone(), factory, parent)
    }

    fn resolve_local<A: Actor<System = Self>>(&self, id: &ActorId) -> Option<Mailbox<A>> {
        self.inner.host.resolve_local(id)
    }

    fn is_local(&self, id: &ActorId) -> bool {
        self.inner.host.is_local(id)
    }

    fn in_rotation(&self, node: NodeId) -> bool {
        self.inner.membership.in_rotation(node)
    }

    async fn remote_ask(
        &self,
        recipient: &ActorId,
        manifest: Manifest,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>, CallError> {
        let (tx, rx) = oneshot::channel();
        let id = self.inner.calls.register((recipient.node(), tx));
        // Checked once registered: a down after the check finds the waiter in
        // its cascade, and one before it is seen here.
        if self.inner.membership.is_down(recipient.node()) {
            self.inner.calls.take(id);
            return Err(CallError::Unreachable);
        }
        let frame = Frame::Envelope {
            recipient: recipient.clone(),
            manifest: manifest.to_string(),
            correlation: Some(CallId(id)),
            payload,
        };
        if self
            .inner
            .transport
            .send(recipient.node(), frame)
            .await
            .is_err()
        {
            self.inner.calls.take(id);
            return Err(CallError::Unreachable);
        }
        // The cascade completes the waiter first if the node goes down.
        let outcome = self.inner.clock.timeout(timeout, rx).await;
        if !matches!(outcome, Some(Ok(_))) {
            self.inner.calls.take(id);
        }
        match outcome {
            Some(Ok(outcome)) => outcome,
            Some(Err(_)) => Err(CallError::Unreachable),
            None => Err(CallError::Timeout),
        }
    }

    async fn remote_tell(
        &self,
        recipient: &ActorId,
        manifest: Manifest,
        payload: Vec<u8>,
    ) -> Result<(), CallError> {
        if self.inner.membership.is_down(recipient.node()) {
            return Err(CallError::Unreachable);
        }
        let frame = Frame::Envelope {
            recipient: recipient.clone(),
            manifest: manifest.to_string(),
            correlation: None,
            payload,
        };
        self.inner
            .transport
            .send(recipient.node(), frame)
            .await
            .map_err(|_| CallError::Unreachable)
    }

    /// A target already gone, locally or on a down node, is reported at once
    /// (invariant #12). The report is launched, not awaited: it waits on the
    /// watcher's mailbox, which may be the caller's own.
    fn watch(&self, target: ActorId, watcher: ActorId, deliver: WatchDelivery) {
        if self.is_local(&target) {
            self.inner.host.watch(self, target, watcher, deliver);
            return;
        }
        // Held here for the cascade, and registered with the target's node for an
        // ordinary stop.
        self.inner
            .host
            .add_watch(target.clone(), watcher.clone(), deliver);
        let node = target.node();
        // Checked once registered, as in `remote_ask`. The cascade takes each
        // watch it reports, so running it twice signals once.
        if self.inner.membership.is_down(node) {
            let system = self.clone();
            self.inner.spawner.launch(Box::pin(
                async move { system.node_down_cascade(node).await },
            ));
            return;
        }
        self.send_later(node, Frame::Watch { target, watcher });
    }

    fn unwatch(&self, target: &ActorId, watcher: &ActorId) {
        self.inner.host.remove_watch(target, watcher);
        if !self.is_local(target) {
            let frame = Frame::Unwatch {
                target: target.clone(),
                watcher: watcher.clone(),
            };
            self.send_later(target.node(), frame);
        }
    }

    fn receptionist_state(&self) -> Arc<ReceptionistState> {
        Arc::clone(&self.inner.receptionist)
    }

    /// Broadcast to every peer; a missed frame is repaired by anti-entropy.
    fn replicate_registration(&self, registration: &Registration) {
        for peer in self.inner.membership.members() {
            self.send_later(peer, Frame::Receptionist(registration.clone()));
        }
    }
}

impl<C, E, S, T> RaftConsensus for ClusterSystem<C, E, S, T>
where
    C: Clock,
    E: Entropy,
    S: Spawner,
    T: Transport,
{
    fn cluster_voters(&self) -> Vec<NodeId> {
        self.group(GroupId::CONTROL)
            .map(|control| control.voters())
            .unwrap_or_default()
    }

    fn configured_voters(&self) -> Vec<NodeId> {
        match &self.inner.mode {
            MembershipMode::Leader(leader) => leader.raft.voters.clone(),
            _ => Vec::new(),
        }
    }

    fn serving_members(&self) -> Vec<NodeId> {
        self.inner.membership.serving_members()
    }

    fn reconfigure_group(&self, group: GroupId, voters: Vec<NodeId>) {
        let Some(raft) = self.group(group).filter(|raft| raft.is_leader()) else {
            return;
        };
        let desired: BTreeSet<NodeId> = voters.into_iter().collect();
        let current: BTreeSet<NodeId> = raft.voters().into_iter().collect();
        for &node in desired.difference(&current) {
            raft.propose(EntryPayload::AddVoter(node));
        }
        for &node in current.difference(&desired) {
            raft.propose(EntryPayload::RemoveVoter(node));
        }
    }

    /// The sinks stay locked from before the group exists until its sink is in
    /// place: a commit is routed under that lock, so none of the new group's
    /// can pass before the stream is there to take it. The reloaded snapshot is
    /// sent first, so it precedes them all.
    fn open_group(&self, group: GroupId, voters: Vec<NodeId>) -> Receiver<Committed> {
        let (tx, rx) = async_channel::unbounded();
        let Some(raft) = &self.inner.raft else {
            return rx;
        };
        let mut sinks = self.commit_sinks();
        let (_, reloaded) = raft.create_group(group, voters, Vec::new(), self.inner.clock.now());
        if let Some(snapshot) = reloaded {
            let _ = tx.try_send(snapshot);
        }
        // Replacing the sink of an earlier opening ends that stream.
        sinks.insert(group, tx);
        rx
    }

    fn remove_group(&self, group: GroupId) {
        if let Some(raft) = &self.inner.raft {
            raft.remove_group(group);
        }
        self.commit_sinks().remove(&group);
    }

    async fn propose_to(&self, group: GroupId, command: Vec<u8>) {
        let voters = self
            .group(group)
            .map(|raft| raft.voters())
            .unwrap_or_default();
        self.propose_or_forward(group, command, &voters).await;
    }

    async fn transfer_leadership(&self, group: GroupId, target: NodeId) -> bool {
        let Some(raft) = self.group(group) else {
            return false;
        };
        let (started, out) = raft.transfer_leadership(target);
        self.apply_raft_output(group, out).await;
        started
    }

    fn group_is_leader(&self, group: GroupId) -> bool {
        self.group(group).is_some_and(|g| g.is_leader())
    }

    fn leading_term(&self, group: GroupId) -> Option<u64> {
        self.group(group)?.leading_term()
    }

    fn group_leader(&self, group: GroupId) -> Option<NodeId> {
        self.group(group)?.leader_hint()
    }

    fn leased_term(&self, group: GroupId) -> Option<u64> {
        self.group(group)?.leased_term(self.inner.clock.now())
    }

    /// The lease when it holds; else one heartbeat round to every member,
    /// stamped now, and a wait until a quorum echoes that stamp or later. A voter
    /// that echoes it had not moved to a higher term when the round reached it,
    /// so no newer leader was elected before the round began.
    async fn confirm_leadership(&self, group: GroupId) -> Option<u64> {
        let raft = self.group(group)?;
        let since = self.inner.clock.now();
        if let Some(term) = raft.leased_term(since) {
            return Some(term);
        }
        let (term, out) = raft.begin_confirm(since)?;
        self.apply_raft_output(group, out).await;
        let deadline = since + self.election_timeout()?;
        loop {
            let wait = match raft.confirm_status(term, since) {
                Confirmation::Confirmed => return Some(term),
                Confirmation::Lost => return None,
                Confirmation::Pending(wait) => wait,
            };
            let remaining = deadline.duration_since(self.inner.clock.now());
            if remaining.is_zero() {
                return None;
            }
            // A closed receiver is a change of role or term, which the next
            // status reports.
            let _ = self.inner.clock.timeout(remaining, wait.recv()).await;
        }
    }
}

impl<C: Clock, E: Entropy, S: Spawner, T: Transport> ClusterSystem<C, E, S, T> {
    /// A consensus step that wrote waits for the frames behind it: once none is
    /// queued, one flush saves them all. Saved one by one, the votes of many
    /// groups would hold up every heartbeat and probe queued with them.
    async fn receive_loop(self, inbound: Receiver<(NodeId, Frame)>) {
        let mut unsaved = UnsavedSteps::new();
        loop {
            if inbound.is_empty() || unsaved.len() >= MAX_UNSAVED {
                for (group, raft, step) in unsaved.drain(..) {
                    self.apply_raft_output(group, raft.save(step)).await;
                }
            }
            let Ok((from, frame)) = inbound.recv().await else {
                return;
            };
            if self.is_stopped() {
                return;
            }
            self.dispatch(from, frame, &mut unsaved).await;
        }
    }

    /// Take one consensus message, and return what its group announces. `None`
    /// when no group runs here, or the step wrote and went to `unsaved`.
    fn raft_step(
        &self,
        from: NodeId,
        group: GroupId,
        message: RaftMessage,
        unsaved: &mut UnsavedSteps,
    ) -> Option<RaftOutput> {
        let raft = self.group(group)?;
        let step = raft.handle(from, message, self.inner.clock.now(), &self.inner.entropy);
        if step.pending() {
            unsaved.push((group, raft, step));
            return None;
        }
        Some(raft.save(step))
    }

    async fn dispatch(&self, from: NodeId, frame: Frame, unsaved: &mut UnsavedSteps) {
        match frame {
            Frame::Envelope {
                recipient,
                manifest,
                correlation,
                payload,
            } => {
                self.handle_envelope(from, recipient, manifest, correlation, payload)
                    .await
            }
            Frame::Reply {
                correlation,
                outcome,
            } => {
                let asked = |&(target, _): &(NodeId, _)| target == from;
                if let Some((_, tx)) = self.inner.calls.take_if(correlation.0, asked) {
                    let _ = tx.send(outcome);
                }
            }
            Frame::Ping {
                seq,
                incarnation,
                digest,
            } => {
                let membership = &self.inner.membership;
                let missed = membership.missed_downs(&digest);
                self.absorb_gossip(from, incarnation, digest).await;
                let mut digest = membership.digest();
                digest.extend(missed);
                let ack = Frame::Ack {
                    seq,
                    incarnation: membership.self_incarnation(),
                    digest,
                };
                let _ = self.inner.transport.send(from, ack).await;
            }
            Frame::Ack {
                seq,
                incarnation,
                digest,
            } => self.complete_probe(from, seq, incarnation, digest).await,
            Frame::PingReq {
                seq,
                target,
                incarnation,
                digest,
            } => {
                self.absorb_gossip(from, incarnation, digest).await;
                self.inner
                    .spawner
                    .launch(Box::pin(self.clone().relay_probe(from, seq, target)));
            }
            // An indirect ack answers for the target a helper reached.
            Frame::IndirectAck {
                seq,
                target,
                incarnation,
                digest,
            } => self.complete_probe(target, seq, incarnation, digest).await,
            Frame::Watch { target, watcher } => self.handle_watch(target, watcher),
            Frame::Unwatch { target, watcher } => self.inner.host.remove_watch(&target, &watcher),
            // Addressed to one watcher: fanning it out to every watcher of `target`
            // would hand one that re-watches a second signal (invariant #11).
            Frame::Terminated {
                target,
                watcher,
                reason,
            } => {
                self.inner
                    .host
                    .deliver_terminated_to(&target, &watcher, reason)
                    .await
            }
            Frame::Receptionist(registration) => self.record_registration(registration),
            Frame::ReceptionistSync { entries } => {
                for registration in entries {
                    self.record_registration(registration);
                }
            }
            Frame::Raft { group, message } => {
                if let Some(out) = self.raft_step(from, group, message, unsaved) {
                    self.apply_raft_output(group, out).await;
                }
            }
            // Each beat reaches its group as a lone append would; only the replies
            // are gathered, so one batch in yields one batch out. The rare beat
            // that made its group write answers alone, once that is saved.
            Frame::RaftHeartbeats { beats } => {
                let mut replies = Vec::with_capacity(beats.len());
                for beat in beats {
                    let group = beat.group;
                    let append = beat.into_append();
                    let Some(mut out) = self.raft_step(from, group, append, unsaved) else {
                        continue;
                    };
                    out.messages.retain(|(_, message)| {
                        match RaftBeatReply::from_reply(group, message) {
                            Some(reply) => {
                                replies.push(reply);
                                false
                            }
                            None => true,
                        }
                    });
                    self.apply_raft_output(group, out).await;
                }
                if !replies.is_empty() {
                    let frame = Frame::RaftHeartbeatReplies { replies };
                    let _ = self.inner.transport.send(from, frame).await;
                }
            }
            Frame::RaftHeartbeatReplies { replies } => {
                for reply in replies {
                    let group = reply.group;
                    let reply = reply.into_reply();
                    if let Some(out) = self.raft_step(from, group, reply, unsaved) {
                        self.apply_raft_output(group, out).await;
                    }
                }
            }
            // An inbound proposal is forwarded at most once and never fanned out:
            // the proposer's re-submission covers a stale leader.
            Frame::RaftPropose {
                group,
                command,
                forwarded,
            } => {
                let Some(raft) = self.group(group) else {
                    return;
                };
                if raft.is_leader() {
                    raft.propose(EntryPayload::App(command));
                } else if !forwarded && let Some(target) = raft.leader_hint() {
                    let frame = Frame::RaftPropose {
                        group,
                        command,
                        forwarded: true,
                    };
                    let _ = self.inner.transport.send(target, frame).await;
                }
            }
        }
    }

    /// Hearing from `alive` is direct evidence it lives; its digest is gossip.
    async fn absorb_gossip(&self, alive: NodeId, incarnation: u64, digest: Vec<MemberDigest>) {
        let now = self.inner.clock.now();
        self.inner
            .membership
            .mark_alive_direct(alive, incarnation, now);
        for node in self.inner.membership.merge(digest, now) {
            self.node_down_cascade(node).await;
        }
    }

    /// `alive` answered probe `seq`, directly or through a helper.
    async fn complete_probe(
        &self,
        alive: NodeId,
        seq: u64,
        incarnation: u64,
        digest: Vec<MemberDigest>,
    ) {
        self.absorb_gossip(alive, incarnation, digest).await;
        if let Some(tx) = self.inner.pings.take(seq) {
            let _ = tx.send(incarnation);
        }
    }

    /// Deliver to a local actor, and relay the reply of an ask. A refused envelope
    /// is never decoded; a refused tell leaves only its event.
    async fn handle_envelope(
        &self,
        from: NodeId,
        recipient: ActorId,
        manifest: String,
        correlation: Option<CallId>,
        payload: Vec<u8>,
    ) {
        if let Some(authorizer) = &self.inner.authorizer
            && !authorizer.authorize(from, &recipient, &manifest)
        {
            let refusal = CallError::System("unauthorized".into());
            self.inner.events.emit(Event::Undelivered {
                actor: recipient,
                manifest,
                error: refusal.clone(),
            });
            if let Some(correlation) = correlation {
                let frame = Frame::Reply {
                    correlation,
                    outcome: Err(refusal),
                };
                let _ = self.inner.transport.send(from, frame).await;
            }
            return;
        }
        let reply = self
            .inner
            .host
            .deliver(self, &recipient, &manifest, &payload);
        if let Some(correlation) = correlation {
            let transport = self.inner.transport.clone();
            self.inner.spawner.launch(Box::pin(async move {
                let frame = Frame::Reply {
                    correlation,
                    outcome: reply.await,
                };
                let _ = transport.send(from, frame).await;
            }));
        }
    }

    /// A remote watcher's interest in a local actor, answered at once if it is
    /// gone. The delivery holds the system weakly: system, host, closure, system
    /// would be a cycle.
    fn handle_watch(&self, target: ActorId, watcher: ActorId) {
        let weak: Weak<Inner<C, E, S, T>> = Arc::downgrade(&self.inner);
        let watcher_id = watcher.clone();
        let deliver: WatchDelivery = Arc::new(move |signal: Terminated| {
            if let Some(inner) = weak.upgrade() {
                let frame = Frame::Terminated {
                    target: signal.id,
                    watcher: watcher_id.clone(),
                    reason: signal.reason,
                };
                (ClusterSystem { inner }).send_later(watcher_id.node(), frame);
            }
            Box::pin(async {}) as BoxFuture<'static, ()>
        });
        self.inner.host.watch(self, target, watcher, deliver);
    }

    /// Record a peer's registration, unless its actor lives on a node already
    /// down: a broadcast racing the down must not resurrect it (actor-cluster §5.5).
    fn record_registration(&self, registration: Registration) {
        if !self.inner.membership.is_down(registration.actor().node()) {
            self.receptionist().record(registration);
        }
    }

    /// Announce an election, deliver the group's commits, and send the messages.
    /// The control group's commits are applied here, in the step they land,
    /// because the cascade they may run must not trail them; another group's go
    /// to its stream.
    async fn apply_raft_output(&self, group: GroupId, out: RaftOutput) {
        if let Some(term) = out.elected {
            self.inner.events.emit(Event::LeaderElected {
                node: self.node(),
                term,
                group: group.get(),
            });
        }
        if group == GroupId::CONTROL {
            for node in self.apply_membership_commits() {
                self.node_down_cascade(node).await;
            }
        } else {
            self.route_commits(group);
        }
        for (to, message) in out.messages {
            let _ = self
                .inner
                .transport
                .send(to, Frame::Raft { group, message })
                .await;
        }
    }

    /// Every heartbeat: tick every group, and on the control group's leader do the
    /// membership duties, each a log entry so each is quorum-gated (invariant #22):
    /// admit reachable joiners, finalize leaves, down whom the policy condemns, and
    /// remove a down voter from the voter set.
    async fn raft_driver(self, mode: LeaderMode) {
        let raft = Arc::clone(self.inner.raft.as_ref().expect("leader mode has raft"));
        let membership = &self.inner.membership;
        // Since when this node has led in unbroken contact with a quorum.
        let mut quorum_since: Option<Instant> = None;
        loop {
            self.inner.clock.sleep(mode.raft.heartbeat_interval).await;
            if self.is_stopped() {
                return;
            }
            let now = self.inner.clock.now();
            // Empty appends go out batched per follower, and before the outputs are
            // applied: applying awaits per group, and a heartbeat that waited
            // behind it would arrive later the more groups there are, which is
            // what starts spurious elections. An append with entries goes alone,
            // so one group's throughput does not wait on another's.
            let mut beats: BTreeMap<NodeId, Vec<RaftBeat>> = BTreeMap::new();
            let mut outputs = raft.tick_all(now, &self.inner.entropy);
            for (group, out) in &mut outputs {
                out.messages.retain(|(to, message)| {
                    match RaftBeat::from_empty_append(*group, message) {
                        Some(beat) => {
                            beats.entry(*to).or_default().push(beat);
                            false
                        }
                        None => true,
                    }
                });
            }
            for (to, beats) in beats {
                let _ = self
                    .inner
                    .transport
                    .send(to, Frame::RaftHeartbeats { beats })
                    .await;
            }
            for (group, out) in outputs {
                self.apply_raft_output(group, out).await;
            }
            let control = raft.group(GroupId::CONTROL).filter(|c| c.is_leader());
            quorum_since = control
                .as_ref()
                .filter(|control| control.hears_quorum(now))
                .map(|_| quorum_since.unwrap_or(now));
            let Some(control) = control else {
                continue;
            };
            if membership.failure().is_some() {
                // A leader that cannot apply its own log would re-propose the same
                // transition forever; it hands the job to a peer instead.
                self.hand_off_control(&mode).await;
                continue;
            }
            let propose = |command: MembershipCommand| {
                control.propose(EntryPayload::App(command.encode()));
            };
            for node in membership.admission_candidates() {
                propose(MembershipCommand::Admit(node));
            }
            for node in membership.leaving_members() {
                propose(MembershipCommand::Leave(node));
            }
            for node in membership.downing_candidates(mode.downing, quorum_since, now) {
                propose(MembershipCommand::Down(node));
            }
            // A down voter leaves the voter set by a committed change
            // (actor-cluster §5.4.3 item 2). Read from the applied view, so the
            // removal follows the down in the log, and re-proposed until it
            // applies; this leader removes itself the same way and retires.
            for node in control.voters() {
                if self.is_terminal(node) {
                    control.propose(EntryPayload::RemoveVoter(node));
                }
            }
        }
    }

    /// Invite each founding voter in turn to take the control group. The founding
    /// set, because the live one comes from the view this node stopped advancing;
    /// a target that is no voter just refuses, and the next tick retries.
    async fn hand_off_control(&self, mode: &LeaderMode) {
        for target in mode
            .raft
            .voters
            .iter()
            .copied()
            .filter(|&n| n != self.node())
        {
            if self.transfer_leadership(GroupId::CONTROL, target).await {
                return;
            }
        }
    }

    /// The SWIM detector (actor-cluster §6): each interval, apply the timeouts, then
    /// probe one random member directly, then through helpers, and suspect it
    /// only if neither answers.
    async fn detector(self) {
        let membership = &self.inner.membership;
        loop {
            self.inner.clock.sleep(self.inner.swim.probe_interval).await;
            if self.is_stopped() {
                return;
            }
            for node in membership.tick(self.inner.clock.now()) {
                self.node_down_cascade(node).await;
            }
            let Some(target) = membership.pick_probe_target(&self.inner.entropy) else {
                continue;
            };
            if self.direct_probe(target).await.is_none() && !self.indirect_probe(target).await {
                membership.mark_suspect(target, self.inner.clock.now());
            }
        }
    }

    async fn direct_probe(&self, target: NodeId) -> Option<u64> {
        self.probe(|seq| {
            let ping = Frame::Ping {
                seq,
                incarnation: self.inner.membership.self_incarnation(),
                digest: self.inner.membership.digest(),
            };
            vec![(target, ping)]
        })
        .await
    }

    /// Ask up to `indirect_count` helpers to probe `target`: one bad link alone
    /// must not raise a suspicion.
    async fn indirect_probe(&self, target: NodeId) -> bool {
        let membership = &self.inner.membership;
        let helpers =
            membership.pick_helpers(self.inner.swim.indirect_count, target, &self.inner.entropy);
        if helpers.is_empty() {
            return false;
        }
        let incarnation = membership.self_incarnation();
        let digest = membership.digest();
        self.probe(|seq| {
            helpers
                .into_iter()
                .map(|helper| {
                    let request = Frame::PingReq {
                        seq,
                        target,
                        incarnation,
                        digest: digest.clone(),
                    };
                    (helper, request)
                })
                .collect()
        })
        .await
        .is_some()
    }

    /// A helper's side: probe `target`, and report its incarnation if it answers.
    async fn relay_probe(self, requester: NodeId, seq: u64, target: NodeId) {
        if let Some(incarnation) = self.direct_probe(target).await {
            let ack = Frame::IndirectAck {
                seq,
                target,
                incarnation,
                digest: self.inner.membership.digest(),
            };
            let _ = self.inner.transport.send(requester, ack).await;
        }
    }

    /// Registry mode (actor-cluster §5.4.2): every interval, apply the registry to the
    /// view, each entry at its revision. A read older than the last one applied is
    /// skipped, so a lagging read reverts nothing; a member gone since the last read
    /// goes down at the read's revision; a failed read changes nothing.
    async fn registry_sync(self, client: Arc<dyn RegistryClient>, interval: Duration) {
        let membership = &self.inner.membership;
        let mut last_revision: Option<u64> = None;
        let mut registered: BTreeSet<NodeId> = BTreeSet::new();
        loop {
            if let Ok(snapshot) = client.fetch().await
                && last_revision.is_none_or(|last| snapshot.revision >= last)
            {
                let advanced = last_revision != Some(snapshot.revision);
                last_revision = Some(snapshot.revision);
                let now = self.inner.clock.now();
                let mut downed = Vec::new();
                let mut present = BTreeSet::new();
                for entry in &snapshot.entries {
                    present.insert(entry.node);
                    let status = match entry.state {
                        RegistryState::Up => MemberStatus::Up,
                        RegistryState::Draining => MemberStatus::Draining,
                    };
                    if membership.apply_stamped(entry.node, status, entry.revision, now) {
                        downed.push(entry.node);
                    }
                }
                for &node in registered.difference(&present) {
                    if membership.apply_stamped(node, MemberStatus::Down, snapshot.revision, now) {
                        downed.push(node);
                    }
                }
                registered = present;
                for node in downed {
                    self.node_down_cascade(node).await;
                }
                if advanced {
                    self.inner.events.emit(Event::RegistrySynced {
                        observer: self.node(),
                        revision: snapshot.revision,
                    });
                }
            }
            self.inner.clock.sleep(interval).await;
            if self.is_stopped() {
                return;
            }
        }
    }

    /// Repair what lost frames left behind, every interval. Re-send `Watch` for
    /// the remote watches on one peer, peers taken in turn: a repeated `Watch` is
    /// idempotent, and answered with `Terminated` once the target is gone. Then
    /// push this node's registrations to a random member, skipping actors on down
    /// nodes.
    async fn anti_entropy(self, interval: Duration) {
        let membership = &self.inner.membership;
        let mut turn = 0usize;
        loop {
            self.inner.clock.sleep(interval).await;
            if self.is_stopped() {
                return;
            }
            self.repair_watches(turn).await;
            turn = turn.wrapping_add(1);
            let mut entries = self.inner.receptionist.digest();
            entries.retain(|registration| !membership.is_down(registration.actor().node()));
            if entries.is_empty() {
                continue;
            }
            if let Some(target) = membership.pick_probe_target(&self.inner.entropy) {
                let _ = self
                    .inner
                    .transport
                    .send(target, Frame::ReceptionistSync { entries })
                    .await;
            }
        }
    }

    async fn repair_watches(&self, turn: usize) {
        let peers = self.inner.membership.members();
        let Some(&peer) = peers.get(turn % peers.len().max(1)) else {
            return;
        };
        for (target, watcher) in self.inner.host.watches_on(peer) {
            let _ = self
                .inner
                .transport
                .send(peer, Frame::Watch { target, watcher })
                .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;
    use crate::raft::RaftConfig;

    const A: NodeId = NodeId::new(1);
    const B: NodeId = NodeId::new(2);
    const C: NodeId = NodeId::new(3);

    /// A node whose clock stands still, whose tasks run until they first wait,
    /// and whose frames go nowhere: each test drives the steps itself.
    #[derive(Clone)]
    struct Still;

    impl Clock for Still {
        fn now(&self) -> Instant {
            Instant::from_nanos(1)
        }

        async fn sleep(&self, _dur: Duration) {
            std::future::pending().await
        }
    }

    impl Entropy for Still {
        fn next_u64(&self) -> u64 {
            0
        }
    }

    impl Spawner for Still {
        fn launch(&self, task: BoxFuture<'static, ()>) {
            let _ = task.now_or_never();
        }
    }

    impl Transport for Still {
        async fn send(
            &self,
            _peer: NodeId,
            _frame: Frame,
        ) -> Result<(), crate::protocol::TransportError> {
            Ok(())
        }
    }

    type StillNode = ClusterSystem<Still, Still, Still, Still>;

    fn node(membership: MembershipMode, incarnation: u64) -> StillNode {
        let config = ClusterConfig {
            membership,
            incarnation,
            ..ClusterConfig::default()
        };
        let (_, inbound) = async_channel::unbounded();
        ClusterSystem::start(A, Still, Still, Still, Still, inbound, config)
    }

    /// The first process under an id, and the one after it.
    fn restarted() -> [StillNode; 2] {
        [1, 2].map(|incarnation| node(MembershipMode::Static { detector: None }, incarnation))
    }

    /// Run a step that waits on nothing.
    fn step(step: impl Future<Output = ()>) {
        step.now_or_never().expect("the step waits on nothing");
    }

    #[test]
    fn a_reply_to_the_process_before_completes_no_ask_of_this_one() {
        let [before, after] = restarted();
        let (old, _waiting) = oneshot::channel();
        let (new, mut answer) = oneshot::channel();
        let late = before.inner.calls.register((B, old));
        let asked = after.inner.calls.register((B, new));
        let reply = |id| Frame::Reply {
            correlation: CallId(id),
            outcome: Ok(vec![7]),
        };
        step(after.dispatch(B, reply(late), &mut UnsavedSteps::new()));
        assert_eq!(answer.try_recv(), Ok(None), "a late reply");
        step(after.dispatch(C, reply(asked), &mut UnsavedSteps::new()));
        assert_eq!(answer.try_recv(), Ok(None), "a reply from another node");
        step(after.dispatch(B, reply(asked), &mut UnsavedSteps::new()));
        assert_eq!(answer.try_recv(), Ok(Some(Ok(vec![7]))));
    }

    /// Else the late ack would clear a suspicion of whomever this process probes.
    #[test]
    fn an_ack_to_the_process_before_answers_no_probe_of_this_one() {
        let [before, after] = restarted();
        let (old, _waiting) = oneshot::channel();
        let (new, mut answer) = oneshot::channel();
        let late = before.inner.pings.register(old);
        let probed = after.inner.pings.register(new);
        let ack = |seq| Frame::Ack {
            seq,
            incarnation: 3,
            digest: Vec::new(),
        };
        step(after.dispatch(B, ack(late), &mut UnsavedSteps::new()));
        assert_eq!(answer.try_recv(), Ok(None));
        step(after.dispatch(B, ack(probed), &mut UnsavedSteps::new()));
        assert_eq!(answer.try_recv(), Ok(Some(3)));
    }

    /// Run `register` against B's down and its cascade on another thread, their
    /// starts shifted a little more each round to cover every interleaving.
    fn race_a_down<R>(register: impl Fn(&StillNode) -> R, check: impl Fn(R)) {
        for round in 0..64 * 64u32 {
            let node = node(MembershipMode::Static { detector: None }, 1);
            node.add_member(B);
            let go = AtomicBool::new(false);
            let wait = |shift: u32| {
                while !go.load(Ordering::Acquire) {
                    std::hint::spin_loop();
                }
                (0..shift).for_each(|_| std::hint::spin_loop());
            };
            let registered = std::thread::scope(|scope| {
                scope.spawn(|| {
                    wait(round % 64);
                    let membership = node.membership();
                    membership.apply_stamped(B, MemberStatus::Down, 1, Instant::ZERO);
                    step(node.node_down_cascade(B));
                });
                go.store(true, Ordering::Release);
                wait(round / 64 % 64);
                register(&node)
            });
            check(registered);
        }
    }

    fn on_b() -> ActorId {
        ActorId::new(B, actor::Path::new("/user/b"), 1)
    }

    #[test]
    fn an_ask_that_races_a_down_does_not_wait_out_its_timeout() {
        race_a_down(
            |node| {
                let node = node.clone();
                let mut ask = Box::pin(async move {
                    let hour = Duration::from_secs(3600);
                    node.remote_ask(&on_b(), Manifest::new("test"), Vec::new(), hour)
                        .await
                });
                // Registered now, or refused.
                let first = ask.as_mut().now_or_never();
                (ask, first)
            },
            |(ask, first)| {
                let outcome = first.or_else(|| ask.now_or_never());
                assert_eq!(outcome, Some(Err(CallError::Unreachable)));
            },
        );
    }

    #[test]
    fn a_watch_that_races_a_down_signals_once() {
        race_a_down(
            |node| {
                let signals = Arc::new(AtomicU64::new(0));
                let count = Arc::clone(&signals);
                let deliver: WatchDelivery = Arc::new(move |signal: Terminated| {
                    assert_eq!(signal.reason, actor::TerminationReason::NodeDown);
                    count.fetch_add(1, Ordering::Relaxed);
                    Box::pin(async {})
                });
                let watcher = ActorId::new(A, actor::Path::new("/user/a"), 1);
                node.watch(on_b(), watcher, deliver);
                signals
            },
            |signals| assert_eq!(signals.load(Ordering::Relaxed), 1),
        );
    }

    /// Two tasks each ran a step that committed, and the later one delivers
    /// first.
    #[test]
    fn a_stream_keeps_commit_order_when_the_later_step_delivers_first() {
        let group = GroupId::application(7);
        let system = node(
            MembershipMode::Leader(LeaderMode {
                swim: SwimConfig::default(),
                raft: RaftConfig::new(vec![A]),
                downing: crate::membership::DowningPolicy::Conservative,
            }),
            1,
        );
        let stream = system.open_group(group, vec![A]);
        let raft = system.group(group).expect("open");
        let commit = |at: u64, command: &[u8]| {
            let now = Instant::ZERO + Duration::from_secs(at);
            let out = raft.save(raft.tick(now, &Still));
            raft.propose(EntryPayload::App(command.to_vec()));
            out
        };
        let elected = commit(10, b"first");
        let first = commit(11, b"second");
        let second = commit(12, b"third");
        for out in [second, first, elected] {
            step(system.apply_raft_output(group, out));
        }
        let commands: Vec<Vec<u8>> = std::iter::from_fn(|| stream.try_recv().ok())
            .map(|observation| match observation {
                Committed::Apply { command, .. } => command,
                Committed::Snapshot { .. } => panic!("no snapshot was taken"),
            })
            .collect();
        assert_eq!(commands, [b"first".to_vec(), b"second".to_vec()]);
    }
}
