//! The in-memory network: real cluster nodes, a wire that loses, duplicates,
//! and delays frames under seed control, and the faults a nemesis applies.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::Clock;
use actor::Codec;
use actor::Entropy;
use actor::Event;
use actor::EventSink;
use actor::Instant;
use actor::NodeId;
use actor_cluster::Authorizer;
use actor_cluster::ClusterConfig;
use actor_cluster::ClusterSystem;
use actor_cluster::DowningPolicy;
use actor_cluster::Frame;
use actor_cluster::GossipMode;
use actor_cluster::LeaderMode;
use actor_cluster::MembershipMode;
use actor_cluster::RaftConfig;
use actor_cluster::RegistryClient;
use actor_cluster::RegistryMode;
use actor_cluster::SwimConfig;
use actor_cluster::Transport;
use actor_cluster::TransportError;

use crate::SimClock;
use crate::SimEntropy;
use crate::SimSpawner;
use crate::Simulation;

/// One cluster node under the simulator.
pub type SimNode = ClusterSystem<SimClock, SimEntropy, SimSpawner, SimTransport>;

/// SWIM timings for a simulated cluster, far tighter than production so a
/// partition scenario does not spend its budget waiting out the detector.
pub fn swim_config() -> SwimConfig {
    SwimConfig {
        probe_interval: Duration::from_millis(100),
        rtt: Duration::from_millis(50),
        suspect_timeout: Duration::from_millis(300),
        indirect_count: 2,
    }
}

pub(crate) const ELECTION_TIMEOUT: Duration = Duration::from_millis(500);
pub(crate) const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);

/// Raft timings for a simulated control group over `voters`: heartbeats an
/// order of magnitude under the election timeout.
pub fn raft_config(voters: Vec<NodeId>) -> RaftConfig {
    let mut config = RaftConfig::new(voters);
    config.election_timeout = ELECTION_TIMEOUT;
    config.heartbeat_interval = HEARTBEAT_INTERVAL;
    config
}

/// Seeded frame faults: loss and duplication as `num / den`, and a delay
/// drawn up to `max_latency`. All off by default.
#[derive(Clone, Copy)]
pub struct FaultPolicy {
    pub drop_num: u64,
    pub drop_den: u64,
    pub duplicate_num: u64,
    pub duplicate_den: u64,
    pub max_latency: Duration,
}

impl Default for FaultPolicy {
    fn default() -> Self {
        FaultPolicy {
            drop_num: 0,
            drop_den: 1,
            duplicate_num: 0,
            duplicate_den: 1,
            max_latency: Duration::ZERO,
        }
    }
}

/// The faults a run actually injected, so a sweep can prove they fired.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FaultStats {
    pub dropped: u64,
    pub duplicated: u64,
    /// Delayed past the 1 ms every frame pays.
    pub delayed: u64,
    /// Dropped by a partition or a crash.
    pub blocked: u64,
    /// The part of `blocked` that carried a message or a reply, not the
    /// cluster's own traffic: the count that shows a call met a partition.
    pub blocked_calls: u64,
    /// Partitions opened in one direction only.
    pub one_way_cuts: u64,
    pub pauses: u64,
    pub restarts: u64,
    pub registry_outages: u64,
    pub registry_stale: u64,
}

impl FaultStats {
    pub(crate) fn add(&mut self, other: FaultStats) {
        self.dropped += other.dropped;
        self.duplicated += other.duplicated;
        self.delayed += other.delayed;
        self.blocked += other.blocked;
        self.blocked_calls += other.blocked_calls;
        self.one_way_cuts += other.one_way_cuts;
        self.pauses += other.pauses;
        self.restarts += other.restarts;
        self.registry_outages += other.registry_outages;
        self.registry_stale += other.registry_stale;
    }
}

/// A node's process was replaced by [`SimNetwork::restart`]. The successor
/// reuses its actor ids, so an invariant forgets the node when it sees this.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeRestarted {
    pub node: NodeId,
}

/// Every frame takes at least this long, so delivery always advances time and
/// same-instant traffic cannot starve the timers. Not a fault: it draws nothing.
const BASE_LATENCY: Duration = Duration::from_millis(1);

/// A node's live process. A restart replaces the whole entry.
struct Process {
    node: NodeId,
    inbox: async_channel::Sender<(NodeId, Frame)>,
    domain: u64,
    system: SimNode,
    /// Its transport was stopped: it sends nothing and nothing reaches it.
    stopped: bool,
}

struct Wire {
    processes: Vec<Process>,
    /// Directed pairs whose frames are dropped.
    blocked: BTreeSet<(NodeId, NodeId)>,
    /// Last delivery instant per directed pair, kept strictly increasing so
    /// FIFO survives the jitter.
    last_delivery: BTreeMap<(NodeId, NodeId), Instant>,
    faults: FaultPolicy,
    stats: FaultStats,
}

impl Wire {
    fn process(&self, node: NodeId) -> Option<&Process> {
        self.processes.iter().find(|p| p.node == node)
    }

    /// Whether the process `domain` is still the one on the wire. A handle to
    /// a process that stopped or was replaced can outlive it.
    fn is_live(&self, domain: u64) -> bool {
        self.processes
            .iter()
            .any(|p| p.domain == domain && !p.stopped)
    }

    fn block(&mut self, from: &[NodeId], to: &[NodeId]) {
        for &f in from {
            for &t in to {
                self.blocked.insert((f, t));
            }
        }
    }
}

/// The network of one simulation, and the cluster on it. Clones share it.
#[derive(Clone)]
pub struct SimNetwork {
    wire: Arc<Mutex<Wire>>,
    clock: SimClock,
    entropy: SimEntropy,
    spawner: SimSpawner,
    mailbox_capacity: usize,
    codec: Codec,
    mode: MembershipMode,
    events: Arc<dyn EventSink>,
    authorizer: Option<Arc<dyn Authorizer>>,
}

impl SimNetwork {
    /// Static membership, no faults, no events, JSON on the wire.
    pub fn new(sim: &Simulation) -> SimNetwork {
        let wire = Arc::new(Mutex::new(Wire {
            processes: Vec::new(),
            blocked: BTreeSet::new(),
            last_delivery: BTreeMap::new(),
            faults: FaultPolicy::default(),
            stats: FaultStats::default(),
        }));
        // Each node's system holds its transport, which holds the wire, which
        // holds the systems: when the run ends, the wire lets them go.
        let weak = Arc::downgrade(&wire);
        sim.on_drop(move || {
            if let Some(wire) = weak.upgrade() {
                let processes = {
                    let mut wire = wire.lock().unwrap_or_else(|e| e.into_inner());
                    std::mem::take(&mut wire.processes)
                };
                drop(processes);
            }
        });
        SimNetwork {
            wire,
            clock: sim.clock(),
            entropy: sim.entropy(),
            spawner: sim.spawner(),
            mailbox_capacity: 64,
            codec: Codec::Json,
            mode: MembershipMode::Static { detector: None },
            events: Arc::new(()),
            authorizer: None,
        }
    }

    pub fn faults(self, faults: FaultPolicy) -> SimNetwork {
        self.wire().faults = faults;
        self
    }

    pub fn gossip(self, swim: SwimConfig, downing: DowningPolicy) -> SimNetwork {
        self.mode(MembershipMode::Gossip(GossipMode { swim, downing }))
    }

    pub fn registry(
        self,
        swim: SwimConfig,
        client: Arc<dyn RegistryClient>,
        sync_interval: Duration,
    ) -> SimNetwork {
        self.mode(MembershipMode::Registry(RegistryMode {
            swim,
            client,
            sync_interval,
        }))
    }

    pub fn leader(self, swim: SwimConfig, raft: RaftConfig, downing: DowningPolicy) -> SimNetwork {
        self.mode(MembershipMode::Leader(LeaderMode {
            swim,
            raft,
            downing,
        }))
    }

    pub fn mode(mut self, mode: MembershipMode) -> SimNetwork {
        self.mode = mode;
        self
    }

    pub fn authorizer(mut self, authorizer: Arc<dyn Authorizer>) -> SimNetwork {
        self.authorizer = Some(authorizer);
        self
    }

    pub fn events(mut self, events: Arc<dyn EventSink>) -> SimNetwork {
        self.events = events;
        self
    }

    pub fn mailbox_capacity(mut self, capacity: usize) -> SimNetwork {
        self.mailbox_capacity = capacity;
        self
    }

    /// The codec every node of the network speaks, and stamps on its stores.
    pub fn codec(mut self, codec: Codec) -> SimNetwork {
        self.codec = codec;
        self
    }

    pub fn fault_stats(&self) -> FaultStats {
        self.wire().stats
    }

    /// Start a founding member, already known to every node on the network.
    pub fn join(&self, node: NodeId) -> SimNode {
        let system = self.start(node, false);
        for peer in self.wire().processes.iter().filter(|p| p.node != node) {
            peer.system.add_member(node);
            system.add_member(peer.node);
        }
        system
    }

    /// Start a joiner that knows only `seeds`, through the real join protocol.
    pub fn join_seeded(&self, node: NodeId, seeds: &[NodeId]) -> SimNode {
        let system = self.start(node, true);
        for &seed in seeds {
            system.add_member(seed);
        }
        system
    }

    /// Kill `node`'s process and start a fresh one under the same identity.
    /// Volatile state is lost; durable state survives through the mode's
    /// storage. The node's partitions are cleared. A frame it had already sent
    /// still arrives, after the restart too.
    pub fn restart(&self, node: NodeId) -> SimNode {
        let old = {
            let mut wire = self.wire();
            let index = wire
                .processes
                .iter()
                .position(|p| p.node == node)
                .expect("restart of a node that never joined");
            wire.stats.restarts += 1;
            wire.processes.remove(index)
        };
        // In order: stop the system, drop its inbox, end its tasks, and only
        // then announce the boundary, so nothing of the old process follows it.
        old.system.stop();
        self.wire()
            .blocked
            .retain(|(a, b)| *a != node && *b != node);
        let domain = old.domain;
        drop(old);
        self.spawner.end_process(domain);
        self.events.emit(Event::app(NodeRestarted { node }));
        self.join(node)
    }

    /// Drop frames between the two sides, both ways.
    pub fn partition(&self, side_a: &[NodeId], side_b: &[NodeId]) {
        let mut wire = self.wire();
        wire.block(side_a, side_b);
        wire.block(side_b, side_a);
    }

    /// Drop frames from `from` to `to` only.
    pub fn partition_one_way(&self, from: &[NodeId], to: &[NodeId]) {
        let mut wire = self.wire();
        wire.stats.one_way_cuts += 1;
        wire.block(from, to);
    }

    /// Cut `node` off from every peer. The process keeps running.
    pub fn crash(&self, node: NodeId) {
        let others: Vec<NodeId> = self
            .wire()
            .processes
            .iter()
            .map(|p| p.node)
            .filter(|&n| n != node)
            .collect();
        self.partition(&[node], &others);
    }

    /// Clear every partition and crash. Seeded frame faults stay on.
    pub fn heal(&self) {
        self.wire().blocked.clear();
    }

    /// Turn the seeded frame faults off, so the cluster can converge.
    pub fn quiesce(&self) {
        self.set_faults(FaultPolicy::default());
    }

    /// Inject `faults` from the next frame on, in place of the seeded ones.
    pub fn set_faults(&self, faults: FaultPolicy) {
        self.wire().faults = faults;
    }

    /// Freeze `node`: its tasks stop running, its state stays, and the frames
    /// that reach it queue until [`resume`](SimNetwork::resume). Those it had
    /// already sent still arrive.
    pub fn pause(&self, node: NodeId) {
        if let Some(domain) = self.domain_of(node) {
            self.wire().stats.pauses += 1;
            self.spawner.set_paused(domain, true);
        }
    }

    pub fn resume(&self, node: NodeId) {
        if let Some(domain) = self.domain_of(node) {
            self.spawner.set_paused(domain, false);
        }
    }

    /// Put a frame straight into `to`'s inbox, as no honest peer would.
    pub fn inject(&self, from: NodeId, to: NodeId, frame: Frame) {
        let inbox = self.wire().process(to).map(|p| p.inbox.clone());
        if let Some(inbox) = inbox {
            let _ = inbox.try_send((from, frame));
        }
    }

    fn wire(&self) -> std::sync::MutexGuard<'_, Wire> {
        self.wire.lock().expect("network mutex poisoned")
    }

    #[cfg(test)]
    pub(crate) fn is_whole(&self) -> bool {
        self.wire().blocked.is_empty()
    }

    fn domain_of(&self, node: NodeId) -> Option<u64> {
        self.wire().process(node).map(|p| p.domain)
    }

    fn start(&self, node: NodeId, joining: bool) -> SimNode {
        let (spawner, domain) = self.spawner.new_process();
        let (inbox, rx) = async_channel::unbounded();
        let config = ClusterConfig {
            codec: self.codec,
            mailbox_capacity: self.mailbox_capacity,
            events: Arc::clone(&self.events),
            membership: self.mode.clone(),
            joining,
            authorizer: self.authorizer.clone(),
            // One per process and increasing: what actor ids need to stay
            // distinct across a restart.
            incarnation: domain,
        };
        let transport = SimTransport {
            net: self.clone(),
            from: node,
            domain,
        };
        let system = ClusterSystem::start(
            node,
            self.clock.clone(),
            self.entropy.clone(),
            spawner,
            transport,
            rx,
            config,
        );
        self.wire().processes.push(Process {
            node,
            inbox,
            domain,
            system: system.clone(),
            stopped: false,
        });
        system
    }

    /// Deliver a frame sent by `from`'s process `domain`. A blocked pair loses
    /// it silently; an unknown or stopped node is unreachable, and so is every
    /// node to a process that is itself stopped or replaced. Entropy is drawn
    /// only when faults are on, so a fault-free run's stream is untouched by
    /// routing.
    fn route(
        &self,
        from: NodeId,
        domain: u64,
        to: NodeId,
        frame: Frame,
    ) -> Result<(), TransportError> {
        let (inbox, faults) = {
            let mut wire = self.wire();
            if !wire.is_live(domain) {
                return Err(TransportError::Unreachable);
            }
            if wire.blocked.contains(&(from, to)) {
                wire.stats.blocked += 1;
                if matches!(frame, Frame::Envelope { .. } | Frame::Reply { .. }) {
                    wire.stats.blocked_calls += 1;
                }
                return Ok(());
            }
            let Some(process) = wire.process(to).filter(|p| !p.stopped) else {
                return Err(TransportError::Unreachable);
            };
            (process.inbox.clone(), wire.faults)
        };
        let active =
            faults.drop_num > 0 || faults.duplicate_num > 0 || !faults.max_latency.is_zero();
        let mut copies = 1;
        if active {
            if self.entropy.buggify(faults.drop_num, faults.drop_den) {
                self.wire().stats.dropped += 1;
                return Ok(());
            }
            if self
                .entropy
                .buggify(faults.duplicate_num, faults.duplicate_den)
            {
                self.wire().stats.duplicated += 1;
                copies = 2;
            }
        }
        for _ in 0..copies {
            let jitter = if faults.max_latency.is_zero() {
                Duration::ZERO
            } else {
                let span = faults.max_latency.as_nanos() as u64 + 1;
                Duration::from_nanos(self.entropy.next_u64() % span)
            };
            let now = self.clock.now();
            let deliver_at = {
                let mut wire = self.wire();
                if jitter > BASE_LATENCY {
                    wire.stats.delayed += 1;
                }
                let earliest = now + jitter.max(BASE_LATENCY);
                let at = match wire.last_delivery.get(&(from, to)) {
                    Some(last) => earliest.max(*last + Duration::from_nanos(1)),
                    None => earliest,
                };
                wire.last_delivery.insert((from, to), at);
                at
            };
            let clock = self.clock.clone();
            let inbox = inbox.clone();
            let frame = frame.clone();
            // Not the sender's task: its frames in flight would freeze with it
            // and thaw in any order, or vanish when it ends.
            self.spawner.launch_detached(Box::pin(async move {
                clock.sleep(deliver_at.duration_since(now)).await;
                let _ = inbox.try_send((from, frame));
            }));
        }
        Ok(())
    }
}

/// One node's outbound side of the [`SimNetwork`].
#[derive(Clone)]
pub struct SimTransport {
    net: SimNetwork,
    from: NodeId,
    /// The process it was made for: a successor on the same node has its own.
    domain: u64,
}

impl Transport for SimTransport {
    async fn send(&self, peer: NodeId, frame: Frame) -> Result<(), TransportError> {
        self.net.route(self.from, self.domain, peer, frame)
    }

    /// Take the process off the wire: its inbox closes, and every send from it
    /// or to it is `Unreachable` from here on.
    fn stop(&self) {
        let mut wire = self.net.wire();
        let process = wire.processes.iter_mut().find(|p| p.domain == self.domain);
        if let Some(process) = process {
            process.stopped = true;
            process.inbox.close();
        }
    }
}
