//! Workloads, and the runners that drive them under a seed and judge the run
//! by its invariants or by replaying it.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::BoxFuture;
use actor::Clock;
use actor::Codec;
use actor::Entropy;
use actor::Event;
use actor::EventSink;
use actor::LocalConfig;
use actor::LocalSystem;
use actor::NodeId;
use actor::Spawner;
use actor_cluster::DowningPolicy;
use actor_cluster::GossipMode;
use actor_cluster::LeaderMode;
use actor_cluster::MembershipMode;
use actor_cluster::RaftConfig;
use actor_cluster::RegistryMode;
use actor_cluster::SwimConfig;

use crate::Checker;
use crate::Failure;
use crate::FaultPolicy;
use crate::FaultStats;
use crate::Invariant;
use crate::Recorder;
use crate::RegistryFaultPolicy;
use crate::SimClock;
use crate::SimEntropy;
use crate::SimNetwork;
use crate::SimNode;
use crate::SimRegistry;
use crate::SimSpawner;
use crate::Simulation;
use crate::default_invariants;
use crate::invariant::NoSilentLoss;
use crate::invariant::SerialExecution;
use crate::invariant::feed;
use crate::net::ELECTION_TIMEOUT;
use crate::net::HEARTBEAT_INTERVAL;
use crate::sweep::sweep;

/// The single-node system a [`Workload`] runs on.
pub type SimSystem = LocalSystem<SimClock, SimEntropy, SimSpawner>;

/// A single-node scenario, driven through the public API only
/// (simulation-testing §2). The run draws the mailbox capacity from the seed
/// and drains to quiescence.
pub trait Workload: Send + 'static {
    /// The corpus key: unique across the workspace.
    fn name(&self) -> &'static str;

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()>;

    /// The codec the system encodes messages and records in.
    fn codec(&self) -> Codec {
        Codec::Json
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        default_invariants()
    }
}

/// A cluster scenario (simulation-testing §2). The run adds seeded frame
/// faults and a nemesis, and is bounded in virtual time, since the failure
/// detector never quiesces.
pub trait ClusterWorkload {
    /// The corpus key: unique across the workspace.
    fn name(&self) -> &'static str;

    fn node_count(&self) -> usize;

    fn mode(&self) -> ClusterModeSpec;

    /// The codec every node speaks on the wire and encodes records in.
    fn codec(&self) -> Codec {
        Codec::Json
    }

    /// Consent for the nemesis to restart a node (never the first), and how to
    /// put the fresh, empty process back to work. A handle to the old process
    /// is dead after a restart, so bound every call with a timeout.
    fn rehost(&self) -> Option<Rehost> {
        None
    }

    /// Build actors and registrations before traffic starts.
    fn setup(&self, ctx: &ClusterCtx);

    /// Drive traffic; the future resolves when the workload is done.
    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()>;

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        default_invariants()
    }
}

/// Run on a restarted node's fresh system the moment it is up.
pub type Rehost = Arc<dyn Fn(&SimNode) + Send + Sync>;

/// The running cluster handed to a [`ClusterWorkload`].
pub struct ClusterCtx {
    nodes: Vec<SimNode>,
    net: SimNetwork,
    registry: Option<SimRegistry>,
}

impl ClusterCtx {
    /// The nodes, in join order.
    pub fn nodes(&self) -> &[SimNode] {
        &self.nodes
    }

    pub fn net(&self) -> &SimNetwork {
        &self.net
    }

    /// The registry, in registry-based mode.
    pub fn registry(&self) -> Option<&SimRegistry> {
        self.registry.as_ref()
    }
}

/// The membership mode of a cluster run. A spec rather than a
/// `MembershipMode`, because the registry and the voter set are built per run.
#[derive(Clone, Copy, Debug)]
pub enum ClusterModeSpec {
    Static {
        detector: Option<SwimConfig>,
    },
    Gossip {
        swim: SwimConfig,
        downing: DowningPolicy,
    },
    /// Every node is registered up front, and the nemesis may take the
    /// registry down.
    Registry {
        swim: SwimConfig,
        sync_interval: Duration,
        faults: RegistryFaultPolicy,
    },
    /// The first `voters` nodes vote, over in-memory storage.
    Leader {
        swim: SwimConfig,
        voters: usize,
        election_timeout: Duration,
        heartbeat_interval: Duration,
        downing: DowningPolicy,
    },
}

impl ClusterModeSpec {
    /// Leader mode at the timings of [`raft_config`](crate::raft_config).
    pub fn leader(swim: SwimConfig, voters: usize, downing: DowningPolicy) -> ClusterModeSpec {
        ClusterModeSpec::Leader {
            swim,
            voters,
            election_timeout: ELECTION_TIMEOUT,
            heartbeat_interval: HEARTBEAT_INTERVAL,
            downing,
        }
    }
}

/// Run a workload once under `seed`.
pub fn run_seed<W: Workload>(workload: &W, seed: u64) -> Result<(), Failure> {
    check_local(workload, seed).map_err(|detail| Failure::at(workload.name(), seed, &detail))
}

/// Run a workload across `seeds`, after its corpus seeds.
pub fn run_sweep<W: Workload>(
    workload: &W,
    seeds: impl IntoIterator<Item = u64>,
) -> Result<(), Failure> {
    sweep(workload.name(), seeds, |seed| check_local(workload, seed))
}

pub fn run_cluster_seed<W: ClusterWorkload>(workload: &W, seed: u64) -> Result<(), Failure> {
    check_cluster(workload, seed)
        .map(drop)
        .map_err(|detail| Failure::at(workload.name(), seed, &detail))
}

pub fn run_cluster_sweep<W: ClusterWorkload>(
    workload: &W,
    seeds: impl IntoIterator<Item = u64>,
) -> Result<(), Failure> {
    run_cluster_sweep_coverage(workload, seeds).map(drop)
}

/// [`run_cluster_sweep`], returning the faults the clean runs injected.
pub fn run_cluster_sweep_coverage<W: ClusterWorkload>(
    workload: &W,
    seeds: impl IntoIterator<Item = u64>,
) -> Result<FaultStats, Failure> {
    let mut total = FaultStats::default();
    sweep(workload.name(), seeds, |seed| {
        total.add(check_cluster(workload, seed)?);
        Ok(())
    })?;
    Ok(total)
}

/// Run a workload twice under `seed` and demand identical event streams.
pub fn replay_seed<W: Workload>(workload: &W, seed: u64) -> Result<(), Failure> {
    replay(|| record_seed(workload, seed))
        .map_err(|detail| Failure::at(workload.name(), seed, &detail))
}

pub fn replay_sweep<W: Workload>(
    workload: &W,
    seeds: impl IntoIterator<Item = u64>,
) -> Result<(), Failure> {
    sweep(workload.name(), seeds, |seed| {
        replay(|| record_seed(workload, seed))
    })
}

pub fn check_cluster_reproducible<W: ClusterWorkload>(
    workload: &W,
    seed: u64,
) -> Result<(), Failure> {
    replay(|| record_cluster_seed(workload, seed))
        .map_err(|detail| Failure::at(workload.name(), seed, &detail))
}

pub fn replay_cluster_sweep<W: ClusterWorkload>(
    workload: &W,
    seeds: impl IntoIterator<Item = u64>,
) -> Result<(), Failure> {
    sweep(workload.name(), seeds, |seed| {
        replay(|| record_cluster_seed(workload, seed))
    })
}

/// The event stream of one cluster run, for a check no invariant expresses.
pub fn record_cluster_seed<W: ClusterWorkload>(workload: &W, seed: u64) -> Vec<Event> {
    let recorder = Recorder::new();
    drive_cluster(workload, seed, Arc::new(recorder.clone()));
    recorder.events()
}

fn record_seed<W: Workload>(workload: &W, seed: u64) -> Vec<Event> {
    let recorder = Recorder::new();
    drive_local(workload, seed, Arc::new(recorder.clone()));
    recorder.events()
}

fn replay(record: impl Fn() -> Vec<Event>) -> Result<(), String> {
    let (a, b) = (record(), record());
    match (0..a.len().max(b.len())).find(|&i| a.get(i) != b.get(i)) {
        None => Ok(()),
        Some(i) => Err(format!(
            "non-deterministic: event streams of length {} and {} first differ at index {i}\n  run A: {:?}\n  run B: {:?}",
            a.len(),
            b.len(),
            a.get(i),
            b.get(i),
        )),
    }
}

fn check_local<W: Workload>(workload: &W, seed: u64) -> Result<(), String> {
    let checker = Checker::new(workload.invariants());
    drive_local(workload, seed, checker.sink());
    verdict(checker.finish())
}

/// The faults the run injected, or what went wrong.
fn check_cluster<W: ClusterWorkload>(workload: &W, seed: u64) -> Result<FaultStats, String> {
    let checker = Checker::new(workload.invariants());
    let faults = drive_cluster(workload, seed, checker.sink());
    let mut violations = checker.finish();
    if faults.is_none() {
        violations.push("[liveness] workload did not complete within the time budget".into());
    }
    verdict(violations).map(|()| faults.unwrap_or_default())
}

fn verdict(violations: Vec<String>) -> Result<(), String> {
    match violations.is_empty() {
        true => Ok(()),
        false => Err(violations.join("\n")),
    }
}

fn drive_local<W: Workload>(workload: &W, seed: u64, events: Arc<dyn EventSink>) {
    let sink = RunSink::new(events);
    let sim = Simulation::new(seed);
    let capacity = 1 + (sim.entropy().next_u64() % 64) as usize;
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            mailbox_capacity: capacity,
            codec: workload.codec(),
            events: sink.clone(),
            ..LocalConfig::default()
        },
    );
    sim.block_on(workload.run(system));
    sim.run();
    sink.close();
}

/// Each run draws loss and duplication up to these twentieths, and delay up
/// to this many milliseconds.
const MAX_DROP: u64 = 4;
const MAX_DUPLICATE: u64 = 3;
const FAULT_DEN: u64 = 20;
const MAX_LATENCY_MS: u64 = 30;
const NEMESIS_ROUNDS: usize = 6;
/// Bounds a run whose call hangs.
const TIME_BUDGET: Duration = Duration::from_secs(120);
const STEP: Duration = Duration::from_millis(500);
/// After traffic ends, for terminations and prunes to land.
const FLUSH: Duration = Duration::from_secs(2);
/// After the flush, the most spent waiting for asks and handlers still in
/// flight, with the frame faults off. Finite, so a lost ask reaches the
/// no-silent-loss check instead of spinning here.
const SETTLE_MAX: Duration = Duration::from_secs(30);

/// Returns the faults injected before the traffic completed, or `None` if it
/// did not. A fault after it tests nothing the workload did.
fn drive_cluster<W: ClusterWorkload>(
    workload: &W,
    seed: u64,
    events: Arc<dyn EventSink>,
) -> Option<FaultStats> {
    let sink = RunSink::new(events);
    let sim = Simulation::new(seed);
    let entropy = sim.entropy();
    let faults = FaultPolicy {
        drop_num: entropy.next_u64() % MAX_DROP,
        drop_den: FAULT_DEN,
        duplicate_num: entropy.next_u64() % MAX_DUPLICATE,
        duplicate_den: FAULT_DEN,
        max_latency: Duration::from_millis(entropy.next_u64() % MAX_LATENCY_MS),
    };
    let ids: Vec<NodeId> = (1..=workload.node_count() as u64)
        .map(NodeId::new)
        .collect();
    let (mode, registry) = match workload.mode() {
        ClusterModeSpec::Static { detector } => (MembershipMode::Static { detector }, None),
        ClusterModeSpec::Gossip { swim, downing } => {
            (MembershipMode::Gossip(GossipMode { swim, downing }), None)
        }
        ClusterModeSpec::Registry {
            swim,
            sync_interval,
            faults,
        } => {
            let registry = SimRegistry::new(&sim).faults(faults);
            for &id in &ids {
                registry.register(id);
            }
            let client = registry.client();
            let mode = RegistryMode {
                swim,
                client,
                sync_interval,
            };
            (MembershipMode::Registry(mode), Some(registry))
        }
        ClusterModeSpec::Leader {
            swim,
            voters,
            election_timeout,
            heartbeat_interval,
            downing,
        } => {
            let mut raft = RaftConfig::new(ids.iter().copied().take(voters).collect());
            raft.election_timeout = election_timeout;
            raft.heartbeat_interval = heartbeat_interval;
            (
                MembershipMode::Leader(LeaderMode {
                    swim,
                    raft,
                    downing,
                }),
                None,
            )
        }
    };
    let net = SimNetwork::new(&sim)
        .codec(workload.codec())
        .mode(mode)
        .events(sink.clone())
        .faults(faults);
    let ctx = ClusterCtx {
        nodes: ids.iter().map(|&id| net.join(id)).collect(),
        net: net.clone(),
        registry,
    };
    workload.setup(&ctx);

    let injected = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&injected);
    let traffic = workload.drive(&ctx);
    let (wire, registry) = (net.clone(), ctx.registry.clone());
    sim.spawner().launch(Box::pin(async move {
        traffic.await;
        let mut stats = wire.fault_stats();
        if let Some(registry) = registry {
            stats.add(registry.fault_stats());
        }
        *slot.lock().expect("fault stats mutex poisoned") = Some(stats);
    }));
    let nemesis = Nemesis {
        net: net.clone(),
        entropy: sim.entropy(),
        clock: sim.clock(),
        nodes: ids,
        registry: ctx.registry.clone(),
        rehost: workload.rehost(),
    };
    let healed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&healed);
    sim.spawner().launch(Box::pin(async move {
        nemesis.run().await;
        flag.store(true, Ordering::SeqCst);
    }));

    let completed = || *injected.lock().expect("fault stats mutex poisoned");
    let deadline = sim.now() + TIME_BUDGET;
    // The nemesis too: traffic shorter than its rounds would otherwise be
    // judged in the middle of a partition or a freeze.
    while (completed().is_none() || !healed.load(Ordering::SeqCst)) && sim.now() < deadline {
        sim.run_for(STEP);
    }
    // A subsystem can fan out calls behind the workload's last one, each with
    // its own deadline: wait for them rather than report them lost.
    let settle_by = sim.now() + SETTLE_MAX;
    sim.run_for(FLUSH);
    // A heal leaves the seeded loss on, and a background poller, such as an
    // alarm driver sweeping every half second, never stops asking: each frame
    // lost holds its ask open to its deadline, and two such pollers can keep
    // one open at every step of the budget, so live asks would read as lost.
    // Stop injecting: an ask already stretched still ends by its deadline.
    net.quiesce();
    while sink.in_flight() && sim.now() < settle_by {
        sim.run_for(STEP);
    }
    sink.close();
    completed()
}

#[derive(Clone, Copy)]
enum Fault {
    Partition,
    PartitionOneWay,
    /// Cut a node off; the process keeps running.
    Crash,
    /// Freeze a node for a bounded window.
    Pause,
    /// Kill a node and start it fresh: only with the workload's consent.
    Restart,
    Heal,
    Quiet,
    /// A bounded registry outage: only in registry-based mode.
    RegistryOutage,
}

struct Nemesis {
    net: SimNetwork,
    entropy: SimEntropy,
    clock: SimClock,
    nodes: Vec<NodeId>,
    registry: Option<SimRegistry>,
    rehost: Option<Rehost>,
}

impl Nemesis {
    /// Draw one fault a round, then heal: liveness is only promised once
    /// partitions cease. A pause and an outage end within their own round.
    async fn run(self) {
        let mut faults = vec![
            Fault::Partition,
            Fault::PartitionOneWay,
            Fault::Crash,
            Fault::Pause,
            Fault::Heal,
            Fault::Quiet,
        ];
        if self.registry.is_some() {
            faults.push(Fault::RegistryOutage);
        }
        if self.rehost.is_some() {
            faults.push(Fault::Restart);
        }
        let (net, entropy) = (&self.net, &self.entropy);
        for _ in 0..NEMESIS_ROUNDS {
            self.sleep(200, 600).await;
            let Some(fault) = entropy.pick_index(faults.len()) else {
                continue;
            };
            match faults[fault] {
                Fault::Partition => {
                    if let Some((a, b)) = self.two_groups() {
                        net.partition(&a, &b);
                    }
                }
                Fault::PartitionOneWay => {
                    if let Some((a, b)) = self.two_groups() {
                        net.partition_one_way(&a, &b);
                    }
                }
                Fault::Crash => {
                    if let Some(i) = entropy.pick_index(self.nodes.len()) {
                        net.crash(self.nodes[i]);
                    }
                }
                Fault::Pause => {
                    if let Some(i) = entropy.pick_index(self.nodes.len()) {
                        net.pause(self.nodes[i]);
                        self.sleep(100, 300).await;
                        net.resume(self.nodes[i]);
                    }
                }
                Fault::Restart => {
                    // Never the first node: the workload keeps one live handle.
                    if let Some(i) = entropy.pick_index(self.nodes.len() - 1) {
                        let system = net.restart(self.nodes[i + 1]);
                        if let Some(rehost) = &self.rehost {
                            rehost(&system);
                        }
                    }
                }
                Fault::Heal => net.heal(),
                Fault::Quiet => {}
                Fault::RegistryOutage => {
                    if let Some(registry) = &self.registry {
                        registry.set_available(false);
                        self.sleep(100, 300).await;
                        registry.set_available(true);
                    }
                }
            }
        }
        net.heal();
    }

    /// Sleep `base` plus up to `spread` milliseconds.
    async fn sleep(&self, base: u64, spread: u64) {
        let ms = base + self.entropy.next_u64() % spread;
        self.clock.sleep(Duration::from_millis(ms)).await;
    }

    /// Split the nodes by coin flips, or `None` if one side came up empty.
    fn two_groups(&self) -> Option<(Vec<NodeId>, Vec<NodeId>)> {
        let (a, b): (Vec<NodeId>, Vec<NodeId>) = self
            .nodes
            .iter()
            .partition(|_| self.entropy.next_u64().is_multiple_of(2));
        (!a.is_empty() && !b.is_empty()).then_some((a, b))
    }
}

/// A run's event sink: it counts what is in flight, and closes with the run.
///
/// It closes because a simulation drops its unfinished tasks when it ends, and
/// an ask dropped emits its outcome: the final checks would read an ask that
/// hung as one that ended.
struct RunSink {
    in_flight: Mutex<InFlight>,
    over: AtomicBool,
    inner: Arc<dyn EventSink>,
}

/// Counted by the invariants themselves, so the driver and the checks agree on
/// what is pending.
#[derive(Default)]
struct InFlight {
    asks: NoSilentLoss,
    dispatches: SerialExecution,
}

impl RunSink {
    fn new(inner: Arc<dyn EventSink>) -> Arc<RunSink> {
        Arc::new(RunSink {
            in_flight: Mutex::default(),
            over: AtomicBool::new(false),
            inner,
        })
    }

    /// Whether an ask awaits its outcome or a handler has not returned.
    fn in_flight(&self) -> bool {
        let in_flight = self.in_flight.lock().expect("in-flight mutex poisoned");
        in_flight.asks.pending() > 0 || in_flight.dispatches.is_dispatching()
    }

    fn close(&self) {
        self.over.store(true, Ordering::SeqCst);
    }
}

impl EventSink for RunSink {
    fn emit(&self, event: Event) {
        if self.over.load(Ordering::SeqCst) {
            return;
        }
        {
            let mut in_flight = self.in_flight.lock().expect("in-flight mutex poisoned");
            // Reporting a violation is the checker's job.
            let _ = feed(&mut in_flight.asks, &event);
            let _ = feed(&mut in_flight.dispatches, &event);
        }
        self.inner.emit(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Its traffic is over at once, so only the runner waits for the nemesis.
    #[derive(Default)]
    struct Brief(Mutex<Option<SimNetwork>>);

    impl ClusterWorkload for Brief {
        fn name(&self) -> &'static str {
            "brief"
        }

        fn node_count(&self) -> usize {
            3
        }

        fn mode(&self) -> ClusterModeSpec {
            ClusterModeSpec::Static { detector: None }
        }

        fn setup(&self, ctx: &ClusterCtx) {
            *self.0.lock().unwrap() = Some(ctx.net().clone());
        }

        fn drive(&self, _ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    #[test]
    fn a_run_is_judged_only_once_the_nemesis_has_healed() {
        for seed in 0..32 {
            let workload = Brief::default();
            run_cluster_seed(&workload, seed).unwrap();
            let net = workload.0.into_inner().unwrap().unwrap();
            assert!(net.is_whole(), "seed {seed} ended in a partition");
        }
    }
}
