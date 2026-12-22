//! Conformance: sweep testing (actor §10; docs/simulation-testing.md); single-node and cluster
//! workloads swept across seeds under fault injection, with continuous invariant
//! checking and fault-coverage assertions.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::Actor;
use actor::ActorId;
use actor::ActorRef;
use actor::ActorSystem;
use actor::BoxError;
use actor::BoxFuture;
use actor::Clock;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Key;
use actor::Manifest;
use actor::Message;
use actor::Terminated;
use actor_cluster::DowningPolicy;
use actor_cluster::SwimConfig;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::FaultPolicy;
use actor_simulation::RegistryFaultPolicy;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use actor_simulation::Workload;
use actor_simulation::record_cluster_seed;
use actor_simulation::replay_cluster_sweep;
use actor_simulation::run_cluster_seed;
use actor_simulation::run_cluster_sweep;
use actor_simulation::run_seed;
use actor_simulation::run_sweep;
use actor_simulation::scenario_sweep;
use actor_simulation::sweep_seeds;
use serde::Deserialize;
use serde::Serialize;

// === Single-node sweep (actor §10; docs/simulation-testing.md) ====================================

// --- Actors used by the workloads ---------------------------------------------

/// Echoes a counter back; also tallies how many it served (private state).
struct Echo {
    served: u64,
}

impl Actor for Echo {
    type System = SimSystem;
}

#[derive(Serialize, Deserialize)]
struct Ping(u64);

impl Message for Ping {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("sweep.Ping");
}

impl Handler<Ping> for Echo {
    async fn handle(&mut self, msg: Ping, _ctx: &Ctx<Self>) -> u64 {
        self.served += 1;
        msg.0
    }
}

/// Sleeps mid-handler, so concurrent asks would overlap if execution were not
/// serial, exercising the serial-execution invariant under random scheduling.
struct Worker {
    clock: actor_simulation::SimClock,
}

impl Actor for Worker {
    type System = SimSystem;
}

#[derive(Serialize, Deserialize)]
struct Job(u64);

impl Message for Job {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("sweep.Job");
}

impl Handler<Job> for Worker {
    async fn handle(&mut self, msg: Job, _ctx: &Ctx<Self>) -> u64 {
        self.clock.sleep(Duration::from_millis(1)).await;
        msg.0
    }
}

// --- Workloads ----------------------------------------------------------------

/// Fan out asks across several echo actors and verify every reply.
struct AskStorm {
    actors: usize,
    asks_per_actor: u64,
}

impl Workload for AskStorm {
    fn name(&self) -> &'static str {
        "ask-storm"
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let actors = self.actors;
        let asks = self.asks_per_actor;
        Box::pin(async move {
            let refs: Vec<_> = (0..actors)
                .map(|_| system.spawn(Echo { served: 0 }))
                .collect();
            let mut futures = Vec::new();
            for r in &refs {
                for i in 0..asks {
                    futures.push(r.ask(Ping(i)));
                }
            }
            let replies = futures::future::join_all(futures).await;
            // Per-actor FIFO: replies for each actor come back in send order.
            for chunk in replies.chunks(asks as usize) {
                let got: Vec<u64> = chunk.iter().map(|r| r.clone().unwrap()).collect();
                assert_eq!(got, (0..asks).collect::<Vec<_>>());
            }
        })
    }
}

/// Hammer a single slow worker with concurrent asks; serial execution must hold
/// regardless of scheduling order.
struct ConcurrentLoad {
    asks: u64,
}

impl Workload for ConcurrentLoad {
    fn name(&self) -> &'static str {
        "concurrent-load"
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let asks = self.asks;
        Box::pin(async move {
            let clock = system.clock().clone();
            let worker = system.spawn(Worker { clock });
            let futures: Vec<_> = (0..asks).map(|i| worker.ask(Job(i))).collect();
            let replies = futures::future::join_all(futures).await;
            for (i, reply) in replies.into_iter().enumerate() {
                assert_eq!(reply, Ok(i as u64));
            }
        })
    }
}

// --- Tests --------------------------------------------------------------------

#[test]
fn ask_storm_holds_across_seeds() {
    let workload = AskStorm {
        actors: 4,
        asks_per_actor: 8,
    };
    // Each seed perturbs scheduling order and mailbox capacity; all must pass.
    if let Err(failure) = run_sweep(&workload, sweep_seeds(0..256)) {
        panic!("{failure}");
    }
}

#[test]
fn concurrent_load_stays_serial_across_seeds() {
    let workload = ConcurrentLoad { asks: 16 };
    if let Err(failure) = run_sweep(&workload, sweep_seeds(0..256)) {
        panic!("{failure}");
    }
}

#[test]
fn a_single_seed_is_reproducible() {
    // Reproduction (actor §10): the same seed yields the same outcome.
    let workload = AskStorm {
        actors: 3,
        asks_per_actor: 5,
    };
    assert!(run_seed(&workload, 12345).is_ok());
    assert!(run_seed(&workload, 12345).is_ok());
}

/// A workload that opens an ask's bracket and never closes it, as a framework
/// that lost the call would, to prove the harness catches one rather than
/// passing everything.
struct LosesAnAsk;

impl Workload for LosesAnAsk {
    fn name(&self) -> &'static str {
        "loses-an-ask"
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            let worker = system.spawn(Echo { served: 0 });
            system.emit(actor::Event::AskIssued {
                actor: worker.id().clone(),
                caller: system.node(),
                manifest: Ping::MANIFEST,
            });
        })
    }
}

#[test]
fn harness_detects_a_silently_lost_ask() {
    let failure = run_seed(&LosesAnAsk, 1).expect_err("a lost ask must be caught");
    assert!(
        failure.to_string().contains("[no-silent-loss]"),
        "{failure}"
    );
}

/// A cluster workload whose asks never end: the far node answers nothing, and
/// the caller asks with no deadline to speak of.
struct AsksForever;

impl ClusterWorkload for AsksForever {
    fn name(&self) -> &'static str {
        "asks-forever"
    }

    fn node_count(&self) -> usize {
        2
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::Static { detector: None }
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let caller = ctx.nodes()[0].clone();
        let greeter = ctx.nodes()[1].spawn(Greeter);
        let greeter: ActorRef<Greeter> = caller.resolve(greeter.id().clone());
        ctx.nodes()[1].stop();
        let net = ctx.net().clone();
        let peers = [ctx.nodes()[0].node(), ctx.nodes()[1].node()];
        Box::pin(async move {
            net.partition(&peers[..1], &peers[1..]);
            caller.launch(Box::pin(async move {
                let day = Duration::from_secs(86400);
                let _ = greeter.ask_timeout(Greet, day).await;
            }));
        })
    }
}

#[test]
fn an_ask_dropped_with_the_run_still_reads_as_lost() {
    // The simulation drops its tasks when it ends, and a dropped ask emits its
    // outcome. The run closes its stream first, or that outcome would hide
    // every call that hung.
    let failure = run_cluster_seed(&AsksForever, 1).expect_err("a hung ask must be caught");
    assert!(
        failure.to_string().contains("[no-silent-loss]"),
        "{failure}"
    );
}

/// The drive ends at once, with a handler begun that outlasts the nemesis.
struct LeavesAHandlerRunning;

impl ClusterWorkload for LeavesAHandlerRunning {
    fn name(&self) -> &'static str {
        "leaves-a-handler-running"
    }

    fn node_count(&self) -> usize {
        2
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::Static { detector: None }
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let sleeper = ctx.nodes()[0].spawn(Sleeper);
        Box::pin(async move { sleeper.tell(Greet).await.unwrap() })
    }
}

struct Sleeper;
impl Actor for Sleeper {
    type System = SimNode;
}
impl Handler<Greet> for Sleeper {
    async fn handle(&mut self, _msg: Greet, ctx: &Ctx<Self>) -> String {
        ctx.system().clock().sleep(Duration::from_secs(15)).await;
        "awake".into()
    }
}

#[test]
fn a_handler_running_at_the_end_of_the_traffic_is_no_violation() {
    if let Err(failure) = run_cluster_seed(&LeavesAHandlerRunning, 1) {
        panic!("{failure}");
    }
}

// --- Fault-injecting supervision workload (docs/simulation-testing.md) ------------------------

/// A service whose handler panics at seed-controlled points (`buggify`) and
/// restarts. Whatever the scheduling and fault timing, every call must still
/// complete and the invariants must hold.
struct Flaky;

impl Actor for Flaky {
    type System = SimSystem;

    fn supervise(_fault: actor::Fault) -> actor::SupervisionDirective {
        // A generous window so injected faults restart rather than escalate.
        actor::SupervisionDirective::restart(1000, Duration::from_secs(3600), actor::Backoff::None)
    }
}

#[derive(Serialize, Deserialize)]
struct Work(u64);

impl Message for Work {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("sweep.Work");
}

impl Handler<Work> for Flaky {
    async fn handle(&mut self, msg: Work, ctx: &Ctx<Self>) -> u64 {
        // Inject a fault on roughly one call in four (docs/simulation-testing.md).
        if ctx.system().entropy().buggify(1, 4) {
            panic!("injected fault");
        }
        msg.0
    }
}

struct FlakyService {
    rounds: u64,
}

impl Workload for FlakyService {
    fn name(&self) -> &'static str {
        "flaky-service"
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let rounds = self.rounds;
        Box::pin(async move {
            let service = system.spawn_with(|| Flaky);
            for i in 0..rounds {
                // Each call completes: `Ok` or `System` (its handler
                // panicked), never hanging; the restart keeps the service alive.
                let _ = service.ask(Work(i)).await;
            }
        })
    }
}

#[test]
fn flaky_service_survives_injected_faults_across_seeds() {
    let workload = FlakyService { rounds: 24 };
    if let Err(failure) = run_sweep(&workload, sweep_seeds(0..256)) {
        panic!("{failure}");
    }
}

// === Cluster sweep (actor §10; docs/simulation-testing.md) ========================================

struct Greeter;

impl Actor for Greeter {
    type System = SimNode;

    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Greet>();
    }
}

#[derive(Serialize, Deserialize)]
struct Greet;

impl Message for Greet {
    type Reply = String;
    const MANIFEST: Manifest = Manifest::new("sweep.Greet");
}

impl Handler<Greet> for Greeter {
    async fn handle(&mut self, _msg: Greet, _ctx: &Ctx<Self>) -> String {
        "hello".into()
    }
}

const GREETERS: Key<Greeter> = Key::new("greeters");

/// The SWIM parameters the sweep runs under (when a mode uses a detector).
fn sweep_swim() -> SwimConfig {
    SwimConfig {
        probe_interval: Duration::from_millis(100),
        rtt: Duration::from_millis(50),
        suspect_timeout: Duration::from_millis(200),
        indirect_count: 2,
    }
}

/// Each node hosts and publishes a greeter; node 0 repeatedly discovers and
/// calls them, tolerating whatever failures the nemesis induces. Parameterized by
/// membership `mode` so the *same* workload and nemesis sweep the static,
/// gossip-based, registry-based, and leader-based control planes (actor-cluster §5.4):
/// the safety invariants must hold under every mode.
struct DiscoverAndCall {
    nodes: usize,
    rounds: u64,
    mode: ClusterModeSpec,
}

impl ClusterWorkload for DiscoverAndCall {
    fn name(&self) -> &'static str {
        match self.mode {
            ClusterModeSpec::Static { .. } => "discover-and-call/static",
            ClusterModeSpec::Gossip { .. } => "discover-and-call/gossip",
            ClusterModeSpec::Registry { .. } => "discover-and-call/registry",
            ClusterModeSpec::Leader { .. } => "discover-and-call/leader",
        }
    }

    fn node_count(&self) -> usize {
        self.nodes
    }

    fn mode(&self) -> ClusterModeSpec {
        self.mode
    }

    fn setup(&self, ctx: &ClusterCtx) {
        for node in ctx.nodes() {
            let greeter = node.spawn(Greeter);
            node.receptionist().register(GREETERS, &greeter);
        }
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let caller = ctx.nodes()[0].clone();
        let rounds = self.rounds;
        Box::pin(async move {
            let clock = caller.clock().clone();
            for _ in 0..rounds {
                // Yield so replication and the nemesis make progress.
                clock.sleep(Duration::from_millis(200)).await;
                let listing = caller.receptionist().lookup(GREETERS);
                for service in listing.iter() {
                    // Every outcome (Ok / Unreachable / Timeout / DeadLetter) is
                    // acceptable; the invariant is that the call *completes*.
                    let _ = service.ask_timeout(Greet, Duration::from_millis(500)).await;
                }
            }
        })
    }
}

#[test]
fn discover_and_call_holds_across_seeds_under_faults() {
    let workload = DiscoverAndCall {
        nodes: 3,
        rounds: 12,
        mode: ClusterModeSpec::Gossip {
            swim: sweep_swim(),
            downing: DowningPolicy::Timeout(Duration::from_millis(300)),
        },
    };
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

#[test]
fn discover_and_call_holds_across_seeds_in_registry_mode() {
    // The same chaos under the **registry-based** control plane (actor-cluster §5.4.2):
    // the detector is observe-only, so a crashed node is never auto-downed; its
    // in-flight calls complete by timeout rather than the node-down cascade. The
    // safety invariants (no silent loss, serial, lifecycle, down-terminal) must
    // still hold on every seed, with the registry sync itself faulted (latency
    // and stale reads, docs/simulation-testing.md).
    let workload = DiscoverAndCall {
        nodes: 3,
        rounds: 12,
        mode: ClusterModeSpec::Registry {
            swim: sweep_swim(),
            sync_interval: Duration::from_millis(100),
            faults: RegistryFaultPolicy {
                max_latency: Duration::from_millis(50),
                stale_num: 1,
                stale_den: 4,
                max_staleness: 4,
            },
        },
    };
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

#[test]
fn discover_and_call_holds_across_seeds_in_leader_mode() {
    // The same chaos under the **leader-based** control plane (actor-cluster §5.4.3):
    // the nemesis crashes and partitions voters, forcing elections and quorum
    // loss mid-traffic. The safety invariants: now including one-leader-per-term
    // (invariant #22's election-safety half); must hold on every seed.
    let workload = DiscoverAndCall {
        nodes: 3,
        rounds: 12,
        mode: ClusterModeSpec::leader(
            sweep_swim(),
            3,
            DowningPolicy::Timeout(Duration::from_millis(300)),
        ),
    };
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

#[test]
fn discover_and_call_holds_across_seeds_in_static_mode() {
    // And under the **static** control plane (actor-cluster §5.4): no detector at all, so
    // membership never changes under the nemesis and discovery never re-converges.
    // Calls to crashed nodes complete by timeout; the safety invariants must hold
    // with no failure detection in the loop.
    let workload = DiscoverAndCall {
        nodes: 3,
        rounds: 12,
        mode: ClusterModeSpec::Static { detector: None },
    };
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

/// A background poller that outlives the traffic, as an alarm driver on an
/// elected durability level does (entity-facets §5.4): node 0 asks node 1's greeter every second,
/// each ask on its own task with a five-second deadline, for as long as the run
/// lasts. The drive then loses every frame, whatever the seed drew, so each ask
/// runs to its deadline and several are open at any instant. None is lost:
/// every one ends in a call error, and once the run stops injecting, in a reply.
struct PollsPastTheTraffic;

impl ClusterWorkload for PollsPastTheTraffic {
    fn name(&self) -> &'static str {
        "polls-past-the-traffic"
    }

    fn node_count(&self) -> usize {
        2
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::Static { detector: None }
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let caller = ctx.nodes()[0].clone();
        let greeter = ctx.nodes()[1].spawn(Greeter);
        let greeter: ActorRef<Greeter> = caller.resolve(greeter.id().clone());
        let net = ctx.net().clone();
        Box::pin(async move {
            let clock = caller.clock().clone();
            let node = caller.clone();
            caller.launch(Box::pin(async move {
                loop {
                    let greeter = greeter.clone();
                    node.launch(Box::pin(async move {
                        let _ = greeter.ask_timeout(Greet, Duration::from_secs(5)).await;
                    }));
                    clock.sleep(Duration::from_secs(1)).await;
                }
            }));
            net.set_faults(FaultPolicy {
                drop_num: 1,
                drop_den: 1,
                ..FaultPolicy::default()
            });
            caller.clock().sleep(Duration::from_secs(6)).await;
        })
    }
}

#[test]
fn a_poller_past_the_traffic_loses_no_ask() {
    // Before the run stopped injecting for its settle, the poller held an ask
    // open at every step of the budget, and the run ended on asks that were
    // live, not lost, whatever the seed.
    let workload = PollsPastTheTraffic;
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..8)) {
        panic!("{failure}");
    }
}

// --- Death-watch under the nemesis (actor §9, actor-cluster §5.5; invariant #11) ------------

// A remotely-addressable actor that stops or fails on demand.
struct Target;
impl Actor for Target {
    type System = SimNode;
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Poke>();
    }
}

#[derive(Serialize, Deserialize)]
enum Poke {
    Stop,
    Fail,
}
impl Message for Poke {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("sweep.Poke");
}
impl Handler<Poke> for Target {
    async fn handle(&mut self, msg: Poke, ctx: &Ctx<Self>) {
        match msg {
            Poke::Stop => ctx.stop(),
            Poke::Fail => panic!("induced fault"),
        }
    }
}

// Watches one remote target from `started`; the `Terminated` it receives is
// counted from the event stream, not here.
struct WatchProbe {
    target: ActorRef<Target>,
}
impl Actor for WatchProbe {
    type System = SimNode;
    async fn started(&mut self, ctx: &Ctx<Self>) -> Result<(), BoxError> {
        ctx.watch(self.target.id());
        Ok(())
    }
}
impl Handler<Terminated> for WatchProbe {
    async fn handle(&mut self, _signal: Terminated, _ctx: &Ctx<Self>) {}
}

const TARGETS: Key<Target> = Key::new("watch-targets");

/// Node 0 watches every other node's target, then drives those targets to stop
/// or fail while the nemesis independently crashes and partitions nodes. Three
/// causes of `Terminated` then race per target: a graceful stop frame, a fault,
/// and a synthesized `NodeDown` (actor-cluster §5.5). This drives the death-watch
/// paths (local delivery, cross-node frame forwarding, and node-down synthesis)
/// across the whole fault space, where the standing safety invariants
/// (no-silent-loss, serial, lifecycle, down-terminal) must still hold.
/// Parameterized by `mode` so both the gossip coordinator's downing and the
/// Raft leader's quorum-committed downing feed the node-down synthesis path.
struct WatchUnderChaos {
    nodes: usize,
    rounds: u64,
    mode: ClusterModeSpec,
    /// Every watch the last run placed, as (watcher, target).
    watches: Arc<Mutex<Vec<(ActorId, ActorId)>>>,
}

impl WatchUnderChaos {
    fn new(mode: ClusterModeSpec) -> WatchUnderChaos {
        WatchUnderChaos {
            nodes: 3,
            rounds: 12,
            mode,
            watches: Arc::default(),
        }
    }
}

impl ClusterWorkload for WatchUnderChaos {
    fn name(&self) -> &'static str {
        "watch-under-chaos"
    }

    fn node_count(&self) -> usize {
        self.nodes
    }

    fn mode(&self) -> ClusterModeSpec {
        self.mode
    }

    fn setup(&self, ctx: &ClusterCtx) {
        for node in ctx.nodes() {
            let target = node.spawn(Target);
            node.receptionist().register(TARGETS, &target);
        }
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let watcher_node = ctx.nodes()[0].clone();
        let net = ctx.net().clone();
        let rounds = self.rounds;
        let watches = Arc::clone(&self.watches);
        watches.lock().unwrap().clear();
        Box::pin(async move {
            let clock = watcher_node.clock().clone();
            // Let registrations replicate, then watch every discovered target.
            clock.sleep(Duration::from_millis(300)).await;
            for target in watcher_node.receptionist().lookup(TARGETS).iter() {
                let watcher = watcher_node.spawn(WatchProbe {
                    target: target.clone(),
                });
                let watch = (watcher.id().clone(), target.id().clone());
                watches.lock().unwrap().push(watch);
            }
            // Poke targets to stop/fail while the nemesis crashes nodes; whatever
            // outcome occurs, a watcher never sees two `Terminated` for one target.
            for round in 0..rounds {
                clock.sleep(Duration::from_millis(200)).await;
                for (i, target) in watcher_node
                    .receptionist()
                    .lookup(TARGETS)
                    .iter()
                    .enumerate()
                {
                    let poke = if (round as usize + i).is_multiple_of(2) {
                        Poke::Stop
                    } else {
                        Poke::Fail
                    };
                    let _ = target.ask_timeout(poke, Duration::from_millis(300)).await;
                }
            }
            // Outlast the nemesis, then let anti-entropy repair what the faults
            // lost of the watches and the signals.
            clock.sleep(Duration::from_secs(5)).await;
            net.heal();
            net.quiesce();
            clock.sleep(Duration::from_secs(3)).await;
        })
    }
}

fn watch_gossip_mode(workload_swim: SwimConfig) -> ClusterModeSpec {
    ClusterModeSpec::Gossip {
        swim: workload_swim,
        downing: DowningPolicy::Timeout(Duration::from_millis(300)),
    }
}

fn watch_leader_mode(workload_swim: SwimConfig) -> ClusterModeSpec {
    ClusterModeSpec::leader(
        workload_swim,
        3,
        DowningPolicy::Timeout(Duration::from_millis(300)),
    )
}

fn watch_swim() -> SwimConfig {
    SwimConfig {
        probe_interval: Duration::from_millis(100),
        rtt: Duration::from_millis(50),
        suspect_timeout: Duration::from_millis(200),
        indirect_count: 2,
    }
}

#[test]
fn watch_under_chaos_upholds_safety_invariants_across_seeds() {
    let workload = WatchUnderChaos::new(watch_gossip_mode(watch_swim()));
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

#[test]
fn watch_under_chaos_upholds_safety_invariants_in_leader_mode() {
    // The leader-mode twin: `NodeDown` synthesis is driven by quorum-committed
    // `Down` entries instead of the coordinator's policy (actor-cluster §5.4.3 item 4),
    // racing graceful stops and faults across the same fault space.
    let workload = WatchUnderChaos::new(watch_leader_mode(watch_swim()));
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

/// Invariant #11 over the whole fault space: a watch yields one signal once its
/// target has ended, by a graceful stop, a fault, or its node's downing, and
/// none before. The bound of one is this workload's, which watches each target
/// once: watching a target twice yields two signals (actor §9).
#[test]
fn watch_under_chaos_delivers_each_terminated_exactly_once() {
    let workload = WatchUnderChaos::new(watch_gossip_mode(watch_swim()));
    let mut owed_in_all = 0;
    scenario_sweep(
        "watch-under-chaos/delivery",
        sweep_seeds(0..48u64),
        |seed| {
            let events = record_cluster_seed(&workload, seed);
            let watches = std::mem::take(&mut *workload.watches.lock().unwrap());
            for (watcher, target) in watches {
                let owed = events.iter().any(|event| match event {
                    actor::Event::ResignId { id } => *id == target,
                    actor::Event::NodeDown { observer, node } => {
                        *observer == watcher.node() && *node == target.node()
                    }
                    _ => false,
                });
                let delivered = events
                    .iter()
                    .filter(|event| {
                        matches!(event, actor::Event::TerminatedDelivered { target: t, watcher: w, .. }
                            if *t == target && *w == watcher)
                    })
                    .count();
                assert_eq!(
                    delivered,
                    usize::from(owed),
                    "seed {seed}: signals to {watcher} for {target}",
                );
                owed_in_all += delivered;
            }
        },
    );
    assert!(owed_in_all > 0, "no seed ever ended a watched target");
}

#[test]
fn watch_under_chaos_replays_identically() {
    for mode in [
        watch_gossip_mode(watch_swim()),
        watch_leader_mode(watch_swim()),
    ] {
        if let Err(failure) = replay_cluster_sweep(&WatchUnderChaos::new(mode), sweep_seeds(0..8)) {
            panic!("{failure}");
        }
    }
}

// --- Restart churn (actor-cluster §5.4.3 item 2, §12) ---------------------------------

/// Leader-mode traffic while voters restart every round: each restarted voter
/// reloads its persisted term, vote, and log through the per-node storage seam.
/// A voter that forgot `voted_for` across a restart could grant a second vote
/// in the same term and elect two leaders, so the continuous
/// `one-leader-per-term` checker (invariant #22) must hold on every seed.
struct RestartChurn {
    nodes: usize,
    rounds: u64,
}

impl ClusterWorkload for RestartChurn {
    fn name(&self) -> &'static str {
        "restart-churn"
    }

    fn node_count(&self) -> usize {
        self.nodes
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(sweep_swim(), 3, DowningPolicy::Conservative)
    }

    fn setup(&self, ctx: &ClusterCtx) {
        for node in ctx.nodes() {
            let greeter = node.spawn(Greeter);
            node.receptionist().register(GREETERS, &greeter);
        }
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        // Node 1 stays up as the caller; voters 2 and 3 restart on alternating
        // rounds: often mid-election, thanks to the nemesis's partitions.
        let caller = ctx.nodes()[0].clone();
        let net = ctx.net().clone();
        let victims = [ctx.nodes()[1].node(), ctx.nodes()[2].node()];
        let rounds = self.rounds;
        Box::pin(async move {
            let clock = caller.clock().clone();
            for round in 0..rounds {
                clock.sleep(Duration::from_millis(300)).await;
                net.restart(victims[(round % 2) as usize]);
                for service in caller.receptionist().lookup(GREETERS).iter() {
                    // Any outcome is acceptable (a restarted host loses its
                    // actors); the invariant is completion, and (via the
                    // checker) election safety across all the churn.
                    let _ = service.ask_timeout(Greet, Duration::from_millis(500)).await;
                }
            }
        })
    }
}

#[test]
fn restart_churn_upholds_election_safety_across_seeds() {
    let workload = RestartChurn {
        nodes: 3,
        rounds: 10,
    };
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

// --- Cluster singleton under the nemesis (cluster-utilities §5, invariant U2) ----

/// A singleton instance that greets and stops on its handoff message.
struct Highlander;
impl Actor for Highlander {
    type System = SimNode;
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Greet>();
        r.accept::<Halt>();
    }
}
impl Handler<Greet> for Highlander {
    async fn handle(&mut self, _msg: Greet, _ctx: &Ctx<Self>) -> String {
        "there can be only one".into()
    }
}

/// The singleton's handoff message (cluster-utilities §5 item 2).
#[derive(Clone, Serialize, Deserialize)]
struct Halt;
impl Message for Halt {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("sweep.Halt");
}
impl Handler<Halt> for Highlander {
    async fn handle(&mut self, _msg: Halt, ctx: &Ctx<Self>) {
        ctx.stop();
    }
}

const SINGLETON: &str = "sweep-highlander";

/// The converged-exactly-one half of U2, checked at quiescence: after the drive
/// ends with a heal and a settle window, exactly one activation per name is
/// live. (The per-node half rides along continuously in `default_invariants`;
/// mid-run dual activation across nodes is legal divergence and not flagged.)
///
/// A live activation is one started and not yet ended, where either of two
/// events ends it. A manager emits `SingletonStopped` when it observes the
/// termination, on its next tick (cluster-utilities §6), so an instance that stops
/// in the last tick of a run is gone while its `Stopped` is still one tick
/// away. `ResignId` is emitted synchronously as the identity is released (actor
/// actor §4 step 5). A stopped activation nobody re-activated leaves the count
/// at zero and fails.
#[derive(Default)]
struct SingletonConverged {
    open: Vec<actor::ActorId>,
    ever_started: bool,
}

impl actor_simulation::Invariant for SingletonConverged {
    fn name(&self) -> &'static str {
        "singleton-converged-exactly-one"
    }

    fn observe(&mut self, event: &actor::Event) -> Result<(), String> {
        match event {
            actor::Event::SingletonStarted { actor, .. } => {
                self.ever_started = true;
                self.open.push(actor.clone());
            }
            actor::Event::SingletonStopped { actor, .. } | actor::Event::ResignId { id: actor } => {
                self.open.retain(|a| a != actor);
            }
            _ => {}
        }
        Ok(())
    }

    fn at_quiescence(&mut self) -> Result<(), String> {
        if !self.ever_started {
            return Err("no singleton activation ever happened (liveness)".into());
        }
        if self.open.len() != 1 {
            return Err(format!(
                "{} live activations at quiescence on a healed, converged cluster \
                 (expected exactly 1): {:?}",
                self.open.len(),
                self.open
            ));
        }
        Ok(())
    }
}

/// Every node hosts the singleton while every node calls it through its proxy
/// and the nemesis crashes and partitions at will. The drive outlasts the
/// nemesis (whose rounds end within ~7s of virtual time), then heals and lets
/// views reconverge, so the at-quiescence exactly-one check is sound: a run
/// that ended mid-partition could legally hold two instances. Parameterized by
/// `mode` so the same chaos sweeps all four control planes (actor-cluster §5.4); in
/// static mode the anchor simply never moves, and the checks still hold.
struct SingletonChaos {
    nodes: usize,
    mode: ClusterModeSpec,
}

impl ClusterWorkload for SingletonChaos {
    fn name(&self) -> &'static str {
        match self.mode {
            ClusterModeSpec::Static { .. } => "singleton-chaos/static",
            ClusterModeSpec::Gossip { .. } => "singleton-chaos/gossip",
            ClusterModeSpec::Registry { .. } => "singleton-chaos/registry",
            ClusterModeSpec::Leader { .. } => "singleton-chaos/leader",
        }
    }

    fn node_count(&self) -> usize {
        self.nodes
    }

    fn mode(&self) -> ClusterModeSpec {
        self.mode
    }

    fn invariants(&self) -> Vec<Box<dyn actor_simulation::Invariant>> {
        let mut invariants = actor_simulation::default_invariants();
        invariants.push(Box::new(SingletonConverged::default()));
        invariants
    }

    fn setup(&self, ctx: &ClusterCtx) {
        for node in ctx.nodes() {
            node.singleton(SINGLETON, || Highlander, Halt);
        }
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let net = ctx.net().clone();
        Box::pin(async move {
            let clock = nodes[0].clock().clone();
            // Chaos phase: every node keeps calling its proxy; any outcome
            // (Ok, DeadLetter in a handoff gap, Timeout across a partition) is
            // acceptable, the invariant is that calls complete and activations
            // stay disciplined.
            for _ in 0..12 {
                clock.sleep(Duration::from_millis(400)).await;
                for node in &nodes {
                    let proxy = node.singleton_proxy::<Highlander>(SINGLETON);
                    if let Some(instance) = proxy.resolve() {
                        let _ = instance
                            .ask_timeout(Greet, Duration::from_millis(500))
                            .await;
                    }
                }
            }
            // Outlast the nemesis entirely, then heal *and* quiesce the wire
            // before letting the views reconverge. Both halves matter: healing
            // clears the partitions, but a network still dropping its seeded
            // share of frames keeps the detector flipping peers in and out of
            // every serving set, so the cluster would never converge and the
            // exactly-one check below would be asserting against a moving view.
            clock.sleep(Duration::from_secs(3)).await;
            net.heal();
            net.quiesce();
            clock.sleep(Duration::from_secs(3)).await;
        })
    }
}

#[test]
fn singleton_chaos_converges_to_one_instance_across_seeds() {
    // Conservative downing: with an aggressive gossip timeout, the nemesis's
    // total partitions make every isolated coordinator *terminally* down the
    // others, legally fracturing one cluster into several permanent one-node
    // clusters; each then correctly runs its own singleton, and a global
    // exactly-one no longer applies. The downing-driven handoff path is pinned
    // by `singleton.rs` (anchor crash) under controlled faults.
    let workload = SingletonChaos {
        nodes: 3,
        mode: ClusterModeSpec::Gossip {
            swim: sweep_swim(),
            downing: DowningPolicy::Conservative,
        },
    };
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

#[test]
fn singleton_chaos_converges_in_registry_mode() {
    let workload = SingletonChaos {
        nodes: 3,
        mode: ClusterModeSpec::Registry {
            swim: sweep_swim(),
            sync_interval: Duration::from_millis(100),
            faults: RegistryFaultPolicy {
                max_latency: Duration::from_millis(50),
                stale_num: 1,
                stale_den: 4,
                max_staleness: 4,
            },
        },
    };
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

#[test]
fn singleton_chaos_converges_in_leader_mode() {
    let workload = SingletonChaos {
        nodes: 3,
        // Conservative downing, for the reason the gossip twin above gives, which
        // leader mode takes further. An aggressive timeout under the nemesis's
        // total partitions lets each isolated side down the rest, and `down` is
        // terminal (spec invariant #15): a heal cannot undo it. In leader mode
        // the voter set is fixed, so a node the previous leader downed still
        // votes; the survivors elect a new leader that downs *it*, and the cluster
        // can end with every node `Down`, an empty serving set on all of them, and
        // no anchor to host the singleton anywhere. That cluster has converged, on
        // nothing, and a global exactly-one is not a claim about it.
        // `watch-under-chaos` sweeps the quorum-committed downing path in leader
        // mode instead.
        mode: ClusterModeSpec::leader(sweep_swim(), 3, DowningPolicy::Conservative),
    };
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

#[test]
fn singleton_chaos_converges_in_static_mode() {
    // No detector: reachability never changes, the anchor never moves, and the
    // nemesis's crashes are invisible to membership, but the partition still
    // blocks frames, so calls fail and must fail *fast and completely*.
    let workload = SingletonChaos {
        nodes: 3,
        mode: ClusterModeSpec::Static { detector: None },
    };
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..48)) {
        panic!("{failure}");
    }
}

#[test]
fn singleton_chaos_replays_identically_in_every_mode() {
    for mode in [
        ClusterModeSpec::Static { detector: None },
        ClusterModeSpec::Gossip {
            swim: sweep_swim(),
            downing: DowningPolicy::Conservative,
        },
        ClusterModeSpec::Registry {
            swim: sweep_swim(),
            sync_interval: Duration::from_millis(100),
            faults: RegistryFaultPolicy::default(),
        },
        ClusterModeSpec::leader(sweep_swim(), 3, DowningPolicy::Conservative),
    ] {
        let workload = SingletonChaos { nodes: 3, mode };
        if let Err(failure) = replay_cluster_sweep(&workload, sweep_seeds(0..8)) {
            panic!("{failure}");
        }
    }
}

#[test]
fn a_cluster_seed_replays() {
    let workload = DiscoverAndCall {
        nodes: 3,
        rounds: 8,
        mode: ClusterModeSpec::Gossip {
            swim: sweep_swim(),
            downing: DowningPolicy::Timeout(Duration::from_millis(300)),
        },
    };
    assert!(run_cluster_seed(&workload, 123).is_ok());
    assert!(run_cluster_seed(&workload, 123).is_ok());
}
