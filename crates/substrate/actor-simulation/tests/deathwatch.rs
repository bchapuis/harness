//! Conformance: death watch (actor §9): multiple watchers, `unwatch`, and signal
//! ordering through the mailbox, plus a watcher receiving exactly one
//! [`Terminated`] when a watched actor stops, fails, or (the distributed case)
//! has its node declared `down` (the node-down cascade, actor-cluster §5.5).

mod support;

use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::Actor;
use actor::ActorRef;
use actor::ActorSystem;
use actor::BoxError;
use actor::Clock;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor::Terminated;
use actor::TerminationReason;
use actor_cluster::DowningPolicy;
use actor_cluster::SwimConfig;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use serde::Deserialize;
use serde::Serialize;

use support::Greeter;
use support::Stop;

/// `-1` marks a `Terminated`; positive values mark `Note`s, so a test can assert
/// the order in which a watcher observed them.
type Log = Arc<Mutex<Vec<i64>>>;

#[derive(Serialize, Deserialize)]
struct Note(i64);
impl Message for Note {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("conf.Note");
}

#[derive(Serialize, Deserialize)]
struct DoUnwatch;
impl Message for DoUnwatch {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("conf.DoUnwatch");
}

struct Watcher<S: ActorSystem> {
    target: ActorRef<Greeter<S>>,
    log: Log,
    _system: PhantomData<fn() -> S>,
}

impl<S: ActorSystem> Watcher<S> {
    fn new(target: ActorRef<Greeter<S>>, log: Log) -> Self {
        Watcher {
            target,
            log,
            _system: PhantomData,
        }
    }
}

impl<S: ActorSystem> Actor for Watcher<S> {
    type System = S;
    async fn started(&mut self, ctx: &Ctx<Self>) -> Result<(), actor::BoxError> {
        ctx.watch(self.target.id());
        Ok(())
    }
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Note>();
        r.accept::<DoUnwatch>();
    }
}

impl<S: ActorSystem> Handler<Note> for Watcher<S> {
    async fn handle(&mut self, msg: Note, _ctx: &Ctx<Self>) {
        self.log.lock().unwrap().push(msg.0);
    }
}

impl<S: ActorSystem> Handler<DoUnwatch> for Watcher<S> {
    async fn handle(&mut self, _msg: DoUnwatch, ctx: &Ctx<Self>) {
        ctx.unwatch(self.target.id());
    }
}

impl<S: ActorSystem> Handler<Terminated> for Watcher<S> {
    async fn handle(&mut self, _signal: Terminated, _ctx: &Ctx<Self>) {
        self.log.lock().unwrap().push(-1);
    }
}

#[test]
fn two_watchers_each_receive_exactly_one_terminated() {
    let (sim, system) = support::local(1);
    let log_a: Log = Arc::new(Mutex::new(Vec::new()));
    let log_b: Log = Arc::new(Mutex::new(Vec::new()));
    let (a, b) = (Arc::clone(&log_a), Arc::clone(&log_b));

    sim.block_on(async move {
        let clock = system.clock().clone();
        let target = system.spawn(Greeter::<SimSystem>::new("Hi"));
        system.spawn(Watcher::new(target.clone(), a));
        system.spawn(Watcher::new(target.clone(), b));
        clock.sleep(Duration::from_millis(1)).await; // let both watches register
        target.tell(Stop).await.unwrap();
        clock.sleep(Duration::from_millis(1)).await;
    });

    assert_eq!(*log_a.lock().unwrap(), vec![-1]);
    assert_eq!(*log_b.lock().unwrap(), vec![-1]);
}

#[test]
fn unwatch_stops_delivery_of_terminated() {
    let (sim, system) = support::local(2);
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&log);

    sim.block_on(async move {
        let clock = system.clock().clone();
        let target = system.spawn(Greeter::<SimSystem>::new("Hi"));
        let watcher = system.spawn(Watcher::new(target.clone(), observed));
        clock.sleep(Duration::from_millis(1)).await;
        watcher.tell(DoUnwatch).await.unwrap();
        clock.sleep(Duration::from_millis(1)).await;
        target.tell(Stop).await.unwrap();
        clock.sleep(Duration::from_millis(1)).await;
    });

    assert!(
        log.lock().unwrap().is_empty(),
        "an unwatched target must not deliver Terminated",
    );
}

#[test]
fn terminated_arrives_in_mailbox_order_after_earlier_messages() {
    let (sim, system) = support::local(3);
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&log);

    sim.block_on(async move {
        let clock = system.clock().clone();
        let target = system.spawn(Greeter::<SimSystem>::new("Hi"));
        let watcher = system.spawn(Watcher::new(target.clone(), observed));
        clock.sleep(Duration::from_millis(1)).await;
        // Messages sent before the target stops are observed before Terminated
        // (actor §9 #13: signals ride the mailbox in serial order).
        watcher.tell(Note(1)).await.unwrap();
        watcher.tell(Note(2)).await.unwrap();
        target.tell(Stop).await.unwrap();
        clock.sleep(Duration::from_millis(1)).await;
    });

    assert_eq!(*log.lock().unwrap(), vec![1, 2, -1]);
}

#[test]
fn remote_graceful_stop_notifies_a_remote_watcher() {
    // A watcher on node A watches a greeter on node B. When B's greeter stops
    // gracefully, B sends a `Terminated` frame to A and the watcher is notified,
    // not only on node-down (actor §9).
    let (sim, net) = support::cluster(8, None);
    let node_a = net.join(actor::NodeId::new(1));
    let node_b = net.join(actor::NodeId::new(2));
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&log);

    sim.block_on(async move {
        let clock = node_a.clock().clone();
        let greeter = node_b.spawn(Greeter::<actor_simulation::SimNode>::new("Hi"));
        let remote = node_a.resolve::<Greeter<actor_simulation::SimNode>>(greeter.id().clone());
        node_a.spawn(Watcher::new(remote, observed));
        clock.sleep(Duration::from_millis(5)).await; // let the Watch reach B
        greeter.tell(Stop).await.unwrap(); // graceful stop on B
        clock.sleep(Duration::from_millis(5)).await; // let Terminated reach A
    });

    assert_eq!(
        *log.lock().unwrap(),
        vec![-1],
        "the remote watcher receives exactly one Terminated on a graceful stop",
    );
}

type Sys = SimNode;
type Reasons = Arc<Mutex<Vec<TerminationReason>>>;

struct Target;

impl Actor for Target {
    type System = Sys;
    fn register(r: &mut HandlerRegistry<Self>) {
        // Addressable across the wire so a remote node can drive (and fail) it.
        r.accept::<WatchStop>();
        r.accept::<Boom>();
    }
}

#[derive(Serialize, Deserialize)]
struct WatchStop;

impl Message for WatchStop {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("watch.Stop");
}

impl Handler<WatchStop> for Target {
    async fn handle(&mut self, _msg: WatchStop, ctx: &Ctx<Self>) {
        ctx.stop();
    }
}

#[derive(Serialize, Deserialize)]
struct Boom;

impl Message for Boom {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("watch.Boom");
}

impl Handler<Boom> for Target {
    async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
        panic!("target blew up");
    }
}

/// Watches `target` from `started`, recording every `Terminated` it observes.
struct WatchWatcher {
    target: ActorRef<Target>,
    got: Reasons,
}

impl Actor for WatchWatcher {
    type System = Sys;

    async fn started(&mut self, ctx: &Ctx<Self>) -> Result<(), BoxError> {
        ctx.watch(self.target.id());
        Ok(())
    }
}

impl Handler<Terminated> for WatchWatcher {
    async fn handle(&mut self, signal: Terminated, _ctx: &Ctx<Self>) {
        self.got.lock().unwrap().push(signal.reason);
    }
}

/// A single-node cluster with SWIM off, so `block_on` reaches quiescence.
fn one_node(seed: u64) -> (Simulation, SimNode) {
    let sim = Simulation::new(seed);
    let node = SimNetwork::new(&sim).join(NodeId::new(1));
    (sim, node)
}

fn fast_swim() -> SwimConfig {
    SwimConfig {
        probe_interval: Duration::from_millis(100),
        rtt: Duration::from_millis(50),
        suspect_timeout: Duration::from_millis(200),
        indirect_count: 2,
    }
}

#[test]
fn local_watch_yields_terminated_once_on_stop() {
    let (sim, node) = one_node(1);
    let got: Reasons = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&got);

    sim.block_on(async move {
        let clock = node.clock().clone();
        let target = node.spawn(Target);
        let _watcher = node.spawn(WatchWatcher {
            target: target.clone(),
            got: recorded,
        });
        // Let the watcher's `started` register the watch before the target stops.
        clock.sleep(Duration::from_millis(1)).await;
        target.tell(WatchStop).await.unwrap();
    });
    sim.run();

    assert_eq!(*got.lock().unwrap(), vec![TerminationReason::Stopped]);
}

#[test]
fn watching_an_already_dead_actor_yields_terminated_immediately() {
    // Invariant #12.
    let (sim, node) = one_node(2);
    let got: Reasons = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&got);

    sim.block_on(async move {
        let clock = node.clock().clone();
        let target = node.spawn(Target);
        target.tell(WatchStop).await.unwrap();
        // Let the target stop and resign before anyone watches it.
        clock.sleep(Duration::from_millis(5)).await;
        let _watcher = node.spawn(WatchWatcher {
            target: target.clone(),
            got: recorded,
        });
        clock.sleep(Duration::from_millis(1)).await;
    });

    assert_eq!(*got.lock().unwrap(), vec![TerminationReason::Stopped]);
}

#[test]
fn watching_an_already_failed_actor_reports_failed_not_stopped() {
    // Invariant #12 with reason fidelity: a watch placed *after* the target has
    // already failed must report `Failed`, not a blanket `Stopped` (actor §9).
    let (sim, node) = one_node(5);
    let got: Reasons = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&got);

    sim.block_on(async move {
        let clock = node.clock().clone();
        let target = node.spawn(Target);
        target.tell(Boom).await.unwrap(); // panics → terminates with Failed
        // Let the target fail and resign before anyone watches it.
        clock.sleep(Duration::from_millis(5)).await;
        let _watcher = node.spawn(WatchWatcher {
            target: target.clone(),
            got: recorded,
        });
        clock.sleep(Duration::from_millis(1)).await;
    });

    assert_eq!(*got.lock().unwrap(), vec![TerminationReason::Failed]);
}

#[test]
fn remote_watch_after_death_reports_the_true_reason() {
    // A remote watcher that registers interest after the target has already
    // failed must learn it `Failed`, not a default `Stopped`: the target's node
    // reports the reason it recorded at resignation (actor §9).
    let sim = Simulation::new(6);
    let net = SimNetwork::new(&sim); // SWIM off: the node stays up, the actor dies
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let got: Reasons = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&got);

    sim.block_on(async move {
        let clock = node_a.clock().clone();
        let target = node_b.spawn(Target);
        // Fail the target on B from A, then let it resign.
        node_a
            .resolve::<Target>(target.id().clone())
            .tell(Boom)
            .await
            .unwrap();
        clock.sleep(Duration::from_millis(5)).await;
        // Now A watches the already-dead remote target; B replies with the true
        // reason rather than a blanket `Stopped`.
        let _watcher = node_a.spawn(WatchWatcher {
            target: node_a.resolve::<Target>(target.id().clone()),
            got: recorded,
        });
        clock.sleep(Duration::from_millis(20)).await;
    });

    assert_eq!(*got.lock().unwrap(), vec![TerminationReason::Failed]);
}

#[test]
fn watch_reports_failure_when_handler_panics() {
    let (sim, node) = one_node(3);
    let got: Reasons = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&got);

    sim.block_on(async move {
        let clock = node.clock().clone();
        let target = node.spawn(Target);
        let _watcher = node.spawn(WatchWatcher {
            target: target.clone(),
            got: recorded,
        });
        clock.sleep(Duration::from_millis(1)).await;
        target.tell(Boom).await.unwrap();
    });
    sim.run();

    assert_eq!(*got.lock().unwrap(), vec![TerminationReason::Failed]);
}

#[test]
fn node_down_synthesizes_terminated_for_remote_watch() {
    // The cascade (actor-cluster §5.5): a watcher of an actor on a downed node
    // receives `Terminated { NodeDown }`, even though no stop message can arrive.
    let sim = Simulation::new(4);
    let net = SimNetwork::new(&sim).gossip(
        fast_swim(),
        DowningPolicy::Timeout(Duration::from_millis(200)),
    );
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let target = node_b.spawn(Target);
    let got: Reasons = Arc::new(Mutex::new(Vec::new()));
    let _watcher = node_a.spawn(WatchWatcher {
        target: node_a.resolve::<Target>(target.id().clone()),
        got: Arc::clone(&got),
    });

    net.crash(NodeId::new(2));
    sim.run_for(Duration::from_secs(5));

    assert_eq!(*got.lock().unwrap(), vec![TerminationReason::NodeDown]);
}

/// Two nodes in static mode with the observe-only detector: the anti-entropy
/// loop runs, but no node is ever declared `down`, so only the watch repair can
/// recover a frame a partition swallowed (actor §9).
fn observed_pair(seed: u64) -> (Simulation, SimNetwork, SimNode, SimNode) {
    let sim = Simulation::new(seed);
    let net = SimNetwork::new(&sim).mode(actor_cluster::MembershipMode::Static {
        detector: Some(fast_swim()),
    });
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));
    (sim, net, node_a, node_b)
}

#[test]
fn a_watch_lost_to_a_partition_is_repaired_after_the_heal() {
    // The `Watch` frame A sends while partitioned never reaches B, so B holds
    // no interest when the target stops. After the heal, A re-asserts its
    // watch; B registers it, and the later stop notifies A once.
    let (sim, net, node_a, node_b) = observed_pair(11);
    let target = node_b.spawn(Target);
    net.partition(&[NodeId::new(1)], &[NodeId::new(2)]);
    let got: Reasons = Arc::new(Mutex::new(Vec::new()));
    let _watcher = node_a.spawn(WatchWatcher {
        target: node_a.resolve::<Target>(target.id().clone()),
        got: Arc::clone(&got),
    });
    sim.run_for(Duration::from_millis(500));
    net.heal();
    sim.run_for(Duration::from_secs(1));

    sim.block_on(async move { target.tell(WatchStop).await.unwrap() });
    sim.run_for(Duration::from_secs(1));
    assert_eq!(*got.lock().unwrap(), vec![TerminationReason::Stopped]);
}

#[test]
fn a_terminated_lost_to_a_partition_is_repaired_after_the_heal() {
    // B registers A's watch, then the target fails while the nodes are
    // partitioned: B's `Terminated` frame is lost. After the heal, A's repair
    // re-sends `Watch`; B answers it from the target's recorded reason, and
    // A's watcher hears of the failure exactly once.
    let (sim, net, node_a, node_b) = observed_pair(12);
    let target = node_b.spawn(Target);
    let got: Reasons = Arc::new(Mutex::new(Vec::new()));
    let _watcher = node_a.spawn(WatchWatcher {
        target: node_a.resolve::<Target>(target.id().clone()),
        got: Arc::clone(&got),
    });
    sim.run_for(Duration::from_millis(50));

    net.partition(&[NodeId::new(1)], &[NodeId::new(2)]);
    sim.block_on(async move {
        let _ = target.tell(Boom).await;
    });
    sim.run_for(Duration::from_millis(500));
    assert!(
        got.lock().unwrap().is_empty(),
        "the Terminated frame was lost"
    );

    net.heal();
    sim.run_for(Duration::from_secs(2));
    assert_eq!(*got.lock().unwrap(), vec![TerminationReason::Failed]);
}

// --- A watcher whose mailbox is full (actor §6, §9) --------------------------

/// Parks a watcher in its handler for a second.
#[derive(Serialize, Deserialize)]
struct Park;
impl Message for Park {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("conf.Park");
}
impl<S: ActorSystem> Handler<Park> for Watcher<S> {
    async fn handle(&mut self, _msg: Park, ctx: &Ctx<Self>) {
        ctx.system().clock().sleep(Duration::from_secs(1)).await;
    }
}

/// Fills `watcher`'s mailbox behind a `Park`, and returns how many notes fit.
async fn stuff<S: ActorSystem>(watcher: &ActorRef<Watcher<S>>, clock: &impl Clock) -> i64 {
    watcher.tell(Park).await.unwrap();
    clock.sleep(Duration::from_millis(1)).await;
    let mut notes = 0;
    while watcher.try_tell(Note(notes + 1)).is_ok() {
        notes += 1;
    }
    notes
}

#[test]
fn a_watcher_with_a_full_mailbox_delays_no_other_watcher() {
    let (sim, system) = support::local(31);
    let (stuck_log, free_log) = (Log::default(), Log::default());
    let (stuck_seen, free_seen) = (Arc::clone(&stuck_log), Arc::clone(&free_log));
    let notes = sim.block_on(async move {
        let clock = system.clock().clone();
        let target = system.spawn(Greeter::<SimSystem>::new("Hi"));
        // First in the target's list, so it would hold up the one behind it.
        let stuck = system.spawn(Watcher::new(target.clone(), stuck_seen));
        clock.sleep(Duration::from_millis(1)).await;
        system.spawn(Watcher::new(target.clone(), Arc::clone(&free_seen)));
        clock.sleep(Duration::from_millis(1)).await;
        let notes = stuff(&stuck, &clock).await;
        target.tell(Stop).await.unwrap();
        clock.sleep(Duration::from_millis(1)).await;
        assert_eq!(*free_seen.lock().unwrap(), vec![-1]);
        notes
    });
    sim.run();
    // The signal was held, not dropped, and came in its turn.
    let expected: Vec<i64> = (1..=notes).chain([-1]).collect();
    assert_eq!(*stuck_log.lock().unwrap(), expected);
}

#[test]
fn a_remote_signal_for_a_full_mailbox_does_not_stall_the_receive_loop() {
    let (sim, net) = support::cluster(32, None);
    let (node_a, node_b) = (net.join(NodeId::new(1)), net.join(NodeId::new(2)));
    let log = Log::default();
    let seen = Arc::clone(&log);
    let (notes, answered) = sim.block_on(async move {
        let clock = node_a.clock().clone();
        let target = node_b.spawn(Greeter::<SimNode>::new("Hi"));
        let watcher = node_a.spawn(Watcher::new(node_a.resolve(target.id().clone()), seen));
        clock.sleep(Duration::from_millis(10)).await;
        let notes = stuff(&watcher, &clock).await;
        target.tell(Stop).await.unwrap();
        clock.sleep(Duration::from_millis(10)).await;
        // Node A has the signal by now, and still reads its frames.
        let greeter = node_a.spawn(Greeter::<SimNode>::new("Hi"));
        let greet = support::Greet { name: "b".into() };
        let answered = node_b
            .resolve::<Greeter<SimNode>>(greeter.id().clone())
            .ask_timeout(greet, Duration::from_millis(100))
            .await;
        (notes, answered)
    });
    assert_eq!(answered, Ok("Hi, b!".to_string()));
    sim.run();
    let expected: Vec<i64> = (1..=notes).chain([-1]).collect();
    assert_eq!(*log.lock().unwrap(), expected);
}
