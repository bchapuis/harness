//! Conformance: transport fault injection (actor §7, §12). Per-pair FIFO
//! survives latency jitter (#3); total loss surfaces as `Timeout` rather than a
//! hang (#1); and duplication is tolerated: the framework gives at-most-once
//! *at the caller*, not exactly-once delivery (§7).
//!
//! These are scenarios: each proves a fault behaves correctly *when it fires*.
//! That every fault type fires at all across a seed sweep (drops, duplication,
//! delay/reorder, partition/crash, and registry outage/staleness) is the
//! companion claim, and it lives in `faults_sweep.rs`.

mod support;

use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::Actor;
use actor::ActorRef;
use actor::ActorSystem;
use actor::CallError;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor_simulation::FaultPolicy;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use serde::Deserialize;
use serde::Serialize;

use support::Counter;
use support::Get;
use support::Greet;
use support::Greeter;
use support::Inc;

fn latency_only(max_ms: u64) -> FaultPolicy {
    FaultPolicy {
        max_latency: Duration::from_millis(max_ms),
        ..FaultPolicy::default()
    }
}

// --- #3: per-pair FIFO survives latency jitter -------------------------------

#[derive(Serialize, Deserialize)]
struct Seq(u64);
impl Message for Seq {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("faults.Seq");
}

// An `ask` counterpart to `Seq`: it logs the same way but expects a reply, so a
// sender can interleave `tell` and `ask` to one recipient (actor §5 #3).
#[derive(Serialize, Deserialize)]
struct SeqAsk(u64);
impl Message for SeqAsk {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("faults.SeqAsk");
}

struct Order<S> {
    log: Arc<Mutex<Vec<u64>>>,
    _system: PhantomData<fn() -> S>,
}
impl<S: ActorSystem> Actor for Order<S> {
    type System = S;
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Seq>();
        r.accept::<SeqAsk>();
    }
}
impl<S: ActorSystem> Handler<Seq> for Order<S> {
    async fn handle(&mut self, msg: Seq, _ctx: &Ctx<Self>) {
        self.log.lock().unwrap().push(msg.0);
    }
}
impl<S: ActorSystem> Handler<SeqAsk> for Order<S> {
    async fn handle(&mut self, msg: SeqAsk, _ctx: &Ctx<Self>) -> u64 {
        self.log.lock().unwrap().push(msg.0);
        msg.0
    }
}

#[test]
fn per_pair_fifo_survives_latency_jitter() {
    let sim = Simulation::new(1);
    let net = SimNetwork::new(&sim).faults(latency_only(50));
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let log: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&log);
    sim.block_on(async move {
        let order = node_a.spawn(Order {
            log: observed,
            _system: PhantomData,
        });
        let remote = node_b.resolve::<Order<SimNode>>(order.id().clone());
        for i in 0..10 {
            remote.tell(Seq(i)).await.unwrap();
        }
    });
    sim.run();

    // Despite per-frame jitter, frames on one directed pair arrive in send order.
    assert_eq!(*log.lock().unwrap(), (0..10).collect::<Vec<_>>());
}

#[test]
fn per_pair_fifo_holds_across_interleaved_tell_and_ask() {
    let sim = Simulation::new(7);
    let net = SimNetwork::new(&sim).faults(latency_only(50));
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let log: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&log);
    sim.block_on(async move {
        let order = node_a.spawn(Order {
            log: observed,
            _system: PhantomData,
        });
        let remote = node_b.resolve::<Order<SimNode>>(order.id().clone());
        // Issue `tell` and `ask` from one sender to one recipient *concurrently*
        // (`join!` initiates all six in argument order), so jittered frames race
        // in flight. Actor §5 #3: `tell` and `ask` from the same sender share one
        // FIFO order; the recipient must still observe 0,1,2,3,4,5.
        let (t0, a1, t2, a3, t4, a5) = futures::join!(
            remote.tell(Seq(0)),
            remote.ask(SeqAsk(1)),
            remote.tell(Seq(2)),
            remote.ask(SeqAsk(3)),
            remote.tell(Seq(4)),
            remote.ask(SeqAsk(5)),
        );
        t0.unwrap();
        t2.unwrap();
        t4.unwrap();
        assert_eq!(
            (a1.unwrap(), a3.unwrap(), a5.unwrap()),
            (1, 3, 5),
            "each ask resolved to its own reply",
        );
    });

    assert_eq!(
        *log.lock().unwrap(),
        (0..6).collect::<Vec<_>>(),
        "interleaved tell and ask from one sender are observed in send order (actor §5 #3)",
    );
}

/// Tells `Seq(0)` up to `Seq(n - 1)` to its target when asked `SeqAsk(n)`. The
/// frames then leave from a task of its node, as they do in a cluster. Those a
/// test sends from the driver belong to no process.
struct Sender {
    to: ActorRef<Order<SimNode>>,
}
impl Actor for Sender {
    type System = SimNode;
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<SeqAsk>();
    }
}
impl Handler<SeqAsk> for Sender {
    async fn handle(&mut self, msg: SeqAsk, _ctx: &Ctx<Self>) -> u64 {
        for i in 0..msg.0 {
            self.to.tell(Seq(i)).await.unwrap();
        }
        msg.0
    }
}

/// Node 2 sends `count` frames to node 1, `between` happens while they are in
/// flight, and what node 1 saw comes back.
fn seen_by_the_peer(
    seed: u64,
    count: u64,
    between: impl FnOnce(&Simulation, &SimNetwork),
) -> Vec<u64> {
    let sim = Simulation::new(seed);
    let net = SimNetwork::new(&sim).faults(latency_only(20));
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));
    let log: Arc<Mutex<Vec<u64>>> = Arc::default();
    let order = node_a.spawn(Order {
        log: Arc::clone(&log),
        _system: PhantomData,
    });
    let to = node_b.resolve::<Order<SimNode>>(order.id().clone());
    let sender = node_b.spawn(Sender { to });
    sim.block_on(async move { sender.ask(SeqAsk(count)).await.unwrap() });
    between(&sim, &net);
    sim.run();
    log.lock().unwrap().clone()
}

#[test]
fn per_pair_fifo_survives_a_freeze_of_the_sender() {
    // Frames in flight are the network's. When they were the sender's tasks, a
    // freeze held them all, and the thaw released them in a drawn order.
    for seed in 0..16 {
        let seen = seen_by_the_peer(seed, 5, |sim, net| {
            net.pause(NodeId::new(2));
            sim.run_for(Duration::from_millis(200));
            net.resume(NodeId::new(2));
        });
        assert_eq!(seen, vec![0, 1, 2, 3, 4], "seed {seed}");
    }
}

#[test]
fn a_frame_outlives_the_process_that_sent_it() {
    for seed in 0..16 {
        let seen = seen_by_the_peer(seed, 1, |_, net| {
            net.restart(NodeId::new(2));
        });
        assert_eq!(seen, vec![0], "seed {seed}");
    }
}

// --- actor-cluster §3.1: a stopped transport carries nothing -----------------

#[test]
fn a_stopped_or_replaced_process_is_off_the_wire() {
    let sim = Simulation::new(9);
    let net = SimNetwork::new(&sim);
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));
    let greeter = node_a.spawn(Greeter::<SimNode>::new("Hello"));
    let stopped = node_b.spawn(Greeter::<SimNode>::new("Hello"));
    let to_b = node_a.resolve::<Greeter<SimNode>>(stopped.id().clone());
    let from_old_b = node_b.resolve::<Greeter<SimNode>>(greeter.id().clone());
    let greet = || Greet { name: "x".into() };

    node_b.stop();
    let (to_b, from_b, old) = sim.block_on(async move {
        let to_b = to_b.ask(greet()).await;
        let from_b = from_old_b.ask(greet()).await;
        (to_b, from_b, from_old_b)
    });
    assert_eq!(to_b, Err(CallError::Unreachable));
    assert_eq!(from_b, Err(CallError::Unreachable));

    // The successor is on the wire, and its predecessor's handle still is not.
    let fresh = net.restart(NodeId::new(2));
    let from_fresh = fresh.resolve::<Greeter<SimNode>>(greeter.id().clone());
    let (old, fresh) =
        sim.block_on(async move { (old.ask(greet()).await, from_fresh.ask(greet()).await) });
    assert_eq!(old, Err(CallError::Unreachable));
    assert_eq!(fresh, Ok("Hello, x!".to_string()));
}

// --- #1 / §7: total loss completes with Timeout, never hangs ---------------

#[test]
fn total_loss_yields_timeout_not_a_hang() {
    let sim = Simulation::new(2);
    let net = SimNetwork::new(&sim).faults(FaultPolicy {
        drop_num: 1,
        drop_den: 1, // every frame is lost
        ..FaultPolicy::default()
    });
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let outcome = sim.block_on(async move {
        let greeter = node_a.spawn(Greeter::<SimNode>::new("Hello"));
        node_b
            .resolve::<Greeter<SimNode>>(greeter.id().clone())
            .ask_timeout(
                Greet {
                    name: "world".into(),
                },
                Duration::from_secs(1),
            )
            .await
    });
    assert_eq!(outcome, Err(CallError::Timeout));
}

// --- §7: duplication double-handles the server but the caller resolves once -
//
// This is the boundary of what the framework promises. It never retransmits a
// delivered message and never surfaces a call twice to its caller; it does
// **not** suppress a duplicate the *wire* made, so the recipient's handler runs
// once per copy. §7 says so and names the remedy in the same breath: higher
// guarantees are built above this layer with explicit idempotency keys.
//
// That matters most for an operation whose *answer* depends on the state it
// changes. A duplicated `Cas` succeeds on the first copy and fails on the
// second, and a caller that loses the first reply learns that its successful
// swap failed. `tests/support/`'s register carries the key that makes it come
// out right, and `linearizability_sweep.rs` sweeps it under the
// nemesis to prove it.

#[test]
fn duplication_is_tolerated_with_one_outcome_at_the_caller() {
    let sim = Simulation::new(3);
    let net = SimNetwork::new(&sim).faults(FaultPolicy {
        duplicate_num: 1,
        duplicate_den: 1, // every frame is duplicated
        ..FaultPolicy::default()
    });
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let count = sim.block_on(async move {
        let counter = node_a.spawn(Counter::<SimNode>::new());
        let remote = node_b.resolve::<Counter<SimNode>>(counter.id().clone());
        remote.tell(Inc).await.unwrap(); // duplicated → handled twice on the server
        remote.ask(Get).await // reply duplicated → caller resolves once
    });
    // Server double-handled the Inc (count == 2); the caller still got a single
    // well-formed reply.
    assert_eq!(count, Ok(2));
}

// --- §12: quiescing retires fault injection for the rest of the run ---------

#[test]
fn quiescing_the_network_stops_injecting_faults() {
    // The counterpart to `heal`. `heal` clears partitions but leaves the wire's
    // seeded loss running, which is right for a nemesis that heals between
    // rounds, and wrong for the tail of a run that means to assert something
    // about a *converged* cluster, because a detector fed lossy probes keeps
    // flipping peers in and out of every serving set and the views never settle.
    // `quiesce` is what makes that tail quiet.
    let sim = Simulation::new(4);
    let net = SimNetwork::new(&sim).faults(FaultPolicy {
        drop_num: 1,
        drop_den: 1, // every frame is lost
        ..FaultPolicy::default()
    });
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));
    let quiet = net.clone();

    let (before, after) = sim.block_on(async move {
        let greeter = node_a.spawn(Greeter::<SimNode>::new("Hello"));
        let remote = node_b.resolve::<Greeter<SimNode>>(greeter.id().clone());
        let greet = || Greet {
            name: "world".into(),
        };
        let before = remote.ask_timeout(greet(), Duration::from_secs(1)).await;
        quiet.quiesce();
        let after = remote.ask_timeout(greet(), Duration::from_secs(1)).await;
        (before, after)
    });
    assert_eq!(before, Err(CallError::Timeout), "faulted: every frame lost");
    assert_eq!(
        after,
        Ok("Hello, world!".to_string()),
        "quiesced: none lost"
    );

    // Faults the run already exercised stay on the tally, so a coverage
    // assertion still sees what happened before the wire went quiet.
    assert!(
        net.fault_stats().dropped > 0,
        "quiescing must not erase the coverage the run earned",
    );
}
