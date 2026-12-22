//! Shared test support for the spec-conformance suite.
//!
//! Defines reusable actors and messages that work on *both* the single-node
//! `SimSystem` and the multi-node `SimNode` (the actors are generic over the
//! system type: generic actors are allowed by the spec, §3.1), plus builders
//! for the common system topologies. The cluster suites also share a few
//! `SimNode`-only fixtures: `Echo`, `Watcher`, and the `drive` window. Each
//! conformance test file pulls this in with `mod support;`.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::Actor;
use actor::ActorRef;
use actor::ActorSystem;
use actor::BoxError;
use actor::BoxFuture;
use actor::Clock;
use actor::Ctx;
use actor::Entropy;
use actor::Handler;
use actor::HandlerRegistry;
use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor::Terminated;
use actor::TerminationReason;
use actor_cluster::DowningPolicy;
use actor_cluster::SwimConfig;
use actor_simulation::History;
use actor_simulation::Recorder;
use actor_simulation::Register;
use actor_simulation::RegisterOp;
use actor_simulation::RegisterRet;
use actor_simulation::SimClock;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use serde::Deserialize;
use serde::Serialize;

/// Collected `Terminated` reasons a watcher observed.
pub type Reasons = Arc<Mutex<Vec<TerminationReason>>>;

// --- Messages ----------------------------------------------------------------

#[derive(Serialize, Deserialize)]
pub struct Greet {
    pub name: String,
}
impl Message for Greet {
    type Reply = String;
    const MANIFEST: Manifest = Manifest::new("conf.Greet");
}

/// Ask the actor to stop itself after handling this message. `Clone` so it can
/// serve as a singleton's reusable handoff message.
#[derive(Clone, Serialize, Deserialize)]
pub struct Stop;
impl Message for Stop {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("conf.Stop");
}

/// Make the handler panic (a fault).
#[derive(Serialize, Deserialize)]
pub struct Boom;
impl Message for Boom {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("conf.Boom");
}

#[derive(Serialize, Deserialize)]
pub struct Inc;
impl Message for Inc {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("conf.Inc");
}

#[derive(Serialize, Deserialize)]
pub struct Get;
impl Message for Get {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("conf.Get");
}

// --- Greeter: greets, stops, or panics on demand -----------------------------

pub struct Greeter<S> {
    pub greeting: String,
    _system: PhantomData<fn() -> S>,
}

impl<S> Greeter<S> {
    pub fn new(greeting: impl Into<String>) -> Greeter<S> {
        Greeter {
            greeting: greeting.into(),
            _system: PhantomData,
        }
    }
}

impl<S: ActorSystem> Actor for Greeter<S> {
    type System = S;

    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Greet>();
        r.accept::<Stop>();
        r.accept::<Boom>();
    }
}

impl<S: ActorSystem> Handler<Greet> for Greeter<S> {
    async fn handle(&mut self, msg: Greet, _ctx: &Ctx<Self>) -> String {
        format!("{}, {}!", self.greeting, msg.name)
    }
}

impl<S: ActorSystem> Handler<Stop> for Greeter<S> {
    async fn handle(&mut self, _msg: Stop, ctx: &Ctx<Self>) {
        ctx.stop();
    }
}

impl<S: ActorSystem> Handler<Boom> for Greeter<S> {
    async fn handle(&mut self, _msg: Boom, _ctx: &Ctx<Self>) {
        panic!("boom");
    }
}

// --- Counter: counts the messages it serves ----------------------------------

pub struct Counter<S> {
    pub count: u64,
    _system: PhantomData<fn() -> S>,
}

impl<S> Counter<S> {
    pub fn new() -> Counter<S> {
        Counter {
            count: 0,
            _system: PhantomData,
        }
    }
}

impl<S> Default for Counter<S> {
    fn default() -> Self {
        Counter::new()
    }
}

impl<S: ActorSystem> Actor for Counter<S> {
    type System = S;

    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Inc>();
        r.accept::<Get>();
    }
}

impl<S: ActorSystem> Handler<Inc> for Counter<S> {
    async fn handle(&mut self, _msg: Inc, _ctx: &Ctx<Self>) {
        self.count += 1;
    }
}

impl<S: ActorSystem> Handler<Get> for Counter<S> {
    async fn handle(&mut self, _msg: Get, _ctx: &Ctx<Self>) -> u64 {
        self.count
    }
}

// --- Slow: a handler that sleeps, for timeout and backpressure tests ---------

/// Sleeps for the requested time before replying, and tallies how many messages
/// it has served. Holds a `SimClock` directly so it works on any system type.
pub struct Slow<S> {
    clock: SimClock,
    served: u64,
    _system: PhantomData<fn() -> S>,
}

impl<S> Slow<S> {
    pub fn new(clock: SimClock) -> Slow<S> {
        Slow {
            clock,
            served: 0,
            _system: PhantomData,
        }
    }
}

/// Sleep `ms` of virtual time, then reply with the running served count.
#[derive(Serialize, Deserialize)]
pub struct Work {
    pub ms: u64,
}
impl Message for Work {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("conf.Work");
}

impl<S: ActorSystem> Actor for Slow<S> {
    type System = S;

    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Work>();
        r.accept::<Get>();
    }
}

impl<S: ActorSystem> Handler<Work> for Slow<S> {
    async fn handle(&mut self, msg: Work, _ctx: &Ctx<Self>) -> u64 {
        self.clock.sleep(Duration::from_millis(msg.ms)).await;
        self.served += 1;
        self.served
    }
}

impl<S: ActorSystem> Handler<Get> for Slow<S> {
    async fn handle(&mut self, _msg: Get, _ctx: &Ctx<Self>) -> u64 {
        self.served
    }
}

// --- Echo and Watcher: an addressable cluster actor and a deathwatch probe ---

/// A trivial addressable actor, to exercise the cascade and routing.
pub struct Echo;

impl Actor for Echo {
    type System = SimNode;
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Ping>();
    }
}

#[derive(Serialize, Deserialize)]
pub struct Ping;
impl Message for Ping {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("conf.Ping");
}
impl Handler<Ping> for Echo {
    async fn handle(&mut self, _msg: Ping, _ctx: &Ctx<Self>) -> u64 {
        1
    }
}

/// Watches `target` from start, recording the reason of every `Terminated`.
pub struct Watcher {
    pub target: ActorRef<Echo>,
    pub got: Reasons,
}
impl Actor for Watcher {
    type System = SimNode;
    async fn started(&mut self, ctx: &Ctx<Self>) -> Result<(), BoxError> {
        ctx.watch(self.target.id());
        Ok(())
    }
}
impl Handler<Terminated> for Watcher {
    async fn handle(&mut self, signal: Terminated, _ctx: &Ctx<Self>) {
        self.got.lock().unwrap().push(signal.reason);
    }
}

// --- Builders ----------------------------------------------------------------

/// A single-node system on the simulator.
pub fn local(seed: u64) -> (Simulation, SimSystem) {
    let sim = Simulation::new(seed);
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig::default(),
    );
    (sim, system)
}

/// A single-node system whose event stream is recorded (actor §3.6).
pub fn local_recorded(seed: u64) -> (Simulation, SimSystem, Recorder) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            events: Arc::new(recorder.clone()),
            ..LocalConfig::default()
        },
    );
    (sim, system, recorder)
}

/// A network for a multi-node cluster; call `.join(node)` to bring nodes up.
/// `swim` enables gossip-based membership (actor-cluster §5.4.4) with conservative
/// downing when `Some`; `None` runs static mode without a detector.
pub fn cluster(seed: u64, swim: Option<SwimConfig>) -> (Simulation, SimNetwork) {
    let sim = Simulation::new(seed);
    let mut net = SimNetwork::new(&sim);
    if let Some(config) = swim {
        net = net.gossip(config, DowningPolicy::Conservative);
    }
    (sim, net)
}

/// Drive an async call (an operator command, an `ask`) under the cluster's
/// perpetually running loops for a fixed `settle` window; the contract is
/// [`Simulation::run_for_output`]'s.
pub fn drive<T: Send + 'static>(
    sim: &Simulation,
    settle: Duration,
    future: impl Future<Output = T> + Send + 'static,
) -> T {
    sim.run_for_output(settle, future)
}

// --- Linearizability: the shared register object (docs/simulation-testing.md) ----------------
//
// Shared by `linearizability.rs` (single-node scenarios) and
// `linearizability_sweep.rs` (the cluster sweep), so both decide a
// history against the *same* object rather than two copies that can drift.
//
// The mutating operations carry an **idempotency key** (`ReqId`), which is what
// makes the object linearizable when it is reached across a faulted network.
// The framework's delivery guarantee is at-most-once *at the caller* (actor
// §7): a frame the wire duplicates is handled twice by the recipient, and the
// caller resolves against whichever reply survives. For a `Cas` the two
// handler runs answer differently (the first flips the value and returns `true`,
// the second finds it already flipped and returns `false`), so a caller whose
// first reply was dropped learns that its successful `Cas` failed. The spec
// names the remedy in the same section: higher guarantees are out of scope for
// the transport and are "built atop this layer with explicit idempotency keys".
// This is that construction, and the sweep is what proves it holds under the
// nemesis.
// --- The register actor -------------------------------------------------------

// A system-generic register so the same actor runs on `SimSystem` and
// `SimNode` (generic actors are allowed by the spec, §3.1).

/// A caller's name for one mutating call *attempt*: the idempotency key of
/// actor §7. Unique per (client, operation), and identical across every copy
/// of the same request the wire may deliver.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub struct ReqId {
    pub client: u64,
    pub seq: u64,
}

/// What a mutating operation answered, kept so a duplicate gets the *same*
/// answer rather than a second, differently-timed one.
#[derive(Clone, Copy)]
enum Applied {
    Write,
    Cas(bool),
}

pub struct RegisterActorIn<S> {
    value: i64,
    /// The mutating call attempts already applied, by key. A real service would
    /// bound this (a per-client high-water mark, or eviction by age); a test
    /// register issuing a fixed number of operations does not need to.
    applied: BTreeMap<ReqId, Applied>,
    _s: PhantomData<fn() -> S>,
}

impl<S> RegisterActorIn<S> {
    pub fn new() -> Self {
        RegisterActorIn {
            value: 0,
            applied: BTreeMap::new(),
            _s: PhantomData,
        }
    }
}

impl<S: ActorSystem> Actor for RegisterActorIn<S> {
    type System = S;

    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Read>();
        r.accept::<Write>();
        r.accept::<Cas>();
    }
}

#[derive(Serialize, Deserialize)]
pub struct Read;
impl Message for Read {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("lin.Read");
}

#[derive(Serialize, Deserialize)]
pub struct Write(pub ReqId, pub i64);
impl Message for Write {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("lin.Write");
}

#[derive(Serialize, Deserialize)]
pub struct Cas(pub ReqId, pub i64, pub i64);
impl Message for Cas {
    type Reply = bool;
    const MANIFEST: Manifest = Manifest::new("lin.Cas");
}

impl<S: ActorSystem> Handler<Read> for RegisterActorIn<S> {
    async fn handle(&mut self, _msg: Read, _ctx: &Ctx<Self>) -> i64 {
        self.value
    }
}

// `Read` needs no key: it changes nothing, and a duplicate's reply is the value
// at *its* own instant, which still falls inside the caller's call window and so
// linearizes there. Only the mutating operations below are deduplicated.

impl<S: ActorSystem> Handler<Write> for RegisterActorIn<S> {
    async fn handle(&mut self, msg: Write, _ctx: &Ctx<Self>) {
        let Write(req, value) = msg;
        if self.applied.contains_key(&req) {
            return;
        }
        self.value = value;
        self.applied.insert(req, Applied::Write);
    }
}

impl<S: ActorSystem> Handler<Cas> for RegisterActorIn<S> {
    async fn handle(&mut self, msg: Cas, _ctx: &Ctx<Self>) -> bool {
        let Cas(req, old, new) = msg;
        if let Some(Applied::Cas(answered)) = self.applied.get(&req) {
            return *answered;
        }
        let swapped = self.value == old;
        if swapped {
            self.value = new;
        }
        self.applied.insert(req, Applied::Cas(swapped));
        swapped
    }
}

// --- A client process: picks ops from the seeded stream and records them ------

/// One client's traffic: `ops` operations against the shared register, each
/// recorded into the shared history. Values are drawn from a small domain so
/// reads, writes, and `Cas` operations actually interact (a `Cas` sometimes matches).
pub async fn client<R>(
    reg: R,
    history: History<Register>,
    entropy: actor_simulation::SimEntropy,
    ops: u64,
    client: u64,
) where
    R: RegisterRef,
{
    for seq in 0..ops {
        // One key per mutating attempt, distinct across clients: this is what a
        // duplicate frame is recognized by (see `ReqId`).
        let req = ReqId { client, seq };
        match entropy.next_u64() % 3 {
            0 => {
                let id = history.invoke(RegisterOp::Read);
                match reg.read().await {
                    Ok(v) => history.ok(id, RegisterRet::Read(v)),
                    Err(()) => history.info(id),
                }
            }
            1 => {
                let v = (entropy.next_u64() % 4) as i64;
                let id = history.invoke(RegisterOp::Write(v));
                match reg.write(req, v).await {
                    Ok(()) => history.ok(id, RegisterRet::WriteOk),
                    Err(()) => history.info(id),
                }
            }
            _ => {
                let old = (entropy.next_u64() % 4) as i64;
                let new = (entropy.next_u64() % 4) as i64;
                let id = history.invoke(RegisterOp::Cas(old, new));
                match reg.cas(req, old, new).await {
                    Ok(b) => history.ok(id, RegisterRet::Cas(b)),
                    Err(()) => history.info(id),
                }
            }
        }
    }
}

/// A uniform calling surface over the register, so the same client code drives it
/// both locally and across the network. `Err(())` means the outcome is unknown
/// (any `CallError`): recorded as a pending operation.
pub trait RegisterRef: Clone {
    fn read(&self) -> BoxFuture<'static, Result<i64, ()>>;
    fn write(&self, req: ReqId, v: i64) -> BoxFuture<'static, Result<(), ()>>;
    fn cas(&self, req: ReqId, old: i64, new: i64) -> BoxFuture<'static, Result<bool, ()>>;
}
