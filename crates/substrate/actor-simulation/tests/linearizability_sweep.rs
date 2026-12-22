//! Conformance: linearizability of a register, local and **remote**, across
//! seeds (docs/simulation-testing.md).
//!
//! `linearizability.rs` proves the checker has teeth. The single-node sweep
//! here records the traffic of several clients at once and guards the
//! mailbox's serial order. The cluster sweep is the distributed claim: the same register, reached across the network, stays
//! linearizable while a seeded nemesis injects partitions, crashes, loss,
//! duplication, and delay, with unknown-outcome (`info`) operations carrying
//! the weight, since an `ask` that returns `Unreachable` may or may not have
//! taken effect.
//!
//! These are sweeps: they run at `sweep_seeds` width and fails by naming a seed
//! rather than a sequence (docs/simulation-testing.md).

mod support;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor::Key;
use actor_cluster::DowningPolicy;
use actor_cluster::SwimConfig;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::History;
use actor_simulation::Register;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use actor_simulation::Workload;
use actor_simulation::check_linearizable;
use actor_simulation::coverage_seeds;
use actor_simulation::replay_cluster_sweep;
use actor_simulation::run_cluster_sweep;
use actor_simulation::run_cluster_sweep_coverage;
use actor_simulation::run_sweep;
use actor_simulation::sweep_seeds;

use support::Cas;
use support::Read;
use support::RegisterActorIn;
use support::RegisterRef;
use support::ReqId;
use support::Write;
use support::client;

// --- Single-node workload -----------------------------------------------------

#[derive(Clone)]
struct LocalReg(actor::ActorRef<RegisterActorIn<SimSystem>>);

impl RegisterRef for LocalReg {
    fn read(&self) -> BoxFuture<'static, Result<i64, ()>> {
        let r = self.0.clone();
        Box::pin(async move { r.ask(Read).await.map_err(|_| ()) })
    }
    fn write(&self, req: ReqId, v: i64) -> BoxFuture<'static, Result<(), ()>> {
        let r = self.0.clone();
        Box::pin(async move { r.ask(Write(req, v)).await.map_err(|_| ()) })
    }
    fn cas(&self, req: ReqId, old: i64, new: i64) -> BoxFuture<'static, Result<bool, ()>> {
        let r = self.0.clone();
        Box::pin(async move { r.ask(Cas(req, old, new)).await.map_err(|_| ()) })
    }
}

struct RegisterWorkload {
    clients: usize,
    ops: u64,
}

impl Workload for RegisterWorkload {
    fn name(&self) -> &'static str {
        "linearizable-register"
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let clients = self.clients;
        let ops = self.ops;
        Box::pin(async move {
            let reg = LocalReg(system.spawn(RegisterActorIn::<SimSystem>::new()));
            let history: History<Register> = History::new();
            let mut tasks = Vec::new();
            for c in 0..clients {
                tasks.push(client(
                    reg.clone(),
                    history.clone(),
                    system.entropy().clone(),
                    ops,
                    c as u64,
                ));
            }
            // join_all interleaves the clients at every await point, so their
            // invoke/complete windows genuinely overlap.
            futures::future::join_all(tasks).await;

            if let Err(verdict) = check_linearizable(&history) {
                panic!("register history was not linearizable: {verdict}");
            }
        })
    }
}

#[test]
fn register_is_linearizable_across_seeds() {
    let workload = RegisterWorkload {
        clients: 4,
        ops: 10,
    };
    if let Err(failure) = run_sweep(&workload, sweep_seeds(0..128)) {
        panic!("{failure}");
    }
}

// --- Cluster workload: a remote register under faults -------------------------

const REG: Key<RegisterActorIn<SimNode>> = Key::new("lin.register");

struct RemoteRegisterWorkload {
    nodes: usize,
    clients: usize,
    ops: u64,
    /// Calls answered across every seed, so a sweep can show it decided
    /// histories with something in them.
    answered: Arc<AtomicUsize>,
}

fn remote_register() -> RemoteRegisterWorkload {
    RemoteRegisterWorkload {
        nodes: 3,
        clients: 3,
        ops: 6,
        answered: Arc::default(),
    }
}

#[derive(Clone)]
struct RemoteReg(actor::ActorRef<RegisterActorIn<SimNode>>);

impl RegisterRef for RemoteReg {
    fn read(&self) -> BoxFuture<'static, Result<i64, ()>> {
        let r = self.0.clone();
        Box::pin(async move {
            r.ask_timeout(Read, Duration::from_millis(500))
                .await
                .map_err(|_| ())
        })
    }
    fn write(&self, req: ReqId, v: i64) -> BoxFuture<'static, Result<(), ()>> {
        let r = self.0.clone();
        Box::pin(async move {
            r.ask_timeout(Write(req, v), Duration::from_millis(500))
                .await
                .map_err(|_| ())
        })
    }
    fn cas(&self, req: ReqId, old: i64, new: i64) -> BoxFuture<'static, Result<bool, ()>> {
        let r = self.0.clone();
        Box::pin(async move {
            r.ask_timeout(Cas(req, old, new), Duration::from_millis(500))
                .await
                .map_err(|_| ())
        })
    }
}

impl ClusterWorkload for RemoteRegisterWorkload {
    fn name(&self) -> &'static str {
        "linearizable-remote-register"
    }

    fn node_count(&self) -> usize {
        self.nodes
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::Gossip {
            swim: SwimConfig {
                probe_interval: Duration::from_millis(100),
                rtt: Duration::from_millis(50),
                suspect_timeout: Duration::from_millis(200),
                indirect_count: 2,
            },
            downing: DowningPolicy::Timeout(Duration::from_millis(300)),
        }
    }

    fn setup(&self, ctx: &ClusterCtx) {
        // A single register lives on node 0: the one linearizable object.
        let host = &ctx.nodes()[0];
        let reg = host.spawn(RegisterActorIn::<SimNode>::new());
        host.receptionist().register(REG, &reg);
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        // Clients run on the *other* nodes, so their calls cross the faulted
        // network: a drop/partition/crash surfaces as Unreachable/Timeout and is
        // recorded as a pending (info) op; exactly the unknown-outcome case the
        // checker must handle.
        let callers: Vec<SimNode> = ctx.nodes()[1..].to_vec();
        let clients = self.clients;
        let ops = self.ops;
        let answered = Arc::clone(&self.answered);
        Box::pin(async move {
            let history: History<Register> = History::new();
            let mut tasks = Vec::new();
            for c in 0..clients {
                let node = callers[c % callers.len()].clone();
                let history = history.clone();
                tasks.push(async move {
                    // Discover the register from this client's own node, once the
                    // registration has reached it. A node that downed the host
                    // never lists it, so the wait is bounded.
                    for _ in 0..20 {
                        node.clock().sleep(Duration::from_millis(100)).await;
                        if let Some(reg) = node.receptionist().lookup(REG).first() {
                            let reg = RemoteReg(reg.clone());
                            let entropy = node.entropy().clone();
                            return client(reg, history, entropy, ops, c as u64).await;
                        }
                    }
                });
            }
            futures::future::join_all(tasks).await;
            answered.fetch_add(history.answered(), Ordering::SeqCst);

            // Whatever the faults did, the observed history must be linearizable:
            // unknown-outcome calls are pending ops the checker may place or drop.
            if let Err(verdict) = check_linearizable(&history) {
                panic!("remote register history was not linearizable: {verdict}");
            }
        })
    }
}

#[test]
fn remote_register_is_linearizable_under_faults() {
    let workload = remote_register();
    if let Err(failure) = run_cluster_sweep(&workload, sweep_seeds(0..24)) {
        panic!("{failure}");
    }
}

#[test]
fn the_register_sweep_actually_fires_each_fault_type() {
    // #8: the register's idempotency key matters only if frames are really
    // duplicated, and a duplicated `Cas` whose first reply is lost takes two
    // faults at once. A sweep that stopped duplicating frames would pass every
    // seed and prove nothing about the key, so each fault type must fire.
    let workload = remote_register();
    let stats = match run_cluster_sweep_coverage(&workload, coverage_seeds(0..32)) {
        Ok(stats) => stats,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        stats.duplicated > 0,
        "the sweep never duplicated a frame: the idempotency key goes \
         unexercised: {stats:?}"
    );
    assert!(
        stats.dropped > 0,
        "the sweep never dropped a frame (loss uncovered): {stats:?}"
    );
    assert!(
        stats.delayed > 0,
        "the sweep never delayed a frame (reordering uncovered): {stats:?}"
    );
    assert!(
        stats.blocked > 0,
        "the sweep never blocked a frame (partition/crash uncovered): {stats:?}"
    );
    assert!(
        stats.blocked_calls > 0,
        "no call of the sweep met a partition: {stats:?}"
    );
    // Half the operations the sweep could record, so the histories it decided
    // were not empty ones.
    let answered = workload.answered.load(Ordering::SeqCst);
    let possible = 32 * workload.clients * workload.ops as usize;
    assert!(
        answered * 2 > possible,
        "only {answered} of {possible} operations were answered"
    );
}

#[test]
fn the_remote_register_replays_identically() {
    if let Err(failure) = replay_cluster_sweep(&remote_register(), sweep_seeds(0..8)) {
        panic!("{failure}");
    }
}
