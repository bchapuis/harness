//! Conformance: fault-injection **coverage** across a seed sweep (docs/simulation-testing.md).
//!
//! The scenarios in `faults.rs` prove each fault behaves correctly
//! when it fires. These prove it *fires at all*: a sweep that configures faults
//! but, by seed luck, never triggers one gives false confidence, so the cluster
//! sweep tallies what it actually exercised and these tests assert every fault
//! type fired at least once across the declared range.
//!
//! These are sweeps: they run at `coverage_seeds` width, fail by naming a seed
//! rather than a sequence, and so live in a `*sweep.rs` binary
//! (docs/simulation-testing.md).

use std::sync::Arc;
use std::time::Duration;

use actor::Actor;
use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Key;
use actor::Manifest;
use actor::Message;
use actor_cluster::DowningPolicy;
use actor_cluster::RouteStrategy;
use actor_cluster::Router;
use actor_cluster::SwimConfig;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::RegistryFaultPolicy;
use actor_simulation::Rehost;
use actor_simulation::SimNode;
use actor_simulation::coverage_seeds;
use actor_simulation::run_cluster_sweep_coverage;
use serde::Deserialize;
use serde::Serialize;

// --- §12: fault-injection coverage across a seed sweep ---------------------
//
// If a future change to the fault sampling or the network silently stopped
// injecting (say) duplication, these tests go red even though no invariant was
// violated, surfacing a coverage regression the invariant checks alone could
// never see.

struct CovGreeter;

impl Actor for CovGreeter {
    type System = SimNode;

    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<CovGreet>();
    }
}

#[derive(Serialize, Deserialize)]
struct CovGreet;

impl Message for CovGreet {
    type Reply = String;
    const MANIFEST: Manifest = Manifest::new("cov.Greet");
}

impl Handler<CovGreet> for CovGreeter {
    async fn handle(&mut self, _msg: CovGreet, _ctx: &Ctx<Self>) -> String {
        "hi".into()
    }
}

const GREETERS: Key<CovGreeter> = Key::new("cov.greeters");

fn host_greeter(node: &SimNode) {
    let greeter = node.spawn(CovGreeter);
    node.receptionist().register(GREETERS, &greeter);
}

struct Chatter {
    nodes: usize,
    rounds: u64,
}

/// The sweep suites' detector cadence: a nemesis partitions and heals inside one
/// run, so suspicion matures faster here than the tree's default
/// ([`actor_simulation::swim_config`]) sets it.
fn sweep_swim() -> SwimConfig {
    SwimConfig {
        probe_interval: Duration::from_millis(100),
        rtt: Duration::from_millis(50),
        suspect_timeout: Duration::from_millis(200),
        indirect_count: 2,
    }
}

impl ClusterWorkload for Chatter {
    fn name(&self) -> &'static str {
        "cov-chatter"
    }

    fn node_count(&self) -> usize {
        self.nodes
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::Gossip {
            swim: sweep_swim(),
            downing: DowningPolicy::Timeout(Duration::from_millis(300)),
        }
    }

    fn rehost(&self) -> Option<Rehost> {
        Some(Arc::new(host_greeter))
    }

    fn setup(&self, ctx: &ClusterCtx) {
        ctx.nodes().iter().for_each(host_greeter);
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let caller = ctx.nodes()[0].clone();
        let rounds = self.rounds;
        Box::pin(async move {
            let clock = caller.clock().clone();
            for _ in 0..rounds {
                clock.sleep(Duration::from_millis(150)).await;
                for service in caller.receptionist().lookup(GREETERS).iter() {
                    let _ = service
                        .ask_timeout(CovGreet, Duration::from_millis(500))
                        .await;
                }
            }
        })
    }
}

#[test]
fn the_cluster_sweep_actually_exercises_every_fault_type() {
    let workload = Chatter {
        nodes: 3,
        rounds: 10,
    };
    // Sweep a range wide enough that the seed-sampled fault policy and the
    // nemesis between them trigger every kind of fault. The sweep also checks
    // invariants on each run, so this is coverage *and* correctness.
    let stats = match run_cluster_sweep_coverage(&workload, coverage_seeds(0..64)) {
        Ok(stats) => stats,
        Err(failure) => panic!("{failure}"),
    };

    assert!(
        stats.dropped > 0,
        "no frame was ever dropped across the sweep: {stats:?}",
    );
    assert!(
        stats.duplicated > 0,
        "no frame was ever duplicated across the sweep: {stats:?}",
    );
    assert!(
        stats.delayed > 0,
        "no frame was ever delayed/reordered across the sweep: {stats:?}",
    );
    assert!(
        stats.blocked > 0,
        "no frame was ever blocked by a partition/crash across the sweep: {stats:?}",
    );
    assert!(
        stats.blocked_calls > 0,
        "no call or reply ever met a partition across the sweep: {stats:?}",
    );
    assert!(
        stats.one_way_cuts > 0,
        "no partition was ever one-way across the sweep: {stats:?}",
    );
    assert!(
        stats.pauses > 0,
        "no node was ever frozen across the sweep: {stats:?}",
    );
    assert!(
        stats.restarts > 0,
        "no node was ever restarted across the sweep: {stats:?}",
    );
}

/// The same chatter under the **registry-based** control plane (actor-cluster §5.4.2):
/// proves the registry-specific faults (outage windows opened by the nemesis,
/// stale snapshots served by the seeded policy) actually fired across the
/// sweep, on top of the transport faults (docs/simulation-testing.md).
struct RegistryChatter {
    nodes: usize,
    rounds: u64,
}

impl ClusterWorkload for RegistryChatter {
    fn name(&self) -> &'static str {
        "cov-registry-chatter"
    }

    fn node_count(&self) -> usize {
        self.nodes
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::Registry {
            swim: sweep_swim(),
            sync_interval: Duration::from_millis(100),
            faults: RegistryFaultPolicy {
                max_latency: Duration::from_millis(40),
                stale_num: 1,
                stale_den: 3,
                max_staleness: 4,
            },
        }
    }

    fn setup(&self, ctx: &ClusterCtx) {
        for node in ctx.nodes() {
            let greeter = node.spawn(CovGreeter);
            node.receptionist().register(GREETERS, &greeter);
        }
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let caller = ctx.nodes()[0].clone();
        let registry = ctx.registry().expect("registry mode").clone();
        let victim = ctx.nodes()[1].node();
        let rounds = self.rounds;
        Box::pin(async move {
            let clock = caller.clock().clone();
            for round in 0..rounds {
                clock.sleep(Duration::from_millis(150)).await;
                // Churn the registry so stale reads have revisions to lag behind.
                if round % 2 == 0 {
                    registry.drain(victim);
                } else {
                    registry.resume(victim);
                }
                for service in caller.receptionist().lookup(GREETERS).iter() {
                    let _ = service
                        .ask_timeout(CovGreet, Duration::from_millis(500))
                        .await;
                }
            }
        })
    }
}

#[test]
fn the_registry_sweep_actually_exercises_registry_faults() {
    let workload = RegistryChatter {
        nodes: 3,
        rounds: 10,
    };
    let stats = match run_cluster_sweep_coverage(&workload, coverage_seeds(0..64)) {
        Ok(stats) => stats,
        Err(failure) => panic!("{failure}"),
    };

    assert!(
        stats.registry_outages > 0,
        "the nemesis never opened a registry outage across the sweep: {stats:?}",
    );
    assert!(
        stats.registry_stale > 0,
        "no stale registry snapshot was ever served across the sweep: {stats:?}",
    );
}

// --- Cluster utilities under the full fault space (cluster-utilities §4–§5) ------

/// The singleton's handoff message; delivered locally by the manager, so it
/// needs no `register` entry.
#[derive(Clone, Serialize, Deserialize)]
struct Halt;

impl Message for Halt {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("cov.Halt");
}

impl Handler<Halt> for CovGreeter {
    async fn handle(&mut self, _msg: Halt, ctx: &Ctx<Self>) {
        ctx.stop();
    }
}

const COV_SINGLETON: &str = "cov-singleton";

/// All traffic flows through the cluster utilities: group routers (round-robin,
/// seeded random, rendezvous-hashed, and `tell`) and a singleton proxy, while
/// the nemesis partitions and crashes nodes. The coverage sweep then proves the
/// utilities really ran under loss, duplication, reordering, and partition, not
/// just under the controlled faults of their conformance tests; the standing
/// invariants (including the singleton's per-node discipline, U2) hold on every
/// seed.
struct UtilityChatter {
    nodes: usize,
    rounds: u64,
}

impl ClusterWorkload for UtilityChatter {
    fn name(&self) -> &'static str {
        "cov-utility-chatter"
    }

    fn node_count(&self) -> usize {
        self.nodes
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::Gossip {
            swim: sweep_swim(),
            downing: DowningPolicy::Timeout(Duration::from_millis(300)),
        }
    }

    fn setup(&self, ctx: &ClusterCtx) {
        for node in ctx.nodes() {
            let greeter = node.spawn(CovGreeter);
            node.receptionist().register(GREETERS, &greeter);
            node.singleton(COV_SINGLETON, || CovGreeter, Halt);
        }
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let rounds = self.rounds;
        Box::pin(async move {
            let clock = nodes[0].clock().clone();
            for round in 0..rounds {
                clock.sleep(Duration::from_millis(150)).await;
                for node in &nodes {
                    let rr = Router::new(node, GREETERS, RouteStrategy::RoundRobin);
                    if let Some(routee) = rr.route() {
                        let _ = routee
                            .ask_timeout(CovGreet, Duration::from_millis(500))
                            .await;
                    }
                    let key = format!("k-{round}");
                    if let Some(routee) = rr.route_by(key.as_bytes()) {
                        let _ = routee
                            .ask_timeout(CovGreet, Duration::from_millis(500))
                            .await;
                    }
                    // Fire-and-forget through the router, and a call through the
                    // singleton proxy; any outcome is acceptable under faults.
                    let random = Router::new(node, GREETERS, RouteStrategy::Random);
                    let _ = random.tell(CovGreet).await;
                    let proxy = node.singleton_proxy::<CovGreeter>(COV_SINGLETON);
                    if let Some(instance) = proxy.resolve() {
                        let _ = instance
                            .ask_timeout(CovGreet, Duration::from_millis(500))
                            .await;
                    }
                }
            }
        })
    }
}

#[test]
fn the_utilities_sweep_actually_exercises_every_fault_type() {
    let workload = UtilityChatter {
        nodes: 3,
        rounds: 10,
    };
    let stats = match run_cluster_sweep_coverage(&workload, coverage_seeds(0..64)) {
        Ok(stats) => stats,
        Err(failure) => panic!("{failure}"),
    };

    assert!(
        stats.dropped > 0,
        "no frame was ever dropped across the utilities sweep: {stats:?}",
    );
    assert!(
        stats.duplicated > 0,
        "no frame was ever duplicated across the utilities sweep: {stats:?}",
    );
    assert!(
        stats.delayed > 0,
        "no frame was ever delayed/reordered across the utilities sweep: {stats:?}",
    );
    assert!(
        stats.blocked > 0,
        "no frame was ever blocked by a partition/crash across the utilities sweep: {stats:?}",
    );
}
