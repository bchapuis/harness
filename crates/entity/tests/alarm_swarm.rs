//! Alarms under the cluster fault swarm (facets §5.5, invariant **E21**).
//!
//! Each entity is armed once and sent no other mutating command, so its folded
//! `fired` count can only end at 0 or 1. The run reads the folded count back,
//! because the journal head is no proxy: a re-activation can commit a record of
//! its own without firing.
//!
//! The alarm driver polls its shard's index every 500 ms for as long as its node
//! lives, so the run never reaches ask quiescence. `no-silent-loss` is dropped
//! for that reason, which is sound only while every ask below is awaited to an
//! outcome; `serial-execution` keeps its reentrancy half ([`NotReentrant`]).

mod support;

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor_cluster::DowningPolicy;
use actor_cluster::SwimConfig;
use actor_core::ActorSystem;
use actor_core::BoxFuture;
use actor_core::Clock;
use actor_core::Event;
use actor_core::NodeId;
use actor_core::Spawner;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Invariant;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::default_invariants;
use actor_simulation::replay_cluster_swarm;
use actor_simulation::run_cluster_swarm;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityExt;
use entity::cluster::AlarmIndex;
use entity::testing::CommitMonotonic;

use support::timer::Arm;
use support::timer::ReadFired;

type Timer = support::timer::Timer<SimNode>;

const ENTITIES: usize = 6;
/// Long enough for the arm to commit first under faults.
const ALARM_AFTER: Duration = Duration::from_secs(2);
const CALL_DEADLINE: Duration = Duration::from_secs(3);
const READ_ATTEMPTS: usize = 3;
const RETRY_WAIT: Duration = Duration::from_secs(1);
/// Sized against the drive's 30 s virtual-time budget, which is why arms and
/// reads each run concurrently.
const FIRE_WINDOW: Duration = Duration::from_secs(10);

/// The reentrancy half of `serial-execution`: no handler runs twice at once on
/// an actor. Its quiescence half fails because the driver re-activates entities
/// forever; the runner's liveness budget still catches a hung run.
struct NotReentrant(Box<dyn Invariant>);

impl Invariant for NotReentrant {
    fn name(&self) -> &'static str {
        "alarm-dispatch-not-reentrant"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        self.0.observe(event)
    }

    fn forget_node(&mut self, node: NodeId) {
        self.0.forget_node(node);
    }

    fn at_quiescence(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// One run's `(entity key, fired)` read-backs, cleared at the start of each
/// drive, and the sweep-wide count of entities observed.
#[derive(Clone, Default)]
struct Fired {
    run: Arc<Mutex<Vec<(String, u64)>>>,
    observed: Arc<AtomicUsize>,
}

/// **At-most-once firing** (E21) over the run's read-backs, as a checker so a
/// violation names its seed.
struct AtMostOneFire {
    fired: Fired,
}

impl Invariant for AtMostOneFire {
    fn name(&self) -> &'static str {
        "alarm-at-most-one-fire"
    }

    fn observe(&mut self, _event: &Event) -> Result<(), String> {
        Ok(())
    }

    fn at_quiescence(&mut self) -> Result<(), String> {
        let run = self.fired.run.lock().expect("fired mutex poisoned");
        let over: Vec<&(String, u64)> = run.iter().filter(|(_, n)| *n > 1).collect();
        if !over.is_empty() {
            return Err(format!(
                "timer(s) fired more than once from a single arm (E21): {over:?}",
            ));
        }
        Ok(())
    }
}

struct AlarmSwarm {
    fired: Fired,
}

/// The pending-alarm veto keeps an armed entity resident anyway (facets §5.5).
fn config() -> EntityConfig {
    EntityConfig {
        shards: 2,
        idle_after: Duration::from_secs(600),
        snapshot_every: 8,
        ..EntityConfig::default()
    }
}

/// An alarm index on every node, so a failover has a driver to take the shard,
/// and the timers wired to it.
fn host_timers(nodes: &[SimNode]) -> Vec<Entities<Timer>> {
    let indexes: Vec<Entities<AlarmIndex<SimNode>>> = nodes
        .iter()
        .map(|s| s.entities::<AlarmIndex<SimNode>>(config()))
        .collect();
    nodes
        .iter()
        .zip(indexes)
        .map(|(s, index)| {
            s.entity_node()
                .alarm_index(index)
                .entities::<Timer>(config())
        })
        .collect()
}

impl ClusterWorkload for AlarmSwarm {
    fn name(&self) -> &'static str {
        "entity-alarm-swarm"
    }

    fn node_count(&self) -> usize {
        3
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), 3, DowningPolicy::Conservative)
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let fired = self.fired.clone();
        Box::pin(async move {
            fired.run.lock().expect("fired mutex poisoned").clear();
            let timers = host_timers(&nodes);
            let clock = nodes[0].clock().clone();
            clock.sleep(Duration::from_secs(3)).await;

            // A refused arm is never retried: its first attempt may have
            // committed invisibly, and an entity armed twice may fire twice.
            let arms = (0..ENTITIES).map(|g| {
                let timer = timers[g % timers.len()].entity(format!("t/{g}"));
                async move {
                    let after_ms = ALARM_AFTER.as_millis() as u64;
                    let _ = timer.ask_timeout(Arm { after_ms }, CALL_DEADLINE).await;
                }
            });
            futures::future::join_all(arms).await;

            // The fires are callerless, so there is nothing to await but time.
            clock.sleep(ALARM_AFTER + FIRE_WINDOW).await;

            // A refused read is not an observation.
            let reads = (0..ENTITIES).map(|g| {
                let key = format!("t/{g}");
                let timers = timers.clone();
                let clock = clock.clone();
                let fired = fired.clone();
                async move {
                    for attempt in 0..READ_ATTEMPTS {
                        let timer = timers[g % timers.len()].entity(key.clone());
                        if let Ok(n) = timer.ask_timeout(ReadFired, CALL_DEADLINE).await {
                            fired
                                .run
                                .lock()
                                .expect("fired mutex poisoned")
                                .push((key.clone(), n));
                            fired.observed.fetch_add(1, Ordering::Relaxed);
                            return;
                        }
                        if attempt + 1 < READ_ATTEMPTS {
                            clock.sleep(RETRY_WAIT).await;
                        }
                    }
                }
            });
            futures::future::join_all(reads).await;
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants: Vec<Box<dyn Invariant>> = Vec::new();
        for inv in default_invariants() {
            match inv.name() {
                "no-silent-loss" => {}
                "serial-execution" => invariants.push(Box::new(NotReentrant(inv))),
                _ => invariants.push(inv),
            }
        }
        invariants.push(Box::new(AtMostOneFire {
            fired: self.fired.clone(),
        }));
        invariants.push(Box::new(CommitMonotonic::new(
            "alarm-commit-monotonic",
            "timer",
        )));
        invariants
    }
}

/// E21 on every seed, over a sweep that observed at least one entity.
#[test]
fn alarms_fire_at_most_once_under_the_cluster_swarm() {
    let workload = AlarmSwarm {
        fired: Fired::default(),
    };
    run_cluster_swarm(&workload, sweep_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
    let observed = workload.fired.observed.load(Ordering::Relaxed);
    assert!(
        observed > 0,
        "no entity's fire count could be read on any seed, so the sweep asserted \
         E21 against an empty set",
    );
}

/// The alarm path's self-driven timers all ride the Clock, Entropy and Spawner
/// seams, so a seed replays byte-identically.
#[test]
fn the_alarm_swarm_is_reproducible() {
    let workload = AlarmSwarm {
        fired: Fired::default(),
    };
    replay_cluster_swarm(&workload, sweep_seeds(0..12)).unwrap_or_else(|f| panic!("{f}"));
}

/// An armed alarm does fire on a clean cluster, so `fired <= 1` above is not
/// satisfied by a fixture that never fires.
#[test]
fn one_arm_fires_exactly_once_without_faults() {
    let sim = Simulation::new(0);
    let mut raft =
        actor_cluster::RaftConfig::new(vec![NodeId::new(1), NodeId::new(2), NodeId::new(3)]);
    raft.election_timeout = Duration::from_millis(500);
    raft.heartbeat_interval = Duration::from_millis(100);
    let swim = SwimConfig {
        probe_interval: Duration::from_millis(100),
        rtt: Duration::from_millis(50),
        suspect_timeout: Duration::from_millis(300),
        indirect_count: 2,
    };
    let net = SimNetwork::new(&sim).with_leader(swim, raft, DowningPolicy::Conservative);
    let systems = [1, 2, 3].map(|n| net.join(NodeId::new(n)));
    sim.run_for(Duration::from_secs(2));
    let timers = host_timers(&systems);
    sim.run_for(Duration::from_secs(3));

    let armed = Arc::new(Mutex::new(false));
    let out = Arc::clone(&armed);
    let g = timers[0].entity("t/0");
    sim.spawner().launch(Box::pin(async move {
        g.ask_timeout(Arm { after_ms: 500 }, Duration::from_secs(5))
            .await
            .expect("arm commits on a clean cluster");
        *out.lock().unwrap() = true;
    }));
    sim.run_for(Duration::from_secs(10));
    assert!(*armed.lock().unwrap(), "the arm did not complete");

    let fired: Arc<Mutex<Option<u64>>> = Arc::new(Mutex::new(None));
    let out = Arc::clone(&fired);
    let g = timers[0].entity("t/0");
    sim.spawner().launch(Box::pin(async move {
        *out.lock().unwrap() = g.ask_timeout(ReadFired, Duration::from_secs(5)).await.ok();
    }));
    sim.run_for(Duration::from_secs(10));
    let fired = fired
        .lock()
        .unwrap()
        .expect("read completes on a clean cluster");
    assert_eq!(fired, 1, "one arm fires exactly once with no faults (E21)");
}
