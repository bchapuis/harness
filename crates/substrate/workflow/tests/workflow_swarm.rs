//! Workflow entities under the cluster fault swarm (workflow spec §10), with
//! `workflow-cycle` and entity's commit monotonicity on the stream.
//!
//! Effects are a function of their key: seeded latency, a failure on every
//! fourth, and policies alternating `Reexecute` and `Interrupt`. Resume is
//! caller-driven, so the workload polls every entity on a fixed cadence; each
//! poll re-activates a cold entity. Whether a leader dies mid-effect is the
//! nemesis's choice, so the reach claims sit on the coverage sweep.

mod support;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor_cluster::DowningPolicy;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Invariant;
use actor_simulation::Rehost;
use actor_simulation::SimNode;
use actor_simulation::coverage_seeds;
use actor_simulation::replay_cluster_swarm;
use actor_simulation::run_cluster_swarm;
use actor_simulation::run_cluster_swarm_coverage;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::EntityConfig;
use entity::EntityExt;
use entity::testing::CommitMonotonic;
use entity::testing::DurableStores;
use support::*;
use workflow::testing::workflow_invariants_under_failover;

const ENTITIES: usize = 4;
const TASKS: TaskId = 6;
const CALL_DEADLINE: Duration = Duration::from_secs(3);
const ROUNDS: usize = 14;
/// Past the idle window, so a quiescent entity hibernates between polls, and
/// inside the slower effects, so a crash mid-effect is re-driven.
const ROUND_GAP: Duration = Duration::from_millis(500);

fn outcome(key: TaskId) -> Outcome {
    let delay = Duration::from_millis(150 * u64::from(key + 1));
    if key % 4 == 3 {
        Outcome::Fail { delay }
    } else {
        Outcome::Answer { delay }
    }
}

fn config() -> EntityConfig {
    EntityConfig {
        shards: 2,
        idle_after: Duration::from_millis(150),
        snapshot_every: 4,
        ..EntityConfig::default()
    }
}

#[derive(Default)]
struct DriveSwarm {
    script: Seam,
    /// Each node's records, which a restart reloads: a store that died with
    /// its process would let two restarts wipe a majority's copy of a commit.
    stores: DurableStores,
    /// Entities seen finished, and keys run on more than one activation,
    /// across the sweep.
    finished: Arc<AtomicUsize>,
    relaunched: Arc<AtomicUsize>,
}

impl ClusterWorkload for DriveSwarm {
    fn name(&self) -> &'static str {
        "workflow-swarm"
    }

    fn node_count(&self) -> usize {
        3
    }

    fn rehost(&self) -> Option<Rehost> {
        let (script, stores) = (self.script.clone(), self.stores.factory());
        Some(Arc::new(move |node: &SimNode| {
            cluster::host(&node.entity_node().store(stores.clone()), &script, config());
        }))
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), 3, DowningPolicy::Conservative)
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let script = self.script.clone();
        // Cleared before the nemesis can restart anything: `rehost` is taken
        // after `drive`, and every run starts on empty disks.
        self.stores.clear();
        let stores = self.stores.factory();
        let (finished, relaunched) = (self.finished.clone(), self.relaunched.clone());
        Box::pin(async move {
            with_script(&script, |s| {
                s.reset();
                (0..TASKS).for_each(|key| s.set(key, outcome(key)));
            });
            let hosts: Vec<_> = nodes
                .iter()
                .map(|n| cluster::host(&n.entity_node().store(stores.clone()), &script, config()))
                .collect();
            let clock = nodes[0].clock().clone();
            clock.sleep(Duration::from_secs(3)).await; // elections

            // Everything goes through the first node, which the nemesis spares.
            let requests = (0..ENTITIES).map(|g| {
                let entity = hosts[0].entity(format!("job/{g}"));
                let tasks = (0..TASKS)
                    .map(|k| {
                        if k % 2 == 0 {
                            task(k)
                        } else {
                            interrupting_task(k)
                        }
                    })
                    .collect();
                async move {
                    let _ = entity.ask_timeout(request(tasks), CALL_DEADLINE).await;
                }
            });
            futures::future::join_all(requests).await;

            // Rounds open at fixed offsets, so a refused call shifts nothing.
            let rounds = (0..ROUNDS).map(|round| {
                let last = round + 1 == ROUNDS;
                let (front, finished) = (hosts[0].clone(), Arc::clone(&finished));
                let polls = (0..ENTITIES).map(move |g| {
                    let entity = front.entity(format!("job/{g}"));
                    let finished = Arc::clone(&finished);
                    async move {
                        if let Ok((_, true, _)) = entity.ask_timeout(Status, CALL_DEADLINE).await
                            && last
                        {
                            finished.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
                let clock = clock.clone();
                async move {
                    clock.sleep(ROUND_GAP * (round as u32 + 1)).await;
                    futures::future::join_all(polls).await;
                }
            });
            futures::future::join_all(rounds).await;
            relaunched.fetch_add(read_script(&script, |s| s.relaunched()), Ordering::Relaxed);
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants = workflow_invariants_under_failover();
        let monotonic = CommitMonotonic::new("workflow-commit-monotonic", "entity");
        invariants.push(Box::new(monotonic));
        invariants
    }
}

#[test]
fn the_workflow_cycle_holds_under_the_cluster_swarm() {
    if let Err(failure) = run_cluster_swarm(&DriveSwarm::default(), sweep_seeds(0..24)) {
        panic!("{failure}");
    }
}

/// On a range that never narrows: some entity finished (W2), some effect was
/// relaunched by a successor (W6), and every fault fired.
#[test]
fn the_workflow_swarm_reaches_a_finish_a_relaunch_and_every_fault() {
    let workload = DriveSwarm::default();
    let stats = run_cluster_swarm_coverage(&workload, coverage_seeds(0..24))
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(workload.finished.load(Ordering::Relaxed) > 0);
    assert!(workload.relaunched.load(Ordering::Relaxed) > 0);
    assert!(
        stats.dropped > 0 && stats.duplicated > 0 && stats.delayed > 0 && stats.blocked > 0,
        "{stats:?}",
    );
}

#[test]
fn the_workflow_swarm_replays_identically() {
    if let Err(divergence) = replay_cluster_swarm(&DriveSwarm::default(), sweep_seeds(0..8)) {
        panic!("{divergence}");
    }
}
