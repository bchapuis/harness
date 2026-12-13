//! Durable workflows under the cluster fault sweep (entity-facets §5.5): the step memo
//! is write-once.
//!
//! Not "the effect ran once": `LaunchGuard` is per activation, so a
//! re-activation re-launches an unresolved step. What must hold is that the
//! first committed result wins. The fixture's `fetch` returns a fresh ordinal
//! per launch, so two reads of one memo that both answer `Some` must agree.
//!
//! The interruption is driven, not waited for: the effect outlasts the idle
//! window, so entities hibernate with a step in flight and the next read
//! re-launches it. No alarm-backed sleep, and the pipeline is hosted through
//! `unwired_alarms`: the index driver never quiesces (see `alarm_sweep.rs`),
//! and write-once is decided by `fetch` alone.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor::Event;
use actor_cluster::DowningPolicy;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Invariant;
use actor_simulation::Rehost;
use actor_simulation::SimNode;
use actor_simulation::coverage_seeds;
use actor_simulation::default_invariants;
use actor_simulation::replay_cluster_sweep;
use actor_simulation::run_cluster_sweep_coverage;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityExt;
use entity::store::EntityStoreFactory;
use entity::testing::CommitMonotonic;
use entity::testing::DurableStores;
use entity::testing::unwired_alarms;

use support::exercised::Exercised;
use support::pipeline::Effects;
use support::pipeline::PipelineConfig;
use support::pipeline::ReadMemo;
use support::pipeline::STEP_FETCH;

type Pipeline = support::pipeline::Pipeline<SimNode>;

const ENTITIES: usize = 6;
/// Longer than [`IDLE_AFTER`], so an entity hibernates with the step in flight.
const EFFECT_LATENCY: Duration = Duration::from_millis(800);
const IDLE_AFTER: Duration = Duration::from_millis(150);
const CALL_DEADLINE: Duration = Duration::from_secs(3);
const ROUNDS: usize = 16;
/// Past [`IDLE_AFTER`] and short of [`EFFECT_LATENCY`]: the re-launch window.
const ROUND_GAP: Duration = Duration::from_millis(500);

/// One run's memo reads per entity, cleared at the start of each drive, and
/// sweep-wide counts of entities observed and of entities both re-launched and
/// observed (the chain the property needs).
#[derive(Clone, Default)]
struct Memos {
    run: Arc<Mutex<BTreeMap<String, Vec<u32>>>>,
    observed: Arc<AtomicUsize>,
    chained: Arc<AtomicUsize>,
}

impl Memos {
    fn record(&self, key: &str, value: u32) {
        self.run
            .lock()
            .expect("memo mutex poisoned")
            .entry(key.to_string())
            .or_default()
            .push(value);
        self.observed.fetch_add(1, Ordering::Relaxed);
    }
}

/// **The memo is write-once**, as a checker so a violation names its seed.
struct MemoWriteOnce {
    memos: Memos,
}

impl Invariant for MemoWriteOnce {
    fn name(&self) -> &'static str {
        "steps-memo-write-once"
    }

    fn observe(&mut self, _event: &Event) -> Result<(), String> {
        Ok(())
    }

    fn at_quiescence(&mut self) -> Result<(), String> {
        let run = self.memos.run.lock().expect("memo mutex poisoned");
        let changed: Vec<(&String, &Vec<u32>)> = run
            .iter()
            .filter(|(_, seen)| seen.iter().any(|v| *v != seen[0]))
            .collect();
        if !changed.is_empty() {
            return Err(format!(
                "a committed step memo changed after the fact (entity-facets §5.5): {changed:?}",
            ));
        }
        Ok(())
    }
}

struct StepsSweep {
    fx: Effects,
    memos: Memos,
    /// Each node's records, which a restart reloads (`DurableStores`).
    stores: DurableStores,
    exercised: Exercised,
}

/// Every commit checkpoints: an entity commits only a few records, so a wider
/// trigger would leave the snapshot restore untested.
fn config() -> EntityConfig {
    EntityConfig {
        shards: 2,
        idle_after: IDLE_AFTER,
        snapshot_every: 1,
        ..EntityConfig::default()
    }
}

fn host(node: &SimNode, fx: &Effects, stores: &EntityStoreFactory) -> Entities<Pipeline> {
    let shape = PipelineConfig {
        sleep: None,
        hibernate_mid_workflow: true,
        effect_latency: Some(EFFECT_LATENCY),
    };
    unwired_alarms(node.entity_node().store(Arc::clone(stores))).entities_named::<Pipeline>(
        support::pipeline::PIPELINE_TYPE,
        config(),
        support::pipeline::Pipeline::factory(fx.clone(), shape),
    )
}

impl ClusterWorkload for StepsSweep {
    fn name(&self) -> &'static str {
        "entity-steps-sweep"
    }

    fn node_count(&self) -> usize {
        3
    }

    fn rehost(&self) -> Option<Rehost> {
        let (fx, stores) = (self.fx.clone(), self.stores.factory());
        Some(Arc::new(move |node: &SimNode| {
            host(node, &fx, &stores);
        }))
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), 3, DowningPolicy::Conservative)
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let fx = self.fx.clone();
        let memos = self.memos.clone();
        self.stores.clear();
        let stores = self.stores.factory();
        Box::pin(async move {
            // Launch ordinals must depend on the seed alone, or a replay's
            // second pass would see different step values.
            memos.run.lock().expect("memo mutex poisoned").clear();
            fx.reset();

            let hosts: Vec<Entities<Pipeline>> =
                nodes.iter().map(|n| host(n, &fx, &stores)).collect();
            let clock = nodes[0].clock().clone();
            clock.sleep(Duration::from_secs(3)).await;

            // Every round in flight at once, each at a fixed offset: awaiting a
            // round would let refused reads stretch the schedule past the
            // drive's 30 s budget on exactly the faulty seeds. Each read starts,
            // re-launches, or observes a workflow; all go through node 1, the
            // one the nemesis never restarts.
            let rounds = (0..ROUNDS).map(|round| {
                let reads = (0..ENTITIES).map(|g| {
                    let key = format!("p/{g}");
                    let entity = hosts[0].entity(key.clone());
                    let memos = memos.clone();
                    async move {
                        if let Ok(Some(value)) = entity.ask_timeout(ReadMemo, CALL_DEADLINE).await {
                            memos.record(&key, value);
                        }
                    }
                });
                let clock = clock.clone();
                async move {
                    clock.sleep(ROUND_GAP * round as u32).await;
                    futures::future::join_all(reads).await;
                }
            });
            futures::future::join_all(rounds).await;

            let relaunched = fx.relaunched(STEP_FETCH);
            let run = memos.run.lock().expect("memo mutex poisoned");
            let chained = relaunched
                .iter()
                .filter(|key| run.contains_key(*key))
                .count();
            memos.chained.fetch_add(chained, Ordering::Relaxed);
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants: Vec<Box<dyn Invariant>> = default_invariants();
        invariants.push(Box::new(MemoWriteOnce {
            memos: self.memos.clone(),
        }));
        invariants.push(Box::new(CommitMonotonic::new(
            "steps-commit-monotonic",
            support::pipeline::PIPELINE_TYPE,
        )));
        invariants.push(Box::new(self.exercised.clone()));
        invariants
    }
}

fn workload() -> StepsSweep {
    StepsSweep {
        fx: Effects::default(),
        memos: Memos::default(),
        stores: DurableStores::default(),
        exercised: Exercised::default(),
    }
}

/// Write-once on every seed, over a sweep that read a memo something tried to
/// overwrite, hibernated, and fired every transport fault.
///
/// On `coverage_seeds` because none of the coverage holds per seed: on about
/// two seeds in five the nemesis leaves no routable leader for the whole run.
#[test]
fn the_steps_sweep_observes_a_memo_something_tried_to_overwrite() {
    let workload = workload();
    let stats = run_cluster_sweep_coverage(&workload, coverage_seeds(0..24))
        .unwrap_or_else(|f| panic!("{f}"));
    assert!(
        workload.memos.observed.load(Ordering::Relaxed) > 0,
        "no entity's memo could be read on any seed, so the sweep asserted \
         write-once against an empty set",
    );
    assert!(
        workload.memos.chained.load(Ordering::Relaxed) > 0,
        "no entity was both re-launched and observed, so nothing ever tried to \
         overwrite a memo and write-once was satisfied vacuously",
    );
    workload.exercised.assert_hibernated();
    assert!(
        stats.dropped > 0 && stats.duplicated > 0 && stats.delayed > 0 && stats.blocked > 0,
        "the sweep did not fire every fault type: {stats:?}",
    );
}

/// Byte-identical replay (actor §10 #1), which also keeps the launch ordinals
/// a function of the seed.
#[test]
fn the_steps_sweep_is_reproducible() {
    replay_cluster_sweep(&workload(), sweep_seeds(0..8)).unwrap_or_else(|f| panic!("{f}"));
}
