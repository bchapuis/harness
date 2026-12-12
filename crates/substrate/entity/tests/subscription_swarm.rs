//! Record subscriptions under the cluster fault swarm (entity §7.2, §1.2,
//! invariant **E16**): the sink's seq-reconciled sequence equals what `load`
//! returns, checked against the journal at the end of every seed.
//!
//! The workload induces the four fault cases E16 must survive: a leader move
//! mid-stream (partitions and restarts), a sink overflow (writers burst while
//! the collector is away on a journal read), hibernation under a live
//! subscription (writers idle past `idle_after`), and a timed-out append that
//! commits late (the append deadline is shorter than a faulted quorum round).

mod support;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor::Entropy;
use actor_cluster::DowningPolicy;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Invariant;
use actor_simulation::Rehost;
use actor_simulation::SimNode;
use actor_simulation::coverage_seeds;
use actor_simulation::default_invariants;
use actor_simulation::replay_cluster_swarm;
use actor_simulation::run_cluster_swarm;
use actor_simulation::run_cluster_swarm_coverage;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::EntityConfig;
use entity::EntityExt;
use entity::testing::CommitMonotonic;
use entity::testing::DurableStores;

use support::log::Append;
use support::log::LogEntity;
use support::log::ReadFrom;
use support::log::collect_until;

const IDLE_AFTER: Duration = Duration::from_millis(200);
const IDLE_FOR: Duration = Duration::from_millis(400);
const APPEND_DEADLINE: Duration = Duration::from_millis(600);
/// How long the collector keeps reconciling, long enough for a post-move
/// backfill.
const DRAIN: Duration = Duration::from_secs(6);

fn config() -> EntityConfig {
    EntityConfig {
        shards: 2,
        replication_factor: 3,
        idle_after: IDLE_AFTER,
        snapshot_every: 4,
        ..EntityConfig::default()
    }
}

/// Writers append to one log while a subscriber reconciles it. The subscriber
/// is judged against the journal, never against what the writers believe they
/// wrote. `compared` and `records` guard against a sweep where every seed
/// skipped the comparison or compared two empty sequences.
struct SubscriptionSwarm {
    writers: usize,
    ops: u64,
    compared: Arc<AtomicUsize>,
    records: Arc<AtomicUsize>,
    /// Each node's records, which a restart reloads (`DurableStores`).
    stores: DurableStores,
}

impl ClusterWorkload for SubscriptionSwarm {
    fn name(&self) -> &'static str {
        "entity-subscription-swarm"
    }

    fn node_count(&self) -> usize {
        3
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), 3, DowningPolicy::Conservative)
    }

    fn rehost(&self) -> Option<Rehost> {
        let stores = self.stores.factory();
        Some(Arc::new(move |node: &SimNode| {
            node.entity_node()
                .store(stores.clone())
                .entities::<LogEntity>(config());
        }))
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let writers = self.writers;
        let ops = self.ops;
        let compared = Arc::clone(&self.compared);
        let records = Arc::clone(&self.records);
        self.stores.clear();
        let stores = self.stores.factory();
        Box::pin(async move {
            let hosts: Vec<_> = nodes
                .iter()
                .map(|s| {
                    s.entity_node()
                        .store(stores.clone())
                        .entities::<LogEntity>(config())
                })
                .collect();
            let clock = nodes[0].clock().clone();
            let entropy = nodes[0].entropy().clone();
            clock.sleep(Duration::from_secs(3)).await;

            // Node 1 is the one the nemesis never restarts; E13 still routes
            // each call to the shard leader.
            let entities = hosts[0].clone();
            let entity = entities.entity("log/subscribed");

            // Stop on a deadline: how many records commit under faults is not
            // knowable up front.
            let deadline = clock.now() + DRAIN;
            let collector = {
                let node = nodes[0].clone();
                let entity = entity.clone();
                let clock = clock.clone();
                async move { collect_until(node, entity, move |_| clock.now() >= deadline).await }
            };

            let writes = {
                let entity = entity.clone();
                let clock = clock.clone();
                let entropy = entropy.clone();
                async move {
                    let mut tasks = Vec::new();
                    for w in 0..writers {
                        let entity = entity.clone();
                        let clock = clock.clone();
                        let entropy = entropy.clone();
                        tasks.push(async move {
                            for op in 0..ops {
                                let value = (w as i64 + 1) * 1000 + op as i64;
                                let _ = entity.ask_timeout(Append(value), APPEND_DEADLINE).await;
                                if op % 2 == 1 {
                                    clock.sleep(IDLE_FOR).await;
                                }
                                if entropy.next_u64().is_multiple_of(3) {
                                    clock.sleep(Duration::from_millis(50)).await;
                                }
                            }
                        });
                    }
                    futures::future::join_all(tasks).await;
                }
            };

            let (reconstructed, ()) = futures::future::join(collector, writes).await;

            let mut journal = None;
            for _ in 0..40 {
                match entity
                    .ask_timeout(ReadFrom { from: 0 }, Duration::from_secs(2))
                    .await
                {
                    Ok(recs) => {
                        journal = Some(recs);
                        break;
                    }
                    Err(_) => clock.sleep(Duration::from_millis(250)).await,
                }
            }
            // A shard that never became readable is a liveness observation, not
            // an E16 counterexample.
            let Some(journal) = journal else {
                return;
            };
            compared.fetch_add(1, Ordering::Relaxed);
            records.fetch_add(reconstructed.len(), Ordering::Relaxed);

            let committed: Vec<i64> = journal.iter().map(|(_, v)| *v).collect();
            let seqs: Vec<u64> = journal.iter().map(|(seq, _)| *seq).collect();
            let contiguous: Vec<u64> = (1..=journal.len() as u64).collect();
            assert_eq!(
                seqs, contiguous,
                "the journal itself is not a contiguous seq run: E3/E5, before \
                 E16 gets a say",
            );

            // The sink stopped on a deadline, so it may trail the head, but what
            // it reconstructed must be an exact prefix (§7.2, E16).
            assert!(
                reconstructed.len() <= committed.len(),
                "the sink reconstructed {} records but only {} ever committed: \
                 a duplicate or an invention (E16)",
                reconstructed.len(),
                committed.len(),
            );
            assert_eq!(
                reconstructed,
                committed[..reconstructed.len()],
                "the sink's reconciled sequence is not the committed prefix \
                 `load` returns (E16)",
            );
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants = default_invariants();
        invariants.push(Box::new(CommitMonotonic::new(
            "subscription-commit-monotonic",
            "entity",
        )));
        invariants
    }
}

impl SubscriptionSwarm {
    fn new(writers: usize, ops: u64) -> SubscriptionSwarm {
        SubscriptionSwarm {
            writers,
            ops,
            compared: Arc::new(AtomicUsize::new(0)),
            records: Arc::new(AtomicUsize::new(0)),
            stores: DurableStores::default(),
        }
    }
}

#[test]
fn a_subscription_reconstructs_the_committed_prefix_under_the_swarm() {
    let workload = SubscriptionSwarm::new(2, 6);
    run_cluster_swarm(&workload, sweep_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
    assert!(
        workload.compared.load(Ordering::Relaxed) > 0,
        "no seed ever got a readable journal to compare against: E16 was \
         asserted against nothing",
    );
    assert!(
        workload.records.load(Ordering::Relaxed) > 0,
        "the sink reconstructed no records on any seed: the comparison held \
         two empty sequences and proved nothing",
    );
}

#[test]
fn the_subscription_swarm_is_reproducible() {
    replay_cluster_swarm(&SubscriptionSwarm::new(2, 4), sweep_seeds(0..12))
        .unwrap_or_else(|f| panic!("{f}"));
}

/// Coverage sweep, duplication included: a re-delivered batch is the case seq
/// reconciliation exists for.
#[test]
fn the_subscription_swarm_actually_fires_each_fault_type() {
    let stats = run_cluster_swarm_coverage(&SubscriptionSwarm::new(2, 6), coverage_seeds(0..16))
        .unwrap_or_else(|f| panic!("{f}"));
    assert!(
        stats.dropped > 0 && stats.duplicated > 0 && stats.delayed > 0 && stats.blocked > 0,
        "the sweep did not fire every fault type: {stats:?}",
    );
}
