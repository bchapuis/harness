//! The directory under the cluster fault swarm (entity §1.2): a leader-based
//! cluster swept over seeds while the nemesis partitions, freezes, crashes, and
//! restarts nodes.
//!
//! The sweep claims what the directory inherits from entity: an acknowledged
//! `Record` survives failover (E14), commits are monotonic (E3, E5), and an
//! entity is activated at most once per live node (E6).
//!
//! The wire can duplicate and delay a request (actor §7), and the directory's
//! commands carry no idempotency key, so a late duplicate of a `Forget` can undo
//! a later `Record`. The names are therefore split in two:
//!
//! - A keep name is only ever recorded. Recording twice leaves the same entry,
//!   so every keep name whose `Record` was acknowledged must be held at the end.
//! - A churn name is recorded and then forgotten. It exercises removal, and
//!   nothing is claimed about where it ends up.
//!
//! Corpus seed 9300730 replays this traffic, and guards its bug only while
//! the clients send the same messages and draw entropy in the same order.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor_cluster::DowningPolicy;
use actor_core::ActorSystem;
use actor_core::BoxFuture;
use actor_core::Clock;
use actor_core::Entropy;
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
use entity::EntityName;
use entity::testing::ActivationSingletonPerNode;
use entity::testing::CommitMonotonic;
use tenancy::Directory;
use tenancy::Forget;
use tenancy::Record;
use tenancy::Recorded;

/// Shorter than a client's idle, so an index hibernates and is rebuilt from its
/// journal mid-run.
const IDLE_AFTER: Duration = Duration::from_millis(200);
const IDLE_FOR: Duration = Duration::from_millis(500);
const CALL_DEADLINE: Duration = Duration::from_secs(2);
/// The whole end-of-run check, not each name: a probe is a quorum write that
/// can sit out its own deadline, and a budget per name could outrun the
/// driver's. Names left when it runs out go unchecked.
const VERIFY_BUDGET: Duration = Duration::from_secs(30);

fn config() -> EntityConfig {
    EntityConfig {
        shards: 2,
        replication_factor: 3,
        idle_after: IDLE_AFTER,
        snapshot_every: 3,
        ..EntityConfig::default()
    }
}

fn record(kind: &str, client: usize, slot: u64, label: &str) -> Record {
    Record {
        name: EntityName::new("app.Session", format!("{kind}-c{client}-{slot}")),
        label: label.into(),
    }
}

struct DirectorySwarm {
    clients: usize,
    ops: u64,
    /// Whether to hold the final index to what was acknowledged. The
    /// reproducibility and coverage sweeps are about the traffic, and skip the
    /// heal and settle the check costs.
    check_index: bool,
    /// Names checked across the sweep, so a green run is not one where every
    /// call failed.
    verified: Arc<AtomicUsize>,
}

impl DirectorySwarm {
    fn new(clients: usize, ops: u64, check_index: bool) -> DirectorySwarm {
        DirectorySwarm {
            clients,
            ops,
            check_index,
            verified: Arc::default(),
        }
    }
}

impl ClusterWorkload for DirectorySwarm {
    fn name(&self) -> &'static str {
        "tenancy-directory-swarm"
    }

    fn node_count(&self) -> usize {
        3
    }

    fn mode(&self) -> ClusterModeSpec {
        // Every node votes, so the shard map's group can form (storage §6).
        ClusterModeSpec::leader(swim_config(), 3, DowningPolicy::Conservative)
    }

    fn rehost(&self) -> Option<Rehost> {
        Some(Arc::new(|node: &SimNode| {
            node.entities::<Directory<SimNode>>(config());
        }))
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let (clients, ops, check_index) = (self.clients, self.ops, self.check_index);
        let verified = Arc::clone(&self.verified);
        let net = ctx.net().clone();
        Box::pin(async move {
            // The acknowledged keep names, per principal. Per run: a sweep
            // drives every seed through the same workload. A failed call is
            // not tracked, since its record can still commit (storage §5.1).
            let acked: Arc<Mutex<BTreeSet<(String, EntityName)>>> = Arc::default();
            let hosts: Vec<_> = nodes
                .iter()
                .map(|s| s.entities::<Directory<SimNode>>(config()))
                .collect();
            let clock = nodes[0].clock().clone();
            let entropy = nodes[0].entropy().clone();
            clock.sleep(Duration::from_secs(3)).await; // elections

            // Everything goes through the first node, which the nemesis spares.
            let entities = hosts[0].clone();

            let tasks = (0..clients).map(|c| {
                let entities = entities.clone();
                let clock = clock.clone();
                let entropy = entropy.clone();
                let acked = Arc::clone(&acked);
                async move {
                    for op in 0..ops {
                        // Few principals, so directories share shards. Names
                        // are private to a client, so no two clients race one.
                        let principal = format!("p{}", entropy.next_u64() % 3);
                        let dir = entities.entity(&principal);
                        let slot = entropy.next_u64() % 3;

                        if entropy.next_u64().is_multiple_of(3) {
                            let churn = record("churn", c, slot, "churn");
                            let name = churn.name.clone();
                            let _ = dir.ask_timeout(churn, CALL_DEADLINE).await;
                            let _ = dir.ask_timeout(Forget { name }, CALL_DEADLINE).await;
                        } else {
                            let keep = record("keep", c, slot, "keep");
                            let name = keep.name.clone();
                            // `Unchanged` committed nothing, so it is no
                            // acknowledgement of a write.
                            if matches!(
                                dir.ask_timeout(keep, CALL_DEADLINE).await,
                                Ok(Recorded::Created | Recorded::Updated)
                            ) {
                                acked.lock().unwrap().insert((principal, name));
                            }
                        }

                        if op % 2 == 1 {
                            clock.sleep(IDLE_FOR).await;
                        }
                    }
                }
            });
            futures::future::join_all(tasks).await;
            if !check_index {
                return;
            }

            // Heal the partitions and stop the seeded loss, then let the shard
            // map settle, so that an answer is the index's
            // (docs/simulation-testing.md).
            net.heal();
            net.quiesce();
            clock.sleep(Duration::from_secs(5)).await;

            // Probe each name with a write, not a listing. A listing commits
            // nothing, so a deposed leader can serve it from stale state
            // (entity §7). Recording under another label commits either way,
            // and replies `Created` only if the name was absent.
            let recorded = acked.lock().unwrap().clone();
            let verify_by = clock.now() + VERIFY_BUDGET;
            for (principal, name) in recorded {
                let dir = entities.entity(&principal);
                // A failed probe says nothing, so retry it within the budget.
                let mut answer = None;
                while clock.now() < verify_by {
                    let probe = Record {
                        name: name.clone(),
                        label: "probe".into(),
                    };
                    match dir.ask_timeout(probe, CALL_DEADLINE).await {
                        Ok(outcome) => {
                            answer = Some(outcome);
                            break;
                        }
                        Err(_) => clock.sleep(Duration::from_millis(250)).await,
                    }
                }
                let Some(answer) = answer else { continue };
                assert_ne!(
                    answer,
                    Recorded::Created,
                    "{principal} acknowledged Record({name}), which nothing forgets,                      and a committed probe found it absent (E14)",
                );
                verified.fetch_add(1, Ordering::Relaxed);
            }
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants = default_invariants();
        invariants.push(Box::new(CommitMonotonic::new(
            "directory-commit-monotonic",
            "directory",
        )));
        invariants.push(Box::new(ActivationSingletonPerNode::new(
            "directory-activation-singleton-per-node",
            "directory",
        )));
        invariants
    }
}

#[test]
fn the_directory_index_survives_the_cluster_swarm() {
    let workload = DirectorySwarm::new(3, 6, true);
    if let Err(failure) = run_cluster_swarm(&workload, sweep_seeds(0..24)) {
        panic!("{failure}");
    }
    assert!(
        workload.verified.load(Ordering::Relaxed) > 0,
        "no acknowledged name was ever checked against a readable index: the \
         sweep asserted nothing about ownership",
    );
}

#[test]
fn the_directory_swarm_is_reproducible() {
    let workload = DirectorySwarm::new(2, 5, false);
    if let Err(divergence) = replay_cluster_swarm(&workload, sweep_seeds(0..12)) {
        panic!("{divergence}");
    }
}

#[test]
fn the_directory_swarm_actually_fires_each_fault_type() {
    let workload = DirectorySwarm::new(3, 6, false);
    let stats = match run_cluster_swarm_coverage(&workload, coverage_seeds(0..16)) {
        Ok(stats) => stats,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        stats.dropped > 0,
        "the sweep never dropped a frame (loss uncovered): {stats:?}"
    );
    assert!(
        stats.duplicated > 0,
        "the sweep never duplicated a frame: {stats:?}"
    );
    assert!(
        stats.delayed > 0,
        "the sweep never delayed a frame (reordering uncovered): {stats:?}"
    );
    assert!(
        stats.blocked > 0,
        "the sweep never blocked a frame (partition/crash uncovered): {stats:?}"
    );
}
