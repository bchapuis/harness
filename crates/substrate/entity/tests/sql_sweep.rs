//! The SQL facet under the cluster fault sweep and the single-node sweep (spec
//! entity-facets §5.3, entity §1.2): failover rematerializes the database from the
//! composite-snapshot manifest plus the committed WAL-frame records, and
//! checkpoints run while frames drop and duplicate. A single-node sweep races
//! blob collections with no application roots against snapshots and
//! rematerialization, so a chunk missing from the SQL root set fails a restore
//! (F3, entity-facets §4.4).
#![cfg(feature = "sql")]

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::CallError;
use actor::Clock;
use actor::Entropy;
use actor::Manifest;
use actor::Message;
use actor_cluster::DowningPolicy;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Invariant;
use actor_simulation::Rehost;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use actor_simulation::Workload;
use actor_simulation::coverage_seeds;
use actor_simulation::default_invariants;
use actor_simulation::replay_cluster_sweep;
use actor_simulation::replay_sweep;
use actor_simulation::run_cluster_sweep;
use actor_simulation::run_cluster_sweep_coverage;
use actor_simulation::run_sweep;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityError;
use entity::EntityExt;
use entity::EntityHandler;
use entity::NoEvent;
use entity::facet::Sql;
use entity::facet::SqlValue;
use entity::testing::ActivationSingletonPerNode;
use entity::testing::CommitMonotonic;
use entity::testing::DurableStores;
use tempfile::TempDir;

use serde::Deserialize;
use serde::Serialize;
use support::Exercised;

mod support;
use support::ledger::Add;
use support::ledger::AddRandom;
use support::ledger::Ledger;
use support::ledger::Total;

const NODES: usize = 3;
const RESIDENT: Duration = Duration::from_secs(60);
const IDLE_AFTER: Duration = Duration::from_millis(200);
const IDLE_FOR: Duration = Duration::from_millis(500);

/// An entity whose durable state is entirely its SQLite database.
#[derive(Default)]
struct SqlAccount;

impl Entity for SqlAccount {
    type System = SimNode;
    type State = ();
    type Event = NoEvent;
    type Facets = (Sql,);
    const ENTITY_TYPE: &'static str = "bank.SqlAccount";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Deposit>();
        r.accept::<ReadTotal>();
    }
}

fn ensure_schema(ctx: &EntityCtx<SqlAccount>) {
    ctx.sql()
        .execute(
            "CREATE TABLE IF NOT EXISTS deposits (cents INTEGER NOT NULL)",
            &[],
        )
        .expect("ddl");
}

fn total(ctx: &EntityCtx<SqlAccount>) -> i64 {
    let row = ctx
        .sql()
        .query_one("SELECT COALESCE(SUM(cents), 0) FROM deposits", &[])
        .expect("sum");
    let SqlValue::Integer(total) = row[0] else {
        panic!("sum is an integer");
    };
    total
}

/// Insert a row and reply with the running total: a WAL-frame record through
/// the quorum path (entity-facets §5.3, E19).
#[derive(Clone, Serialize, Deserialize)]
struct Deposit {
    cents: u64,
}
impl Message for Deposit {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.SqlDeposit");
}
impl EntityHandler<Deposit> for SqlAccount {
    async fn handle(
        &self,
        _state: &(),
        msg: Deposit,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, i64) {
        ensure_schema(ctx);
        ctx.sql()
            .execute(
                "INSERT INTO deposits (cents) VALUES (?1)",
                &[SqlValue::Integer(msg.cents as i64)],
            )
            .expect("insert");
        (vec![], total(ctx))
    }
}

/// The running total: a pure read, no frames (§7).
#[derive(Clone, Serialize, Deserialize)]
struct ReadTotal;
impl Message for ReadTotal {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.SqlReadTotal");
}
impl EntityHandler<ReadTotal> for SqlAccount {
    async fn handle(
        &self,
        _state: &(),
        _msg: ReadTotal,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, i64) {
        ensure_schema(ctx);
        (vec![], total(ctx))
    }
}

/// Deposit-and-read SQL traffic on a few accounts. One scratch directory
/// serves every run and node: restore discards stale files (a cache, never
/// truth, §1).
struct SqlAccountSweep {
    clients: usize,
    ops: u64,
    dir: TempDir,
    /// Idle past `idle_after` so the database is rematerialized mid-run.
    hibernating: bool,
    /// Let the nemesis kill and re-launch node processes.
    restarting: bool,
    /// Each node's records, which a restart reloads (`DurableStores`).
    stores: DurableStores,
    exercised: Exercised,
}

impl SqlAccountSweep {
    fn new(clients: usize, ops: u64) -> SqlAccountSweep {
        SqlAccountSweep {
            clients,
            ops,
            dir: tempfile::tempdir().expect("tempdir"),
            hibernating: false,
            restarting: false,
            stores: DurableStores::default(),
            exercised: Exercised::default(),
        }
    }

    /// A read must come from a database a later activation rebuilt: snapshot
    /// pages verified by content (E17), later frames replayed on top (F1).
    fn hibernating(clients: usize, ops: u64) -> SqlAccountSweep {
        SqlAccountSweep {
            hibernating: true,
            restarting: true,
            ..SqlAccountSweep::new(clients, ops)
        }
    }

    fn config(&self) -> EntityConfig {
        EntityConfig {
            shards: 2,
            replication_factor: 3,
            idle_after: if self.hibernating {
                IDLE_AFTER
            } else {
                RESIDENT
            },
            // Checkpoint before the first hibernation, so restore starts from one.
            snapshot_every: if self.hibernating { 2 } else { 4 },
            ..EntityConfig::default()
        }
    }
}

impl ClusterWorkload for SqlAccountSweep {
    fn name(&self) -> &'static str {
        if self.hibernating {
            "entity-sql-account-hibernating-sweep"
        } else {
            "entity-sql-account-sweep"
        }
    }

    fn node_count(&self) -> usize {
        NODES
    }

    /// The entity layer hosts its shard map on the leader-based control plane
    /// (entity-storage §6).
    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), NODES, DowningPolicy::Conservative)
    }

    fn rehost(&self) -> Option<Rehost> {
        if !self.restarting {
            return None;
        }
        let config = self.config();
        let dir = self.dir.path().to_path_buf();
        let stores = self.stores.factory();
        Some(Arc::new(move |node: &SimNode| {
            node.entity_node()
                .store(stores.clone())
                .facets_dir(&dir)
                .entities::<SqlAccount>(config.clone());
        }))
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let clients = self.clients;
        let ops = self.ops;
        let hibernating = self.hibernating;
        let restarting = self.restarting;
        let config = self.config();
        let facets = self.dir.path().to_path_buf();
        self.stores.clear();
        let stores = self.stores.factory();
        Box::pin(async move {
            let hosts: Vec<_> = nodes
                .iter()
                .map(|s| {
                    s.entity_node()
                        .store(stores.clone())
                        .facets_dir(&facets)
                        .entities::<SqlAccount>(config.clone())
                })
                .collect();
            let clock = nodes[0].clock().clone();
            let entropy = nodes[0].entropy().clone();
            clock.sleep(Duration::from_secs(3)).await;

            let mut tasks = Vec::new();
            for c in 0..clients {
                // Under restarts every client uses node 1, the one the nemesis
                // never restarts; E13 still routes each call to the shard leader.
                let entities = if restarting {
                    hosts[0].clone()
                } else {
                    hosts[c % hosts.len()].clone()
                };
                let clock = clock.clone();
                let entropy = entropy.clone();
                tasks.push(async move {
                    for op in 0..ops {
                        let key = format!("account/{}", entropy.next_u64() % 4);
                        let acct = entities.entity(key);
                        if entropy.next_u64().is_multiple_of(2) {
                            let _ = acct
                                .ask_timeout(Deposit { cents: 1 }, Duration::from_secs(2))
                                .await;
                        } else {
                            let _ = acct.ask_timeout(ReadTotal, Duration::from_secs(2)).await;
                        }
                        if hibernating && op % 2 == 1 {
                            clock.sleep(IDLE_FOR).await;
                        }
                    }
                });
            }
            futures::future::join_all(tasks).await;
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants = default_invariants();
        invariants.push(Box::new(CommitMonotonic::new(
            "sql-entity-commit-monotonic",
            "entity",
        )));
        invariants.push(Box::new(ActivationSingletonPerNode::new(
            "sql-entity-activation-singleton-per-node",
            "entity",
        )));
        invariants.push(Box::new(self.exercised.clone()));
        invariants
    }
}

/// Invariant sweep: the actor checkers plus E3/E5 and E6 hold on every seed.
#[test]
fn sql_entity_invariants_hold_under_the_cluster_sweep() {
    run_cluster_sweep(&SqlAccountSweep::new(3, 6), sweep_seeds(0..16))
        .unwrap_or_else(|f| panic!("{f}"));
}

/// The clustered restore path, possibly in a process that did not exist when
/// the write committed.
#[test]
fn sql_entity_invariants_hold_across_hibernation_and_restarts() {
    let workload = SqlAccountSweep::hibernating(3, 6);
    run_cluster_sweep(&workload, sweep_seeds(0..16)).unwrap_or_else(|f| panic!("{f}"));
    workload.exercised.assert_hibernated();
}

#[test]
fn sql_hibernating_cluster_sweep_is_reproducible() {
    replay_cluster_sweep(&SqlAccountSweep::hibernating(2, 5), sweep_seeds(0..8))
        .unwrap_or_else(|f| panic!("{f}"));
}

/// Coverage sweep over eight seeds, since each seed materializes SQLite files
/// on three nodes.
#[test]
fn sql_cluster_sweep_actually_fires_each_fault_type() {
    let stats = run_cluster_sweep_coverage(&SqlAccountSweep::new(3, 6), coverage_seeds(0..8))
        .unwrap_or_else(|f| panic!("{f}"));
    assert!(
        stats.dropped > 0 && stats.duplicated > 0 && stats.delayed > 0 && stats.blocked > 0,
        "the sweep did not fire every fault type: {stats:?}",
    );
}

/// Reproducibility sweep: byte-identical replay with real SQLite files on every
/// node.
#[test]
fn sql_cluster_sweep_is_reproducible() {
    replay_cluster_sweep(&SqlAccountSweep::new(2, 5), sweep_seeds(0..8))
        .unwrap_or_else(|f| panic!("{f}"));
}

/// SQL writes and reads on one node, sleeping past `idle_after` so entities
/// hibernate, checkpoint into blobs, and rematerialize mid-run.
///
/// `random` gates `AddRandom` (SQLite's OS-seeded `random()`), and is off for
/// replay: physical replication makes it durable, but a replayed run admits no
/// unseeded randomness.
struct SqlSweep {
    clients: usize,
    ops: u64,
    random: bool,
    dir: TempDir,
}

impl Workload for SqlSweep {
    fn name(&self) -> &'static str {
        "entity-sql-sweep"
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let clients = self.clients;
        let ops = self.ops;
        let random = self.random;
        let dir = self.dir.path().to_path_buf();
        Box::pin(async move {
            let node = system.entity_node().facets_dir(dir);
            let ledgers = node.entities::<Ledger>(EntityConfig {
                idle_after: Duration::from_millis(50),
                snapshot_every: 3,
                ..EntityConfig::default()
            });
            let clock = system.clock().clone();
            let entropy = system.entropy().clone();
            let mut tasks = Vec::new();
            for _ in 0..clients {
                let ledgers = ledgers.clone();
                let clock = clock.clone();
                let entropy = entropy.clone();
                tasks.push(async move {
                    for _ in 0..ops {
                        let key = format!("ledger/{}", entropy.next_u64() % 3);
                        let entity = ledgers.entity(key);
                        match entropy.next_u64() % 3 {
                            0 => {
                                let _ = entity
                                    .ask(Add {
                                        name: "sweep".into(),
                                        cents: 1,
                                    })
                                    .await;
                            }
                            1 if random => {
                                let _ = entity.ask(AddRandom).await;
                            }
                            _ => {
                                let _ = entity.ask(Total).await;
                            }
                        }
                        if entropy.next_u64().is_multiple_of(4) {
                            clock.sleep(Duration::from_millis(120)).await;
                        }
                    }
                });
            }
            futures::future::join_all(tasks).await;
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants = default_invariants();
        invariants.push(Box::new(CommitMonotonic::new(
            "sql-entity-commit-monotonic",
            "entity",
        )));
        invariants
    }
}

/// Invariant sweep: the actor checkers plus E3/E5 hold, with mailbox capacity
/// sampled per seed.
#[test]
fn sql_sweep_invariants_hold_across_seeds() {
    let workload = SqlSweep {
        clients: 3,
        ops: 8,
        random: true,
        dir: tempfile::tempdir().expect("tempdir"),
    };
    run_sweep(&workload, sweep_seeds(0..16)).unwrap_or_else(|f| panic!("{f}"));
}

/// Reproducibility sweep: byte-identical replay while SQLite files materialize,
/// checkpoint, and rematerialize.
#[test]
fn sql_sweep_is_reproducible() {
    let workload = SqlSweep {
        clients: 2,
        ops: 6,
        random: false,
        dir: tempfile::tempdir().expect("tempdir"),
    };
    replay_sweep(&workload, sweep_seeds(0..8)).unwrap_or_else(|f| panic!("{f}"));
}

/// Collect with no application roots: what survives is the root sets the host
/// unions in (entity-facets §4.4), so a snapshot chunk the SQL facet does not
/// name is gone.
#[derive(Clone, Serialize, Deserialize)]
struct Collect;
impl Message for Collect {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.SqlCollect");
}
impl EntityHandler<Collect> for Ledger {
    async fn handle(
        &self,
        _state: &(),
        _msg: Collect,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, ()) {
        ctx.blobs().collect(&BTreeSet::new()).await;
        (vec![], ())
    }
}

/// F3 over the SQL root: adds, reads, and root-less collections on a few
/// ledgers, sleeping past `idle_after` so each hibernates, snapshots its
/// database into chunks, and rematerializes from them. One node and no
/// network, so no ask may fail but on a full mailbox, which never ran it, and
/// each ledger's total at the end is exactly its acknowledged adds.
struct SqlRootsSweep {
    clients: usize,
    ops: u64,
    dir: TempDir,
    /// Every failure a sound root set rules out.
    lost: Arc<Mutex<Vec<String>>>,
}

impl SqlRootsSweep {
    fn new(clients: usize, ops: u64) -> SqlRootsSweep {
        SqlRootsSweep {
            clients,
            ops,
            dir: tempfile::tempdir().expect("tempdir"),
            lost: Arc::default(),
        }
    }
}

/// Whether `outcome` is a failure a sound facet rules out.
fn lost<T>(outcome: &Result<T, EntityError>) -> Option<String> {
    match outcome {
        Ok(_) | Err(EntityError::Call(CallError::MailboxFull)) => None,
        Err(e) => Some(e.to_string()),
    }
}

impl Workload for SqlRootsSweep {
    fn name(&self) -> &'static str {
        "entity-sql-roots-sweep"
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let clients = self.clients;
        let ops = self.ops;
        let dir = self.dir.path().to_path_buf();
        let lost_log = Arc::clone(&self.lost);
        Box::pin(async move {
            let ledgers = system
                .entity_node()
                .facets_dir(dir)
                .entities::<Ledger>(EntityConfig {
                    idle_after: Duration::from_millis(50),
                    snapshot_every: 2,
                    ..EntityConfig::default()
                });
            let clock = system.clock().clone();
            let entropy = system.entropy().clone();
            let acked: Arc<Mutex<BTreeMap<String, i64>>> = Arc::default();
            let mut tasks = Vec::new();
            for _ in 0..clients {
                let ledgers = ledgers.clone();
                let clock = clock.clone();
                let entropy = entropy.clone();
                let acked = Arc::clone(&acked);
                let lost_log = Arc::clone(&lost_log);
                tasks.push(async move {
                    for _ in 0..ops {
                        let key = format!("ledger/{}", entropy.next_u64() % 2);
                        let entity = ledgers.entity(&key);
                        let failure = match entropy.next_u64() % 3 {
                            0 => {
                                let add = Add {
                                    name: "roots".into(),
                                    cents: 1,
                                };
                                let outcome = entity.ask(add).await;
                                if outcome.is_ok() {
                                    *acked.lock().expect("acked").entry(key).or_default() += 1;
                                }
                                lost(&outcome)
                            }
                            1 => lost(&entity.ask(Collect).await),
                            // `Total` wants the table, which the first add makes.
                            _ if acked.lock().expect("acked").contains_key(&key) => {
                                lost(&entity.ask(Total).await)
                            }
                            _ => None,
                        };
                        lost_log.lock().expect("lost").extend(failure);
                        if entropy.next_u64().is_multiple_of(2) {
                            clock.sleep(Duration::from_millis(120)).await;
                        }
                    }
                });
            }
            futures::future::join_all(tasks).await;
            let acked = acked.lock().expect("acked").clone();
            for (key, adds) in acked {
                match ledgers.entity(&key).ask(Total).await {
                    Ok(total) if total == adds => {}
                    other => lost_log
                        .lock()
                        .expect("lost")
                        .push(format!("{key}: {adds} adds acknowledged, total {other:?}")),
                }
            }
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants = default_invariants();
        invariants.push(Box::new(CommitMonotonic::new(
            "sql-roots-commit-monotonic",
            "entity",
        )));
        invariants
    }
}

/// F3 for the SQL facet: a collection with no application roots never takes a
/// chunk a later restore needs, on any seed.
#[test]
fn sql_roots_keep_every_chunk_a_restore_needs_across_seeds() {
    let workload = SqlRootsSweep::new(3, 10);
    run_sweep(&workload, sweep_seeds(0..16)).unwrap_or_else(|f| panic!("{f}"));
    let lost = workload.lost.lock().expect("lost");
    assert!(lost.is_empty(), "{lost:#?}");
}
