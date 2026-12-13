//! Entities under the cluster fault sweep and the single-node sweeps (entity
//! §1.2): invariants under faults, seed reproducibility, and proof that each
//! fault type fired.

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor::Entropy;
use actor::Manifest;
use actor::Message;
use actor_cluster::DowningPolicy;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Counter;
use actor_simulation::CounterOp;
use actor_simulation::CounterRet;
use actor_simulation::History;
use actor_simulation::Invariant;
use actor_simulation::Rehost;
use actor_simulation::SimEntropy;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use actor_simulation::Workload;
use actor_simulation::check_linearizable;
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
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityRef;
use entity::Seq;
use entity::testing::ActivationSingletonPerNode;
use entity::testing::CommitMonotonic;
use entity::testing::DurableStores;
use serde::Deserialize;
use serde::Serialize;

use support::Add;
use support::CounterEntity;
use support::CounterEvent;
use support::Exercised;
use support::ReadCount;

const NODES: usize = 3;
const RESIDENT: Duration = Duration::from_secs(60);
const IDLE_AFTER: Duration = Duration::from_millis(200);
const IDLE_FOR: Duration = Duration::from_millis(500);

/// The entity layer hosts its shard map on the leader-based control plane
/// (entity-storage §6).
fn leader_mode() -> ClusterModeSpec {
    ClusterModeSpec::leader(swim_config(), NODES, DowningPolicy::Conservative)
}

/// The hibernating cadence is 1 because idle eviction snapshots only past
/// entity-storage §8's threshold, and a faulted client often lands fewer than two
/// commits before idling out: any higher cadence leaves the snapshot restore
/// unexercised.
fn config(hibernating: bool) -> EntityConfig {
    EntityConfig {
        shards: 2,
        replication_factor: 3,
        idle_after: if hibernating { IDLE_AFTER } else { RESIDENT },
        snapshot_every: if hibernating { 1 } else { 8 },
        ..EntityConfig::default()
    }
}

// --- A bank account -------------------------------------------------------------

#[derive(Default)]
struct Account;

#[derive(Default, Serialize, Deserialize)]
struct Balance {
    cents: i64,
}

#[derive(Serialize, Deserialize)]
enum Ledger {
    Deposited(u64),
}

impl Entity for Account {
    type System = SimNode;
    type State = Balance;
    type Event = Ledger;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "bank.Account";

    fn apply(state: &mut Balance, event: &Ledger) {
        match event {
            Ledger::Deposited(n) => state.cents += *n as i64,
        }
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Deposit>();
        r.accept::<ReadBalance>();
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Deposit {
    cents: u64,
}
impl Message for Deposit {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.Deposit");
}

impl EntityHandler<Deposit> for Account {
    async fn handle(
        &self,
        state: &Balance,
        msg: Deposit,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Ledger>, i64) {
        (
            vec![Ledger::Deposited(msg.cents)],
            state.cents + msg.cents as i64,
        )
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct ReadBalance;
impl Message for ReadBalance {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.ReadBalance");
}

impl EntityHandler<ReadBalance> for Account {
    async fn handle(
        &self,
        state: &Balance,
        _msg: ReadBalance,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Ledger>, i64) {
        (vec![], state.cents)
    }
}

/// Deposit-and-read traffic on a few accounts. A failed call records nothing
/// and the client moves on, so the drive always completes.
struct AccountSweep {
    clients: usize,
    ops: u64,
    /// Idle past `idle_after` so activations hibernate and rehydrate mid-run.
    hibernating: bool,
    /// Let the nemesis kill and re-launch node processes.
    restarting: bool,
    /// Each node's records, which a restart reloads (`DurableStores`).
    stores: DurableStores,
    exercised: Exercised,
}

impl ClusterWorkload for AccountSweep {
    // Both corpus keys are literals because `tests/corpus_keys.rs` only sees
    // literals.
    fn name(&self) -> &'static str {
        if self.hibernating {
            "entity-account-hibernating-sweep"
        } else {
            "entity-account-sweep"
        }
    }

    fn node_count(&self) -> usize {
        NODES
    }

    fn rehost(&self) -> Option<Rehost> {
        if !self.restarting {
            return None;
        }
        // A restarted node hosts nothing; without this it would stop leading
        // shards and counting toward quorums.
        let (hibernating, stores) = (self.hibernating, self.stores.factory());
        Some(Arc::new(move |node: &SimNode| {
            node.entity_node()
                .store(stores.clone())
                .entities::<Account>(config(hibernating));
        }))
    }

    fn mode(&self) -> ClusterModeSpec {
        leader_mode()
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let clients = self.clients;
        let ops = self.ops;
        let hibernating = self.hibernating;
        let restarting = self.restarting;
        self.stores.clear();
        let stores = self.stores.factory();
        Box::pin(async move {
            let hosts: Vec<_> = nodes
                .iter()
                .map(|s| {
                    s.entity_node()
                        .store(stores.clone())
                        .entities::<Account>(config(hibernating))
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
                            let _ = acct.ask_timeout(ReadBalance, Duration::from_secs(2)).await;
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
            "entity-commit-monotonic",
            "entity",
        )));
        invariants.push(Box::new(ActivationSingletonPerNode::new(
            "entity-activation-singleton-per-node",
            "entity",
        )));
        invariants.push(Box::new(self.exercised.clone()));
        invariants
    }
}

fn resident(clients: usize, ops: u64) -> AccountSweep {
    AccountSweep {
        clients,
        ops,
        hibernating: false,
        restarting: false,
        stores: DurableStores::default(),
        exercised: Exercised::default(),
    }
}

/// Restarts matter here: a crash leaves the isolated process warm, while a
/// kill forces the next call to rebuild head and tail from a write quorum.
fn hibernating(clients: usize, ops: u64) -> AccountSweep {
    AccountSweep {
        hibernating: true,
        restarting: true,
        ..resident(clients, ops)
    }
}

/// Invariant and coverage sweep: the actor checkers plus E3/E5 and E6 hold on
/// every seed, and each transport fault type fired.
#[test]
fn entity_sweep_actually_fires_each_fault_type() {
    let stats = run_cluster_sweep_coverage(&resident(3, 6), coverage_seeds(0..32))
        .unwrap_or_else(|f| panic!("{f}"));
    assert!(
        stats.dropped > 0 && stats.duplicated > 0 && stats.delayed > 0 && stats.blocked > 0,
        "the sweep did not fire every fault type: {stats:?}",
    );
}

/// Reproducibility sweep: a seed replays to a byte-identical event stream,
/// `App` events included.
#[test]
fn entity_sweep_is_reproducible() {
    replay_cluster_sweep(&resident(2, 5), sweep_seeds(0..12)).unwrap_or_else(|f| panic!("{f}"));
}

/// E12 x E14: entities hibernate and rehydrate through the quorum barrier while
/// the nemesis partitions, freezes and kills the nodes around them.
#[test]
fn hibernating_entity_invariants_hold_under_restarts() {
    let workload = hibernating(3, 6);
    run_cluster_sweep(&workload, sweep_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
    workload.exercised.assert_hibernated();
}

/// Coverage of process death, stated once for every hibernating sweep in the
/// crate.
/// On `coverage_seeds` because one seed draws no restart about two runs in five.
#[test]
fn the_nemesis_actually_restarts_a_node() {
    let workload = hibernating(3, 6);
    run_cluster_sweep(&workload, coverage_seeds(0..16)).unwrap_or_else(|f| panic!("{f}"));
    assert!(
        workload.exercised.restarted() > 0,
        "the nemesis never restarted a node across the declared range",
    );
}

#[test]
fn hibernating_entity_sweep_is_reproducible() {
    replay_cluster_sweep(&hibernating(2, 5), sweep_seeds(0..12)).unwrap_or_else(|f| panic!("{f}"));
}

// --- The account as a linearizable object under faults (E2, E14) ---------------

/// An account whose deposits carry an idempotency key and whose read is a
/// writing command.
///
/// The key: delivery is at-most-once at the caller (entity-storage §5.1), so a
/// duplicated frame lands a bare deposit twice. The key lives in the event, so
/// a duplicate is recognized even after failover.
///
/// The read: a query is read-your-leader, not linearizable under partition
/// (§7). A command that emits `Probed` rides the §6 output gate, so it returns
/// the committed balance or fails.
#[derive(Default)]
struct KeyedAccount;

#[derive(Default, Serialize, Deserialize)]
struct KeyedBalance {
    cents: i64,
    applied: std::collections::BTreeSet<(u64, u64)>,
}

#[derive(Serialize, Deserialize)]
enum KeyedLedger {
    Deposited { req: (u64, u64), cents: u64 },
    Probed,
}

impl Entity for KeyedAccount {
    type System = SimNode;
    type State = KeyedBalance;
    type Event = KeyedLedger;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "bank.KeyedAccount";

    fn apply(state: &mut KeyedBalance, event: &KeyedLedger) {
        match event {
            KeyedLedger::Deposited { req, cents } => {
                if state.applied.insert(*req) {
                    state.cents += *cents as i64;
                }
            }
            KeyedLedger::Probed => {}
        }
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<KeyedDeposit>();
        r.accept::<ReadKeyedBalance>();
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct KeyedDeposit {
    req: (u64, u64),
    cents: u64,
}
impl Message for KeyedDeposit {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.KeyedDeposit");
}

impl EntityHandler<KeyedDeposit> for KeyedAccount {
    async fn handle(
        &self,
        state: &KeyedBalance,
        msg: KeyedDeposit,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<KeyedLedger>, i64) {
        if state.applied.contains(&msg.req) {
            return (vec![], state.cents);
        }
        (
            vec![KeyedLedger::Deposited {
                req: msg.req,
                cents: msg.cents,
            }],
            state.cents + msg.cents as i64,
        )
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct ReadKeyedBalance;
impl Message for ReadKeyedBalance {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.ReadKeyedBalance");
}

impl EntityHandler<ReadKeyedBalance> for KeyedAccount {
    async fn handle(
        &self,
        state: &KeyedBalance,
        _msg: ReadKeyedBalance,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<KeyedLedger>, i64) {
        (vec![KeyedLedger::Probed], state.cents)
    }
}

/// Deposits and reads on one account, recorded as a [`Counter`] history; a
/// failed call stays pending for the checker to place. Small, because the check
/// is exponential in pending operations: breadth comes from the seeds.
struct LinearizableAccountSweep {
    clients: usize,
    ops: u64,
}

impl ClusterWorkload for LinearizableAccountSweep {
    fn name(&self) -> &'static str {
        "linearizable-account-entity"
    }

    fn node_count(&self) -> usize {
        NODES
    }

    fn mode(&self) -> ClusterModeSpec {
        leader_mode()
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let clients = self.clients;
        let ops = self.ops;
        Box::pin(async move {
            let hosts: Vec<_> = nodes
                .iter()
                .map(|s| s.entities::<KeyedAccount>(config(false)))
                .collect();
            let clock = nodes[0].clock().clone();
            let entropy = nodes[0].entropy().clone();
            clock.sleep(Duration::from_secs(3)).await;

            let history: History<Counter> = History::new();
            let mut tasks = Vec::new();
            for c in 0..clients {
                let entities = hosts[c % hosts.len()].clone();
                let history = history.clone();
                let entropy = entropy.clone();
                tasks.push(async move {
                    let acct = entities.entity("account/linearizable");
                    for seq in 0..ops {
                        if entropy.next_u64().is_multiple_of(2) {
                            let delta = 1 + (entropy.next_u64() % 3) as i64;
                            let id = history.invoke(CounterOp::Add(delta));
                            let deposit = KeyedDeposit {
                                req: (c as u64, seq),
                                cents: delta as u64,
                            };
                            match acct.ask_timeout(deposit, Duration::from_secs(2)).await {
                                Ok(_) => history.ok(id, CounterRet::AddOk),
                                // Refused or ambiguous alike: a later recovery
                                // may adopt it (entity-storage §5.1, §10).
                                _ => history.info(id),
                            }
                        } else {
                            let id = history.invoke(CounterOp::Read);
                            match acct
                                .ask_timeout(ReadKeyedBalance, Duration::from_secs(2))
                                .await
                            {
                                Ok(balance) => history.ok(id, CounterRet::Read(balance)),
                                _ => history.info(id),
                            }
                        }
                    }
                });
            }
            futures::future::join_all(tasks).await;

            if let Err(verdict) = check_linearizable(&history) {
                panic!(
                    "account history was not linearizable: a deposit was lost or \
                     applied twice: {verdict}"
                );
            }
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants = default_invariants();
        invariants.push(Box::new(CommitMonotonic::new(
            "linearizable-account-commit-monotonic",
            "entity",
        )));
        invariants
    }
}

#[test]
fn the_account_entity_is_linearizable_under_cluster_faults() {
    let workload = LinearizableAccountSweep { clients: 2, ops: 4 };
    run_cluster_sweep(&workload, sweep_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
}

#[test]
fn the_linearizable_account_sweep_is_reproducible() {
    let workload = LinearizableAccountSweep { clients: 2, ops: 3 };
    replay_cluster_sweep(&workload, sweep_seeds(0..12)).unwrap_or_else(|f| panic!("{f}"));
}

// --- Single-node sweeps --------------------------------------------------------

/// E3/E5 commit monotonicity and E6 exactly-once activation over the default
/// safety core.
fn entity_invariants() -> Vec<Box<dyn Invariant>> {
    let mut invariants = default_invariants();
    invariants.push(Box::new(ActivationSingletonPerNode::new(
        "entity-exactly-once-activation",
        "entity",
    )));
    invariants.push(Box::new(CommitMonotonic::new(
        "entity-commit-monotonic",
        "entity",
    )));
    invariants
}

async fn counter_client(
    counter: EntityRef<CounterEntity>,
    history: History<Counter>,
    entropy: SimEntropy,
    ops: u64,
) {
    for _ in 0..ops {
        if entropy.next_u64().is_multiple_of(2) {
            let delta = 1 + (entropy.next_u64() % 3) as i64;
            let id = history.invoke(CounterOp::Add(delta));
            match counter.ask(Add(delta)).await {
                Ok(_) => history.ok(id, CounterRet::AddOk),
                Err(_) => history.info(id),
            }
        } else {
            let id = history.invoke(CounterOp::Read);
            match counter.ask(ReadCount).await {
                Ok(value) => history.ok(id, CounterRet::Read(value)),
                Err(_) => history.info(id),
            }
        }
    }
}

/// Concurrent clients on one counter, checked for linearizability (E2).
struct CounterWorkload {
    clients: usize,
    ops: u64,
}

impl Workload for CounterWorkload {
    fn name(&self) -> &'static str {
        "linearizable-counter-entity"
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let clients = self.clients;
        let ops = self.ops;
        Box::pin(async move {
            let counters = system.entities::<CounterEntity>(EntityConfig::default());
            let counter = counters.entity("counter/0");
            let history: History<Counter> = History::new();
            let tasks = (0..clients).map(|_| {
                counter_client(
                    counter.clone(),
                    history.clone(),
                    system.entropy().clone(),
                    ops,
                )
            });
            futures::future::join_all(tasks).await;

            if let Err(verdict) = check_linearizable(&history) {
                panic!("counter entity history was not linearizable: {verdict}");
            }
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        entity_invariants()
    }
}

#[test]
fn counter_entity_is_linearizable_across_seeds() {
    let workload = CounterWorkload { clients: 4, ops: 8 };
    run_sweep(&workload, sweep_seeds(0..96)).unwrap_or_else(|f| panic!("{f}"));
}

#[test]
fn counter_entity_run_is_reproducible() {
    let workload = CounterWorkload { clients: 3, ops: 6 };
    replay_sweep(&workload, sweep_seeds(0..64)).unwrap_or_else(|f| panic!("{f}"));
}

/// A subscriber from the empty head reconciles the pushed stream by `Seq` into
/// exactly the committed records, as `load` would return them (§7.2, E16).
struct SubscriptionWorkload {
    writes: u64,
}

impl Workload for SubscriptionWorkload {
    fn name(&self) -> &'static str {
        "record-subscription"
    }

    fn run(&self, system: SimSystem) -> BoxFuture<'static, ()> {
        let writes = self.writes;
        Box::pin(async move {
            let counters = system.entities::<CounterEntity>(EntityConfig::default());
            let counter = counters.entity("counter/sub");
            let sub = counter.subscribe(Seq::ZERO).await.expect("subscribe");
            assert_eq!(sub.head, Seq::ZERO, "a fresh entity's head is ZERO");

            let mut expected = Vec::new();
            for i in 0..writes {
                let delta = 1 + (i as i64 % 3);
                counter.ask(Add(delta)).await.expect("add commits");
                expected.push(delta);
            }

            let mut deltas = Vec::new();
            let mut last = 0u64;
            while (deltas.len() as u64) < writes {
                let batch = sub.records.recv().await.expect("a live batch");
                assert_eq!(
                    batch.from.value(),
                    last,
                    "batch begins after the last seq (no gap)"
                );
                for (seq, event) in batch.records {
                    assert_eq!(seq.value(), last + 1, "seqs are contiguous and ordered");
                    last = seq.value();
                    match event {
                        CounterEvent::Added(d) => deltas.push(d),
                    }
                }
            }

            assert_eq!(
                deltas, expected,
                "pushed records match the committed writes, in order"
            );
            assert_eq!(
                last, writes,
                "the stream reached the committed head (push == load, E16)"
            );
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        entity_invariants()
    }
}

#[test]
fn a_subscription_streams_the_committed_records_in_order() {
    let workload = SubscriptionWorkload { writes: 8 };
    run_sweep(&workload, sweep_seeds(0..32)).unwrap_or_else(|f| panic!("{f}"));
}

#[test]
fn a_subscription_run_is_reproducible() {
    let workload = SubscriptionWorkload { writes: 6 };
    replay_sweep(&workload, sweep_seeds(0..32)).unwrap_or_else(|f| panic!("{f}"));
}
