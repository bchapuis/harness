//! A leader that missed a whole migration (entity-storage §6), under
//! deterministic simulation.
//!
//! The shard map and a shard's election are two consensus groups, so a node can
//! follow one and not the other: cut off from the map's leader alone, it keeps
//! the map of before a migration, and still wins the shard. The members of the
//! old set that left still hold their old records. Recovering from them, the
//! node would miss every write that the new set acknowledged (**E14**).

mod support;

use std::time::Duration;

use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::coverage_seeds;
use actor_simulation::raft_config;
use actor_simulation::scenario_sweep;
use actor_simulation::swim_config;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityExt;
use entity::cluster::shard_for;
use entity::store::EntityStoreFactory;
use entity::testing::DurableStores;
use support::account::Account;
use support::account::Deposit;
use support::account::ReadBalance;
use support::cluster::ask;
use support::cluster::secs;
use support::drive;

const KEY: &str = "account/kept";

/// Five founders, and a sixth node whose arrival moves the one shard onto it.
const FOUNDERS: [NodeId; 5] = [
    NodeId::new(1),
    NodeId::new(2),
    NodeId::new(3),
    NodeId::new(4),
    NodeId::new(5),
];
const JOINER: NodeId = NodeId::new(6);

/// The shard's replicas before the joiner is placed, and after: a function of
/// the node ids, so the same under every seed.
const BEFORE: [NodeId; 3] = [NodeId::new(1), NodeId::new(2), NodeId::new(5)];
const AFTER: [NodeId; 3] = [NodeId::new(2), NodeId::new(5), JOINER];
const DEPARTED: NodeId = NodeId::new(1);

fn config() -> EntityConfig {
    EntityConfig {
        shards: 1,
        replication_factor: 3,
        idle_after: secs(600),
        ..EntityConfig::default()
    }
}

struct Node {
    system: SimNode,
    accounts: Entities<Account>,
}

struct Cluster<'a> {
    sim: &'a Simulation,
    net: SimNetwork,
    stores: EntityStoreFactory,
    /// In node order, the joiner last.
    nodes: Vec<Node>,
}

impl Cluster<'_> {
    fn host(&self, system: SimNode) -> Node {
        let node = system.entity_node().store(self.stores.clone());
        let accounts = node.entities(config());
        Node { system, accounts }
    }

    fn at(&self, node: NodeId) -> &Node {
        let found = self.nodes.iter().find(|n| n.system.node() == node);
        found.expect("a node of ours")
    }

    fn replicas(&self, seen_by: NodeId) -> Vec<NodeId> {
        self.at(seen_by).accounts.replicas(KEY)
    }

    /// Cut `node` off from every node but `reachable`, and nothing else.
    fn leave_only(&self, node: NodeId, reachable: &[NodeId]) {
        let cut = self.nodes.iter().map(|n| n.system.node());
        let cut: Vec<NodeId> = cut
            .filter(|n| *n != node && !reachable.contains(n))
            .collect();
        self.net.partition(&[node], &cut);
    }

    fn deposit(&self, through: NodeId, cents: u64) -> Result<i64, entity::EntityError> {
        let accounts = &self.at(through).accounts;
        let deposit = ask(accounts, KEY, Deposit { cents }, secs(5));
        drive(self.sim, secs(6), deposit)
    }

    fn balance(&self, through: NodeId) -> Result<i64, entity::EntityError> {
        let read = ask(&self.at(through).accounts, KEY, ReadBalance, secs(5));
        drive(self.sim, secs(6), read)
    }

    /// Make the joiner a control voter, which starts the migration.
    fn admit_joiner(&mut self) {
        let system = self.net.join(JOINER);
        let mut founders = self.nodes.iter().map(|n| &n.system);
        let control = founders.find(|s| s.leader() == Some(s.node()));
        let control = control.expect("a control leader").clone();
        let admitted = drive(self.sim, secs(10), async move {
            control.admit(JOINER).await?;
            control.add_voter(JOINER).await
        });
        assert_eq!(admitted, Ok(()));
        let joiner = self.host(system);
        self.nodes.push(joiner);
    }
}

/// What a run adds to the scenario.
#[derive(Clone, Copy, PartialEq)]
enum Variant {
    /// The account has a balance before the migration.
    Plain,
    /// The shard is empty when it migrates, so no record of it says who has
    /// learned of the migration.
    EmptyShard,
    /// The shard is empty, and the member that left restarts with the map's log
    /// to replay and nobody to tell it how much of that has committed. It must
    /// not forget that it left.
    DepartedRestarts,
}

/// Stage the stale leader under `seed`, and say whether it won the shard while
/// its map was still the one of before the migration began.
fn stale_leader(seed: u64, variant: Variant) -> bool {
    let sim = Simulation::new(seed);
    let net = SimNetwork::new(&sim).leader(
        swim_config(),
        raft_config(FOUNDERS.to_vec()),
        DowningPolicy::Conservative,
    );
    let mut cluster = Cluster {
        sim: &sim,
        net: net.clone(),
        stores: DurableStores::default().factory(),
        nodes: Vec::new(),
    };
    let systems: Vec<SimNode> = FOUNDERS.iter().map(|&n| net.join(n)).collect();
    sim.run_for(secs(2));
    cluster.nodes = systems.into_iter().map(|s| cluster.host(s)).collect();
    sim.run_for(secs(3));

    assert_eq!(cluster.replicas(DEPARTED), BEFORE);
    let mut balance = 0;
    if variant == Variant::Plain {
        balance = 100;
        assert_eq!(cluster.deposit(DEPARTED, 100), Ok(100), "seed {seed}");
    }

    // Not the shard's leader: its map must stay behind while the leader drives
    // the migration.
    let leader = cluster.at(DEPARTED).accounts.leader(KEY);
    let (stale, mate) = match leader == Some(BEFORE[1]) {
        true => (BEFORE[2], BEFORE[1]),
        false => (BEFORE[1], BEFORE[2]),
    };

    // The migration runs while `stale` hears only its shard's members. When the
    // map's leader is one of the others, `stale` keeps the old map.
    cluster.leave_only(stale, &[DEPARTED, mate, JOINER]);
    cluster.admit_joiner();
    for _ in 0..40 {
        if cluster.replicas(mate) == AFTER {
            break;
        }
        sim.run_for(Duration::from_millis(500));
    }
    sim.run_for(secs(2));
    // It heard of the migration after all. Otherwise the migration ran without
    // it, or waits for it: the flip needs each target to take the account's
    // blobs, and a target behind the map takes nothing.
    if cluster.replicas(stale) != BEFORE {
        assert_eq!(cluster.replicas(mate), AFTER, "seed {seed}: migrated");
        return false;
    }

    // A write that the new set acknowledges and `stale` misses.
    cluster.leave_only(stale, &[]);
    sim.run_for(secs(2));
    assert_eq!(
        cluster.deposit(mate, 30),
        Ok(balance + 30),
        "seed {seed}: the new set commits without {stale:?}"
    );
    balance += 30;

    if variant == Variant::DepartedRestarts {
        let system = net.restart(DEPARTED);
        let restarted = cluster.host(system);
        // The founders are in node order.
        cluster.nodes[0] = restarted;
    }

    // One failure: `mate`. The joiner holds the write and `stale` does not, and
    // either can win the shard.
    net.heal();
    cluster.leave_only(mate, &[]);
    cluster.leave_only(stale, &[DEPARTED, JOINER]);
    if variant == Variant::DepartedRestarts {
        cluster.leave_only(DEPARTED, &[stale]);
    }
    sim.run_for(secs(4));
    let won =
        cluster.at(stale).accounts.leader(KEY) == Some(stale) && cluster.replicas(stale) == BEFORE;

    if let Ok(read) = cluster.balance(stale) {
        assert_eq!(read, balance, "seed {seed}: {stale:?} read a lost write");
    }
    let mut maybe = 0;
    match cluster.deposit(stale, 7) {
        Ok(after) => {
            balance += 7;
            assert_eq!(after, balance, "seed {seed}: a write over a lost one");
        }
        // It can still commit.
        Err(_) => maybe = 7,
    }

    net.heal();
    sim.run_for(secs(8));
    for node in &cluster.nodes {
        let node = node.system.node();
        assert_eq!(cluster.replicas(node), AFTER, "seed {seed}: {node:?}");
    }
    let shard = shard_for(Account::ENTITY_TYPE, KEY, 1);
    let left = (cluster.stores)(Account::ENTITY_TYPE, DEPARTED).entities(shard);
    assert_eq!(left, [], "seed {seed}: the member that left kept its copy");
    for node in [stale, mate, JOINER] {
        let read = cluster.balance(node);
        assert!(
            read == Ok(balance) || read == Ok(balance + maybe),
            "seed {seed}: through {node:?} the balance is {read:?}, not {balance}"
        );
    }
    won
}

/// Sweep `variant`, and require that some seed reached the state it stages.
fn sweep(name: &str, variant: Variant) {
    let mut won = 0;
    scenario_sweep(name, coverage_seeds(0..16), |seed| {
        won += usize::from(stale_leader(seed, variant));
    });
    assert!(
        won > 0,
        "no seed elected a leader that missed the migration"
    );
}

#[test]
fn a_leader_that_missed_a_migration_loses_no_write() {
    sweep("stale-replica-set/plain", Variant::Plain);
}

#[test]
fn a_leader_that_missed_the_migration_of_an_empty_shard_loses_no_write() {
    sweep("stale-replica-set/empty-shard", Variant::EmptyShard);
}

#[test]
fn a_departed_replica_that_restarts_still_refuses_the_old_set() {
    sweep("stale-replica-set/restart", Variant::DepartedRestarts);
}
