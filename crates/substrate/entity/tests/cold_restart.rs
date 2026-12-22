//! A full-cluster cold restart on the `Quorum` level (entity §1.2, E14).
//!
//! An entity's records live in each replica's `EntityStore`, not in a Raft log
//! (entity-storage §5.1), so surviving a restart of every replica at once needs a store
//! that outlives it (entity-storage §3.2). Each entity then recovers its committed head
//! from a quorum of the reloaded stores. The same holds for a restart of the
//! only replicas that hold a commit, which is what a sweep's restarts stage.

mod support;

use std::sync::Arc;

use actor_serialization::Codec;
use actor_simulation::Invariant;
use actor_simulation::Recorder;
use actor_simulation::Simulation;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityError;
use entity::EntityExt;
use entity::store::EntityStoreFactory;
use entity::store::FileEntityStore;
use entity::testing::CommitMonotonic;
use entity::testing::DurableStores;
use support::account::Account;
use support::account::Deposit;
use support::account::ReadBalance;
use support::cluster::A;
use support::cluster::B;
use support::cluster::C;
use support::cluster::ask;
use support::cluster::host_on;
use support::cluster::leader_and_rest;
use support::cluster::leader_net;
use support::cluster::secs;
use support::drive;

fn durable_stores() -> EntityStoreFactory {
    DurableStores::default().factory()
}

fn config(snapshot_every: u64) -> EntityConfig {
    EntityConfig {
        shards: 2,
        replication_factor: 3,
        idle_after: secs(60),
        snapshot_every,
        ..EntityConfig::default()
    }
}

/// Commit `deposits` to `key` on stores from `before`, drop every handle on
/// them, restart all three nodes, and host again on stores from `after`.
fn cold_restart(
    sim: &Simulation,
    key: &'static str,
    deposits: &[u64],
    snapshot_every: u64,
    before: EntityStoreFactory,
    after: impl FnOnce() -> EntityStoreFactory,
) -> Entities<Account> {
    let net = leader_net(sim);
    let (mut systems, hosts) = host_on::<Account>(sim, &net, config(snapshot_every), Some(before));
    for &cents in deposits {
        let outcome = drive(
            sim,
            secs(5),
            ask(&hosts[0], key, Deposit { cents }, secs(5)),
        );
        assert!(outcome.is_ok(), "deposit committed: {outcome:?}");
    }
    drop(hosts);
    for (i, node) in [A, B, C].into_iter().enumerate() {
        systems[i] = net.restart(node);
    }
    sim.run_for(secs(3));
    let after = after();
    let hosts: Vec<Entities<Account>> = systems
        .iter()
        .map(|s| {
            s.entity_node()
                .store(after.clone())
                .entities(config(snapshot_every))
        })
        .collect();
    sim.run_for(secs(3));
    hosts[0].clone()
}

fn read(sim: &Simulation, g: &Entities<Account>, key: &'static str) -> Result<i64, EntityError> {
    drive(sim, secs(8), ask(g, key, ReadBalance, secs(7)))
}

#[test]
fn committed_writes_survive_a_full_cluster_cold_restart() {
    let sim = Simulation::new(1);
    let stores = durable_stores();
    let key = "account/1";
    let g = cold_restart(&sim, key, &[10, 20, 30, 40, 50], 0, stores.clone(), || {
        stores
    });
    assert_eq!(read(&sim, &g, key), Ok(150));
    // The next write lands contiguously on the recovered head.
    let next = drive(&sim, secs(8), ask(&g, key, Deposit { cents: 5 }, secs(7)));
    assert_eq!(next, Ok(155));
}

#[test]
fn committed_writes_survive_a_full_cluster_cold_restart_with_a_file_store() {
    // The production store. The old factory, with its cache and open files, is
    // gone before the restart, and a fresh one opens the same directory.
    let dir = tempfile::tempdir().expect("tempdir");
    let sim = Simulation::new(7);
    let key = "account/file";
    let before = FileEntityStore::factory(dir.path(), Codec::Json);
    let after = || FileEntityStore::factory(dir.path(), Codec::Json);
    let g = cold_restart(&sim, key, &[10, 20, 30, 40, 50], 0, before, after);
    assert_eq!(read(&sim, &g, key), Ok(150), "recovered from disk");
    let next = drive(&sim, secs(8), ask(&g, key, Deposit { cents: 5 }, secs(7)));
    assert_eq!(next, Ok(155));
}

#[test]
fn a_compacted_entity_survives_a_full_cluster_cold_restart() {
    // entity-storage §8: with snapshots, recovery reloads each replica's snapshot plus its
    // tail, with no peer left to install a snapshot from.
    let sim = Simulation::new(2);
    let stores = durable_stores();
    let key = "account/snap";
    let deposits: Vec<u64> = (1..=20).collect();
    let g = cold_restart(&sim, key, &deposits, 8, stores.clone(), || stores);
    assert_eq!(read(&sim, &g, key), Ok(210));
}

#[test]
fn an_ephemeral_store_loses_state_on_a_full_cluster_cold_restart() {
    // The contrast: stores that do not outlive the restart cannot recover. A
    // partial failover, where a quorum stays up, still does (entity_cluster).
    let sim = Simulation::new(3);
    let key = "account/eph";
    let g = cold_restart(&sim, key, &[100], 0, durable_stores(), durable_stores);
    assert_ne!(read(&sim, &g, key), Ok(100));
}

/// Deposit 10 to `key` on every replica, then 20 while one follower is cut off,
/// so only the leader and the other follower hold it. Restart those two, each
/// hosted again on `store` (`None`: a store that dies with its process), heal,
/// and deposit 5 through the follower that missed the 20. Returns that
/// deposit's answer, and the commit order the stream broke, if it did.
fn restart_the_two_holders(
    seed: u64,
    store: Option<EntityStoreFactory>,
) -> (Result<i64, EntityError>, Result<(), String>) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let net = leader_net(&sim).events(Arc::new(recorder.clone()));
    let (mut systems, hosts) = host_on::<Account>(&sim, &net, config(0), store.clone());
    let key = "account/held";
    let first = drive(
        &sim,
        secs(5),
        ask(&hosts[0], key, Deposit { cents: 10 }, secs(5)),
    );
    assert_eq!(first, Ok(10), "committed on every replica");
    sim.run_for(secs(1));

    let (leader, rest) = leader_and_rest(&systems, &hosts, key);
    let (out, holder) = (rest[0], rest[1]);
    net.crash(systems[out].node());
    let second = drive(
        &sim,
        secs(5),
        ask(&hosts[leader], key, Deposit { cents: 20 }, secs(5)),
    );
    assert_eq!(second, Ok(30), "committed on the leader and one follower");

    for i in [leader, holder] {
        systems[i] = net.restart(systems[i].node());
        let node = systems[i].entity_node();
        let node = match &store {
            Some(store) => node.store(Arc::clone(store)),
            None => node,
        };
        node.entities::<Account>(config(0));
    }
    net.heal();
    sim.run_for(secs(5));
    let third = drive(
        &sim,
        secs(8),
        ask(&hosts[out], key, Deposit { cents: 5 }, secs(7)),
    );

    let mut order = CommitMonotonic::new("commit-monotonic", "entity");
    let broken = recorder.events().iter().try_for_each(|e| order.observe(e));
    (third, broken)
}

#[test]
fn a_commit_survives_a_restart_of_the_only_replicas_holding_it() {
    // entity-storage §3.1: the 20 is on two of three replicas, and their restart loses
    // no replica's records, so recovery finds it and the 5 commits after it.
    let (third, order) = restart_the_two_holders(4, Some(durable_stores()));
    assert_eq!(third, Ok(35));
    assert_eq!(order, Ok(()));
}

#[test]
fn stores_that_die_with_their_process_lose_a_commit_two_restarts_wipe() {
    // The contrast, and what a sweep whose restarts wiped stores reported: two
    // restarts wipe a majority's copy, past the quorum level's promise (entity-storage
    // §3.1). Recovery finds only the 10, and the 5 commits again at the 20's
    // sequence number, which a commit-order check reads as two writers (E3/E5).
    let (third, order) = restart_the_two_holders(4, None);
    assert_eq!(third, Ok(15));
    let broken = order.expect_err("a second commit at a lost sequence number");
    assert!(
        broken.contains("committed seq seq-2 not after previous head seq-2"),
        "{broken}"
    );
}
