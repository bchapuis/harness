//! A full-cluster cold restart on the `Quorum` tier (entity §1.2, E14).
//!
//! An entity's records live in each replica's `EntityStore`, not in a Raft log
//! (storage §5.1), so surviving a restart of every replica at once needs a store
//! that outlives it (storage §3.2). Each entity then recovers its committed head
//! from a quorum of the reloaded stores.

mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

use actor_core::NodeId;
use actor_serialization::Codec;
use actor_simulation::Simulation;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityError;
use entity::EntityExt;
use entity::store::EntityStore;
use entity::store::EntityStoreFactory;
use entity::store::FileEntityStore;
use entity::store::MemoryEntityStore;
use support::account::Account;
use support::account::Deposit;
use support::account::ReadBalance;
use support::cluster::A;
use support::cluster::B;
use support::cluster::C;
use support::cluster::ask;
use support::cluster::host_on;
use support::cluster::leader_net;
use support::cluster::secs;
use support::drive;

/// In-memory stores that a restarted node gets back, one per entity type and
/// node: a shard index names a different group under each type, so its fence
/// cannot be shared (storage §4).
fn durable_stores() -> EntityStoreFactory {
    type Stores = Mutex<HashMap<(String, NodeId), Arc<MemoryEntityStore>>>;
    let stores: Arc<Stores> = Arc::default();
    Arc::new(move |entity_type: &str, node: NodeId| {
        let mut stores = stores.lock().expect("store map poisoned");
        let store = stores
            .entry((entity_type.to_string(), node))
            .or_insert_with(|| Arc::new(MemoryEntityStore::new()))
            .clone();
        store as Arc<dyn EntityStore>
    })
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
    // storage §8: with snapshots, recovery reloads each replica's snapshot plus its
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
    // partial failover, where a quorum stays up, still does (clustered_entities).
    let sim = Simulation::new(3);
    let key = "account/eph";
    let g = cold_restart(&sim, key, &[100], 0, durable_stores(), durable_stores);
    assert_ne!(read(&sim, &g, key), Ok(100));
}
