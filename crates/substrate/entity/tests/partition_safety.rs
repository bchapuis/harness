//! Split-brain safety under a partition that heals (entity-storage §5, §10, entity §7).
//!
//! A crash silences the old leader's followers for good. A partition instead
//! leaves the isolated leader alive and believing it leads, while the majority
//! elects a second leader that commits once the lease it granted the first has
//! run out. After the heal the log must neither have forked (E1, E11) nor lost
//! an acknowledged write (E14), and no read in between was stale (E22).

mod support;

use std::time::Duration;

use actor::ActorSystem;
use actor::Clock;
use actor::NodeId;
use actor::Spawner;
use actor_simulation::History;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::check_linearizable;
use actor_simulation::scenario_sweep;
use actor_simulation::sweep_seeds;
use entity::EntityConfig;
use entity::EntityError;
use support::NodeCounter;
use support::account::Account;
use support::account::Deposit;
use support::account::ReadBalance;
use support::cluster::ask;
use support::cluster::cluster;
use support::cluster::leader_and_rest;
use support::cluster::secs;
use support::counter_client;
use support::drive;

/// One shard on all three nodes, so isolating its leader leaves a 2-of-3 quorum.
fn config() -> EntityConfig {
    EntityConfig {
        shards: 1,
        replication_factor: 3,
        idle_after: secs(60),
        snapshot_every: 8,
        ..EntityConfig::default()
    }
}

/// Partition the node at `leader` from the nodes at `rest`.
fn isolate(net: &SimNetwork, systems: &[SimNode], leader: usize, rest: &[usize]) {
    let majority: Vec<NodeId> = rest.iter().map(|&i| systems[i].node()).collect();
    net.partition(&[systems[leader].node()], &majority);
}

#[test]
fn split_brain_partition_neither_forks_nor_loses() {
    // E1, E11, E14. Each phase settles before the next, so the arithmetic is
    // exact: the majority's deposit must appear after the heal, the isolated
    // leader's must not, and every node, the isolated one included, serves
    // reads and writes again. Swept so each node takes a turn as the isolated
    // leader.
    scenario_sweep("partition-safety/split-brain", sweep_seeds(0..12), |seed| {
        let sim = Simulation::new(seed);
        let (net, systems, hosts) = cluster::<Account>(&sim, config());
        let key = "account/spine";
        let (leader, rest) = leader_and_rest(&systems, &hosts, key);
        let deposit =
            |at: usize, cents, deadline| ask(&hosts[at], key, Deposit { cents }, deadline);

        assert_eq!(
            drive(&sim, secs(8), deposit(rest[0], 100, secs(5))),
            Ok(100)
        );
        isolate(&net, &systems, leader, &rest);
        sim.run_for(secs(4));

        let majority = drive(&sim, secs(12), deposit(rest[0], 30, secs(11)));
        assert_eq!(majority, Ok(130), "seed {seed}: the majority commits (E14)");
        let minority = drive(&sim, secs(13), deposit(leader, 9000, secs(12)));
        assert!(
            matches!(minority, Err(EntityError::Unavailable(_))),
            "seed {seed}: the isolated leader is fenced, got {minority:?}",
        );

        // The old leader learns the higher term and drops its uncommitted tail.
        net.heal();
        sim.run_for(secs(6));
        for i in [leader, rest[0], rest[1]] {
            let balance = drive(&sim, secs(10), ask(&hosts[i], key, ReadBalance, secs(9)));
            assert_eq!(
                balance,
                Ok(130),
                "seed {seed}: node {i}, no fork and no loss"
            );
        }
        let healed = drive(&sim, secs(12), deposit(leader, 5, secs(11)));
        assert_eq!(
            healed,
            Ok(135),
            "seed {seed}: the isolated node writes again"
        );
    });
}

#[test]
fn an_isolated_leader_neither_commits_nor_serves_a_read() {
    // §7: a read is released only once leadership is confirmed. The isolated
    // leader's lease has run out and no quorum answers its round, so its read
    // of the stale balance fails rather than answer, and it commits nothing.
    let sim = Simulation::new(5);
    let (net, systems, hosts) = cluster::<Account>(&sim, config());
    let key = "account/asym";
    let (leader, rest) = leader_and_rest(&systems, &hosts, key);
    let baseline = ask(&hosts[rest[0]], key, Deposit { cents: 100 }, secs(5));
    assert_eq!(drive(&sim, secs(8), baseline), Ok(100));
    isolate(&net, &systems, leader, &rest);
    sim.run_for(secs(4));

    let advanced = ask(&hosts[rest[0]], key, Deposit { cents: 50 }, secs(11));
    assert_eq!(drive(&sim, secs(12), advanced), Ok(150));
    let write = drive(
        &sim,
        secs(13),
        ask(&hosts[leader], key, Deposit { cents: 1 }, secs(12)),
    );
    assert!(
        matches!(write, Err(EntityError::Unavailable(_))),
        "the isolated leader must not commit, got {write:?}",
    );
    let read = drive(
        &sim,
        secs(4),
        ask(&hosts[leader], key, ReadBalance, secs(3)),
    );
    assert!(
        read.is_err(),
        "the isolated leader read without confirming it leads: {read:?}",
    );

    net.heal();
    sim.run_for(secs(6));
    let healed = drive(
        &sim,
        secs(10),
        ask(&hosts[leader], key, ReadBalance, secs(9)),
    );
    assert_eq!(
        healed,
        Ok(150),
        "after the heal the old leader serves the reconciled value"
    );
}

#[test]
fn tell_under_quorum_loss_never_surfaces_unavailable() {
    // §6: `tell` reports only whether the host accepted the command, so under
    // quorum loss it answers Ok while the same `ask` answers Unavailable (§1.1).
    // The entity is warmed first: a cold one would spin resolving its host,
    // since the map group has no quorum either, which is not the tell contract.
    let sim = Simulation::new(6);
    let (net, systems, hosts) = cluster::<Account>(&sim, config());
    let key = "account/tell";
    let (leader, rest) = leader_and_rest(&systems, &hosts, key);
    let warmup = ask(&hosts[leader], key, Deposit { cents: 10 }, secs(5));
    assert_eq!(drive(&sim, secs(8), warmup), Ok(10));
    for &i in &rest {
        net.crash(systems[i].node());
    }
    sim.run_for(secs(1));

    let acct = hosts[leader].entity(key);
    let told = drive(&sim, secs(15), async move {
        acct.tell(Deposit { cents: 1 }).await
    });
    assert_eq!(told, Ok(()), "tell reports acceptance, not durability");
    let asked = drive(
        &sim,
        secs(13),
        ask(&hosts[leader], key, Deposit { cents: 1 }, secs(12)),
    );
    assert!(
        matches!(asked, Err(EntityError::Unavailable(_))),
        "the same ask surfaces Unavailable, got {asked:?}",
    );
}

#[test]
fn counter_entity_is_linearizable_across_a_partition_and_heal() {
    // Clients on both sides of a partition that heals, checked against the
    // `Counter` model, both reading and adding. A minority write that committed
    // would fork the log, and a minority read of the stale value would be
    // placed before a write already acknowledged: neither has a serial
    // placement (E1, E22).
    scenario_sweep(
        "partition-safety/counter-heal",
        sweep_seeds(0..16),
        |seed| {
            let sim = Simulation::new(seed);
            let (net, systems, hosts) = cluster::<NodeCounter>(&sim, config());
            let key = "counter/0";
            let (leader, rest) = leader_and_rest(&systems, &hosts, key);
            let history = History::new();

            let majority = hosts[rest[0]].entity(key);
            let entropy = systems[0].entropy().clone();
            let client = counter_client(majority, history.clone(), entropy, secs(11));
            sim.spawner().launch(Box::pin(client));

            let minority = hosts[leader].entity(key);
            let entropy = systems[leader].entropy().clone();
            let client = counter_client(minority, history.clone(), entropy, secs(11));
            sim.spawner().launch(Box::pin(client));

            let clock = systems[0].clock().clone();
            sim.spawner().launch(Box::pin(async move {
                clock.sleep(Duration::from_millis(400)).await;
                isolate(&net, &systems, leader, &rest);
                clock.sleep(secs(8)).await;
                net.heal();
            }));
            sim.run_for(secs(40));

            if let Err(verdict) = check_linearizable(&history) {
                panic!("seed {seed}: not linearizable across partition and heal: {verdict}");
            }
        },
    );
}
