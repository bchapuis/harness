//! Linearizable reads on a shard's leader (entity §7, **E22**): the shard
//! group's lease, or one quorum round, confirms the leader before a read is
//! released (actor-cluster §3.5.1), so no read returns a value older than an
//! acknowledged write, across partitions, heals, and handoffs.

mod support;

use std::time::Duration;

use actor::ActorSystem;
use actor::Clock;
use actor::Entropy;
use actor::NodeId;
use actor::Spawner;
use actor_simulation::Counter;
use actor_simulation::CounterOp;
use actor_simulation::CounterRet;
use actor_simulation::History;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::check_linearizable;
use actor_simulation::scenario_sweep;
use actor_simulation::sweep_seeds;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityExt;
use entity::EntityNode;
use entity::EntityRef;
use entity::Seq;
use support::NodeCounter;
use support::account::Account;
use support::account::Deposit;
use support::account::Ledger;
use support::cluster::A;
use support::cluster::B;
use support::cluster::C;
use support::cluster::ask;
use support::cluster::cluster;
use support::cluster::leader_and_rest;
use support::cluster::leader_net;
use support::cluster::secs;
use support::Add;
use support::ReadCount;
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

fn isolate(net: &SimNetwork, systems: &[SimNode], leader: usize) {
    let rest: Vec<NodeId> = (0..systems.len())
        .filter(|&i| i != leader)
        .map(|i| systems[i].node())
        .collect();
    net.partition(&[systems[leader].node()], &rest);
}

/// Ten calls on `counter`, each an `Add` of 1 to 3 or a read, by a coin from
/// `entropy`, a few hundred milliseconds apart so they span the handoffs and
/// the partition. A failed call is recorded pending.
async fn paced_client(
    counter: EntityRef<NodeCounter>,
    history: History<Counter>,
    entropy: impl Entropy,
    clock: impl Clock,
) {
    for _ in 0..10 {
        clock
            .sleep(Duration::from_millis(100 + entropy.next_u64() % 500))
            .await;
        if entropy.next_u64().is_multiple_of(2) {
            let delta = 1 + (entropy.next_u64() % 3) as i64;
            let id = history.invoke(CounterOp::Add(delta));
            match counter.ask_timeout(Add(delta), secs(3)).await {
                Ok(_) => history.ok(id, CounterRet::AddOk),
                Err(_) => history.info(id),
            }
        } else {
            let id = history.invoke(CounterOp::Read);
            match counter.ask_timeout(ReadCount, secs(3)).await {
                Ok(value) => history.ok(id, CounterRet::Read(value)),
                Err(_) => history.info(id),
            }
        }
    }
}

#[test]
fn reads_stay_linearizable_across_handoffs_and_a_partition() {
    // A client on every node reads and adds while the leadership is handed off
    // twice and the leader of the moment is then cut off and healed. A read
    // served by a deposed leader, or by one whose rebuild missed a committed
    // record, has no serial placement and fails the check.
    scenario_sweep(
        "linearizable-reads/handoffs-and-partition",
        sweep_seeds(0..12),
        |seed| {
            let sim = Simulation::new(seed);
            let net = leader_net(&sim);
            let systems = vec![net.join(A), net.join(B), net.join(C)];
            sim.run_for(secs(2));
            let nodes: Vec<EntityNode<SimNode>> =
                systems.iter().map(|s| s.entity_node()).collect();
            let hosts: Vec<Entities<NodeCounter>> =
                nodes.iter().map(|n| n.entities(config())).collect();
            sim.run_for(secs(3));
            let key = "counter/handoff";
            let history = History::new();
            for (i, host) in hosts.iter().enumerate() {
                let client = paced_client(
                    host.entity(key),
                    history.clone(),
                    systems[i].entropy().clone(),
                    systems[i].clock().clone(),
                );
                sim.spawner().launch(Box::pin(client));
            }

            let clock = systems[0].clock().clone();
            let (hosts_view, systems_view) = (hosts.clone(), systems.clone());
            sim.spawner().launch(Box::pin(async move {
                for pause in [250, 600] {
                    clock.sleep(Duration::from_millis(pause)).await;
                    if let Some(leader) = hosts_view[0].leader(key)
                        && let Some(at) = systems_view.iter().position(|s| s.node() == leader)
                    {
                        nodes[at].transfer_all_leadership().await;
                    }
                }
                clock.sleep(Duration::from_millis(400)).await;
                if let Some(leader) = hosts_view[0].leader(key)
                    && let Some(at) = systems_view.iter().position(|s| s.node() == leader)
                {
                    isolate(&net, &systems_view, at);
                }
                clock.sleep(secs(5)).await;
                net.heal();
            }));
            sim.run_for(secs(40));

            if let Err(verdict) = check_linearizable(&history) {
                panic!("seed {seed}: a read was not linearizable: {verdict}");
            }
        },
    );
}

#[test]
fn a_deposed_leaders_event_read_never_misses_an_acknowledged_write() {
    // The event read (§7.1) is linearizable too: once the majority has
    // acknowledged a second deposit, a page read through the isolated old
    // leader either holds it or fails; it never ends at the first.
    scenario_sweep("linearizable-reads/deposed-event-read", sweep_seeds(0..8), |seed| {
        let sim = Simulation::new(seed);
        let (net, systems, hosts) = cluster::<Account>(&sim, config());
        let key = "account/events";
        let (leader, rest) = leader_and_rest(&systems, &hosts, key);
        let first = ask(&hosts[leader], key, Deposit { cents: 1 }, secs(5));
        assert_eq!(drive(&sim, secs(8), first), Ok(1));

        isolate(&net, &systems, leader);
        sim.run_for(secs(4));
        let second = ask(&hosts[rest[0]], key, Deposit { cents: 2 }, secs(11));
        assert_eq!(drive(&sim, secs(12), second), Ok(3), "seed {seed}: the majority commits");

        let deposed = hosts[leader].entity(key);
        let page = drive(&sim, secs(8), async move { deposed.events(Seq::ZERO, 16).await });
        if let Ok(history) = &page {
            let deposits: Vec<u64> = history
                .events
                .iter()
                .map(|(_, event)| match event {
                    Ledger::Deposited(n) => *n,
                    Ledger::Withdrew(n) => panic!("no withdrawal was made: {n}"),
                })
                .collect();
            assert_eq!(
                deposits,
                vec![1, 2],
                "seed {seed}: the deposed leader served a page without an acknowledged write"
            );
        }

        net.heal();
        sim.run_for(secs(6));
        for host in &hosts {
            let entity = host.entity(key);
            let page = drive(&sim, secs(10), async move { entity.events(Seq::ZERO, 16).await });
            let count = page.map(|history| history.events.len());
            assert_eq!(count, Ok(2), "seed {seed}: after the heal every node reads both");
        }
    });
}
