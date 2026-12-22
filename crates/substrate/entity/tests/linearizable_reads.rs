//! Linearizable reads on a shard's leader (entity §7, **E22**): the shard
//! group's lease, or one quorum round, confirms the leader before a read is
//! released (actor-cluster §3.5.1), so no read returns a value older than an
//! acknowledged write, across partitions, heals, and handoffs.

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor::ActorSystem;
use actor::Clock;
use actor::Entropy;
use actor::NodeId;
use actor::Spawner;
use actor_cluster::DowningPolicy;
use actor_simulation::Counter;
use actor_simulation::CounterOp;
use actor_simulation::CounterRet;
use actor_simulation::History;
use actor_simulation::Recorder;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::check_linearizable;
use actor_simulation::raft_config;
use actor_simulation::scenario_sweep;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityError;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityNode;
use entity::EntityRef;
use entity::Seq;
use support::Add;
use support::NodeCounter;
use support::ReadCount;
use support::account::Account;
use support::account::Deposit;
use support::account::Ledger;
use support::account::ReadBalance;
use support::cluster::A;
use support::cluster::B;
use support::cluster::C;
use support::cluster::D;
use support::cluster::E;
use support::cluster::ask;
use support::cluster::cluster;
use support::cluster::leader_and_rest;
use support::cluster::leader_net;
use support::cluster::secs;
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
            let nodes: Vec<EntityNode<SimNode>> = systems.iter().map(|s| s.entity_node()).collect();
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
    scenario_sweep(
        "linearizable-reads/deposed-event-read",
        sweep_seeds(0..8),
        |seed| {
            let sim = Simulation::new(seed);
            let (net, systems, hosts) = cluster::<Account>(&sim, config());
            let key = "account/events";
            let (leader, rest) = leader_and_rest(&systems, &hosts, key);
            let first = ask(&hosts[leader], key, Deposit { cents: 1 }, secs(5));
            assert_eq!(drive(&sim, secs(8), first), Ok(1));

            isolate(&net, &systems, leader);
            sim.run_for(secs(4));
            let second = ask(&hosts[rest[0]], key, Deposit { cents: 2 }, secs(11));
            assert_eq!(
                drive(&sim, secs(12), second),
                Ok(3),
                "seed {seed}: the majority commits"
            );

            let deposed = hosts[leader].entity(key);
            let page = drive(
                &sim,
                secs(8),
                async move { deposed.events(Seq::ZERO, 16).await },
            );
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
                let page = drive(
                    &sim,
                    secs(10),
                    async move { entity.events(Seq::ZERO, 16).await },
                );
                let count = page.map(|history| history.events.len());
                assert_eq!(
                    count,
                    Ok(2),
                    "seed {seed}: after the heal every node reads both"
                );
            }
        },
    );
}

#[test]
fn a_read_no_quorum_confirms_is_refused_and_ends_nothing() {
    // Every node alone: the leader's lease runs out and no round of its own is
    // answered, but no other node can lead either. The read is refused (§7),
    // and the activation, with whatever work it holds, stays.
    let sim = Simulation::new(3);
    let recorder = Recorder::new();
    let net = leader_net(&sim).events(Arc::new(recorder.clone()));
    let systems = vec![net.join(A), net.join(B), net.join(C)];
    sim.run_for(secs(2));
    let hosts: Vec<Entities<Account>> = systems
        .iter()
        .map(|s| s.entity_node().entities(config()))
        .collect();
    sim.run_for(secs(3));
    let key = "account/alone";
    let (leader, rest) = leader_and_rest(&systems, &hosts, key);
    let first = ask(&hosts[leader], key, Deposit { cents: 7 }, secs(5));
    assert_eq!(drive(&sim, secs(8), first), Ok(7));

    isolate(&net, &systems, leader);
    net.partition(&[systems[rest[0]].node()], &[systems[rest[1]].node()]);
    sim.run_for(secs(4));
    for _ in 0..2 {
        let read = ask(&hosts[leader], key, ReadBalance, secs(3));
        let read = drive(&sim, secs(4), read);
        assert!(matches!(read, Err(EntityError::Unavailable(_))), "{read:?}");
    }
    let ended = recorder
        .events()
        .iter()
        .filter(|e| {
            matches!(
                e.as_app::<EntityEvent>(),
                Some(EntityEvent::Deactivated { .. })
            )
        })
        .count();
    assert_eq!(ended, 0, "the refused reads ended the activation");
}

/// A key, its shard's leader, and the shard's other replicas.
type Placed = (String, NodeId, Vec<NodeId>);

/// Five nodes, three replicas a shard, and two keys whose shards one node leads
/// with no follower in common, so that one can lose its quorum and the other keep
/// it. The last value is that node's index.
#[allow(clippy::type_complexity)] // two callers, which take it apart at once
fn one_node_two_shards(
    sim: &Simulation,
) -> (
    SimNetwork,
    Vec<SimNode>,
    Vec<Entities<Account>>,
    Placed,
    Placed,
    usize,
) {
    let nodes = [A, B, C, D, E];
    let net = SimNetwork::new(sim).leader(
        swim_config(),
        raft_config(nodes.to_vec()),
        DowningPolicy::Conservative,
    );
    let systems: Vec<SimNode> = nodes.iter().map(|&n| net.join(n)).collect();
    sim.run_for(secs(2));
    let config = EntityConfig {
        shards: 16,
        ..config()
    };
    let hosts: Vec<Entities<Account>> = systems
        .iter()
        .map(|s| s.entity_node().entities(config.clone()))
        .collect();
    sim.run_for(secs(3));

    let placed: Vec<Placed> = (0..64)
        .map(|i| format!("account/{i}"))
        .map(|key| {
            // Only a shard's replicas know its leader.
            let leader = hosts.iter().find_map(|host| host.leader(&key));
            let leader = leader.expect("elected");
            let mut peers = hosts[0].replicas(&key);
            peers.retain(|&n| n != leader);
            (key, leader, peers)
        })
        .collect();
    let (cut, healthy) = placed
        .iter()
        .flat_map(|cut| placed.iter().map(move |healthy| (cut, healthy)))
        .find(|(cut, healthy)| {
            cut.1 == healthy.1 && cut.2.iter().all(|peer| !healthy.2.contains(peer))
        })
        .expect("a node leads two shards with no follower in common");
    let at = systems.iter().position(|s| s.node() == cut.1).unwrap();
    let (cut, healthy) = (cut.clone(), healthy.clone());
    (net, systems, hosts, cut, healthy, at)
}

/// How long a first deposit to `key` takes, its activation included.
fn time_a_deposit(
    sim: &Simulation,
    system: &SimNode,
    host: &Entities<Account>,
    key: &str,
) -> Duration {
    let write = ask(host, key, Deposit { cents: 2 }, secs(5));
    let clock = system.clock().clone();
    let (write, took) = drive(sim, secs(6), async move {
        let started = clock.now();
        let write = write.await;
        (write, clock.now().duration_since(started))
    });
    assert_eq!(write, Ok(2));
    took
}

/// Readers polling a shard without a quorum must not delay an activation on
/// another (§7.1).
#[test]
fn an_event_read_without_a_quorum_holds_up_no_other_shard() {
    let sim = Simulation::new(7);
    let (net, systems, hosts, cut, healthy, at) = one_node_two_shards(&sim);
    let first = ask(&hosts[at], cut.0.as_str(), Deposit { cents: 1 }, secs(5));
    assert_eq!(drive(&sim, secs(8), first), Ok(1));

    net.partition(&[cut.1], &cut.2);
    sim.run_for(secs(3));
    for _ in 0..4 {
        let reader = hosts[at].entity(cut.0.as_str());
        let clock = systems[at].clock().clone();
        sim.spawner().launch(Box::pin(async move {
            for _ in 0..20 {
                let _ = reader.events(Seq::ZERO, 16).await;
                clock.sleep(Duration::from_millis(10)).await;
            }
        }));
    }
    sim.run_for(secs(1));
    let took = time_a_deposit(&sim, &systems[at], &hosts[at], &healthy.0);
    assert!(
        took < Duration::from_millis(300),
        "an activation on a healthy shard waited {took:?} behind the reads"
    );
}

/// An entity activated without a quorum is unconfirmed, so an event read asks its
/// host to confirm itself, which takes the host seconds. Its mailbox fills behind
/// that, and the activator must not wait for room in it: it serves every other
/// shard (§7.1).
#[test]
fn event_reads_of_an_unconfirmed_resident_hold_up_no_other_shard() {
    let sim = Simulation::new(7);
    let (net, systems, hosts, cut, healthy, at) = one_node_two_shards(&sim);
    net.partition(&[cut.1], &cut.2);
    sim.run_for(secs(3));
    let told = hosts[at].entity(cut.0.as_str());
    let told = drive(&sim, secs(5), async move { told.tell(ReadBalance).await });
    assert_eq!(told, Ok(()));
    sim.run_for(secs(3));

    // More than the mailbox holds.
    for _ in 0..100 {
        let reader = hosts[at].entity(cut.0.as_str());
        sim.spawner().launch(Box::pin(async move {
            let _ = reader.events(Seq::ZERO, 16).await;
        }));
    }
    sim.run_for(Duration::from_millis(20));
    let took = time_a_deposit(&sim, &systems[at], &hosts[at], &healthy.0);
    assert!(
        took < Duration::from_millis(300),
        "an activation on a healthy shard waited {took:?} behind the reads"
    );
}

#[test]
fn a_tell_that_commits_nothing_waits_for_no_quorum() {
    // Nobody reads a tell's reply, so it needs no confirmation (§7). Queued
    // behind several, an ask on a node without a quorum waits for its own round
    // only, where each of them would have held the entity for another.
    let sim = Simulation::new(3);
    let (net, systems, hosts) = cluster::<Account>(&sim, config());
    let key = "account/told";
    let (leader, _) = leader_and_rest(&systems, &hosts, key);
    let first = ask(&hosts[leader], key, Deposit { cents: 7 }, secs(5));
    assert_eq!(drive(&sim, secs(8), first), Ok(7));
    isolate(&net, &systems, leader);
    sim.run_for(Duration::from_millis(1_500));

    let entity = hosts[leader].entity(key);
    let clock = systems[leader].clock().clone();
    let (read, took) = drive(&sim, secs(20), async move {
        let started = clock.now();
        for _ in 0..8 {
            entity.tell(ReadBalance).await.expect("accepted");
        }
        let read = entity.ask_timeout(ReadBalance, secs(15)).await;
        (read, clock.now().duration_since(started))
    });
    assert!(read.is_err(), "no quorum confirms it: {read:?}");
    assert!(took < secs(4), "the ask waited {took:?} behind the tells");
}
