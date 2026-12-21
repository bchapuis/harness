//! Entities on the clustered `Quorum` level, under deterministic simulation
//! (entity §1.2): routing from any node and from a non-hosting client (E13),
//! failover (E14), rebalancing and the bounded shard set (E7), the control plane
//! off the data path (E8, E9), and quorum loss contained to its shard (E11).

mod support;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorSystem;
use actor::Clock;
use actor::Entropy;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor::Spawner;
use actor_cluster::DowningPolicy;
use actor_cluster::RaftConfig;
use actor_simulation::History;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::check_linearizable;
use actor_simulation::scenario_sweep;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityError;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityNode;
use entity::Seq;
use entity::cluster::shard_for;
use serde::Deserialize;
use serde::Serialize;
use support::Add;
use support::CounterEvent;
use support::NodeCounter;
use support::ReadCount;
use support::account::Account;
use support::account::Deposit;
use support::account::Ledger;
use support::account::Overdraft;
use support::account::ReadBalance;
use support::account::Withdraw;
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
use support::counter_client;
use support::drive;

/// Two shards, so names spread over two consensus groups; no hibernation.
fn config() -> EntityConfig {
    EntityConfig {
        shards: 2,
        idle_after: secs(60),
        snapshot_every: 8,
        ..EntityConfig::default()
    }
}

/// Admit `node` to the control quorum through its leader, so the allocator
/// places shards on it.
fn add_control_voter(sim: &Simulation, systems: &[SimNode], node: NodeId) {
    let leader = systems
        .iter()
        .find(|s| s.leader() == Some(s.node()))
        .cloned()
        .expect("a control leader");
    let joined = drive(sim, secs(15), async move {
        leader.admit(node).await?;
        leader.add_voter(node).await
    });
    assert_eq!(joined, Ok(()), "{node:?} joined the control quorum");
}

/// Join D and E, admit them to the control quorum, and host `Account` on both.
fn grow(sim: &Simulation, net: &SimNetwork, founders: &[SimNode]) -> [Entities<Account>; 2] {
    let (d, e) = (net.join(D), net.join(E));
    add_control_voter(sim, founders, D);
    add_control_voter(sim, founders, E);
    [d.entities(config()), e.entities(config())]
}

/// Crash `node` 400 ms in, with the clients' traffic in flight.
fn crash_mid_traffic(sim: &Simulation, net: &SimNetwork, systems: &[SimNode], node: NodeId) {
    let (net, clock) = (net.clone(), systems[0].clock().clone());
    sim.spawner().launch(Box::pin(async move {
        clock.sleep(Duration::from_millis(400)).await;
        net.crash(node);
    }));
}

#[test]
fn entity_is_callable_from_a_non_leader_node() {
    // E13: the call routes to the shard leader and replies as a local call would.
    let sim = Simulation::new(1);
    let (_net, systems, hosts) = cluster::<Account>(&sim, config());
    let key = "account/42";
    let (_, rest) = leader_and_rest(&systems, &hosts, key);
    let acct = hosts[rest[0]].entity(key);

    let replies = drive(&sim, secs(8), async move {
        (
            acct.ask(Deposit { cents: 1000 }).await,
            acct.ask(Withdraw { cents: 500 }).await,
            acct.ask(Withdraw { cents: 9999 }).await,
            acct.ask(ReadBalance).await,
        )
    });
    // The overdraw is an application error and commits nothing (§7).
    assert_eq!(
        replies,
        (Ok(1000), Ok(Ok(500)), Ok(Err(Overdraft)), Ok(500))
    );
}

#[test]
fn a_non_hosting_client_routes_to_a_cluster_entity() {
    // §5.1, §5.2: a member that hosts nothing and is no Raft voter finds a host's
    // activator through the receptionist and routes to the shard leader.
    let sim = Simulation::new(1);
    let (net, _systems, _hosts) = cluster::<NodeCounter>(&sim, config());
    let client = net.join(NodeId::new(99));
    let mut entities = None;
    for _ in 0..20 {
        entities = client.entities_client::<NodeCounter>(NodeCounter::ENTITY_TYPE);
        if entities.is_some() {
            break;
        }
        sim.run_for(Duration::from_millis(500));
    }
    let counter = entities
        .expect("the client discovered a host activator")
        .entity("counter/1");

    let (added, read, tailed) = drive(&sim, secs(8), async move {
        (
            counter.ask(Add(7)).await,
            counter.ask(ReadCount).await,
            counter.events(Seq::ZERO, 16).await,
        )
    });
    assert_eq!((added, read), (Ok(7), Ok(7)));
    let tailed = tailed.expect("the event read routed to the leader's activator");
    assert!(
        matches!(tailed.events.as_slice(), [(_, CounterEvent::Added(7))]),
        "the non-activating read (§7) returns the committed event",
    );
}

#[test]
fn ask_timeout_is_bounded_by_its_deadline_even_while_the_shard_cannot_elect() {
    // One voter of three never elects anything. The deadline bounds the whole
    // call, resolution and ask together, not a window per redirect.
    let sim = Simulation::new(3);
    let net = leader_net(&sim);
    let a = net.join(A);
    sim.run_for(secs(1));
    let counter = a.entities::<NodeCounter>(config()).entity("counter/1");
    sim.run_for(secs(1));

    let (result, elapsed) = drive(&sim, secs(30), async move {
        let start = a.now();
        let result = counter
            .ask_timeout(Add(1), Duration::from_millis(300))
            .await;
        (result, a.now().duration_since(start))
    });
    assert!(result.is_err(), "no leader can exist");
    assert!(
        (Duration::from_millis(250)..=Duration::from_millis(400)).contains(&elapsed),
        "the redirect loop waits out the 300 ms deadline and no more: {elapsed:?}"
    );
}

#[test]
#[should_panic(expected = "leader-based consensus")]
fn hosting_entities_without_consensus_panics_at_construction() {
    // Only `MembershipMode::Leader` builds the Raft engine shards elect through.
    // Without it every call would loop on NotLeader, so hosting refuses outright.
    let sim = Simulation::new(1);
    let _ = SimNetwork::new(&sim).join(A).entities::<Account>(config());
}

#[test]
fn a_call_during_failover_is_absorbed_by_the_redirect() {
    // §5.2, E13, E14: a read issued as the shard leader crashes, from a node whose
    // cache is cold, waits out the election in the bounded redirect rather than
    // surfacing NotLeader; the writer, whose cache named the crashed leader,
    // reads the committed balance too.
    let sim = Simulation::new(3);
    let (net, systems, hosts) = cluster::<Account>(&sim, config());
    let key = "account/13";
    let (leader, rest) = leader_and_rest(&systems, &hosts, key);
    let (writer, reader) = (&hosts[rest[0]], &hosts[rest[1]]);
    let deposit = ask(writer, key, Deposit { cents: 400 }, secs(5));
    assert_eq!(drive(&sim, secs(8), deposit), Ok(400));

    net.crash(systems[leader].node());
    let cold = drive(&sim, secs(12), ask(reader, key, ReadBalance, secs(11)));
    assert_eq!(cold, Ok(400), "the call during failover succeeded");
    let warm = drive(&sim, secs(10), ask(writer, key, ReadBalance, secs(9)));
    assert_eq!(warm, Ok(400), "committed state survived the leader crash");
}

#[test]
fn an_activator_read_on_a_fresh_leader_serves_the_committed_journal() {
    // §7: a fresh leader's store may miss committed records and hold undecided
    // ones, so the non-activating read first recovers its floor (entity-storage §5),
    // then returns exactly the committed sequence, activating nothing.
    let sim = Simulation::new(5);
    let (net, systems, hosts) = cluster::<Account>(&sim, config());
    let key = "account/9";
    let (leader, rest) = leader_and_rest(&systems, &hosts, key);
    let caller = hosts[rest[0]].clone();
    for cents in [1, 2, 3] {
        let committed = drive(&sim, secs(8), ask(&caller, key, Deposit { cents }, secs(5)));
        assert!(committed.is_ok(), "deposit of {cents}: {committed:?}");
    }
    net.crash(systems[leader].node());
    sim.run_for(secs(6));

    let events = drive(&sim, secs(30), async move {
        loop {
            // Retried while the shard elects or the floor recovery outlives a read.
            if let Ok(history) = caller.entity(key).events(Seq::ZERO, 16).await
                && !history.events.is_empty()
            {
                return history.events;
            }
        }
    });
    let deposits: Vec<(u64, u64)> = events
        .iter()
        .map(|(seq, event)| match event {
            Ledger::Deposited(n) => (seq.value(), *n),
            Ledger::Withdrew(n) => panic!("no withdrawal was committed: {n}"),
        })
        .collect();
    assert_eq!(deposits, vec![(1, 1), (2, 2), (3, 3)]);
}

#[test]
fn a_graceful_handoff_moves_shard_leadership_without_an_election_timeout() {
    // entity-storage §5.2: a departing node hands its shards to caught-up replicas, so a
    // rolling restart waits out no election timeouts. Hosted through an
    // `EntityNode` per node, since the handoff covers the types a node hosts.
    let sim = Simulation::new(11);
    let net = leader_net(&sim);
    let systems = [net.join(A), net.join(B), net.join(C)];
    sim.run_for(secs(2));
    let nodes: Vec<EntityNode<SimNode>> = systems.iter().map(|s| s.entity_node()).collect();
    let hosts: Vec<Entities<Account>> = nodes.iter().map(|n| n.entities(config())).collect();
    sim.run_for(secs(3));
    let key = "account/handoff";
    // A handoff goes only to a replica that holds the leader's last entry.
    let deposit = ask(&hosts[0], key, Deposit { cents: 640 }, secs(5));
    assert_eq!(drive(&sim, secs(8), deposit), Ok(640));

    let (leader, _) = leader_and_rest(&systems, &hosts, key);
    let before = systems[leader].node();
    let departing = nodes[leader].clone();
    // Far less than an election timeout, so only the handoff can move leadership.
    let outstanding = drive(&sim, secs(3), async move {
        departing.transfer_all_leadership().await
    });
    assert_eq!(outstanding, 0, "every led shard found a successor");
    let after = hosts.iter().find_map(|g| g.leader(key)).expect("a leader");
    assert_ne!(after, before, "leadership left the departing node");

    let balance = drive(&sim, secs(10), ask(&hosts[0], key, ReadBalance, secs(9)));
    assert_eq!(balance, Ok(640), "the handoff lost nothing (E14)");
}

#[test]
fn growing_the_cluster_rebalances_a_compacted_shard_by_snapshot() {
    // entity-storage §6, §7, §8: ninety deposits compact the shard's Raft log. When two
    // nodes join, the allocator moves the shard onto them in place, and since the
    // prefix is gone the leader catches a new replica up by InstallSnapshot. The
    // new node agrees on the allocation, reads the exact balance, and writes (E14).
    let sim = Simulation::new(13);
    let (net, systems, hosts) = cluster::<Account>(&sim, config());
    let key = "account/42";
    let acct = hosts[0].entity(key);
    let total = drive(&sim, secs(40), async move {
        for _ in 0..90 {
            acct.ask(Deposit { cents: 1 }).await?;
        }
        acct.ask(ReadBalance).await
    });
    assert_eq!(total, Ok(90));

    let [gd, _ge] = grow(&sim, &net, &systems);
    sim.run_for(secs(12));
    let replicas = hosts[0].replicas(key);
    assert!(
        replicas.contains(&D) || replicas.contains(&E),
        "the shard rebalanced onto a new node: {replicas:?}",
    );
    assert_eq!(gd.replicas(key), replicas, "the new node agrees");

    let balance = drive(&sim, secs(12), ask(&gd, key, ReadBalance, secs(11)));
    assert_eq!(
        balance,
        Ok(90),
        "the new replica serves the compacted state"
    );
    let deposit = drive(
        &sim,
        secs(12),
        ask(&gd, key, Deposit { cents: 10 }, secs(11)),
    );
    assert_eq!(deposit, Ok(100), "and accepts writes");
}

#[test]
fn shrinking_the_cluster_moves_shards_off_a_removed_node() {
    // entity-storage §6, §7: when a node leaves the control quorum, the allocator moves
    // its shards onto survivors at the same replication factor, and the shard's
    // surviving quorum carries the committed value (E14).
    let sim = Simulation::new(11);
    let net = leader_net(&sim);
    let founders: Vec<SimNode> = [A, B, C, D, E].iter().map(|&n| net.join(n)).collect();
    sim.run_for(secs(2));
    let hosts: Vec<Entities<Account>> = founders.iter().map(|s| s.entities(config())).collect();
    // The control quorum starts as A, B, C; D and E must join it to hold shards.
    add_control_voter(&sim, &founders, D);
    add_control_voter(&sim, &founders, E);
    sim.run_for(secs(8));

    let key = "account/42";
    let deposit = ask(&hosts[0], key, Deposit { cents: 700 }, secs(5));
    assert_eq!(drive(&sim, secs(8), deposit), Ok(700));
    let before = hosts[0].replicas(key);
    // Only a replica hosts the shard's consensus group, so ask every node.
    let shard_leader = hosts.iter().find_map(|g| g.leader(key)).expect("a leader");
    let victim = *before
        .iter()
        .find(|n| **n != shard_leader)
        .expect("a non-leader replica");

    let control = founders
        .iter()
        .find(|s| s.leader() == Some(s.node()))
        .cloned()
        .expect("a control leader");
    let removed = drive(
        &sim,
        secs(15),
        async move { control.remove_voter(victim).await },
    );
    assert_eq!(removed, Ok(()), "the victim left the control quorum");
    sim.run_for(secs(10));

    // Read through a survivor: the victim leaves the map group too, so its own
    // view of the map stops where it left.
    let survivor = founders
        .iter()
        .position(|s| s.node() != victim)
        .expect("a survivor");
    let after = hosts[survivor].replicas(key);
    assert!(
        !after.contains(&victim),
        "the victim left the shard: {after:?}"
    );
    assert_eq!(
        after.len(),
        before.len(),
        "the shard kept its replication factor"
    );
    let balance = drive(
        &sim,
        secs(12),
        ask(&hosts[survivor], key, ReadBalance, secs(11)),
    );
    assert_eq!(balance, Ok(700));
}

#[test]
fn committed_writes_survive_a_rebalance_that_replaces_their_original_replicas() {
    // entity-storage §6, E14: a migration moves a shard's entity data onto the target set
    // before the map flips, so once it flips, crashing every replica that left
    // loses nothing, and the new set takes writes.
    let sim = Simulation::new(17);
    let (net, systems, hosts) = cluster::<Account>(&sim, config());
    let keys = ["account/42", "account/7", "account/13", "account/99"];
    for key in keys {
        let deposit = ask(&hosts[0], key, Deposit { cents: 900 }, secs(5));
        assert_eq!(drive(&sim, secs(8), deposit), Ok(900), "{key}");
    }
    let before: Vec<Vec<NodeId>> = keys.iter().map(|k| hosts[0].replicas(*k)).collect();

    let [gd, _ge] = grow(&sim, &net, &systems);
    // `replicas` reports the current set, which moves only when the flip commits.
    let mut moved = None;
    for _ in 0..40 {
        moved = keys.iter().enumerate().find_map(|(i, key)| {
            let now = hosts[0].replicas(*key);
            (!now.is_empty() && before[i].iter().any(|n| !now.contains(n))).then_some((i, now))
        });
        if moved.is_some() {
            break;
        }
        sim.run_for(Duration::from_millis(500));
    }
    let (i, after) = moved.expect("some shard migrated off a founding replica");
    let departed: Vec<NodeId> = before[i]
        .iter()
        .copied()
        .filter(|n| !after.contains(n))
        .collect();
    for node in &departed {
        net.crash(*node);
    }
    sim.run_for(secs(6));

    let acct = gd.entity(keys[i]);
    let outcome = drive(&sim, secs(15), async move {
        let read = acct.ask_timeout(ReadBalance, secs(7)).await?;
        let write = acct.ask_timeout(Deposit { cents: 100 }, secs(7)).await?;
        Ok::<_, EntityError>((read, write))
    });
    assert_eq!(outcome, Ok((900, 1000)), "departed: {departed:?}");
}

#[test]
fn storage_distributes_and_non_replicas_still_route() {
    // entity-storage §6, E13: five nodes, R = 3, so two nodes hold no data for the shard,
    // yet route to it and read the same durable balance as its replicas.
    let sim = Simulation::new(7);
    let mut raft = RaftConfig::new(vec![A, B, C, D, E]);
    raft.election_timeout = Duration::from_millis(500);
    raft.heartbeat_interval = Duration::from_millis(100);
    let net = SimNetwork::new(&sim).leader(swim_config(), raft, DowningPolicy::Conservative);
    let systems: Vec<SimNode> = [A, B, C, D, E].iter().map(|&n| net.join(n)).collect();
    sim.run_for(secs(2));
    let cfg = EntityConfig {
        shards: 1,
        replication_factor: 3,
        ..config()
    };
    let hosts: Vec<Entities<Account>> = systems.iter().map(|s| s.entities(cfg.clone())).collect();
    sim.run_for(secs(3));

    let key = "account/replicated";
    let replicas = hosts[0].replicas(key);
    assert_eq!(
        replicas.len(),
        3,
        "the shard lives on R replicas, not all five"
    );
    let outsider = systems
        .iter()
        .position(|s| !replicas.contains(&s.node()))
        .expect("two nodes do not replicate the shard");
    let deposit = ask(&hosts[outsider], key, Deposit { cents: 700 }, secs(5));
    assert_eq!(drive(&sim, secs(8), deposit), Ok(700));

    for (i, g) in hosts.iter().enumerate() {
        let balance = drive(&sim, secs(8), ask(g, key, ReadBalance, secs(7)));
        assert_eq!(balance, Ok(700), "node {i} reads the durable balance");
    }
}

#[test]
fn quorum_loss_is_contained_to_its_shard_others_keep_serving() {
    // E11, entity-storage §10: kill both followers of shard X, so its live leader loses
    // quorum, while shard Y keeps one. X's active entity pauses with Unavailable
    // rather than fork; Y's commits in the same run.
    let sim = Simulation::new(7);
    let net = leader_net(&sim);
    let systems: Vec<SimNode> = [A, B, C, D, E].iter().map(|&n| net.join(n)).collect();
    sim.run_for(secs(2));
    let cfg = EntityConfig {
        shards: 8,
        replication_factor: 3,
        ..config()
    };
    let hosts: Vec<Entities<Account>> = systems.iter().map(|s| s.entities(cfg.clone())).collect();
    // Shards spread over the control voters, so D and E must join them.
    add_control_voter(&sim, &systems, D);
    add_control_voter(&sim, &systems, E);
    sim.run_for(secs(6));

    // A representative key, replica set, and leader per shard.
    let mut shards: BTreeMap<u32, (String, Vec<NodeId>, NodeId)> = BTreeMap::new();
    for i in 0..80 {
        let key = format!("account/{i}");
        let index = shard_for(Account::ENTITY_TYPE, &key, 8).index;
        let replicas = hosts[0].replicas(&key);
        if !shards.contains_key(&index)
            && let Some(leader) = hosts[0].leader(&key)
            && replicas.len() == 3
            && replicas.contains(&leader)
        {
            shards.insert(index, (key, replicas, leader));
        }
    }
    let ((xkey, xleader), (ykey, yleader), victims) = shards
        .values()
        .find_map(|(xkey, xreplicas, xleader)| {
            let followers: Vec<NodeId> =
                xreplicas.iter().copied().filter(|n| n != xleader).collect();
            let victims = [followers[0], followers[1]];
            shards
                .values()
                .find(|(ykey, yreplicas, yleader)| {
                    ykey != xkey
                        && !victims.contains(yleader)
                        && yreplicas.iter().filter(|n| !victims.contains(n)).count() >= 2
                })
                .map(|(ykey, _, yleader)| {
                    ((xkey.clone(), *xleader), (ykey.clone(), *yleader), victims)
                })
        })
        .expect("a shard X to isolate and a shard Y that keeps quorum");
    let on = |node: NodeId| &hosts[systems.iter().position(|s| s.node() == node).unwrap()];

    for (node, key, cents) in [(xleader, &xkey, 100), (yleader, &ykey, 200)] {
        let committed = drive(
            &sim,
            secs(8),
            ask(on(node), key.clone(), Deposit { cents }, secs(5)),
        );
        assert!(
            committed.is_ok(),
            "baseline commit for {key}: {committed:?}"
        );
    }
    for v in victims {
        net.crash(v);
    }
    sim.run_for(secs(2));

    let x = drive(
        &sim,
        secs(13),
        ask(on(xleader), xkey, Deposit { cents: 9 }, secs(12)),
    );
    assert!(
        matches!(x, Err(EntityError::Unavailable(_))),
        "the isolated shard pauses with Unavailable, got {x:?}",
    );
    let y = drive(
        &sim,
        secs(9),
        ask(on(yleader), ykey, Deposit { cents: 5 }, secs(8)),
    );
    assert_eq!(y, Ok(205), "a bystander shard keeps serving");
}

#[test]
fn concurrent_counter_entity_is_linearizable_across_failover() {
    // E1, E2, E13, E14: clients on the two survivors call one counter while its
    // shard leader crashes; a double-applied or lost write breaks linearizability.
    // The clients avoid the crashed leader on purpose: reads are served from the
    // leader's memory without a lease, so an isolated old leader may serve a stale
    // read to a co-located client (§7 promises only that relaxed read).
    scenario_sweep(
        "clustered-entities/counter-failover",
        sweep_seeds(0..16),
        |seed| {
            let sim = Simulation::new(seed);
            let (net, systems, hosts) = cluster::<NodeCounter>(&sim, config());
            let key = "counter/0";
            let (leader, rest) = leader_and_rest(&systems, &hosts, key);
            let history = History::new();
            for &i in &rest {
                let entropy = systems[0].entropy().clone();
                let client =
                    counter_client(hosts[i].entity(key), history.clone(), entropy, secs(8));
                sim.spawner().launch(Box::pin(client));
            }
            crash_mid_traffic(&sim, &net, &systems, systems[leader].node());
            sim.run_for(secs(30));
            if let Err(verdict) = check_linearizable(&history) {
                panic!("seed {seed}: not linearizable across failover: {verdict}");
            }
        },
    );
}

#[test]
fn many_entities_collapse_onto_a_bounded_set_of_shards() {
    // E7, entity-storage §4, §6: names map onto the fixed shard set, never a group per
    // entity, and every node reports the same committed replica set for each.
    let sim = Simulation::new(1);
    let (_net, _systems, hosts) = cluster::<Account>(&sim, config());
    let mut shards = BTreeSet::new();
    let mut replica_sets = BTreeSet::new();
    for i in 0..300 {
        let key = format!("account/{i}");
        shards.insert(shard_for(Account::ENTITY_TYPE, &key, 2).index);
        let replicas = hosts[0].replicas(&key);
        assert!(!replicas.is_empty(), "{key}'s shard has an allocation");
        assert!(
            hosts.iter().all(|g| g.replicas(&key) == replicas),
            "every node agrees on {key}'s replica set",
        );
        replica_sets.insert(replicas);
    }
    assert!(shards.len() <= 2, "300 entities on two shards: {shards:?}");
    assert!(
        replica_sets.len() <= 2,
        "replica sets bounded by the shard count"
    );
}

#[test]
fn activations_and_writes_leave_the_shard_map_unchanged() {
    // E8, E9, entity-storage §4, §6: the shard map changes only on cluster events, so a
    // burst of fresh activations and writes leaves its allocation and leaders as
    // they were.
    let sim = Simulation::new(2);
    let (_net, _systems, hosts) = cluster::<Account>(&sim, config());
    let keys: Vec<String> = (0..40).map(|i| format!("account/{i}")).collect();
    let map = |hosts: &[Entities<Account>]| -> Vec<(Vec<NodeId>, Option<NodeId>)> {
        keys.iter()
            .map(|k| (hosts[0].replicas(k), hosts[0].leader(k)))
            .collect()
    };
    let before = map(&hosts);

    let (g, probes) = (hosts[0].clone(), keys.clone());
    let total: i64 = drive(&sim, secs(20), async move {
        let mut sum = 0;
        for key in probes {
            if let Ok(v) = g.entity(key).ask(Deposit { cents: 1 }).await {
                sum += v;
            }
        }
        sum
    });
    assert_eq!(total, 40, "every fresh entity activated and committed");
    assert_eq!(map(&hosts), before, "no activation or write moved the map");
}

// Two events per command whose fold keeps `a == b`: a read that ever sees them
// differ proves a torn batch (entity-storage §3.1, entity §6).

#[derive(Default)]
struct Pair;

#[derive(Default, Serialize, Deserialize)]
struct PairState {
    a: i64,
    b: i64,
}

#[derive(Serialize, Deserialize)]
enum PairEvent {
    IncA,
    IncB,
}

impl Entity for Pair {
    type System = SimNode;
    type State = PairState;
    type Event = PairEvent;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.Pair";

    fn apply(state: &mut PairState, event: &PairEvent) {
        match event {
            PairEvent::IncA => state.a += 1,
            PairEvent::IncB => state.b += 1,
        }
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Bump>();
        r.accept::<ReadPair>();
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Bump;
impl Message for Bump {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.Bump");
}
impl EntityHandler<Bump> for Pair {
    async fn handle(&self, _: &PairState, _: Bump, _: &EntityCtx<Self>) -> (Vec<PairEvent>, ()) {
        (vec![PairEvent::IncA, PairEvent::IncB], ())
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct ReadPair;
impl Message for ReadPair {
    type Reply = (i64, i64);
    const MANIFEST: Manifest = Manifest::new("test.ReadPair");
}
impl EntityHandler<ReadPair> for Pair {
    async fn handle(
        &self,
        state: &PairState,
        _: ReadPair,
        _: &EntityCtx<Self>,
    ) -> (Vec<PairEvent>, (i64, i64)) {
        (vec![], (state.a, state.b))
    }
}

#[test]
fn a_multi_event_command_commits_atomically_across_failover() {
    scenario_sweep(
        "clustered-entities/atomic-commit-failover",
        sweep_seeds(0..12),
        |seed| {
            let sim = Simulation::new(seed);
            let (net, systems, hosts) = cluster::<Pair>(&sim, config());
            let key = "pair/0";
            let (leader, rest) = leader_and_rest(&systems, &hosts, key);
            let torn = Arc::new(Mutex::new(Vec::<(i64, i64)>::new()));
            for &i in &rest {
                let pair = hosts[i].entity(key);
                let torn = Arc::clone(&torn);
                let entropy = systems[0].entropy().clone();
                sim.spawner().launch(Box::pin(async move {
                    for _ in 0..8 {
                        if entropy.next_u64().is_multiple_of(2) {
                            let _ = pair.ask_timeout(Bump, secs(8)).await;
                        } else if let Ok((a, b)) = pair.ask_timeout(ReadPair, secs(8)).await
                            && a != b
                        {
                            torn.lock().unwrap().push((a, b));
                        }
                    }
                }));
            }
            crash_mid_traffic(&sim, &net, &systems, systems[leader].node());
            sim.run_for(secs(30));
            let torn = torn.lock().unwrap();
            assert!(torn.is_empty(), "seed {seed}: torn reads {torn:?}");
        },
    );
}

/// §5.2: a client in none of the shard's groups cannot see that a leader died,
/// so the failed call is all that tells it to forget the host it cached. The
/// call that failed is not run again: its outcome is unknown.
#[test]
fn a_client_forgets_the_host_of_a_dead_node() {
    let sim = Simulation::new(29);
    let (net, systems, hosts) = cluster::<Account>(&sim, config());
    let outsider = net.join(D);
    sim.run_for(secs(3));
    let client = outsider
        .entities_client::<Account>(Account::ENTITY_TYPE)
        .expect("an activator gossiped in");
    let key = "account/orphan";
    let deposit = |cents| ask(&client, key, Deposit { cents }, secs(5));
    assert_eq!(drive(&sim, secs(8), deposit(10)), Ok(10));
    assert!(client.is_cached(key));

    let (leader, _) = leader_and_rest(&systems, &hosts, key);
    net.crash(systems[leader].node());
    sim.run_for(secs(10));
    let failed = drive(&sim, secs(8), deposit(1));
    assert!(matches!(failed, Err(EntityError::Call(_))), "{failed:?}");
    assert_eq!(drive(&sim, secs(8), deposit(5)), Ok(15));
}
