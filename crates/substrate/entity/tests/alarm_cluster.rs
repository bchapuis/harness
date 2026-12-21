//! Durable alarms on the clustered `Quorum` level (entity-facets §5.4): an alarm fires
//! with no caller after the leader that armed it crashes, and after a split
//! moves its entity. `alarm_index.rs` covers each mechanism alone.

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_simulation::Recorder;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::raft_config;
use actor_simulation::scenario_sweep;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityId;
use entity::testing::indexed_alarms;

use support::drive;
use support::timer::Arm;
use support::timer::ReadFired;
use support::timer::TIMER_TYPE;

type Timer = support::timer::Timer<SimNode>;

const A: NodeId = NodeId::new(1);
const B: NodeId = NodeId::new(2);
const C: NodeId = NodeId::new(3);

/// Three nodes, each hosting the `Timer` and, on its account, the alarm index.
fn cluster(sim: &Simulation, shards: usize) -> (SimNetwork, Vec<Entities<Timer>>, Recorder) {
    cluster_idling(sim, shards, 600)
}

/// [`cluster`], an activation hibernating once idle for `idle_secs`.
fn cluster_idling(
    sim: &Simulation,
    shards: usize,
    idle_secs: u64,
) -> (SimNetwork, Vec<Entities<Timer>>, Recorder) {
    let recorder = Recorder::new();
    let net = SimNetwork::new(sim)
        .leader(
            swim_config(),
            raft_config(vec![A, B, C]),
            DowningPolicy::Conservative,
        )
        .events(Arc::new(recorder.clone()));
    let systems = [net.join(A), net.join(B), net.join(C)];
    sim.run_for(Duration::from_secs(2)); // elect the control-plane leader
    let cfg = EntityConfig {
        shards,
        idle_after: Duration::from_secs(idle_secs),
        snapshot_every: 8,
        ..EntityConfig::default()
    };
    let timers = systems
        .iter()
        .map(|s| s.entities::<Timer>(cfg.clone()))
        .collect();
    sim.run_for(Duration::from_secs(3)); // elect each shard group's leader
    (net, timers, recorder)
}

fn arm(sim: &Simulation, timers: &Entities<Timer>, key: &str) {
    let g = timers.entity(key);
    drive(sim, Duration::from_secs(5), async move {
        g.ask(Arm { after_ms: 30_000 }).await.expect("arm commits")
    });
}

/// The committed fires, read within `timeout` under a `settle` window.
fn fired(
    sim: &Simulation,
    timers: &Entities<Timer>,
    key: &str,
    (settle, timeout): (u64, u64),
) -> u64 {
    let g = timers.entity(key);
    drive(sim, Duration::from_secs(settle), async move {
        g.ask_timeout(ReadFired, Duration::from_secs(timeout))
            .await
            .expect("read")
    })
}

/// Which survivor wins the re-election and where the deadline falls against
/// the driver's scan are seed-dependent; the fire must hold for each.
#[test]
fn alarm_fires_callerlessly_after_a_leader_crash() {
    const SHARDS: usize = 2;
    scenario_sweep("alarm-cluster/leader-crash", sweep_seeds(0..24), |seed| {
        let sim = Simulation::new(seed);
        let (net, timers, _) = cluster(&sim, SHARDS);
        let key = "t/7";
        let target = EntityId::new(TIMER_TYPE, key);
        let indexed = |node: usize| {
            let timers = timers[node].clone();
            drive(&sim, Duration::from_secs(3), async move {
                indexed_alarms(&timers, key).await.expect("index read")
            })
        };

        arm(&sim, &timers[0], key);
        let pending = indexed(1);
        assert!(pending.iter().any(|(n, _)| *n == target), "{pending:?}");

        let leader = timers[0].leader(key).expect("the shard elected a leader");
        let survivor = [A, B, C]
            .iter()
            .position(|&n| n != leader)
            .expect("a survivor");
        net.crash(leader);
        // Past re-election and the 30s deadline, with no caller.
        sim.run_for(Duration::from_secs(45));

        // Read through the index, which never re-activates the timer: only a
        // fire-and-consume clears the entry.
        let after = indexed(survivor);
        assert!(
            !after.iter().any(|(n, _)| *n == target),
            "still indexed: {after:?}"
        );
        assert_eq!(fired(&sim, &timers[survivor], key, (6, 5)), 1);
    });
}

/// entity-facets §5.4: a leader cut off from its replicas still believes it
/// leads, and its index still holds the deadline. It wakes nobody for it: each
/// wake would start work that can never commit.
#[test]
fn a_leader_without_a_quorum_wakes_no_entity() {
    let sim = Simulation::new(11);
    let (net, timers, recorder) = cluster(&sim, 1);
    let key = "t/cut";
    arm(&sim, &timers[0], key);
    let leader = timers[0].leader(key).expect("the shard elected a leader");
    let wakes = || {
        let events = recorder.events();
        let woken = events.iter().filter(|e| {
            matches!(e.as_app(), Some(EntityEvent::Activated { node, entity })
                if *node == leader && entity.key() == key)
        });
        woken.count()
    };
    let before = wakes();
    net.crash(leader);
    // The resident entity's own timer fires first, and its commit fails.
    sim.run_for(Duration::from_secs(90));
    assert_eq!(wakes(), before, "the cut-off leader woke it");
}

/// entity-storage §7: after a split moves about half the entities to a child, the
/// child's driver fires them from its index, and the parent's clears the stale
/// entries it inherited.
#[test]
fn an_alarm_fires_after_a_split_moves_its_entity() {
    let sim = Simulation::new(7);
    let (_net, timers, recorder) = cluster(&sim, 1);
    let keys: Vec<String> = (0..16).map(|i| format!("t/{i}")).collect();
    for key in &keys {
        arm(&sim, &timers[0], key);
    }

    timers[0].split_shard(0);
    let split = || {
        recorder.events().iter().any(|e| {
            matches!(
                e.as_app::<EntityEvent>(),
                Some(EntityEvent::ShardSplit { .. })
            )
        })
    };
    for _ in 0..60 {
        if split() {
            break;
        }
        sim.run_for(Duration::from_millis(500));
    }
    assert!(split(), "the split committed");

    sim.run_for(Duration::from_secs(45));
    for key in &keys {
        assert_eq!(fired(&sim, &timers[1], key, (8, 6)), 1, "{key}");
    }
}

/// entity-facets §5.4: the absorbed shard's index still holds the deadlines of
/// the entities that hibernated there, and nobody but the left shard's leader
/// can read them. No caller touches the entities: every fire is a commit of the
/// driver's making.
#[test]
fn an_alarm_of_a_hibernated_entity_fires_after_a_merge() {
    let sim = Simulation::new(13);
    let (_net, timers, recorder) = cluster_idling(&sim, 1, 2);
    timers[0].split_shard(0);
    sim.run_for(Duration::from_secs(10));
    let keys: Vec<String> = (0..16).map(|i| format!("t/{i}")).collect();
    for key in &keys {
        arm(&sim, &timers[0], key);
    }
    sim.run_for(Duration::from_secs(8));
    let count = |wanted: fn(&EntityEvent) -> bool| {
        let events = recorder.events();
        let seen = events.iter().filter_map(|e| e.as_app::<EntityEvent>());
        seen.filter(|e| wanted(e)).count()
    };
    let started = count(
        |e| matches!(e, EntityEvent::Activated { entity, .. } if entity.entity_type() == TIMER_TYPE),
    );
    let ended = count(
        |e| matches!(e, EntityEvent::Deactivated { entity, .. } if entity.entity_type() == TIMER_TYPE),
    );
    assert_eq!(started, ended, "every timer hibernated");

    timers[0].merge_shards(0);
    sim.run_for(Duration::from_secs(10));
    assert!(count(|e| matches!(e, EntityEvent::ShardMerged { .. })) > 0);
    sim.run_for(Duration::from_secs(40));
    let commits = count(
        |e| matches!(e, EntityEvent::Committed { entity, .. } if entity.entity_type() == TIMER_TYPE),
    );
    assert_eq!(commits, 2 * keys.len(), "one arm and one fire each");
}
