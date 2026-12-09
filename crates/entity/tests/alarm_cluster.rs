//! Durable alarms on the clustered `Quorum` tier (facets §5.5): an alarm fires
//! with no caller after the leader that armed it crashes, and after a split
//! moves its entity. `alarm_index.rs` covers each mechanism alone.

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor_cluster::DowningPolicy;
use actor_core::NodeId;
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
use entity::EntityName;
use entity::cluster::AlarmIndex;
use entity::cluster::alarm_index::AllPending;
use entity::cluster::alarm_index::DueBefore;
use entity::cluster::alarm_index::index_key;
use entity::cluster::shard_for;

use support::drive;
use support::timer::Arm;
use support::timer::ReadFired;
use support::timer::TIMER_TYPE;

type Timer = support::timer::Timer<SimNode>;
type Indexes = Vec<Entities<AlarmIndex<SimNode>>>;

const A: NodeId = NodeId::new(1);
const B: NodeId = NodeId::new(2);
const C: NodeId = NodeId::new(3);

/// Three nodes, each hosting the `AlarmIndex` and the `Timer` wired to it.
fn cluster(
    sim: &Simulation,
    shards: usize,
) -> (SimNetwork, Vec<Entities<Timer>>, Indexes, Recorder) {
    let recorder = Recorder::new();
    let net = SimNetwork::new(sim)
        .with_leader(
            swim_config(),
            raft_config(vec![A, B, C]),
            DowningPolicy::Conservative,
        )
        .with_events(Arc::new(recorder.clone()));
    let systems = [net.join(A), net.join(B), net.join(C)];
    sim.run_for(Duration::from_secs(2)); // elect the control-plane leader
    let cfg = EntityConfig {
        shards,
        idle_after: Duration::from_secs(600),
        snapshot_every: 8,
        ..EntityConfig::default()
    };
    let indexes: Indexes = systems
        .iter()
        .map(|s| s.entities::<AlarmIndex<SimNode>>(cfg.clone()))
        .collect();
    let timers = systems
        .iter()
        .zip(&indexes)
        .map(|(s, idx)| {
            s.entity_node()
                .alarm_index(idx.clone())
                .entities::<Timer>(cfg.clone())
        })
        .collect();
    sim.run_for(Duration::from_secs(3)); // elect each shard group's leader
    (net, timers, indexes, recorder)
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
/// the driver's sweep are seed-dependent; the fire must hold for each.
#[test]
fn alarm_fires_callerlessly_after_a_leader_crash() {
    const SHARDS: usize = 2;
    scenario_sweep("alarm-cluster/leader-crash", sweep_seeds(0..24), |seed| {
        let sim = Simulation::new(seed);
        let (net, timers, indexes, _) = cluster(&sim, SHARDS);
        let key = "t/7";
        let target = EntityName::new(TIMER_TYPE, key);
        let index_on = |node: usize| {
            let shard = shard_for(TIMER_TYPE, key, SHARDS).index as usize;
            indexes[node].entity(index_key(TIMER_TYPE, shard))
        };

        arm(&sim, &timers[0], key);
        let pending = drive(&sim, Duration::from_secs(3), {
            let idx = index_on(1);
            async move { idx.ask(AllPending).await.expect("index read") }
        });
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
        let after = drive(&sim, Duration::from_secs(3), {
            let idx = index_on(survivor);
            async move {
                idx.ask(DueBefore { before: u64::MAX })
                    .await
                    .expect("index read")
            }
        });
        assert!(!after.contains(&target), "still indexed: {after:?}");
        assert_eq!(fired(&sim, &timers[survivor], key, (6, 5)), 1);
    });
}

/// Storage §8: after a split moves about half the entities to a child, the
/// child's driver fires them from its index, and the parent's clears the stale
/// entries it inherited.
#[test]
fn an_alarm_fires_after_a_split_moves_its_entity() {
    let sim = Simulation::new(7);
    let (_net, timers, _, recorder) = cluster(&sim, 1);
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
