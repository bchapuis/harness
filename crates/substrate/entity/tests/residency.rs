//! Idle-eviction residency on the `Local` level (entity §8): an entity touched
//! just slower than its idle window stays resident once it has come back soon
//! after one eviction, the window stops growing at `idle_after_max`, and a
//! batch activated together spreads its evictions over the jitter.

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor::ActorSystem;
use actor::LocalConfig;
use actor::LocalSystem;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::EntityConfig;
use entity::EntityEvent;
use entity::EntityExt;

use support::Add;
use support::CounterEntity;

fn local(seed: u64) -> (Simulation, Recorder, SimSystem) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            events: Arc::new(recorder.clone()),
            ..LocalConfig::default()
        },
    );
    (sim, recorder, system)
}

fn count(recorder: &Recorder, pred: impl Fn(&EntityEvent) -> bool) -> usize {
    recorder
        .events()
        .iter()
        .filter(|e| e.as_app::<EntityEvent>().is_some_and(&pred))
        .count()
}

fn activated(e: &EntityEvent) -> bool {
    matches!(e, EntityEvent::Activated { .. })
}

fn deactivated(e: &EntityEvent) -> bool {
    matches!(e, EntityEvent::Deactivated { .. })
}

/// Touch one entity `touches` times, `period` apart, and count its activations.
fn touched_every(seed: u64, config: EntityConfig, period: Duration, touches: usize) -> usize {
    let (sim, recorder, system) = local(seed);
    let counters = system.entities::<CounterEntity>(config);
    let clock = system.clone();
    sim.block_on(async move {
        for _ in 0..touches {
            counters
                .entity("c/0")
                .ask(Add(1))
                .await
                .expect("add commits");
            clock.sleep(period).await;
        }
    });
    count(&recorder, activated)
}

/// §8: touched every `idle_after + ε`, the entity is evicted once, comes back
/// within the window it just ran under, gets twice that window, and stays.
#[test]
fn an_entity_touched_just_slower_than_its_window_stays_resident() {
    let idle_after = Duration::from_secs(10);
    let config = EntityConfig {
        idle_after,
        idle_jitter: 0.0,
        ..EntityConfig::default()
    };
    let period = idle_after + Duration::from_millis(500);
    assert_eq!(
        touched_every(1, config, period, 20),
        2,
        "one eviction teaches the window, then twenty touches find it resident",
    );
}

/// The same under the defaults, jitter included: no seed reloads it on every
/// touch, and none more than once.
#[test]
fn under_the_defaults_a_steady_caller_reloads_at_most_once() {
    let config = EntityConfig::default();
    let period = config.idle_after + Duration::from_secs(1);
    for seed in 0..8 {
        let activations = touched_every(seed, config.clone(), period, 12);
        assert!(
            (1..=2).contains(&activations),
            "seed {seed}: {activations} activations for 12 touches",
        );
    }
}

/// §8: the window stops at `idle_after_max`, so a caller slower than the cap
/// reloads the entity on every touch, as it would without growth.
#[test]
fn the_window_stops_growing_at_idle_after_max() {
    let config = EntityConfig {
        idle_after: Duration::from_secs(10),
        idle_after_max: Duration::from_secs(20),
        idle_jitter: 0.0,
        ..EntityConfig::default()
    };
    assert_eq!(
        touched_every(2, config, Duration::from_secs(25), 6),
        6,
        "every touch past the cap finds the entity hibernated",
    );
}

/// §8: a name that comes back after more than its last window starts again
/// from `idle_after`: it is evicted at `idle_after`, not at a grown window.
#[test]
fn a_late_return_starts_again_from_idle_after() {
    let idle_after = Duration::from_secs(10);
    let config = EntityConfig {
        idle_after,
        idle_jitter: 0.0,
        ..EntityConfig::default()
    };
    let (sim, recorder, system) = local(3);
    let counters = system.entities::<CounterEntity>(config);
    let clock = system.clone();
    sim.block_on(async move {
        // Evicted at 10 s, back at 10.5 s: the second window is 20 s.
        counters.entity("c/0").ask(Add(1)).await.expect("add");
        clock.sleep(Duration::from_millis(10_500)).await;
        counters.entity("c/0").ask(Add(1)).await.expect("add");
        // Evicted at 30.5 s, back long after: the third window is 10 s again.
        clock.sleep(Duration::from_secs(100)).await;
        counters.entity("c/0").ask(Add(1)).await.expect("add");
    });
    let before = count(&recorder, deactivated);
    sim.run_for(Duration::from_millis(10_100));
    assert_eq!(count(&recorder, activated), 3);
    assert_eq!(
        count(&recorder, deactivated),
        before + 1,
        "the third activation runs under the base window",
    );
}

/// §8: a batch activated on one tick, as after a failover or a burst, does
/// not evict on one tick: the jitter spreads it over `idle_jitter` of the
/// window, and no entity evicts before its window.
#[test]
fn a_batch_activated_together_spreads_its_evictions() {
    const BATCH: usize = 64;
    let idle_after = Duration::from_secs(10);
    let config = EntityConfig {
        idle_after,
        idle_jitter: 0.25,
        ..EntityConfig::default()
    };
    let (sim, recorder, system) = local(4);
    let counters = system.entities::<CounterEntity>(config);
    sim.block_on(async move {
        let adds = (0..BATCH).map(|i| {
            let entity = counters.entity(format!("c/{i}"));
            async move { entity.ask(Add(1)).await.expect("add") }
        });
        futures::future::join_all(adds).await;
    });
    assert_eq!(count(&recorder, activated), BATCH);

    sim.run_for(idle_after - Duration::from_millis(1));
    assert_eq!(
        count(&recorder, deactivated),
        0,
        "none evicts before its window"
    );

    // Step through the jitter span, 100 ms at a time.
    let step = Duration::from_millis(100);
    let mut per_step = Vec::new();
    let mut seen = 0;
    for _ in 0..26 {
        sim.run_for(step);
        let now = count(&recorder, deactivated);
        per_step.push(now - seen);
        seen = now;
    }
    assert_eq!(
        seen, BATCH,
        "every entity evicts within the jittered window"
    );
    let busiest = per_step.iter().copied().max().unwrap_or(0);
    let ticks = per_step.iter().filter(|&&n| n > 0).count();
    assert!(
        busiest <= BATCH / 4 && ticks >= 10,
        "evictions spread: at most {busiest} per step over {ticks} steps ({per_step:?})",
    );
}
