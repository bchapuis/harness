//! Idle-eviction residency on the `Local` level (entity §8): an entity touched
//! just slower than its idle window stays resident once it has come back soon
//! after one eviction, the window stops growing at `idle_after_max`, and a
//! batch activated together spreads its evictions over the jitter.

mod support;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxError;
use actor::LocalConfig;
use actor::LocalSystem;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityHandler;
use entity::HookCtx;
use entity::Seq;

use support::Add;
use support::CounterEntity;
use support::CounterEvent;
use support::CounterState;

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

/// How many more times `Flaky` refuses to activate. One test uses it.
static REFUSALS: AtomicUsize = AtomicUsize::new(5);

/// A counter whose first activations fail.
#[derive(Default)]
struct Flaky;

impl Entity for Flaky {
    type System = SimSystem;
    type State = CounterState;
    type Event = CounterEvent;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.Flaky";

    fn apply(state: &mut CounterState, event: &CounterEvent) {
        let CounterEvent::Added(d) = event;
        state.value += *d;
    }

    async fn on_activate(&mut self, _ctx: &HookCtx<Self>) -> Result<(), BoxError> {
        let left = REFUSALS.load(Ordering::Relaxed);
        if left > 0 {
            REFUSALS.store(left - 1, Ordering::Relaxed);
            return Err("not yet".into());
        }
        Ok(())
    }
}

impl EntityHandler<Add> for Flaky {
    async fn handle(
        &self,
        state: &CounterState,
        msg: Add,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<CounterEvent>, i64) {
        (vec![CounterEvent::Added(msg.0)], state.value + msg.0)
    }
}

/// §8: the window grows from an activation that ended too early, and one that
/// never began did not end. A caller retrying a failing hook must not leave the
/// entity resident for `idle_after_max` once it works.
#[test]
fn an_activation_that_failed_does_not_grow_the_window() {
    let idle_after = Duration::from_secs(10);
    let config = EntityConfig {
        idle_after,
        idle_jitter: 0.0,
        ..EntityConfig::default()
    };
    let (sim, recorder, system) = local(5);
    let flaky = system.entities::<Flaky>(config);
    sim.block_on(async move { while flaky.entity("f/0").ask(Add(1)).await.is_err() {} });
    assert_eq!(REFUSALS.load(Ordering::Relaxed), 0);
    assert_eq!(count(&recorder, activated), 1);
    sim.run_for(idle_after + Duration::from_millis(100));
    assert_eq!(count(&recorder, deactivated), 1);
}

/// The floors kept for reads of hibernated names are bounded, and which one goes
/// is the same on every run: a simulation that replays a seed must meet the same
/// waits.
#[test]
fn a_full_table_of_read_floors_drops_the_same_ones_on_every_run() {
    let waits = || {
        let config = EntityConfig {
            host_cache_capacity: 16,
            ..EntityConfig::default()
        };
        let (sim, _, system) = local(6);
        let counters = system.entities::<CounterEntity>(config);
        let clock = system.clone();
        sim.block_on(async move {
            let mut waits = Vec::new();
            for key in (0..32).chain(0..32) {
                let started = clock.now();
                let entity = counters.entity(format!("c/{key}"));
                entity.events(Seq::ZERO, 1).await.expect("an empty history");
                waits.push(clock.now().duration_since(started));
            }
            waits
        })
    };
    let first = waits();
    assert!(
        first[32..].iter().any(Duration::is_zero) && first[32..].iter().any(|w| !w.is_zero()),
        "some floors were kept and some dropped: {first:?}",
    );
    assert_eq!(first, waits());
}
