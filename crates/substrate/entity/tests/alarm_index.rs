//! The node's alarm index and its driver on the `Local` level (entity-facets §5.4): a
//! host registering its deadline as it arms, and alarm hibernation, which only
//! an acknowledged registration permits and only the driver ends. The index's
//! own ordering rule is unit-tested beside it.

mod support;

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::LocalConfig;
use actor::LocalSystem;
use actor::Message;
use actor::Spawner;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityId;
use entity::EntityRef;
use entity::store::EntityStore;
use entity::store::MemoryEntityStore;
use entity::store::StoreAck;
use entity::store::Term;
use entity::testing::StaticEntityStore;
use entity::testing::indexed_alarms;

use support::timer::Arm;
use support::timer::ReadFired;
use support::timer::TIMER_TYPE;

type Timer = support::timer::Timer<SimSystem>;

/// The entity type a node hosts its alarm index under (entity-facets §6.2).
const ALARM_INDEX_TYPE: &str = "entity.AlarmIndex";

/// How the alarm index's commits fare.
#[derive(Clone, Copy)]
enum Index {
    Commits,
    /// Reads succeed, so the refusal lands at the commit, as in production.
    Refuses,
}

/// The timers on a node that hosts them and, on their account, its alarm index.
fn rig(seed: u64, idle_after: Duration, index: Index) -> (Simulation, Recorder, Entities<Timer>) {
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
    let store = move |entity_type: &str, _| -> Arc<dyn EntityStore> {
        match index {
            Index::Refuses if entity_type == ALARM_INDEX_TYPE => Arc::new(StaticEntityStore::new(
                StoreAck::Fenced(Term::new(u64::MAX)),
            )),
            _ => Arc::new(MemoryEntityStore::new()),
        }
    };
    let timers = system
        .entity_node()
        .store(Arc::new(store))
        .entities::<Timer>(EntityConfig {
            idle_after,
            ..EntityConfig::default()
        });
    (sim, recorder, timers)
}

/// Ask without running to quiescence, which a pending alarm's veto forbids.
fn ask<G, M>(sim: &Simulation, g: EntityRef<G>, msg: M) -> M::Reply
where
    G: Entity<System = SimSystem> + EntityHandler<M>,
    M: Message + Clone + Send + 'static,
    M::Reply: Send + 'static,
{
    let cell = Arc::new(Mutex::new(None));
    let out = Arc::clone(&cell);
    sim.spawner().launch(Box::pin(async move {
        if let Ok(reply) = g.ask(msg).await {
            *out.lock().unwrap() = Some(reply);
        }
    }));
    sim.run_for(Duration::from_millis(1));
    cell.lock().unwrap().take().expect("ask completed")
}

/// How many times `key` has activated and deactivated so far.
fn lifecycle(recorder: &Recorder, key: &str) -> (usize, usize) {
    let (mut up, mut down) = (0, 0);
    for e in recorder.events() {
        match e.as_app::<EntityEvent>() {
            Some(EntityEvent::Activated { entity, .. }) if entity.key() == key => up += 1,
            Some(EntityEvent::Deactivated { entity, .. }) if entity.key() == key => down += 1,
            _ => {}
        }
    }
    (up, down)
}

#[test]
fn host_registers_pending_alarm_in_the_index() {
    let idle = EntityConfig::default().idle_after;
    let (sim, _, timers) = rig(2, idle, Index::Commits);
    ask(&sim, timers.entity("t/0"), Arm { after_ms: 10_000 });
    let pending = sim.block_on(async move { indexed_alarms(&timers, "t/0").await });
    assert_eq!(
        pending,
        Ok(vec![(EntityId::new(TIMER_TYPE, "t/0"), 10_000_000_000)]),
        "arming registers the deadline (10s in ns) in its shard's index",
    );
}

/// Once the index acks the deadline, the entity hibernates before it; the
/// driver re-activates it when due and its re-armed timer fires it.
#[test]
fn acked_registration_lets_an_alarmed_entity_hibernate_and_the_driver_fires_it() {
    let (sim, recorder, timers) = rig(4, Duration::from_millis(50), Index::Commits);
    ask(&sim, timers.entity("t/1"), Arm { after_ms: 5_000 });
    sim.run_for(Duration::from_secs(1));
    assert_eq!(lifecycle(&recorder, "t/1"), (1, 1), "hibernated once acked");

    sim.run_for(Duration::from_secs(6));
    assert!(
        lifecycle(&recorder, "t/1").0 >= 2,
        "{:?}",
        lifecycle(&recorder, "t/1")
    );
    assert_eq!(ask(&sim, timers.entity("t/1"), ReadFired), 1);
}

/// With every index commit refused, no registration acks, so the veto holds
/// and the entity stays resident however long it idles.
#[test]
fn unacked_registration_keeps_an_alarmed_entity_resident() {
    let (sim, recorder, timers) = rig(5, Duration::from_millis(50), Index::Refuses);
    ask(&sim, timers.entity("t/2"), Arm { after_ms: 60_000 });
    sim.run_for(Duration::from_secs(3));
    assert_eq!(lifecycle(&recorder, "t/2"), (1, 0));
}
