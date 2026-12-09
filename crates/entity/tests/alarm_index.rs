//! The per-shard alarm index and its driver on the `Local` tier (facets §5.5):
//! the index's register/clear/query, a host registering its deadline as it
//! arms, the driver re-activating an indexed entity, and alarm hibernation,
//! which only an acknowledged registration permits.

mod support;

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor_core::LocalSystemBuilder;
use actor_core::Manifest;
use actor_core::Message;
use actor_core::Spawner;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityName;
use entity::EntityRef;
use entity::cluster::AlarmIndex;
use entity::cluster::alarm_index::AlarmSync;
use entity::cluster::alarm_index::AllPending;
use entity::cluster::alarm_index::index_key;
use entity::cluster::shard_for;
use entity::facet::Alarm;
use entity::store::EntityStoreFactory;
use entity::store::StoreAck;
use entity::store::Term;
use entity::testing::StaticEntityStore;
use serde::Deserialize;
use serde::Serialize;

use support::timer::Arm;
use support::timer::ReadFired;
use support::timer::TIMER_TYPE;
use support::timer::TimerEvent;
use support::timer::TimerState;

type Timer = support::timer::Timer<SimSystem>;
type Index = Entities<AlarmIndex<SimSystem>>;

const SHARDS: usize = 4;

/// Declares the `Alarm` facet without arming it, since the driver sweeps only
/// a type that can hold a deadline. It borrows the timer's state and events.
#[derive(Default)]
struct Poke;

impl Entity for Poke {
    type System = SimSystem;
    type State = TimerState;
    type Event = TimerEvent;
    type Facets = (Alarm,);
    const ENTITY_TYPE: &'static str = "test.Poke";

    fn apply(_s: &mut TimerState, _e: &TimerEvent) {}
}

#[derive(Clone, Serialize, Deserialize)]
struct Touch;
impl Message for Touch {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.poke.Touch");
}
impl EntityHandler<Touch> for Poke {
    async fn handle(
        &self,
        _s: &TimerState,
        _m: Touch,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<TimerEvent>, ()) {
        (vec![], ())
    }
}

/// An index, and `G` hosted on the same node with the index wired in.
fn rig<G: Entity<System = SimSystem> + Default>(
    seed: u64,
    idle_after: Duration,
    index_store: Option<EntityStoreFactory>,
) -> (Simulation, Recorder, Index, Entities<G>) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let system = LocalSystemBuilder::new(sim.clock(), sim.entropy(), sim.spawner())
        .events(Arc::new(recorder.clone()))
        .build();
    let mut index_node = system.entity_node();
    if let Some(store) = index_store {
        index_node = index_node.store(store);
    }
    let index = index_node.entities::<AlarmIndex<SimSystem>>(EntityConfig {
        shards: SHARDS,
        ..EntityConfig::default()
    });
    let hosted = system
        .entity_node()
        .alarm_index(index.clone())
        .entities::<G>(EntityConfig {
            shards: SHARDS,
            idle_after,
            ..EntityConfig::default()
        });
    (sim, recorder, index, hosted)
}

/// The index entity that holds `key`'s registration.
fn index_of(
    index: &Index,
    entity_type: &'static str,
    key: &str,
) -> EntityRef<AlarmIndex<SimSystem>> {
    let shard = shard_for(entity_type, key, SHARDS).index as usize;
    index.entity(index_key(entity_type, shard))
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
            Some(EntityEvent::Activated { name, .. }) if name.key() == key => up += 1,
            Some(EntityEvent::Deactivated { name, .. }) if name.key() == key => down += 1,
            _ => {}
        }
    }
    (up, down)
}

#[test]
fn alarm_index_registers_clears_and_queries() {
    let (sim, _, index, _) = rig::<Poke>(1, Duration::from_secs(60), None);
    let a = EntityName::new(TIMER_TYPE, "a");
    let b = EntityName::new(TIMER_TYPE, "b");
    let idx = index.entity("test.Timer/0");
    let syncs = [
        (a.clone(), Some(100), 1),
        (b.clone(), Some(300), 1),
        (a.clone(), None, 0), // stale: must not drop a live entry
        (b, None, 2),         // current: removes b
    ];
    let all = sim.block_on(async move {
        for (entity, due, head) in syncs {
            idx.ask(AlarmSync { entity, due, head }).await.unwrap();
        }
        idx.ask(AllPending).await.unwrap()
    });
    assert_eq!(all, [(a, 100)]);
}

#[test]
fn host_registers_pending_alarm_in_the_index() {
    let idle = EntityConfig::default().idle_after;
    let (sim, _, index, timers) = rig::<Timer>(2, idle, None);
    ask(&sim, timers.entity("t/0"), Arm { after_ms: 10_000 });
    let pending = ask(&sim, index_of(&index, TIMER_TYPE, "t/0"), AllPending);
    assert_eq!(
        pending,
        [(EntityName::new(TIMER_TYPE, "t/0"), 10_000_000_000)],
        "arming registers the deadline (10s in ns) in its shard's index",
    );
}

/// The driver brings back a hibernated entity the index holds as due, as a new
/// leader does after a failover.
#[test]
fn driver_reactivates_an_indexed_entity() {
    let (sim, recorder, index, pokes) = rig::<Poke>(3, Duration::from_millis(10), None);
    ask(&sim, pokes.entity("p/0"), Touch);
    sim.run_for(Duration::from_millis(100));
    assert_eq!(lifecycle(&recorder, "p/0").0, 1);

    let entity = EntityName::new(Poke::ENTITY_TYPE, "p/0");
    let sync = AlarmSync {
        entity,
        due: Some(0),
        head: 1,
    };
    ask(&sim, index_of(&index, Poke::ENTITY_TYPE, "p/0"), sync);
    // The driver sweeps every 500ms.
    sim.run_for(Duration::from_millis(1200));
    assert!(
        lifecycle(&recorder, "p/0").0 >= 2,
        "{:?}",
        lifecycle(&recorder, "p/0")
    );
}

/// Once the index acks the deadline, the entity hibernates before it; the
/// driver re-activates it when due and its re-armed timer fires it.
#[test]
fn acked_registration_lets_an_alarmed_entity_hibernate_and_the_driver_fires_it() {
    let (sim, recorder, _, timers) = rig::<Timer>(4, Duration::from_millis(50), None);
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
    // Reads succeed, so the refusal lands at the commit, as in production.
    let refusing = StaticEntityStore::factory(StoreAck::Fenced(Term::new(u64::MAX)));
    let (sim, recorder, _, timers) = rig::<Timer>(5, Duration::from_millis(50), Some(refusing));
    ask(&sim, timers.entity("t/2"), Arm { after_ms: 60_000 });
    sim.run_for(Duration::from_secs(3));
    assert_eq!(lifecycle(&recorder, "t/2"), (1, 0));
}
