//! A failed store is refused, not read as empty (entity §7, entity-storage §10).
//!
//! The `Local` level has one file store (entity-storage §3.2) and no quorum to outvote
//! it. Once it fails, its reads describe an entity with no history, and serving
//! them would invent a fresh state; §7 allows staleness but forbids invention.

mod support;

use std::fs;
use std::sync::Arc;
use std::time::Duration;

use actor::EventSink;
use actor::LocalConfig;
use actor::LocalSystem;
use actor_serialization::Codec;
use actor_simulation::Recorder;
use actor_simulation::Simulation;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityId;
use entity::Seq;
use entity::cluster::ShardId;
use entity::store::EntityStore;
use entity::store::FileEntityStore;
use entity::store::Stamp;
use entity::store::StoreAck;
use entity::store::WriteKind;
use support::Add;
use support::CounterEntity;
use support::ReadCount;

#[test]
fn a_failed_store_is_unavailable_not_empty() {
    let sim = Simulation::new(29);
    let recorder = Recorder::new();
    let sink: Arc<dyn EventSink> = Arc::new(recorder.clone());
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            events: sink,
            ..LocalConfig::default()
        },
    );
    // Opened by hand, so the test keeps a handle to poison it with.
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(FileEntityStore::open(dir.path(), Codec::Json).expect("open"));
    let shared: Arc<dyn EntityStore> = store.clone();
    let counters = system
        .entity_node()
        .store(Arc::new(move |_, _| Arc::clone(&shared)))
        .entities::<CounterEntity>(EntityConfig {
            idle_after: Duration::from_millis(10),
            ..EntityConfig::default()
        });
    let count = |pick: fn(&EntityEvent) -> bool| {
        recorder
            .events()
            .iter()
            .filter(|e| e.as_app::<EntityEvent>().is_some_and(pick))
            .count()
    };

    let counter = counters.entity("counter/0");
    sim.block_on(async move {
        for _ in 0..3 {
            counter.ask(Add(1)).await.expect("add commits");
        }
    });
    sim.run();
    let deactivated = count(|e| matches!(e, EntityEvent::Deactivated { .. }));
    assert_eq!(
        deactivated, 1,
        "the idle entity hibernates, so reads go to the store"
    );

    // Fail it as a dying device would: take the segment area away, then make it
    // persist an entity that needs a new segment file.
    fs::remove_dir_all(dir.path().join("segments")).unwrap();
    let doomed = EntityId::new(CounterEntity::ENTITY_TYPE, "counter/doomed");
    let ack = store.append_records(
        ShardId {
            entity_type: CounterEntity::ENTITY_TYPE,
            index: 0,
        },
        &doomed,
        Seq::ZERO,
        Stamp::ZERO,
        vec![b"x".to_vec()],
        WriteKind::Append,
    );
    assert_eq!(ack, StoreAck::Failed);
    assert!(store.failure().is_some(), "the store is poisoned");

    // The activator's non-activating read (§7) is refused, not served empty.
    let reread = counters.entity("counter/0");
    let history = sim.block_on(async move { reread.events(Seq::ZERO, 100).await });
    assert!(
        history.is_err(),
        "history refused: {:?}",
        history.map(|h| h.events.len())
    );

    // Activation's `head` refuses too, so no state is folded from nothing.
    let reread = counters.entity("counter/0");
    let read = sim.block_on(async move { reread.ask(ReadCount).await });
    assert!(read.is_err(), "activation refused: {read:?}");
    let rehydrated = count(|e| matches!(e, EntityEvent::Rehydrated { .. }));
    assert_eq!(rehydrated, 1, "only the first activation rehydrated");
}
