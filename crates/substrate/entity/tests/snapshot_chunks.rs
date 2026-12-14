//! Facet 0's state through the blob area (entity-storage §8).
//!
//! Past a threshold a composite snapshot stores the encoded `State` as
//! content-defined chunks and carries only their manifest, so the record a
//! `Quorum` snapshot sends to every replica stops growing with the state.

use std::sync::Arc;
use std::time::Duration;

use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityId;
use entity::cluster::ShardId;
use entity::store::EntityStore;
use entity::store::MemoryEntityStore;
use serde::Deserialize;
use serde::Serialize;

/// A transcript that grows by an entry per command and is never rewritten, the
/// agent entity's shape (agent §4.4).
#[derive(Default)]
struct Transcript;

#[derive(Default, Serialize, Deserialize)]
struct Entries(Vec<String>);

impl Entity for Transcript {
    type System = SimSystem;
    type State = Entries;
    type Event = String;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.Transcript";

    fn apply(state: &mut Entries, entry: &String) {
        state.0.push(entry.clone());
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Append>();
        r.accept::<Len>();
    }
}

/// Append the `nth` entry, `bytes` long.
#[derive(Clone, Serialize, Deserialize)]
struct Append {
    nth: usize,
    bytes: usize,
}
impl Message for Append {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.Append");
}
impl EntityHandler<Append> for Transcript {
    async fn handle(&self, _: &Entries, msg: Append, _: &EntityCtx<Self>) -> (Vec<String>, ()) {
        (vec![filler(msg.nth, msg.bytes)], ())
    }
}

/// The transcript's total length in bytes.
#[derive(Clone, Serialize, Deserialize)]
struct Len;
impl Message for Len {
    type Reply = usize;
    const MANIFEST: Manifest = Manifest::new("test.Len");
}
impl EntityHandler<Len> for Transcript {
    async fn handle(&self, state: &Entries, _: Len, _: &EntityCtx<Self>) -> (Vec<String>, usize) {
        (vec![], state.0.iter().map(String::len).sum())
    }
}

/// Shard `index` of the transcript type, as the store names it.
fn shard(index: u32) -> ShardId {
    ShardId {
        entity_type: Transcript::ENTITY_TYPE,
        index,
    }
}

/// `bytes` of filler distinct for each `nth`. Varied, since a run of one byte
/// would cut only at the maximum chunk size, which is not the case under test.
fn filler(nth: usize, bytes: usize) -> String {
    let mut out = String::with_capacity(bytes);
    let mut z = (nth as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    while out.len() < bytes {
        z = z
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        out.push_str(&format!("{z:016x}"));
    }
    out.truncate(bytes);
    out
}

/// One shard on a `Local` node, over a store the test reads back.
struct Fixture {
    sim: Simulation,
    store: Arc<MemoryEntityStore>,
    entities: Entities<Transcript>,
}

impl Fixture {
    fn new(snapshot_every: u64) -> Fixture {
        let sim = Simulation::new(7);
        let system = LocalSystem::start(
            sim.clock(),
            sim.entropy(),
            sim.spawner(),
            LocalConfig::default(),
        );
        let store = Arc::new(MemoryEntityStore::new());
        let shared = Arc::clone(&store);
        let entities = system
            .entity_node()
            .store(Arc::new(move |_, _| {
                Arc::clone(&shared) as Arc<dyn EntityStore>
            }))
            .entities::<Transcript>(EntityConfig {
                shards: 1,
                idle_after: Duration::from_millis(10),
                snapshot_every,
                ..EntityConfig::default()
            });
        Fixture {
            sim,
            store,
            entities,
        }
    }

    /// Append entries `nths` of 32 KiB each.
    fn append(&self, name: &str, nths: impl IntoIterator<Item = usize>) {
        for nth in nths {
            let entity = self.entities.entity(name);
            let append = Append {
                nth,
                bytes: 32 * 1024,
            };
            self.sim
                .block_on(async move { entity.ask(append).await.expect("append commits") });
        }
    }

    fn len(&self, name: &str) -> usize {
        let entity = self.entities.entity(name);
        self.sim
            .block_on(async move { entity.ask(Len).await.expect("read") })
    }

    /// The snapshot record's size in bytes, or 0 without one.
    fn snapshot_bytes(&self, key: &str) -> usize {
        let id = EntityId::new(Transcript::ENTITY_TYPE, key);
        self.store
            .load_snapshot(shard(0), &id)
            .unwrap()
            .map_or(0, |(_, bytes)| bytes.len())
    }

    fn blob_count(&self, key: &str) -> usize {
        let id = EntityId::new(Transcript::ENTITY_TYPE, key);
        self.store.blob_ids(shard(0), &id).len()
    }
}

#[test]
fn a_small_state_stays_inline_and_touches_no_blob() {
    let f = Fixture::new(4);
    for nth in 0..8 {
        let entity = f.entities.entity("t/1");
        f.sim.block_on(async move {
            entity
                .ask(Append { nth, bytes: 512 })
                .await
                .expect("append")
        });
    }
    let before = f.len("t/1");
    f.sim.run();
    assert_eq!(
        f.blob_count("t/1"),
        0,
        "a small state stays out of the blob area"
    );
    assert!(f.snapshot_bytes("t/1") > before, "the state rode inline");
    assert_eq!(f.len("t/1"), before);
}

#[test]
fn a_large_state_snapshots_as_a_manifest_and_round_trips() {
    // The record grows with the number of chunks, 32 bytes an id, not with the
    // state; a fresh activation rebuilds the state exactly from it (E12).
    let f = Fixture::new(4);
    f.append("t/2", 0..64);
    let before = f.len("t/2");
    assert!(before >= 2 * 1024 * 1024, "the fixture builds a big state");
    f.sim.run();

    assert!(
        f.blob_count("t/2") > 1,
        "the state went through the blob area"
    );
    let record = f.snapshot_bytes("t/2");
    assert!(
        record * 50 < before,
        "a {record}-byte record for {before} bytes of state"
    );
    assert_eq!(f.len("t/2"), before, "rehydration reproduces the state");
}

#[test]
fn a_small_append_stores_only_the_chunks_it_disturbed() {
    // Content-defined boundaries: cut at fixed offsets, the length prefix ahead of
    // a new entry would shift every chunk after it.
    let f = Fixture::new(1);
    f.append("t/3", 0..48);
    f.sim.run();
    let settled = f.blob_count("t/3");
    assert!(settled > 8, "the transcript spans many chunks: {settled}");

    f.append("t/3", [100]);
    f.sim.run();
    let added = f.blob_count("t/3") - settled;
    assert!(added <= 3, "an append re-stored {added} chunks");
    assert_eq!(
        f.len("t/3"),
        49 * 32 * 1024,
        "the state still rehydrates whole"
    );
}
