//! What committing an entity's events costs, and reading its head.
//!
//! `memory` is the store layer alone; `file` adds a framed, checksummed, fsynced
//! append. The time between them is durability. The allocation counts should
//! differ by no more than the framing needs.

use actor_serialization::Codec;
use divan::Bencher;
use divan::black_box;
use divan::counter::ItemsCount;
use entity::EntityId;
use entity::Seq;
use entity::cluster::ShardId;
use entity::store::EntityStore;
use entity::store::FileEntityStore;
use entity::store::MemoryEntityStore;
use entity::store::Stamp;
use entity::store::WriteKind;

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

fn main() {
    divan::main();
}

const SHARD: ShardId = ShardId {
    entity_type: "bench.Stored",
    index: 0,
};

/// `records` events of a transcript record's typical size.
fn batch(records: usize) -> Vec<Vec<u8>> {
    vec![vec![0x5a; 256]; records]
}

fn entity_id() -> EntityId {
    EntityId::new("bench.Agent", "a-1")
}

/// One commit per iteration. Each gets its own batch, built outside the timing,
/// since `append_records` takes it by value and a clone inside would double the
/// memory store's allocation count. The ack is moot: both stores settle
/// synchronously.
fn commit(bencher: Bencher, store: impl EntityStore, records: usize) {
    let entity = entity_id();
    let events = batch(records);
    let mut head = Seq::ZERO;
    bencher
        .counter(ItemsCount::new(records))
        .with_inputs(|| events.clone())
        .bench_local_values(|events| {
            let _ = black_box(store.append_records(
                SHARD,
                black_box(&entity),
                head,
                Stamp::ZERO,
                events,
                WriteKind::Append,
            ));
            head = Seq::new(head.value() + records as u64);
        });
}

#[divan::bench(args = [1, 8, 64])]
fn memory(bencher: Bencher, records: usize) {
    commit(bencher, MemoryEntityStore::new(), records);
}

/// Fsync-bound, so its time is the filesystem's; its allocation count is the
/// write path's.
#[divan::bench(args = [1, 8, 64])]
fn file(bencher: Bencher, records: usize) {
    let dir = tempfile::tempdir().expect("scratch dir");
    let store = FileEntityStore::open(dir.path(), Codec::Json).expect("open the store");
    commit(bencher, store, records);
}

/// A store holding `history` single-record commits for one entity.
fn seeded(history: usize) -> (MemoryEntityStore, EntityId) {
    let store = MemoryEntityStore::new();
    let entity = entity_id();
    for i in 0..history {
        let _ = store.append_records(
            SHARD,
            &entity,
            Seq::new(i as u64),
            Stamp::ZERO,
            batch(1),
            WriteKind::Append,
        );
    }
    (store, entity)
}

/// The head, which activation asks for before serving anything. A flat line
/// over `history` means it is answered directly; compare [`read_full`].
#[divan::bench(args = [1, 100, 1_000])]
fn head(bencher: Bencher, history: usize) {
    let (store, entity) = seeded(history);
    bencher.bench_local(|| black_box(store.head(SHARD, black_box(&entity)).unwrap()));
}

/// Every slot plus the snapshot, which a recovering leader needs to merge a
/// write quorum (E14).
#[divan::bench(args = [1, 100, 1_000])]
fn read_full(bencher: Bencher, history: usize) {
    let (store, entity) = seeded(history);
    bencher.bench_local(|| black_box(store.read(SHARD, black_box(&entity)).unwrap()));
}
