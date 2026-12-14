//! Whether the node's shared locks show under many-core concurrency: the host
//! cache's handle map, taken on every call by every entity of a type, and the
//! file store's manifest, which fsyncs under its lock when it creates a segment.
//!
//! Read the item/s counters, not the wall times: a structure that scales shows
//! throughput climbing with threads, a serialized one shows it flat, and a
//! contended one shows it falling.
//!
//! Run with `cargo bench -p entity --bench contention`.

use std::sync::Barrier;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use actor::LocalConfig;
use actor::LocalSystem;
use actor_runtime::OsEntropy;
use actor_runtime::TokioClock;
use actor_runtime::TokioSpawner;
use actor_serialization::Codec;
use divan::Bencher;
use divan::black_box;
use divan::counter::ItemsCount;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityExt;
use entity::EntityId;
use entity::NoEvent;
use entity::Seq;
use entity::cluster::ShardId;
use entity::store::EntityStore;
use entity::store::FileEntityStore;
use entity::store::StoreAck;
use entity::store::Term;
use entity::store::WriteKind;

fn main() {
    divan::main();
}

const THREADS: &[usize] = &[1, 2, 4, 8, 16];

/// Enough names that threads do not all hit one key, which would measure the
/// cache line rather than the lock.
const NAMES: usize = 4096;

/// Lookups per thread per iteration. A thread costs ~20 µs to spawn and a
/// locked lookup tens of nanoseconds, so without batching the bench would
/// measure thread creation.
const OPS: usize = 20_000;

/// Run `work` on `threads` threads released together, each with the input
/// `prepare` gave it before the barrier.
fn contend<T>(threads: usize, prepare: impl Fn() -> T + Sync, work: impl Fn(T) + Sync) {
    let start = Barrier::new(threads);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                let input = prepare();
                start.wait();
                work(input);
            });
        }
    });
}

/// An entity with no state, so only the lookup in front of it is measured.
#[derive(Default)]
struct Cached;

impl Entity for Cached {
    type System = actor::LocalSystem<TokioClock, OsEntropy, TokioSpawner>;
    type State = ();
    type Event = NoEvent;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "bench.Cached";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }
}

/// Concurrent lookups through the host cache's mutex. `is_cached` is the
/// narrowest public path that takes it, and no other lock.
#[divan::bench(args = THREADS)]
fn host_cache_lookup(bencher: Bencher, threads: usize) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .expect("runtime");
    let _guard = runtime.enter();
    let system = LocalSystem::start(
        TokioClock,
        OsEntropy,
        TokioSpawner::current(),
        LocalConfig::default(),
    );
    let entities: Entities<Cached> = system.entities(EntityConfig {
        shards: 1,
        replication_factor: 1,
        ..EntityConfig::default()
    });
    let keys: Vec<String> = (0..NAMES).map(|i| format!("entity-{i}")).collect();
    let cursor = AtomicU64::new(0);

    bencher.counter(ItemsCount::new(threads * OPS)).bench(|| {
        contend(
            threads,
            || cursor.fetch_add(OPS as u64, Ordering::Relaxed) as usize,
            |base| {
                for k in 0..OPS {
                    black_box(entities.is_cached(keys[(base + k) % NAMES].as_str()));
                }
            },
        );
    });
}

const SHARD: ShardId = ShardId {
    entity_type: "bench.Stored",
    index: 0,
};

fn entity_id(i: usize) -> EntityId {
    EntityId::new("bench.Stored", format!("entity-{i}"))
}

fn append(store: &FileEntityStore, i: usize) -> StoreAck {
    store.append_records(
        SHARD,
        &entity_id(i),
        Seq::ZERO,
        Term::new(1),
        vec![b"e".to_vec()],
        WriteKind::Append,
    )
}

/// Concurrent first writes, the create storm: each creates a segment, so takes
/// the manifest lock and fsyncs under it.
#[divan::bench(args = THREADS)]
fn store_first_write(bencher: Bencher, threads: usize) {
    let dir = tempfile::tempdir().expect("scratch dir");
    let store = FileEntityStore::open(dir.path(), Codec::Json).expect("open");
    let next = AtomicU64::new(0);

    bencher.counter(ItemsCount::new(threads)).bench(|| {
        contend(
            threads,
            || next.fetch_add(1, Ordering::Relaxed) as usize,
            |i| assert!(matches!(append(&store, i), StoreAck::Stored(_))),
        );
    });
}

/// Concurrent reads of known entities, the control for [`store_first_write`]:
/// the manifest lock is a hash hit, so a gap between the two is its fsync.
#[divan::bench(args = THREADS)]
fn store_warm_read(bencher: Bencher, threads: usize) {
    let dir = tempfile::tempdir().expect("scratch dir");
    let store = FileEntityStore::open(dir.path(), Codec::Json).expect("open");
    for i in 0..NAMES {
        assert!(matches!(append(&store, i), StoreAck::Stored(_)));
    }
    let cursor = AtomicU64::new(0);

    bencher.counter(ItemsCount::new(threads * OPS)).bench(|| {
        contend(
            threads,
            || cursor.fetch_add(OPS as u64, Ordering::Relaxed) as usize,
            |base| {
                for k in 0..OPS {
                    let _head = black_box(store.head(SHARD, &entity_id((base + k) % NAMES)));
                }
            },
        );
    });
}
