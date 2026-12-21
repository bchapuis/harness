//! Whether the node's shared locks show under many-core concurrency: the host
//! cache's handle map, taken on every call by every entity of a type, the file
//! store's manifest, which fsyncs under its lock when it creates a segment, and
//! the file store's segment map, which a cold open must not hold while it reads.
//!
//! Read the item/s counters, not the wall times: a structure that scales shows
//! throughput climbing with threads, a serialized one shows it flat, and a
//! contended one shows it falling.
//!
//! Run with `cargo bench -p entity --bench contention`.

use std::path::Path;
use std::sync::Barrier;
use std::sync::LazyLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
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
use entity::store::Stamp;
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
        Stamp::new(Term::new(1), 1),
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

/// Entities with a large segment each, opened cold beside the hot ones:
/// enough that eight openers do not run out before the hot reads finish.
const COLD: usize = 768;
/// One cold segment: 128 records of 4 KiB, 512 KiB to read and checksum.
const COLD_RECORDS: usize = 128;
const COLD_RECORD_BYTES: usize = 4096;
/// The hot entities, already loaded, and the threads that read them.
const HOT: usize = 16;
const HOT_THREADS: usize = 4;
/// Reads per hot thread per iteration: long enough that the last cold open's
/// tail, which the iteration also waits for, is noise.
const HOT_OPS: usize = 25_000;

fn cold_id(i: usize) -> EntityId {
    EntityId::new("bench.Stored", format!("cold-{i}"))
}

/// A store directory holding [`HOT`] small entities and [`COLD`] large ones,
/// written once for every argument: it is 384 MiB.
fn hot_and_cold() -> &'static Path {
    static DIR: LazyLock<tempfile::TempDir> = LazyLock::new(|| {
        let dir = tempfile::tempdir().expect("scratch dir");
        write_hot_and_cold(dir.path());
        dir
    });
    DIR.path()
}

fn write_hot_and_cold(dir: &Path) {
    let store = FileEntityStore::open(dir, Codec::Json).expect("open");
    for i in 0..HOT {
        assert!(matches!(append(&store, i), StoreAck::Stored(_)));
    }
    for i in 0..COLD {
        let ack = store.append_records(
            SHARD,
            &cold_id(i),
            Seq::ZERO,
            Stamp::new(Term::new(1), 1),
            vec![vec![b'c'; COLD_RECORD_BYTES]; COLD_RECORDS],
            WriteKind::Append,
        );
        assert!(matches!(ack, StoreAck::Stored(_)));
    }
}

/// Reads of loaded entities while `cold` other threads open large segments
/// for the first time, as after a failover, when the new leader activates
/// many entities and every replica answers `prepare`. Counts the hot reads
/// only: with `cold` at 0 it is the control, and a store whose cold opens do
/// not stall its hits shows the same throughput at every `cold`.
#[divan::bench(args = [0, 1, 2, 4, 8], sample_size = 1, sample_count = 20)]
fn store_hot_beside_cold_opens(bencher: Bencher, cold: usize) {
    let dir = hot_and_cold();
    bencher
        .counter(ItemsCount::new(HOT_THREADS * HOT_OPS))
        .with_inputs(|| {
            // A fresh open per sample, so every large segment is cold again.
            let store = FileEntityStore::open(dir, Codec::Json).expect("reopen");
            for i in 0..HOT {
                let _ = store.head(SHARD, &entity_id(i));
            }
            store
        })
        .bench_local_refs(|store| {
            let hot_done = AtomicUsize::new(0);
            let next_cold = AtomicUsize::new(0);
            let start = Barrier::new(HOT_THREADS + cold);
            std::thread::scope(|scope| {
                for t in 0..HOT_THREADS {
                    let (store, hot_done, start) = (&*store, &hot_done, &start);
                    scope.spawn(move || {
                        start.wait();
                        for k in 0..HOT_OPS {
                            let _ = black_box(store.head(SHARD, &entity_id((t + k) % HOT)));
                        }
                        hot_done.fetch_add(1, Ordering::Relaxed);
                    });
                }
                for _ in 0..cold {
                    let (store, hot_done, next_cold, start) =
                        (&*store, &hot_done, &next_cold, &start);
                    scope.spawn(move || {
                        start.wait();
                        while hot_done.load(Ordering::Relaxed) < HOT_THREADS {
                            let i = next_cold.fetch_add(1, Ordering::Relaxed);
                            if i >= COLD {
                                break;
                            }
                            let _ = black_box(store.head(SHARD, &cold_id(i)));
                        }
                    });
                }
            });
        });
}
