//! What a disk-facet capture costs, block by block, in three layers so the one
//! that holds the time can be named:
//!
//! 1. The per-byte constants: hashing, reading, and writing one block.
//! 2. One blob put at the store: in memory, to a file store on new content (an
//!    `atomic_replace`), and on content it already holds (the dedup hit).
//! 3. The whole path through an entity with the [`Disk`] facet on the `Local`
//!    tier: `import`, a clean `capture`, and `puts`, the same trips through the
//!    blob seam with four bytes each, which separates a cost per `await` from a
//!    cost per byte.
//!
//! Layer 3 per block, less layers 1 and 2, is what the facet and the journal
//! add. What remains above the store, the quorum fan-out, needs peers that the
//! `Local` tier lacks. The images are at most 64 MiB, since a per-block cost
//! that appears only at larger sizes would show as a slope across the sweep.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use actor_core::EventSink;
use actor_core::LocalSystemBuilder;
use actor_core::Manifest;
use actor_core::Message;
use actor_serialization::Codec;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use divan::Bencher;
use divan::black_box;
use divan::counter::BytesCount;
use divan::counter::ItemsCount;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityName;
use entity::EntityRef;
use entity::NoEvent;
use entity::cluster::ShardId;
use entity::facet::BlobId;
use entity::facet::Disk;
use entity::facet::DiskCaptureStats;
use entity::facet::DiskError;
use entity::store::EntityStore;
use entity::store::EntityStoreFactory;
use entity::store::FileEntityStore;
use entity::store::MemoryEntityStore;
use serde::Deserialize;
use serde::Serialize;

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

fn main() {
    divan::main();
}

/// The facet's block size (facets §5.4).
const BLOCK: usize = 1 << 20;

const SHARD: ShardId = ShardId {
    entity_type: "bench.DiskBox",
    index: 0,
};

fn name() -> EntityName {
    EntityName::new("bench.DiskBox", "img-1")
}

/// A block unique to `stamp`, so a put of it is cold, never a dedup hit.
fn block(stamp: u64) -> Vec<u8> {
    let mut bytes = vec![0x5a; BLOCK];
    bytes[..8].copy_from_slice(&stamp.to_le_bytes());
    bytes
}

// Layer 1: the constants.

/// BLAKE3 over one block, all a clean block costs a capture beyond its read.
#[divan::bench]
fn hash(bencher: Bencher) {
    let bytes = block(0);
    bencher
        .counter(BytesCount::new(BLOCK))
        .bench_local(|| black_box(BlobId::of(black_box(&bytes))));
}

/// One block read from a page-cached image into a fresh buffer, as the scan does.
#[divan::bench]
fn read(bencher: Bencher) {
    use std::io::Read;
    use std::io::Seek;
    use std::io::SeekFrom;

    let dir = tempfile::tempdir().expect("scratch dir");
    let path = dir.path().join("one.img");
    std::fs::write(&path, block(0)).expect("write the block");
    let mut file = std::fs::File::open(&path).expect("open the image");
    bencher.counter(BytesCount::new(BLOCK)).bench_local(|| {
        file.seek(SeekFrom::Start(0)).expect("seek");
        let mut bytes = vec![0u8; BLOCK];
        file.read_exact(&mut bytes).expect("read the block");
        black_box(bytes)
    });
}

/// One block written into a file already sized to its length, as `import`
/// does, so each write after the first fills a hole.
#[divan::bench]
fn write(bencher: Bencher) {
    use std::io::Write;

    let dir = tempfile::tempdir().expect("scratch dir");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(dir.path().join("one.img"))
        .expect("open the image");
    file.set_len(64 * BLOCK as u64).expect("size the image");
    let bytes = block(0);
    bencher
        .counter(BytesCount::new(BLOCK))
        .bench_local(|| file.write_all(black_box(&bytes)).expect("write the block"));
}

// Layer 2: one blob put at the store.

/// One cold `put_blob`, with the block and its hash made outside the timing.
fn put_cold(bencher: Bencher, store: impl EntityStore) {
    let entity = name();
    let mut stamp = 0u64;
    bencher
        .counter(BytesCount::new(BLOCK))
        .with_inputs(|| {
            stamp += 1;
            let bytes = block(stamp);
            (BlobId::of(&bytes), bytes)
        })
        .bench_local_values(|(id, bytes)| {
            black_box(store.put_blob(SHARD, black_box(&entity), id, bytes))
        });
}

#[divan::bench]
fn put_memory(bencher: Bencher) {
    put_cold(bencher, MemoryEntityStore::new());
}

/// Two fsyncs per dirty block: the durability the ack stands for (E18).
#[divan::bench]
fn put_file(bencher: Bencher) {
    let dir = tempfile::tempdir().expect("scratch dir");
    put_cold(
        bencher,
        FileEntityStore::open(dir.path(), Codec::Json).expect("open the store"),
    );
}

/// The dedup hit, a mostly-zero image's common case: a path join and an
/// `exists`. The caller has still read and hashed the block.
#[divan::bench]
fn put_file_present(bencher: Bencher) {
    let dir = tempfile::tempdir().expect("scratch dir");
    let store = FileEntityStore::open(dir.path(), Codec::Json).expect("open the store");
    let entity = name();
    let bytes = block(0);
    let id = BlobId::of(&bytes);
    let _warm = store.put_blob(SHARD, &entity, id, bytes.clone());
    bencher
        .counter(BytesCount::new(BLOCK))
        .with_inputs(|| bytes.clone())
        .bench_local_values(|bytes| {
            black_box(store.put_blob(SHARD, black_box(&entity), id, bytes))
        });
}

// Layer 3: the whole path, through an entity.

/// An entity whose durable state is all its raw image, as `machine`'s is.
#[derive(Default)]
struct DiskBox;

impl entity::Entity for DiskBox {
    type System = SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = (Disk,);
    const ENTITY_TYPE: &'static str = "bench.DiskBox";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }
}

/// Provision the image from a source file: the create path (facets §5.4).
#[derive(Clone, Serialize, Deserialize)]
struct ImportFrom(String);
impl Message for ImportFrom {
    type Reply = Result<DiskCaptureStats, DiskError>;
    const MANIFEST: Manifest = Manifest::new("bench.DiskImport");
}
impl EntityHandler<ImportFrom> for DiskBox {
    async fn handle(
        &self,
        _: &(),
        msg: ImportFrom,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<DiskCaptureStats, DiskError>) {
        (vec![], ctx.disk().import(Path::new(&msg.0)).await)
    }
}

/// Put this many distinct four-byte blobs from one handler: the control for
/// `import`, with the block taken away.
#[derive(Clone, Serialize, Deserialize)]
struct TinyPuts(u32);
impl Message for TinyPuts {
    type Reply = u32;
    const MANIFEST: Manifest = Manifest::new("bench.DiskTinyPuts");
}
impl EntityHandler<TinyPuts> for DiskBox {
    async fn handle(&self, _: &(), msg: TinyPuts, ctx: &EntityCtx<Self>) -> (Vec<NoEvent>, u32) {
        let blobs = ctx.blobs();
        for i in 0..msg.0 {
            blobs.put(i.to_le_bytes().to_vec()).await.expect("put");
        }
        (vec![], msg.0)
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct CaptureNow;
impl Message for CaptureNow {
    type Reply = Result<DiskCaptureStats, DiskError>;
    const MANIFEST: Manifest = Manifest::new("bench.DiskCapture");
}
impl EntityHandler<CaptureNow> for DiskBox {
    async fn handle(
        &self,
        _: &(),
        _: CaptureNow,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<DiskCaptureStats, DiskError>) {
        (vec![], ctx.disk().capture().await)
    }
}

/// `key` hosted on a `Local` node that neither hibernates nor snapshots during
/// a run, so neither lands in the timing at an interval divan chose.
fn disk_box(
    sim: &Simulation,
    scratch: &Path,
    store: Option<EntityStoreFactory>,
    key: &str,
) -> EntityRef<DiskBox> {
    let sink: Arc<dyn EventSink> = Arc::new(Recorder::new());
    let system = LocalSystemBuilder::new(sim.clock(), sim.entropy(), sim.spawner())
        .events(sink)
        .build();
    let config = EntityConfig {
        idle_after: Duration::from_secs(3600),
        snapshot_every: 0,
        ..EntityConfig::default()
    };
    let mut node = system.entity_node().facets_dir(scratch);
    if let Some(store) = store {
        node = node.store(store);
    }
    node.entities::<DiskBox>(config).entity(key)
}

/// A `mib` MiB source image whose blocks all differ.
fn write_source(path: &Path, mib: usize) {
    let mut bytes = vec![0x5a; mib * BLOCK];
    for idx in 0..mib {
        bytes[idx * BLOCK..idx * BLOCK + 8].copy_from_slice(&(idx as u64).to_le_bytes());
    }
    std::fs::write(path, &bytes).expect("write the source image");
}

/// Make every block of the source new to the store by rewriting its first byte,
/// so a re-import measures cold puts, not dedup hits.
fn refresh_source(path: &Path, mib: usize, stamp: u8) {
    use std::io::Seek;
    use std::io::SeekFrom;
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open the source image");
    for idx in 0..mib {
        file.seek(SeekFrom::Start((idx * BLOCK) as u64))
            .expect("seek");
        file.write_all(&[stamp]).expect("stamp the block");
    }
    file.sync_all().expect("flush the source image");
}

/// Re-import a fresh `mib` MiB image into one warm entity per iteration: read,
/// write, hash, and put each block, then commit one manifest.
///
/// Keep the sample count small: an import roots every block it puts and nothing
/// sweeps them within an activation (F3), so each sample leaves an image behind.
fn import(bencher: Bencher, mib: usize, store: Option<EntityStoreFactory>) {
    let scratch = tempfile::tempdir().expect("scratch dir");
    let src = scratch.path().join("base.img");
    write_source(&src, mib);
    let src_arg = src.to_string_lossy().into_owned();
    let sim = Simulation::new(17);
    let entity = disk_box(&sim, scratch.path(), store, "box/import");

    let mut stamp = 0u8;
    bencher
        .counter(ItemsCount::new(mib))
        .counter(BytesCount::new(mib * BLOCK))
        .with_inputs(|| {
            stamp = stamp.wrapping_add(1);
            refresh_source(&src, mib, stamp);
            src_arg.clone()
        })
        .bench_local_values(|src_arg| {
            let entity = entity.clone();
            sim.block_on(async move {
                let stats = entity.ask(ImportFrom(src_arg)).await.expect("ask");
                black_box(stats.expect("import"))
            })
        });
}

#[divan::bench(args = [4, 16, 64], sample_count = 5, sample_size = 1)]
fn import_memory(bencher: Bencher, mib: usize) {
    import(bencher, mib, None);
}

/// [`import_memory`] plus an `atomic_replace` per block and the fsynced record.
#[divan::bench(args = [4, 16], sample_count = 5, sample_size = 1)]
fn import_file(bencher: Bencher, mib: usize) {
    let dir = tempfile::tempdir().expect("store dir");
    import(
        bencher,
        mib,
        Some(FileEntityStore::factory(dir.path(), Codec::Json)),
    );
}

/// The blob seam alone, at the put counts `import_memory` makes.
#[divan::bench(args = [4, 16, 64])]
fn puts(bencher: Bencher, count: usize) {
    let scratch = tempfile::tempdir().expect("scratch dir");
    let sim = Simulation::new(21);
    let entity = disk_box(&sim, scratch.path(), None, "box/puts");
    bencher.counter(ItemsCount::new(count)).bench_local(|| {
        let entity = entity.clone();
        sim.block_on(
            async move { black_box(entity.ask(TinyPuts(count as u32)).await.expect("ask")) },
        )
    });
}

/// A capture of an untouched image: the full scan, every block clean, nothing
/// put (facets §5.4). The floor under every checkpoint, which should come to layer 1's
/// read plus hash per block.
#[divan::bench(args = [4, 16, 64])]
fn scan(bencher: Bencher, mib: usize) {
    let scratch = tempfile::tempdir().expect("scratch dir");
    let src = scratch.path().join("base.img");
    write_source(&src, mib);
    let sim = Simulation::new(19);
    let entity = disk_box(&sim, scratch.path(), None, "box/scan");
    let (first, src_arg) = (entity.clone(), src.to_string_lossy().into_owned());
    sim.block_on(async move {
        first
            .ask(ImportFrom(src_arg))
            .await
            .expect("ask")
            .expect("import");
    });

    bencher
        .counter(ItemsCount::new(mib))
        .counter(BytesCount::new(mib * BLOCK))
        .bench_local(|| {
            let entity = entity.clone();
            let stats = sim.block_on(async move {
                entity.ask(CaptureNow).await.expect("ask").expect("capture")
            });
            debug_assert_eq!(stats.blocks, 0, "an untouched image is clean");
            black_box(stats)
        });
}
