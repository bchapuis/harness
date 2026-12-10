//! The disk facet on the `Local` tier (facets §5.4, §4): import stages full
//! coverage, a capture stages only the dirty blocks and a clean one nothing
//! (§7), the checkpoint restores the image byte for byte across hibernation
//! (F2, F4, E12, E17), one command captures once, and an oversized import is
//! refused. `disk_swarm.rs` covers the replay after a crash.

use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use actor_core::LocalSystemBuilder;
use actor_core::Manifest;
use actor_core::Message;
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
use entity::NoEvent;
use entity::facet::Disk;
use entity::facet::DiskCaptureStats;
use entity::facet::DiskError;
use entity::facet::MAX_IMAGE_BYTES;
use serde::Deserialize;
use serde::Serialize;

/// The facet's fixed block size (facets §5.4).
const BLOCK: u64 = 1 << 20;

#[derive(Default)]
struct DiskBox;

impl Entity for DiskBox {
    type System = SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = (Disk,);
    const ENTITY_TYPE: &'static str = "test.DiskBox";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }
}

type Captured = Result<DiskCaptureStats, DiskError>;

/// Import the image at a path: the base image is a capture.
#[derive(Clone, Serialize, Deserialize)]
struct Import(String);
impl Message for Import {
    type Reply = Captured;
    const MANIFEST: Manifest = Manifest::new("test.DiskImport");
}
impl EntityHandler<Import> for DiskBox {
    async fn handle(
        &self,
        _state: &(),
        msg: Import,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Captured) {
        (vec![], ctx.disk().import(Path::new(&msg.0)).await)
    }
}

/// Write bytes at an offset of the live image without capturing, as a guest
/// does out of band.
#[derive(Clone, Serialize, Deserialize)]
struct Scribble(u64, Vec<u8>);
impl Message for Scribble {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.DiskScribble");
}
impl EntityHandler<Scribble> for DiskBox {
    async fn handle(
        &self,
        _state: &(),
        Scribble(at, bytes): Scribble,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, ()) {
        let path = ctx.disk().path().expect("image path");
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open");
        file.seek(SeekFrom::Start(at)).expect("seek");
        file.write_all(&bytes).expect("write");
        (vec![], ())
    }
}

/// Capture this many times in one command; reply with the last result.
#[derive(Clone, Serialize, Deserialize)]
struct Capture(u8);
impl Message for Capture {
    type Reply = Captured;
    const MANIFEST: Manifest = Manifest::new("test.DiskCapture");
}
impl EntityHandler<Capture> for DiskBox {
    async fn handle(
        &self,
        _state: &(),
        msg: Capture,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Captured) {
        for _ in 1..msg.0 {
            ctx.disk().capture().await.expect("an earlier capture");
        }
        (vec![], ctx.disk().capture().await)
    }
}

/// The committed image size, and `len` bytes at an offset: a pure read (§7).
#[derive(Clone, Serialize, Deserialize)]
struct ReadBack(u64, usize);
impl Message for ReadBack {
    type Reply = (u64, Vec<u8>);
    const MANIFEST: Manifest = Manifest::new("test.DiskReadBack");
}
impl EntityHandler<ReadBack> for DiskBox {
    async fn handle(
        &self,
        _state: &(),
        ReadBack(at, len): ReadBack,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, (u64, Vec<u8>)) {
        let size = ctx.disk().image_bytes().expect("image bytes");
        let mut bytes = vec![0; len];
        if len > 0 {
            let mut file = std::fs::File::open(ctx.disk().path().expect("path")).expect("open");
            file.seek(SeekFrom::Start(at)).expect("seek");
            file.read_exact(&mut bytes).expect("read");
        }
        (vec![], (size, bytes))
    }
}

fn rig(
    seed: u64,
    scratch: &Path,
    idle_after: Duration,
) -> (Simulation, Recorder, Entities<DiskBox>) {
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let system = LocalSystemBuilder::new(sim.clock(), sim.entropy(), sim.spawner())
        .events(Arc::new(recorder.clone()))
        .build();
    let boxes = system
        .entity_node()
        .facets_dir(scratch)
        .entities::<DiskBox>(EntityConfig {
            idle_after,
            snapshot_every: 100,
            ..EntityConfig::default()
        });
    (sim, recorder, boxes)
}

/// A base image of three blocks, the last partial, each byte derived from its
/// offset. Returns its path.
fn base_image(scratch: &Path) -> String {
    let path = scratch.join("base.img");
    let bytes: Vec<u8> = (0..IMAGE).map(|i| (i / 7 % 251) as u8).collect();
    std::fs::write(&path, bytes).expect("write base image");
    path.to_string_lossy().into_owned()
}

const IMAGE: u64 = 2 * BLOCK + BLOCK / 2;

fn stats(blocks: u32, bytes: u64) -> Captured {
    Ok(DiskCaptureStats { blocks, bytes })
}

#[test]
fn import_capture_and_hibernation_round_trip_byte_identically() {
    let scratch = tempfile::tempdir().expect("tempdir");
    let base = base_image(scratch.path());
    let (sim, recorder, boxes) = rig(23, scratch.path(), Duration::from_millis(10));
    let entity = boxes.entity("box/0");
    sim.block_on(async move {
        assert_eq!(
            entity.ask(Import(base)).await.expect("ask"),
            stats(3, IMAGE)
        );
        assert_eq!(
            entity.ask(Capture(1)).await.expect("ask"),
            stats(0, 0),
            "clean"
        );
        // The content-hash diff finds exactly the one dirtied block.
        entity
            .ask(Scribble(BLOCK + 100, b"dirty".to_vec()))
            .await
            .expect("scribble");
        assert_eq!(entity.ask(Capture(1)).await.expect("ask"), stats(1, BLOCK));
        // The partial final block captures at its partial length.
        entity
            .ask(Scribble(IMAGE - 3, b"end".to_vec()))
            .await
            .expect("scribble");
        assert_eq!(
            entity.ask(Capture(1)).await.expect("ask"),
            stats(1, BLOCK / 2)
        );
    });

    sim.run();
    assert!(recorder.events().iter().any(|e| matches!(
        e.as_app::<EntityEvent>(),
        Some(EntityEvent::Deactivated { .. })
    )));

    let entity = boxes.entity("box/0");
    sim.block_on(async move {
        for (at, bytes) in [
            (BLOCK + 100, b"dirty".to_vec()),
            (IMAGE - 3, b"end".to_vec()),
            (42, vec![42 / 7]),
        ] {
            let read = entity.ask(ReadBack(at, bytes.len())).await.expect("read");
            assert_eq!(read, (IMAGE, bytes), "at {at}");
        }
        assert_eq!(
            entity.ask(Capture(1)).await.expect("ask"),
            stats(0, 0),
            "rehydration reproduced the captured image exactly",
        );
    });
}

#[test]
fn one_capture_per_command() {
    let scratch = tempfile::tempdir().expect("tempdir");
    let base = base_image(scratch.path());
    let (sim, _, boxes) = rig(29, scratch.path(), EntityConfig::default().idle_after);
    let entity = boxes.entity("box/two-captures");
    sim.block_on(async move {
        entity
            .ask(Import(base))
            .await
            .expect("ask")
            .expect("import");
        entity
            .ask(Scribble(0, b"x".to_vec()))
            .await
            .expect("scribble");
        let second = entity.ask(Capture(2)).await.expect("ask");
        assert!(second.is_err(), "one capture, one record");
    });
}

/// The bound is checked on the file's length, before any put.
#[test]
fn oversized_import_is_refused_before_any_put() {
    let scratch = tempfile::tempdir().expect("tempdir");
    let huge = scratch.path().join("huge.img");
    std::fs::File::create(&huge)
        .expect("create")
        .set_len(MAX_IMAGE_BYTES + 1)
        .expect("sparse");
    let (sim, _, boxes) = rig(31, scratch.path(), EntityConfig::default().idle_after);
    let entity = boxes.entity("box/huge");
    sim.block_on(async move {
        let refused = entity
            .ask(Import(huge.to_string_lossy().into_owned()))
            .await
            .expect("ask");
        assert!(refused.is_err());
        assert_eq!(entity.ask(ReadBack(0, 0)).await.expect("size"), (0, vec![]));
    });
}
