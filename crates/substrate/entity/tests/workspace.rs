//! The workspace facet on the `Local` level (entity-facets §5.1): captured file deltas
//! commit with the command (E19), an unchanged tree or an excluded cache
//! commits nothing (§7), an entity type chooses what its captures skip, and the
//! checkpoint plus delta records rehydrate the
//! directory byte for byte across hibernation (E12, E20). What no capture
//! committed holds the entity resident, unless its type gives that up.

use std::marker::PhantomData;
use std::time::Duration;

use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor_simulation::Recorder;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityHandler;
use entity::NoEvent;
use entity::facet::Caches;
use entity::facet::Workspace;
use entity::facet::WorkspaceError;
use entity::facet::WorkspacePolicy;
use serde::Deserialize;
use serde::Serialize;

/// An entity whose workspace captures skip `P`'s names.
struct Studio<P = Caches>(PhantomData<fn() -> P>);

impl<P> Default for Studio<P> {
    fn default() -> Studio<P> {
        Studio(PhantomData)
    }
}

/// A studio that keeps a repository's history and skips only its scratch
/// directory.
struct Scratch;

impl WorkspacePolicy for Scratch {
    const EXCLUDED: &'static [&'static str] = &["scratch"];
}

impl<P: WorkspacePolicy> Entity for Studio<P> {
    type System = SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = (Workspace<P>,);
    const ENTITY_TYPE: &'static str = "test.WorkspaceStudio";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }
}

/// Write `path` out of band (delete it on `None`), then capture. Replies with
/// the number of staged changes.
#[derive(Clone, Serialize, Deserialize)]
struct Write(String, Option<Vec<u8>>);
impl Message for Write {
    type Reply = Result<usize, WorkspaceError>;
    const MANIFEST: Manifest = Manifest::new("test.WorkspaceWrite");
}
impl<P: WorkspacePolicy> EntityHandler<Write> for Studio<P> {
    async fn handle(
        &mut self,
        Write(path, content): Write,
        ctx: &mut EntityCtx<Self>,
    ) -> Result<usize, WorkspaceError> {
        let disk = ctx.workspace().dir_path().expect("dir").join(path);
        match content {
            Some(bytes) => {
                std::fs::create_dir_all(disk.parent().expect("parent")).expect("mkdir");
                std::fs::write(&disk, bytes).expect("write");
            }
            None => std::fs::remove_file(&disk).expect("remove"),
        }

        ctx.workspace().capture().map(|c| c.written + c.removed)
    }
}

/// Read a file off the materialized directory: a pure read (§7).
#[derive(Clone, Serialize, Deserialize)]
struct Get(String);
impl Message for Get {
    type Reply = Option<Vec<u8>>;
    const MANIFEST: Manifest = Manifest::new("test.WorkspaceGet");
}
impl<P: WorkspacePolicy> EntityHandler<Get> for Studio<P> {
    async fn handle(&mut self, msg: Get, ctx: &mut EntityCtx<Self>) -> Option<Vec<u8>> {
        let dir = ctx.workspace().dir_path().expect("dir");
        std::fs::read(dir.join(msg.0)).ok()
    }
}

type Bytes = Option<&'static [u8]>;

/// Each write stages the given number of changes, and each changing write
/// commits once; after hibernation each path reads back as given.
fn scenario(
    seed: u64,
    snapshot_every: u64,
    writes: &'static [(&'static str, Bytes, usize)],
    after: &'static [(&'static str, Bytes)],
) {
    scenario_skipping::<Caches>(seed, snapshot_every, writes, after);
}

/// [`scenario`], for a studio whose captures skip `P`'s names.
fn scenario_skipping<P: WorkspacePolicy>(
    seed: u64,
    snapshot_every: u64,
    writes: &'static [(&'static str, Bytes, usize)],
    after: &'static [(&'static str, Bytes)],
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let sim = Simulation::new(seed);
    let recorder = Recorder::new();
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            events: std::sync::Arc::new(recorder.clone()),
            ..LocalConfig::default()
        },
    );
    let studios = system
        .entity_node()
        .facets_dir(dir.path())
        .entities::<Studio<P>>(EntityConfig {
            idle_after: Duration::from_millis(10),
            snapshot_every,
            ..EntityConfig::default()
        });
    let count = |pred: fn(&EntityEvent) -> bool| {
        recorder
            .events()
            .iter()
            .filter(|e| e.as_app::<EntityEvent>().is_some_and(pred))
            .count()
    };

    let entity = studios.entity("studio/0");
    sim.block_on(async move {
        for &(path, bytes, staged) in writes {
            let write = Write(path.into(), bytes.map(<[u8]>::to_vec));
            let reply = entity.ask(write).await.expect("write");
            assert_eq!(reply, Ok(staged), "{path}");
        }
    });
    let changing = writes.iter().filter(|w| w.2 > 0).count();
    let committed = count(|e| matches!(e, EntityEvent::Committed { .. }));
    assert_eq!(committed, changing);

    sim.run();
    assert_eq!(count(|e| matches!(e, EntityEvent::Deactivated { .. })), 1);

    let reread = studios.entity("studio/0");
    sim.block_on(async move {
        for &(path, bytes) in after {
            let got = reread.ask(Get(path.into())).await.expect("get");
            assert_eq!(got.as_deref(), bytes, "{path}");
        }
    });
}

#[test]
fn captured_writes_survive_hibernation_and_unchanged_trees_commit_nothing() {
    scenario(
        7,
        2,
        &[
            ("src/main.rs", Some(b"fn main() {}"), 1),
            ("notes/todo.md", Some(b"- ship it"), 1),
            ("src/main.rs", Some(b"fn main() {}"), 0),
        ],
        &[
            ("src/main.rs", Some(b"fn main() {}")),
            ("notes/todo.md", Some(b"- ship it")),
        ],
    );
}

#[test]
fn deletions_are_captured_and_survive_rehydration() {
    scenario(
        11,
        2,
        &[
            ("a.txt", Some(b"a"), 1),
            ("b.txt", Some(b"b"), 1),
            ("a.txt", None, 1),
        ],
        &[("a.txt", None), ("b.txt", Some(b"b"))],
    );
}

#[test]
fn excluded_trees_are_never_captured() {
    scenario(
        13,
        64,
        &[
            ("target/debug/app", Some(b"\x7fELF"), 0),
            (".git/HEAD", Some(b"ref: refs/heads/main"), 0),
        ],
        &[("target/debug/app", None), (".git/HEAD", None)],
    );
}

#[test]
fn an_entity_type_chooses_what_its_captures_skip() {
    scenario_skipping::<Scratch>(
        17,
        64,
        &[
            (".git/HEAD", Some(b"ref: refs/heads/main"), 1),
            ("target/debug/app", Some(b"\x7fELF"), 1),
            ("scratch/tmp", Some(b"x"), 0),
        ],
        &[
            (".git/HEAD", Some(b"ref: refs/heads/main")),
            ("target/debug/app", Some(b"\x7fELF")),
            ("scratch/tmp", None),
        ],
    );
}

/// Empty the workspace and ask for a compaction of the journal (entity §3.1).
#[derive(Clone, Serialize, Deserialize)]
struct Clear;
impl Message for Clear {
    type Reply = Result<(), WorkspaceError>;
    const MANIFEST: Manifest = Manifest::new("test.WorkspaceClear");
}
impl<P: WorkspacePolicy> EntityHandler<Clear> for Studio<P> {
    async fn handle(&mut self, _: Clear, ctx: &mut EntityCtx<Self>) -> Result<(), WorkspaceError> {
        let cleared = ctx.workspace().clear();
        drop(ctx.compact());
        cleared
    }
}

/// Entity-facets §5.1, entity §3.1: a clear removes the captured tree and the
/// excluded one from the directory, its commit removes every durable path,
/// and the compaction the decision asked for snapshots at the head well
/// before `snapshot_every` would.
#[test]
fn a_clear_empties_the_directory_and_a_requested_compaction_snapshots_at_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sim = Simulation::new(19);
    let recorder = Recorder::new();
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            events: std::sync::Arc::new(recorder.clone()),
            ..LocalConfig::default()
        },
    );
    let studios = system
        .entity_node()
        .facets_dir(dir.path())
        .entities::<Studio>(EntityConfig {
            idle_after: Duration::from_millis(10),
            snapshot_every: 4096,
            ..EntityConfig::default()
        });
    let snapshots = || {
        let events = recorder.events();
        let snapshotted = |e: &EntityEvent| matches!(e, EntityEvent::Snapshotted { .. });
        let events = events.iter().filter_map(|e| e.as_app::<EntityEvent>());
        events.filter(|e| snapshotted(e)).count()
    };

    let entity = studios.entity("studio/0");
    sim.block_on(async move {
        for path in ["src/main.rs", "notes/todo.md", "target/debug/app"] {
            let write = Write(path.into(), Some(b"bytes".to_vec()));
            entity.ask(write).await.expect("write").expect("capture");
        }
        assert_eq!(entity.ask(Clear).await.expect("clear"), Ok(()));
        // The same activation: nothing has rebuilt the directory.
        for path in ["src/main.rs", "notes/todo.md", "target/debug/app"] {
            let got = entity.ask(Get(path.into())).await.expect("get");
            assert_eq!(got, None, "{path}");
        }
    });
    assert_eq!(snapshots(), 1, "the clear's decision asked for one");

    sim.run();
    let reread = studios.entity("studio/0");
    sim.block_on(async move {
        for path in ["src/main.rs", "notes/todo.md"] {
            let got = reread.ask(Get(path.into())).await.expect("get");
            assert_eq!(got, None, "{path} is durably gone");
        }
    });
}

/// A studio that gives up what its captures did not take.
struct Careless;

impl WorkspacePolicy for Careless {
    const EXCLUDED: &'static [&'static str] = Caches::EXCLUDED;
    const HOLDS_UNCAPTURED: bool = false;
}

/// Write a file and leave it uncaptured.
#[derive(Clone, Serialize, Deserialize)]
struct Scribble(String, Vec<u8>);
impl Message for Scribble {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.WorkspaceScribble");
}
impl<P: WorkspacePolicy> EntityHandler<Scribble> for Studio<P> {
    async fn handle(&mut self, Scribble(path, bytes): Scribble, ctx: &mut EntityCtx<Self>) {
        let disk = ctx.workspace().dir_path().expect("dir").join(path);
        std::fs::create_dir_all(disk.parent().expect("parent")).expect("mkdir");
        std::fs::write(disk, bytes).expect("write");
    }
}

/// Capture, and reply with whether the capture was staged.
#[derive(Clone, Serialize, Deserialize)]
struct Capture;
impl Message for Capture {
    type Reply = bool;
    const MANIFEST: Manifest = Manifest::new("test.WorkspaceCapture");
}
impl<P: WorkspacePolicy> EntityHandler<Capture> for Studio<P> {
    async fn handle(&mut self, _: Capture, ctx: &mut EntityCtx<Self>) -> bool {
        ctx.workspace().capture().is_ok()
    }
}

/// Reply with the workspace's directory, for a test to change behind the
/// entity's back, as a sandbox does.
#[derive(Clone, Serialize, Deserialize)]
struct Where;
impl Message for Where {
    type Reply = std::path::PathBuf;
    const MANIFEST: Manifest = Manifest::new("test.WorkspaceWhere");
}
impl<P: WorkspacePolicy> EntityHandler<Where> for Studio<P> {
    async fn handle(&mut self, _: Where, ctx: &mut EntityCtx<Self>) -> std::path::PathBuf {
        ctx.workspace().dir_path().expect("dir")
    }
}

/// One studio of `P` on a node of its own, with an idle window of 10 ms.
struct Idler<P: WorkspacePolicy> {
    _scratch: tempfile::TempDir,
    sim: Simulation,
    recorder: Recorder,
    studios: entity::Entities<Studio<P>>,
}

impl<P: WorkspacePolicy> Idler<P> {
    fn new(seed: u64) -> Idler<P> {
        let scratch = tempfile::tempdir().expect("tempdir");
        let sim = Simulation::new(seed);
        let recorder = Recorder::new();
        let system = LocalSystem::start(
            sim.clock(),
            sim.entropy(),
            sim.spawner(),
            LocalConfig {
                events: std::sync::Arc::new(recorder.clone()),
                ..LocalConfig::default()
            },
        );
        let node = system.entity_node().facets_dir(scratch.path());
        let studios = node.entities(EntityConfig {
            idle_after: Duration::from_millis(10),
            ..EntityConfig::default()
        });
        Idler {
            _scratch: scratch,
            sim,
            recorder,
            studios,
        }
    }

    fn ask<M: Message + Clone>(&self, msg: M) -> M::Reply
    where
        Studio<P>: EntityHandler<M>,
    {
        let studio = self.studios.entity("studio/0");
        self.sim
            .block_on(async move { studio.ask(msg).await })
            .expect("ask")
    }

    /// Whether the studio hibernates within a hundred idle windows.
    fn hibernates(&self) -> bool {
        let ended = || {
            let events = self.recorder.events();
            let ended = |e: &EntityEvent| matches!(e, EntityEvent::Deactivated { .. });
            let events = events.iter().filter_map(|e| e.as_app::<EntityEvent>());
            events.filter(|e| ended(e)).count()
        };
        let before = ended();
        self.sim.run_for(Duration::from_secs(1));
        ended() > before
    }
}

fn scribble(path: &str) -> Scribble {
    Scribble(path.into(), b"kept".to_vec())
}

/// Entity-facets §5.1: the studio has no veto and no flag of its own, and
/// still what it left uncaptured outlasts its idle window.
#[test]
fn an_uncaptured_write_holds_the_entity_until_its_capture_commits() {
    let idler = Idler::<Caches>::new(29);
    idler.ask(scribble("note"));
    assert!(!idler.hibernates(), "the write is nowhere else");

    assert!(idler.ask(Capture));
    assert!(idler.hibernates(), "the write is in the journal");
    assert_eq!(idler.ask(Get("note".into())), Some(b"kept".to_vec()));
}

/// A capture says nothing of what a sandbox writes after it.
#[test]
fn a_write_after_the_capture_holds_the_entity_again() {
    let idler = Idler::<Caches>::new(31);
    let dir = idler.ask(Where);
    idler.ask(scribble("note"));
    assert!(idler.ask(Capture));
    std::fs::write(dir.join("note"), b"late").expect("write");
    assert!(!idler.hibernates());

    assert!(idler.ask(Capture));
    assert!(idler.hibernates());
    assert_eq!(idler.ask(Get("note".into())), Some(b"late".to_vec()));
}

#[test]
fn a_capture_that_fails_leaves_the_entity_held() {
    let idler = Idler::<Caches>::new(37);
    let big = idler.ask(Where).join("big");
    idler.ask(scribble("note"));
    // Sparse: the bound counts lengths before it reads a byte.
    let file = std::fs::File::create(&big).expect("create");
    file.set_len(entity::facet::MAX_TREE_BYTES).expect("grow");
    assert!(!idler.ask(Capture), "over the bound");
    assert!(!idler.hibernates());

    std::fs::remove_file(big).expect("remove");
    assert!(idler.ask(Capture));
    assert!(idler.hibernates());
}

/// What no capture would take holds nothing: a tree only read, an excluded
/// name, and a directory that is gone.
#[test]
fn an_entity_with_nothing_to_capture_hibernates() {
    let idler = Idler::<Caches>::new(41);
    idler.ask(scribble("note"));
    assert!(idler.ask(Capture));
    assert!(idler.hibernates());

    assert_eq!(idler.ask(Get("note".into())), Some(b"kept".to_vec()));
    assert!(idler.hibernates(), "only read");

    idler.ask(scribble("target/debug/app"));
    assert!(idler.hibernates(), "excluded");

    std::fs::remove_dir_all(idler.ask(Where)).expect("external loss");
    assert!(idler.hibernates(), "lost");
    assert_eq!(idler.ask(Get("note".into())), Some(b"kept".to_vec()));
}

#[test]
fn a_type_that_gives_up_uncaptured_writes_hibernates_over_them() {
    let idler = Idler::<Careless>::new(43);
    idler.ask(scribble("note"));
    assert!(idler.hibernates());
    assert_eq!(idler.ask(Get("note".into())), None);
}
