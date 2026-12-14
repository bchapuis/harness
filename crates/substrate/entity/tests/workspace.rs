//! The workspace facet on the `Local` level (entity-facets §5.1): captured file deltas
//! commit with the command (E19), an unchanged tree or an excluded cache
//! commits nothing (§7), an entity type chooses what its captures skip, and the
//! checkpoint plus delta records rehydrate the
//! directory byte for byte across hibernation (E12, E20).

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
use entity::facet::Exclusions;
use entity::facet::Workspace;
use entity::facet::WorkspaceError;
use serde::Deserialize;
use serde::Serialize;

/// An entity whose workspace captures skip `X`'s names.
struct Studio<X = Caches>(PhantomData<fn() -> X>);

impl<X> Default for Studio<X> {
    fn default() -> Studio<X> {
        Studio(PhantomData)
    }
}

/// A studio that keeps a repository's history and skips only its scratch
/// directory.
struct Scratch;

impl Exclusions for Scratch {
    const NAMES: &'static [&'static str] = &["scratch"];
}

impl<X: Exclusions> Entity for Studio<X> {
    type System = SimSystem;
    type State = ();
    type Event = NoEvent;
    type Facets = (Workspace<X>,);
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
impl<X: Exclusions> EntityHandler<Write> for Studio<X> {
    async fn handle(
        &self,
        _state: &(),
        Write(path, content): Write,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<usize, WorkspaceError>) {
        let disk = ctx.workspace().dir_path().expect("dir").join(path);
        match content {
            Some(bytes) => {
                std::fs::create_dir_all(disk.parent().expect("parent")).expect("mkdir");
                std::fs::write(&disk, bytes).expect("write");
            }
            None => std::fs::remove_file(&disk).expect("remove"),
        }
        let staged = ctx.workspace().capture().map(|c| c.written + c.removed);
        (vec![], staged)
    }
}

/// Read a file off the materialized directory: a pure read (§7).
#[derive(Clone, Serialize, Deserialize)]
struct Get(String);
impl Message for Get {
    type Reply = Option<Vec<u8>>;
    const MANIFEST: Manifest = Manifest::new("test.WorkspaceGet");
}
impl<X: Exclusions> EntityHandler<Get> for Studio<X> {
    async fn handle(
        &self,
        _state: &(),
        msg: Get,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Option<Vec<u8>>) {
        let dir = ctx.workspace().dir_path().expect("dir");
        (vec![], std::fs::read(dir.join(msg.0)).ok())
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

/// [`scenario`], for a studio whose captures skip `X`'s names.
fn scenario_skipping<X: Exclusions>(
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
        .entities::<Studio<X>>(EntityConfig {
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
impl<X: Exclusions> EntityHandler<Clear> for Studio<X> {
    async fn handle(
        &self,
        _state: &(),
        _: Clear,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<(), WorkspaceError>) {
        let cleared = ctx.workspace().clear();
        drop(ctx.compact());
        (vec![], cleared)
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
