//! Facets on the `Local` level (entity-facets §4, §5.1, §5.2): events, `kv` records,
//! and workspace deltas commit as one batch (E19), a command reads its own
//! staged writes, the composite snapshot restores every facet to one seq
//! (E12), a large value spills to the blob area, and the collection keeps exactly
//! the live facet roots.

use std::collections::BTreeSet;
use std::sync::Arc;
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
use entity::facet::BlobId;
use entity::facet::Kv;
use entity::facet::MAX_INLINE_BYTES;
use entity::facet::Workspace;
use entity::store::EntityStore;
use entity::store::MemoryEntityStore;
use serde::Deserialize;
use serde::Serialize;

/// Counts its writes as events, and keeps a `kv` map and a workspace.
#[derive(Default)]
struct Project;

#[derive(Serialize, Deserialize)]
struct Wrote;

impl Entity for Project {
    type System = SimSystem;
    type State = u64;
    type Event = Wrote;
    type Facets = (Kv, Workspace);
    const ENTITY_TYPE: &'static str = "test.Project";

    fn apply(writes: &mut u64, _event: &Wrote) {
        *writes += 1;
    }
}

/// Stage `key = value` beside an event, and echo the value read back within
/// the same command.
#[derive(Clone, Serialize, Deserialize)]
struct Set(String, Vec<u8>);
impl Message for Set {
    type Reply = Vec<u8>;
    const MANIFEST: Manifest = Manifest::new("test.ProjectSet");
}
impl EntityHandler<Set> for Project {
    async fn handle(
        &self,
        _writes: &u64,
        Set(key, value): Set,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Wrote>, Vec<u8>) {
        ctx.kv().put(&key, value).await.expect("staged put");
        let echoed = ctx.kv().get(&key).await.expect("staged get");
        (
            vec![Wrote],
            echoed.expect("a staged put is visible in-command"),
        )
    }
}

/// Write a document into the workspace and capture it, point `last` at it in
/// `kv`, and count it as an event: three facets, one batch.
#[derive(Clone, Serialize, Deserialize)]
struct SaveDoc(String, Vec<u8>);
impl Message for SaveDoc {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.ProjectSaveDoc");
}
impl EntityHandler<SaveDoc> for Project {
    async fn handle(
        &self,
        _writes: &u64,
        SaveDoc(path, bytes): SaveDoc,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Wrote>, ()) {
        let disk = ctx.workspace().dir_path().expect("dir").join(&path);
        std::fs::create_dir_all(disk.parent().expect("parent")).expect("mkdir");
        std::fs::write(&disk, bytes).expect("write");
        ctx.workspace().capture().expect("capture");
        ctx.kv().put("last", path.into_bytes()).await.expect("put");
        (vec![Wrote], ())
    }
}

/// Delete a key; it commits with the batch.
#[derive(Clone, Serialize, Deserialize)]
struct Del(String);
impl Message for Del {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.ProjectDel");
}
impl EntityHandler<Del> for Project {
    async fn handle(&self, _writes: &u64, msg: Del, ctx: &EntityCtx<Self>) -> (Vec<Wrote>, ()) {
        ctx.kv().delete(msg.0);
        (vec![], ())
    }
}

/// Collect with no application roots: what survives comes from the facet roots
/// the host unions in (entity-facets §4).
#[derive(Clone, Serialize, Deserialize)]
struct Collect;
impl Message for Collect {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.ProjectSweep");
}
impl EntityHandler<Collect> for Project {
    async fn handle(
        &self,
        _writes: &u64,
        _msg: Collect,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Wrote>, ()) {
        ctx.blobs().collect(&BTreeSet::new()).await;
        (vec![], ())
    }
}

/// A value one byte past the inline bound, so it spills to the blob area
/// (§5.1).
fn big() -> Vec<u8> {
    vec![7; MAX_INLINE_BYTES + 1]
}

/// Everything observable, read in one command.
#[derive(Clone, Serialize, Deserialize)]
struct Inspect;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Seen {
    writes: u64,
    keys: Vec<String>,
    theme: Option<Vec<u8>>,
    blob: Option<Vec<u8>>,
    /// The workspace document the `last` key names.
    last: Option<Vec<u8>>,
    /// Whether the blob area holds `big()`.
    spilled: bool,
}

impl Message for Inspect {
    type Reply = Seen;
    const MANIFEST: Manifest = Manifest::new("test.ProjectInspect");
}
impl EntityHandler<Inspect> for Project {
    async fn handle(
        &self,
        writes: &u64,
        _msg: Inspect,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Wrote>, Seen) {
        let kv = ctx.kv();
        let last = kv.get("last").await.expect("get").map(|path| {
            let path = String::from_utf8(path).expect("utf8");
            std::fs::read(ctx.workspace().dir_path().expect("dir").join(path)).expect("read")
        });
        let seen = Seen {
            writes: *writes,
            keys: kv.keys(""),
            theme: kv.get("theme").await.expect("get"),
            blob: kv.get("blob").await.expect("get"),
            last,
            spilled: ctx.blobs().has(BlobId::of(&big())).await.unwrap_or(false),
        };
        (vec![], seen)
    }
}

#[test]
fn facets_commit_together_and_survive_hibernation() {
    let scratch = tempfile::tempdir().expect("tempdir");
    let sim = Simulation::new(11);
    let recorder = Recorder::new();
    let system = LocalSystem::start(
        sim.clock(),
        sim.entropy(),
        sim.spawner(),
        LocalConfig {
            events: Arc::new(recorder.clone()),
            ..LocalConfig::default()
        },
    );
    let projects = system
        .entity_node()
        .facets_dir(scratch.path())
        .entities::<Project>(EntityConfig {
            idle_after: Duration::from_millis(10),
            snapshot_every: 2, // reactivation must seed from the composite snapshot
            ..EntityConfig::default()
        });

    let entity = projects.entity("project/0");
    let before = sim.block_on(async move {
        let save = |path: &str, doc: &[u8]| SaveDoc(path.into(), doc.to_vec());
        entity.ask(save("docs/a.md", b"alpha")).await.expect("save");
        entity.ask(save("docs/b.md", b"beta!")).await.expect("save");
        let echoed = entity.ask(Set("theme".into(), b"dark".to_vec())).await;
        assert_eq!(echoed.expect("set"), b"dark");
        let echoed = entity.ask(Set("blob".into(), big())).await;
        assert_eq!(
            echoed.expect("set"),
            big(),
            "a spilled value reads back verified"
        );
        entity.ask(Inspect).await.expect("inspect")
    });
    let all = Seen {
        writes: 4,
        keys: vec!["blob".into(), "last".into(), "theme".into()],
        theme: Some(b"dark".to_vec()),
        blob: Some(big()),
        last: Some(b"beta!".to_vec()),
        spilled: true,
    };
    assert_eq!(before, all);

    sim.run();
    let entity = projects.entity("project/0");
    let (reactivated, swept, deleted) = sim.block_on(async move {
        let reactivated = entity.ask(Inspect).await.expect("inspect");
        entity.ask(Collect).await.expect("collect");
        let swept = entity.ask(Inspect).await.expect("inspect");
        entity.ask(Del("blob".into())).await.expect("del");
        entity.ask(Collect).await.expect("collect");
        (
            reactivated,
            swept,
            entity.ask(Inspect).await.expect("inspect"),
        )
    });
    assert_eq!(reactivated, all, "every facet rehydrates to one seq");
    assert_eq!(swept, all, "a live spilled value survives the collection");
    let reclaimed = Seen {
        keys: vec!["last".into(), "theme".into()],
        blob: None,
        spilled: false,
        ..all
    };
    assert_eq!(
        deleted, reclaimed,
        "a deleted key's spilled bytes are reclaimed"
    );

    let rehydrated: Vec<bool> = recorder
        .events()
        .iter()
        .filter_map(|e| match e.as_app::<EntityEvent>() {
            Some(EntityEvent::Rehydrated { from_snapshot, .. }) => Some(*from_snapshot),
            _ => None,
        })
        .collect();
    assert_eq!(
        rehydrated,
        [false, true],
        "reactivation seeds from the snapshot"
    );
}

/// [`Project`] after a release that dropped its `kv` map.
#[derive(Default)]
struct WithoutKv;

impl Entity for WithoutKv {
    type System = SimSystem;
    type State = u64;
    type Event = Wrote;
    type Facets = (Workspace,);
    const ENTITY_TYPE: &'static str = Project::ENTITY_TYPE;

    fn apply(writes: &mut u64, _event: &Wrote) {
        *writes += 1;
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Writes;
impl Message for Writes {
    type Reply = u64;
    const MANIFEST: Manifest = Manifest::new("test.ProjectWrites");
}
impl EntityHandler<Writes> for WithoutKv {
    async fn handle(
        &self,
        writes: &u64,
        _msg: Writes,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Wrote>, u64) {
        (vec![], *writes)
    }
}

/// Entity-facets §4.1: a facet's data that no declared facet claims aborts the
/// activation, in a snapshot as in a record. Activated without it, the entity
/// would drop it from its next snapshot.
#[test]
fn data_of_an_undeclared_facet_aborts_the_activation() {
    for snapshot_every in [0, 1] {
        let scratch = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(MemoryEntityStore::new());
        let sim = Simulation::new(12);
        let cfg = EntityConfig {
            snapshot_every,
            ..EntityConfig::default()
        };
        let node = || {
            let store = Arc::clone(&store);
            LocalSystem::start(
                sim.clock(),
                sim.entropy(),
                sim.spawner(),
                LocalConfig::default(),
            )
            .entity_node()
            .store(Arc::new(move |_, _| store.clone() as Arc<dyn EntityStore>))
            .facets_dir(scratch.path())
        };
        let entity = node().entities::<Project>(cfg.clone()).entity("project/0");
        sim.block_on(async move {
            let set = Set("theme".into(), b"dark".to_vec());
            entity.ask(set).await.expect("set")
        });
        let entity = node().entities::<WithoutKv>(cfg).entity("project/0");
        let refused = sim.block_on(async move { entity.ask(Writes).await });
        assert!(refused.is_err(), "{snapshot_every}: {refused:?}");
    }
}
