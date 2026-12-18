//! The entity's content-addressed blob area, through `EntityCtx::blobs` on both
//! levels (entity §1.2, entity-storage §9): the same contract on `Local` and on
//! `Quorum` from a node that does not lead the shard (E13, E18), survival
//! across hibernation and a minority loss, and verification under corruption
//! (E17).

mod support;

use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use actor::LocalConfig;
use actor::LocalSystem;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_serialization::Codec;
use actor_simulation::Recorder;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::SimSystem;
use actor_simulation::Simulation;
use actor_simulation::raft_config;
use actor_simulation::swim_config;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityNode;
use entity::EntityRef;
use entity::EntityRegistry;
use entity::EntitySystem;
use entity::facet::BlobId;
use entity::store::EntityStoreFactory;
use entity::store::FileEntityStore;
use serde::Deserialize;
use serde::Serialize;
use support::drive;

/// Holds the ids it stored: the small state that references the bulk bytes.
struct BlobEntity<S>(PhantomData<fn() -> S>);

impl<S> Default for BlobEntity<S> {
    fn default() -> Self {
        BlobEntity(PhantomData)
    }
}

#[derive(Serialize, Deserialize)]
struct Stored(BlobId);

impl<S: EntitySystem> Entity for BlobEntity<S> {
    type System = S;
    type State = Vec<BlobId>;
    type Event = Stored;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.BlobEntity";

    fn apply(ids: &mut Vec<BlobId>, event: &Stored) {
        ids.push(event.0);
    }

    fn register(r: &mut EntityRegistry<Self>) {
        r.accept::<Put>();
        r.accept::<Fetch>();
        r.accept::<Exists>();
        r.accept::<KeepOnly>();
        r.accept::<Destroy>();
    }
}

/// Declares a command and its handler.
macro_rules! command {
    ($msg:ident($($field:ty),*) -> $reply:ty, $manifest:literal, |$m:ident, $ctx:ident| $body:expr) => {
        #[derive(Clone, Serialize, Deserialize)]
        struct $msg($($field),*);
        impl Message for $msg {
            type Reply = $reply;
            const MANIFEST: Manifest = Manifest::new($manifest);
        }
        impl<S: EntitySystem> EntityHandler<$msg> for BlobEntity<S> {
            async fn handle(
                &self,
                _ids: &Vec<BlobId>,
                $m: $msg,
                $ctx: &EntityCtx<Self>,
            ) -> (Vec<Stored>, $reply) {
                $body
            }
        }
    };
}

// The bytes are durable before the id is journaled, so a reference never
// outruns its bytes.
command!(
    Put(Vec<u8>) -> Result<BlobId, String>,
    "test.Blob.Put",
    |m, ctx| {
        match ctx.blobs().put(m.0).await {
            Ok(id) => (vec![Stored(id)], Ok(id)),
            Err(e) => (vec![], Err(e.to_string())),
        }
    }
);
command!(
    Fetch(BlobId, Option<(u64, u64)>) -> Result<Vec<u8>, String>,
    "test.Blob.Fetch",
    |m, ctx| {
        let got = ctx.blobs().get(m.0, m.1.map(|(s, e)| s..e)).await;
        (vec![], got.map_err(|e| e.to_string()))
    }
);
command!(Exists(BlobId) -> bool, "test.Blob.Exists", |m, ctx| {
    (vec![], ctx.blobs().has(m.0).await.unwrap_or(false))
});
command!(
    KeepOnly(Vec<BlobId>) -> (),
    "test.Blob.KeepOnly",
    |m, ctx| {
        ctx.blobs()
            .collect(&m.0.into_iter().collect::<BTreeSet<_>>())
            .await;
        (vec![], ())
    }
);
command!(Destroy() -> (), "test.Blob.Destroy", |_m, ctx| {
    ctx.blobs().destroy().await;
    (vec![], ())
});

/// The contract either level keeps: a content-hash id, a verified whole and
/// ranged read, dedup (E18), an error for a missing blob, a collection from roots, and
/// destroy.
async fn contract<S: EntitySystem>(g: EntityRef<BlobEntity<S>>) {
    let bytes = b"a bounded block of workspace bytes".to_vec();
    let id = g.ask(Put(bytes.clone())).await.unwrap().unwrap();
    assert_eq!(id, BlobId::of(&bytes));
    assert_eq!(
        g.ask(Put(bytes.clone())).await.unwrap(),
        Ok(id),
        "equal content stores once"
    );
    assert_eq!(g.ask(Fetch(id, None)).await.unwrap(), Ok(bytes.clone()));
    assert_eq!(
        g.ask(Fetch(id, Some((2, 8)))).await.unwrap(),
        Ok(bytes[2..8].to_vec())
    );

    // A blob of several 1 KiB chunks, read at chunk boundaries, across them,
    // empty, and past its end: a range is clamped to the blob, never refused.
    let large: Vec<u8> = (0..5000u32).map(|i| (i * 13 + i / 1024) as u8).collect();
    let large_id = g.ask(Put(large.clone())).await.unwrap().unwrap();
    for (start, end) in [
        (0, 1024),
        (1024, 2048),
        (1023, 1025),
        (3, 4999),
        (4096, 5000),
        (2048, 2048),
        (4999, 6000),
        (5000, 5010),
        (9000, 9100),
        (30, 10),
    ] {
        let want = {
            let s = start.min(5000);
            large[s..end.min(5000).max(s)].to_vec()
        };
        assert_eq!(
            g.ask(Fetch(large_id, Some((start as u64, end as u64))))
                .await
                .unwrap(),
            Ok(want),
            "range {start}..{end}"
        );
    }

    let absent = BlobId::of(b"never stored");
    assert!(
        g.ask(Fetch(absent, None)).await.unwrap().is_err(),
        "an error, not wrong bytes"
    );
    assert!(!g.ask(Exists(absent)).await.unwrap());

    let orphan = g.ask(Put(b"orphan".to_vec())).await.unwrap().unwrap();
    g.ask(KeepOnly(vec![id])).await.unwrap();
    assert!(g.ask(Exists(id)).await.unwrap(), "the live blob survives");
    assert!(!g.ask(Exists(orphan)).await.unwrap(), "the orphan is swept");

    g.ask(Destroy()).await.unwrap();
    assert!(
        !g.ask(Exists(id)).await.unwrap(),
        "destroy drops the whole area"
    );
}

/// `system`'s node, on `store` when one is given.
fn node<S: EntitySystem>(system: &S, store: Option<EntityStoreFactory>) -> EntityNode<S> {
    match store {
        Some(store) => system.entity_node().store(store),
        None => system.entity_node(),
    }
}

fn local(
    store: Option<EntityStoreFactory>,
    cfg: EntityConfig,
) -> (Simulation, Recorder, Entities<BlobEntity<SimSystem>>) {
    let sim = Simulation::new(7);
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
    let blobs = node(&system, store).entities::<BlobEntity<SimSystem>>(cfg);
    (sim, recorder, blobs)
}

/// R = 3 over three nodes; the write quorum is the majority.
fn cluster(
    seed: u64,
    store: Option<&Path>,
) -> (Simulation, SimNetwork, Vec<Entities<BlobEntity<SimNode>>>) {
    let sim = Simulation::new(seed);
    let nodes = [1, 2, 3].map(NodeId::new);
    let net = SimNetwork::new(&sim).leader(
        swim_config(),
        raft_config(nodes.to_vec()),
        DowningPolicy::Conservative,
    );
    let systems = nodes.map(|n| net.join(n));
    sim.run_for(Duration::from_secs(2)); // elect the control-plane leader
    let cfg = EntityConfig {
        shards: 2,
        replication_factor: 3,
        idle_after: Duration::from_secs(60),
        snapshot_every: 8,
        ..EntityConfig::default()
    };
    let store = store.map(|dir| FileEntityStore::factory(dir, Codec::Json));
    let hosts = systems
        .iter()
        .map(|s| node(s, store.clone()).entities(cfg.clone()))
        .collect();
    sim.run_for(Duration::from_secs(3)); // elect each shard group's leader
    (sim, net, hosts)
}

/// Every file under `root` named for blob `id`: the file store names a blob
/// file by its content hash.
fn blob_files(root: &Path, id: BlobId) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for path in std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
        {
            if path.is_dir() {
                stack.push(path);
            } else if path.file_name().and_then(|n| n.to_str()) == Some(&id.to_string()) {
                found.push(path);
            }
        }
    }
    found
}

fn tamper(root: &Path, id: BlobId) -> usize {
    let files = blob_files(root, id);
    for file in &files {
        std::fs::write(file, b"tampered, no longer matches its content id").unwrap();
    }
    files.len()
}

#[test]
fn the_blob_contract_holds_on_the_local_tier() {
    let (sim, _, blobs) = local(None, EntityConfig::default());
    sim.block_on(contract(blobs.entity("workspace/0")));
}

#[test]
fn the_blob_contract_holds_through_the_quorum_from_any_node() {
    let (sim, _net, hosts) = cluster(1, None);
    drive(
        &sim,
        Duration::from_secs(8),
        contract(hosts[2].entity("workspace/42")),
    );
}

#[test]
fn blobs_survive_hibernation() {
    let hibernating = EntityConfig {
        idle_after: Duration::from_millis(10),
        snapshot_every: 1,
        ..EntityConfig::default()
    };
    let (sim, recorder, blobs) = local(None, hibernating);
    let g = blobs.entity("workspace/0");
    let id = sim.block_on(async move { g.ask(Put(b"survives".to_vec())).await.unwrap().unwrap() });
    sim.run();
    assert!(
        recorder.events().iter().any(|e| matches!(
            e.as_app::<EntityEvent>(),
            Some(EntityEvent::Deactivated { .. })
        )),
        "the idle entity must hibernate",
    );
    let g = blobs.entity("workspace/0");
    let got = sim.block_on(async move { g.ask(Fetch(id, None)).await.unwrap() });
    assert_eq!(got, Ok(b"survives".to_vec()));
}

/// A put acks at W=2 of R=3, so a crashed replica leaves a quorum holding it.
#[test]
fn a_blob_survives_losing_a_minority_of_replicas() {
    let (sim, net, hosts) = cluster(2, None);
    let g = hosts[0].entity("workspace/7");
    let id = drive(&sim, Duration::from_secs(8), async move {
        g.ask(Put(b"durable".to_vec())).await.unwrap().unwrap()
    });
    net.crash(NodeId::new(3));
    sim.run_for(Duration::from_secs(2));
    let g = hosts[1].entity("workspace/7");
    let got = drive(&sim, Duration::from_secs(8), async move {
        g.ask(Fetch(id, None)).await.unwrap()
    });
    assert_eq!(got, Ok(b"durable".to_vec()));
}

/// E17: with the only copy tampered, `get` re-hashes and errors.
#[test]
fn a_corrupt_blob_is_detected_and_never_returned() {
    let dir = tempfile::tempdir().unwrap();
    let store = FileEntityStore::factory(dir.path(), Codec::Json);
    let (sim, _, blobs) = local(Some(store), EntityConfig::default());
    let g = blobs.entity("workspace/0");
    let id = sim.block_on(async move {
        g.ask(Put(b"the real bytes".to_vec()))
            .await
            .unwrap()
            .unwrap()
    });
    assert!(
        tamper(dir.path(), id) >= 1,
        "the blob file must exist to corrupt"
    );
    let g = blobs.entity("workspace/0");
    let got = sim.block_on(async move { g.ask(Fetch(id, None)).await.unwrap() });
    assert!(got.is_err(), "{got:?}");
}

/// E17, entity-storage §9: a read on the leader whose copy is tampered falls through
/// to a verifying peer, and heals the local copy in place, so the next read is
/// served from it.
#[test]
fn a_tampered_local_copy_falls_through_and_is_healed_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let (sim, _net, hosts) = cluster(1, Some(dir.path()));
    let entities = hosts[0].clone();
    let key = "workspace/heal";
    let bytes = b"repaired in place from a verifying replica".to_vec();
    let fetch = |id| {
        let g = entities.entity(key);
        drive(&sim, Duration::from_secs(8), async move {
            g.ask(Fetch(id, None)).await.unwrap()
        })
    };

    let g = entities.entity(key);
    let id = drive(&sim, Duration::from_secs(8), {
        let bytes = bytes.clone();
        async move { g.ask(Put(bytes)).await.unwrap().unwrap() }
    });
    let leader = entities.leader(key).expect("the shard elected a leader");
    let leader_dir = dir
        .path()
        .join(BlobEntity::<SimNode>::ENTITY_TYPE)
        .join(leader.to_string());
    let local_id = || {
        blob_files(&leader_dir, id)
            .first()
            .map(|f| BlobId::of(&std::fs::read(f).unwrap()))
    };
    assert!(
        tamper(&leader_dir, id) >= 1,
        "the leader holds a copy to corrupt"
    );
    assert_ne!(local_id(), Some(id));

    assert_eq!(fetch(id), Ok(bytes.clone()));
    assert_eq!(
        local_id(),
        Some(id),
        "the corrupt copy was repaired from a peer"
    );
    assert_eq!(fetch(id), Ok(bytes));
}

/// E17, entity-storage §9: a ranged read on the leader whose copy is tampered
/// falls through to a peer for the range alone. A range is not a copy, so the
/// local one stays missing until a whole read heals it.
#[test]
fn a_tampered_local_copy_serves_a_range_from_a_peer() {
    let dir = tempfile::tempdir().unwrap();
    let (sim, _net, hosts) = cluster(1, Some(dir.path()));
    let entities = hosts[0].clone();
    let key = "workspace/range";
    let bytes: Vec<u8> = (0..20_000u32).map(|i| (i * 7 + i / 1024) as u8).collect();
    let fetch = |id, range| {
        let g = entities.entity(key);
        drive(&sim, Duration::from_secs(8), async move {
            g.ask(Fetch(id, range)).await.unwrap()
        })
    };

    let g = entities.entity(key);
    let id = drive(&sim, Duration::from_secs(8), {
        let bytes = bytes.clone();
        async move { g.ask(Put(bytes)).await.unwrap().unwrap() }
    });
    let leader = entities.leader(key).expect("the shard elected a leader");
    let leader_dir = dir
        .path()
        .join(BlobEntity::<SimNode>::ENTITY_TYPE)
        .join(leader.to_string());
    assert!(
        tamper(&leader_dir, id) >= 1,
        "the leader holds a copy to corrupt"
    );

    assert_eq!(
        fetch(id, Some((10_000, 10_100))),
        Ok(bytes[10_000..10_100].to_vec())
    );
    assert!(
        blob_files(&leader_dir, id).is_empty(),
        "the corrupt copy is evicted, and a range does not replace it"
    );
    assert_eq!(fetch(id, None), Ok(bytes.clone()));
    let healed = blob_files(&leader_dir, id);
    assert_eq!(healed.len(), 1, "a whole read heals the local copy");
    assert_eq!(BlobId::of(&std::fs::read(&healed[0]).unwrap()), id);
}
