//! The workspace facet on the clustered `Quorum` level (entity-facets §5.1, entity §1.2):
//! a file captured on one node reads back from any node (E13), survives the
//! loss of a minority of replicas (E14), and root-driven repair (entity-storage §9
//! `repair_facets`) re-replicates a checkpoint chunk a replica missed.

mod support;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxError;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_serialization::Codec;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::raft_config;
use actor_simulation::swim_config;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityRegistry;
use entity::HookCtx;
use entity::NoEvent;
use entity::facet::BlobId;
use entity::facet::Workspace;
use entity::facet::WorkspaceError;
use entity::store::EntityStoreFactory;
use entity::store::FileEntityStore;
use serde::Deserialize;
use serde::Serialize;
use support::drive;

const A: NodeId = NodeId::new(1);
const B: NodeId = NodeId::new(2);
const C: NodeId = NodeId::new(3);

#[derive(Default)]
struct Studio;

impl Entity for Studio {
    type System = SimNode;
    type State = ();
    type Event = NoEvent;
    type Facets = (Workspace,);
    const ENTITY_TYPE: &'static str = "test.WorkspaceStudio";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }

    fn register(r: &mut EntityRegistry<Self>) {
        r.accept::<Put>();
        r.accept::<Get>();
    }

    // Off the activation path, as the agent runtime does: collect orphaned chunks
    // and re-fan the live checkpoint chunks to the current replicas.
    async fn on_activate(&mut self, ctx: &HookCtx<Self>) -> Result<(), BoxError> {
        let blobs = ctx.blobs();
        ctx.system().launch(Box::pin(async move {
            blobs.collect(&BTreeSet::new()).await;
            blobs.repair_facets().await;
        }));
        Ok(())
    }
}

/// Write a file into the workspace and capture it.
#[derive(Clone, Serialize, Deserialize)]
struct Put(String, Vec<u8>);
impl Message for Put {
    type Reply = Result<(), WorkspaceError>;
    const MANIFEST: Manifest = Manifest::new("test.WorkspacePut");
}
impl EntityHandler<Put> for Studio {
    async fn handle(
        &self,
        _state: &(),
        Put(path, bytes): Put,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<(), WorkspaceError>) {
        let write = || -> Result<(), WorkspaceError> {
            let disk = ctx.workspace().dir_path()?.join(path);
            let io = |e: std::io::Error| WorkspaceError::Io(e.to_string());
            std::fs::create_dir_all(disk.parent().expect("parent")).map_err(io)?;
            std::fs::write(&disk, bytes).map_err(io)?;
            ctx.workspace().capture().map(drop)
        };
        (vec![], write())
    }
}

/// Read a file off the materialized directory: a pure read (§7).
#[derive(Clone, Serialize, Deserialize)]
struct Get(String);
impl Message for Get {
    type Reply = Result<Vec<u8>, WorkspaceError>;
    const MANIFEST: Manifest = Manifest::new("test.WorkspaceGet");
}
impl EntityHandler<Get> for Studio {
    async fn handle(
        &self,
        _state: &(),
        msg: Get,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<Vec<u8>, WorkspaceError>) {
        let read = ctx.workspace().dir_path().and_then(|dir| {
            std::fs::read(dir.join(msg.0)).map_err(|e| WorkspaceError::Io(e.to_string()))
        });
        (vec![], read)
    }
}

fn config() -> EntityConfig {
    EntityConfig {
        shards: 2,
        replication_factor: 3,
        idle_after: Duration::from_secs(60),
        snapshot_every: 8,
        ..EntityConfig::default()
    }
}

/// Three nodes hosting `Studio`, materializing under `scratch`, each on a
/// store from `store` when one is given.
fn cluster(
    sim: &Simulation,
    cfg: EntityConfig,
    scratch: &Path,
    store: Option<EntityStoreFactory>,
) -> (SimNetwork, [SimNode; 3], Vec<Entities<Studio>>) {
    let net = SimNetwork::new(sim).leader(
        swim_config(),
        raft_config(vec![A, B, C]),
        DowningPolicy::Conservative,
    );
    let systems = [net.join(A), net.join(B), net.join(C)];
    sim.run_for(Duration::from_secs(2)); // elect the control-plane leader
    let hosts = systems
        .iter()
        .map(|s| {
            let node = s.entity_node().facets_dir(scratch);
            let node = match &store {
                Some(store) => node.store(Arc::clone(store)),
                None => node,
            };
            node.entities::<Studio>(cfg.clone())
        })
        .collect();
    sim.run_for(Duration::from_secs(3)); // elect each shard group's leader
    (net, systems, hosts)
}

/// Whether `node`'s store holds a file named for blob `id`. A store is per
/// entity type, then per node (entity-storage §4).
fn blob_on_node(root: &Path, node: NodeId, id: BlobId) -> bool {
    fn walk(dir: &Path, name: &str) -> bool {
        std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .any(|entry| {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, name)
                } else {
                    path.file_name().and_then(|n| n.to_str()) == Some(name)
                }
            })
    }
    walk(
        &root.join(Studio::ENTITY_TYPE).join(node.to_string()),
        &id.to_string(),
    )
}

#[test]
fn a_file_round_trips_through_the_cluster_from_any_node() {
    let scratch = tempfile::tempdir().unwrap();
    let sim = Simulation::new(1);
    let (_net, _, hosts) = cluster(&sim, config(), scratch.path(), None);
    let (writer, reader) = (
        hosts[0].entity("workspace/42"),
        hosts[2].entity("workspace/42"),
    );
    let (wrote, read) = drive(&sim, Duration::from_secs(8), async move {
        let wrote = writer
            .ask(Put("a/b.txt".into(), b"durable".to_vec()))
            .await
            .unwrap();
        let read = reader.ask(Get("a/b.txt".into())).await.unwrap();
        (wrote, read)
    });
    assert_eq!(wrote, Ok(()));
    assert_eq!(read, Ok(b"durable".to_vec()));
}

#[test]
fn the_workspace_survives_losing_a_minority_replica() {
    let scratch = tempfile::tempdir().unwrap();
    let sim = Simulation::new(2);
    let (net, _, hosts) = cluster(&sim, config(), scratch.path(), None);
    let g = hosts[0].entity("workspace/7");
    drive(&sim, Duration::from_secs(8), async move {
        g.ask(Put("f".into(), b"survives".to_vec()))
            .await
            .unwrap()
            .unwrap();
    });

    net.crash(C);
    sim.run_for(Duration::from_secs(2));

    let g = hosts[1].entity("workspace/7");
    let read = drive(&sim, Duration::from_secs(8), async move {
        g.ask(Get("f".into())).await.unwrap()
    });
    assert_eq!(read, Ok(b"survives".to_vec()));
}

/// A replica partitioned during a checkpoint misses its chunk; after the heal,
/// the re-activation's repair re-fans the chunk to it.
#[test]
fn repair_re_replicates_a_chunk_a_partitioned_replica_missed() {
    let sim = Simulation::new(3);
    let dir = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let cfg = EntityConfig {
        idle_after: Duration::from_secs(1), // hibernate, to force a re-activation
        snapshot_every: 1,                  // checkpoint on every commit
        ..config()
    };
    let store = FileEntityStore::factory(dir.path(), Codec::Json);
    let (net, systems, hosts) = cluster(&sim, cfg, scratch.path(), Some(store));
    let key = "workspace/9";
    let content = b"a chunk one replica must catch up on".to_vec();
    // A whole small file is one checkpoint chunk.
    let id = BlobId::of(&content);

    // Partition a replica that neither leads the shard nor is the caller A, so
    // the write still reaches a quorum.
    let leader = hosts[0].leader(key).expect("the shard elected a leader");
    let victim = [B, C].into_iter().find(|&n| n != leader).expect("a victim");
    let rest: Vec<NodeId> = [A, B, C].into_iter().filter(|&n| n != victim).collect();
    net.partition(&[victim], &rest);
    sim.run_for(Duration::from_secs(3));

    // Retries absorb the routing churn of the partition.
    let (g, system) = (hosts[0].clone(), systems[0].clone());
    drive(&sim, Duration::from_secs(30), {
        let content = content.clone();
        async move {
            for _ in 0..30 {
                let put = Put("data".into(), content.clone());
                if let Ok(Ok(())) = g.entity(key).ask_timeout(put, Duration::from_secs(3)).await {
                    return;
                }
                system.sleep(Duration::from_millis(500)).await;
            }
            panic!("the write never reached the majority side");
        }
    });
    sim.run_for(Duration::from_secs(3)); // let the checkpoint land
    assert!(
        !blob_on_node(dir.path(), victim, id),
        "the victim missed the chunk"
    );

    net.heal();
    sim.run_for(Duration::from_secs(5));
    let g = hosts[0].entity(key);
    let read = drive(&sim, Duration::from_secs(20), async move {
        g.ask_timeout(Get("data".into()), Duration::from_secs(5))
            .await
            .unwrap()
    });
    assert_eq!(read, Ok(content));
    sim.run_for(Duration::from_secs(10)); // let the background repair drain
    assert!(
        blob_on_node(dir.path(), victim, id),
        "repair re-replicated the chunk"
    );
}
