//! The disk facet under the cluster fault swarm (spec facets §5.4, entity §1.2;
//! V&V checklist #4, #5, #7, #8): failover rebuilds the image from the
//! composite-snapshot manifest (blob blocks, E17) plus the committed capture
//! records, and checkpoints run while records drop and duplicate.

mod support;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use actor_cluster::DowningPolicy;
use actor_core::ActorSystem;
use actor_core::BoxFuture;
use actor_core::Clock;
use actor_core::Entropy;
use actor_core::Manifest;
use actor_core::Message;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Invariant;
use actor_simulation::Rehost;
use actor_simulation::SimNode;
use actor_simulation::coverage_seeds;
use actor_simulation::default_invariants;
use actor_simulation::replay_cluster_swarm;
use actor_simulation::run_cluster_swarm;
use actor_simulation::run_cluster_swarm_coverage;
use actor_simulation::slow_seeds;
use actor_simulation::swim_config;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityExt;
use entity::EntityHandler;
use entity::NoEvent;
use entity::facet::Disk;
use entity::facet::DiskCaptureStats;
use entity::facet::DiskError;
use entity::testing::ActivationSingletonPerNode;
use entity::testing::CommitMonotonic;
use tempfile::TempDir;

use serde::Deserialize;
use serde::Serialize;
use support::Exercised;

/// The facet's fixed block size (spec facets §5.4).
const BLOCK: u64 = 1 << 20;
/// Two blocks, the second partial.
const IMAGE_BYTES: u64 = BLOCK + BLOCK / 2;
const NODES: usize = 3;
const RESIDENT: Duration = Duration::from_secs(60);
const IDLE_AFTER: Duration = Duration::from_millis(200);
const IDLE_FOR: Duration = Duration::from_millis(500);

/// An entity whose durable state is entirely its raw image.
#[derive(Default)]
struct DiskBox;

impl Entity for DiskBox {
    type System = SimNode;
    type State = ();
    type Event = NoEvent;
    type Facets = (Disk,);
    const ENTITY_TYPE: &'static str = "machine.DiskBox";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Stamp>();
        r.accept::<ReadStamp>();
    }
}

/// Write a stamp into the live image and capture it: one manifest record
/// through the quorum path (facets §5.4, E19). A fresh entity imports `base`
/// instead, since the import stages this command's one manifest.
#[derive(Clone, Serialize, Deserialize)]
struct Stamp {
    offset: u64,
    value: u64,
    base: String,
}
impl Message for Stamp {
    type Reply = Result<DiskCaptureStats, DiskError>;
    const MANIFEST: Manifest = Manifest::new("machine.DiskStamp");
}
impl EntityHandler<Stamp> for DiskBox {
    async fn handle(
        &self,
        _state: &(),
        msg: Stamp,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<DiskCaptureStats, DiskError>) {
        use std::io::Seek;
        use std::io::Write;
        let disk = ctx.disk();
        if disk.image_bytes().expect("size") == 0 {
            return (vec![], disk.import(std::path::Path::new(&msg.base)).await);
        }
        let path = disk.path().expect("image path");
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open image");
        file.seek(std::io::SeekFrom::Start(msg.offset))
            .expect("seek");
        file.write_all(&msg.value.to_le_bytes()).expect("write");
        drop(file);
        (vec![], disk.capture().await)
    }
}

/// Eight bytes at `offset` from the live image: a pure read (§7).
#[derive(Clone, Serialize, Deserialize)]
struct ReadStamp {
    offset: u64,
}
impl Message for ReadStamp {
    type Reply = Option<u64>;
    const MANIFEST: Manifest = Manifest::new("machine.DiskReadStamp");
}
impl EntityHandler<ReadStamp> for DiskBox {
    async fn handle(
        &self,
        _state: &(),
        msg: ReadStamp,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Option<u64>) {
        use std::io::Read;
        use std::io::Seek;
        if ctx.disk().image_bytes().expect("size") == 0 {
            return (vec![], None);
        }
        let path = ctx.disk().path().expect("image path");
        let mut file = std::fs::File::open(path).expect("open image");
        file.seek(std::io::SeekFrom::Start(msg.offset))
            .expect("seek");
        let mut bytes = [0u8; 8];
        file.read_exact(&mut bytes).expect("read");
        (vec![], Some(u64::from_le_bytes(bytes)))
    }
}

/// Stamp-and-read traffic on a few disks. One scratch directory serves every
/// run and node, with the shared base image beside the materializations:
/// restore discards stale files (a cache, never truth, §1).
struct DiskBoxSwarm {
    clients: usize,
    ops: u64,
    dir: TempDir,
    /// Idle past `idle_after` so the image is rematerialized mid-run.
    hibernating: bool,
    /// Let the nemesis kill and re-launch node processes.
    restarting: bool,
    exercised: Exercised,
}

impl DiskBoxSwarm {
    fn new(clients: usize, ops: u64) -> DiskBoxSwarm {
        DiskBoxSwarm {
            clients,
            ops,
            dir: tempfile::tempdir().expect("tempdir"),
            hibernating: false,
            restarting: false,
            exercised: Exercised::default(),
        }
    }

    /// A read must come from an image a later activation rebuilt: checkpoint
    /// blocks re-fetched and verified by content (E17), captures applied on top.
    fn hibernating(clients: usize, ops: u64) -> DiskBoxSwarm {
        DiskBoxSwarm {
            hibernating: true,
            restarting: true,
            ..DiskBoxSwarm::new(clients, ops)
        }
    }

    fn config(&self) -> EntityConfig {
        EntityConfig {
            shards: 2,
            replication_factor: 3,
            idle_after: if self.hibernating {
                IDLE_AFTER
            } else {
                RESIDENT
            },
            // Checkpoint before the first hibernation, so restore starts from one.
            snapshot_every: if self.hibernating { 2 } else { 4 },
            ..EntityConfig::default()
        }
    }

    fn base_image(&self) -> PathBuf {
        self.dir.path().join("base.img")
    }
}

impl ClusterWorkload for DiskBoxSwarm {
    fn name(&self) -> &'static str {
        if self.hibernating {
            "entity-disk-box-hibernating-swarm"
        } else {
            "entity-disk-box-swarm"
        }
    }

    fn node_count(&self) -> usize {
        NODES
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), NODES, DowningPolicy::Conservative)
    }

    fn setup(&self, _ctx: &ClusterCtx) {
        let bytes: Vec<u8> = (0..IMAGE_BYTES).map(|i| (i / 11 % 249) as u8).collect();
        std::fs::write(self.base_image(), bytes).expect("write base image");
    }

    fn rehost(&self) -> Option<Rehost> {
        if !self.restarting {
            return None;
        }
        let config = self.config();
        let dir = self.dir.path().to_path_buf();
        Some(Arc::new(move |node: &SimNode| {
            node.entity_node()
                .facets_dir(&dir)
                .entities::<DiskBox>(config.clone());
        }))
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let clients = self.clients;
        let ops = self.ops;
        let hibernating = self.hibernating;
        let restarting = self.restarting;
        let config = self.config();
        let base = self.base_image().to_string_lossy().into_owned();
        let facets = self.dir.path().to_path_buf();
        Box::pin(async move {
            let hosts: Vec<_> = nodes
                .iter()
                .map(|s| {
                    s.entity_node()
                        .facets_dir(&facets)
                        .entities::<DiskBox>(config.clone())
                })
                .collect();
            let clock = nodes[0].clock().clone();
            let entropy = nodes[0].entropy().clone();
            clock.sleep(Duration::from_secs(3)).await;

            let mut tasks = Vec::new();
            for c in 0..clients {
                // Under restarts every client uses node 1, the one the nemesis
                // never restarts; E13 still routes each call to the shard leader.
                let entities = if restarting {
                    hosts[0].clone()
                } else {
                    hosts[c % hosts.len()].clone()
                };
                let clock = clock.clone();
                let entropy = entropy.clone();
                let base = base.clone();
                tasks.push(async move {
                    for op in 0..ops {
                        let key = format!("box/{}", entropy.next_u64() % 3);
                        let entity = entities.entity(key);
                        let offset = entropy.next_u64() % (IMAGE_BYTES - 8);
                        if entropy.next_u64().is_multiple_of(2) {
                            let _ = entity
                                .ask_timeout(
                                    Stamp {
                                        offset,
                                        value: entropy.next_u64(),
                                        base: base.clone(),
                                    },
                                    Duration::from_secs(2),
                                )
                                .await;
                        } else {
                            let _ = entity
                                .ask_timeout(ReadStamp { offset }, Duration::from_secs(2))
                                .await;
                        }
                        if hibernating && op % 2 == 1 {
                            clock.sleep(IDLE_FOR).await;
                        }
                    }
                });
            }
            futures::future::join_all(tasks).await;
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants = default_invariants();
        invariants.push(Box::new(CommitMonotonic::new(
            "disk-entity-commit-monotonic",
            "entity",
        )));
        invariants.push(Box::new(ActivationSingletonPerNode::new(
            "disk-entity-activation-singleton-per-node",
            "entity",
        )));
        invariants.push(Box::new(self.exercised.clone()));
        invariants
    }
}

/// #4: the safety core plus E3/E5 and E6 hold on every seed.
#[test]
fn disk_entity_invariants_hold_under_the_cluster_swarm() {
    run_cluster_swarm(&DiskBoxSwarm::new(3, 5), slow_seeds(0..16))
        .unwrap_or_else(|f| panic!("{f}"));
}

/// The invariants across hibernation and process death, and proof that the
/// image really was rebuilt from a snapshot.
///
/// On `coverage_seeds`, the whole declared range: whether an entity commits
/// past `snapshot_every`, idles out, and is called again depends on the seed
/// (seeds 2 and 3 never hibernate), and the seeds that cover are not spread
/// evenly through the range.
#[test]
fn disk_hibernation_actually_deactivates_and_restores_from_a_snapshot() {
    let workload = DiskBoxSwarm::hibernating(3, 5);
    run_cluster_swarm(&workload, coverage_seeds(0..16)).unwrap_or_else(|f| panic!("{f}"));
    workload.exercised.assert_hibernated();
}

#[test]
fn disk_hibernating_swarm_is_reproducible() {
    replay_cluster_swarm(&DiskBoxSwarm::hibernating(2, 4), slow_seeds(0..8))
        .unwrap_or_else(|f| panic!("{f}"));
}

/// #8, on four seeds because each costs seconds and `coverage_seeds` never
/// narrows.
#[test]
fn disk_cluster_swarm_actually_fires_each_fault_type() {
    let stats = run_cluster_swarm_coverage(&DiskBoxSwarm::new(3, 5), coverage_seeds(0..4))
        .unwrap_or_else(|f| panic!("{f}"));
    assert!(
        stats.dropped > 0 && stats.duplicated > 0 && stats.delayed > 0 && stats.blocked > 0,
        "the sweep did not fire every fault type: {stats:?}",
    );
}

/// #7: byte-identical replay with real image files on every node.
#[test]
fn disk_cluster_swarm_is_reproducible() {
    replay_cluster_swarm(&DiskBoxSwarm::new(2, 4), slow_seeds(0..8))
        .unwrap_or_else(|f| panic!("{f}"));
}
