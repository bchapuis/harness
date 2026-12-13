//! The workspace facet under the cluster fault sweep (entity-facets §5.1, entity
//! §1.2): delta records on the record quorum and checkpoint chunks on the blob
//! quorum (entity-storage §9), under the full fault matrix. A read of a client's own path returns a value it may see, or an
//! error: capture byte-determinism (F1) plus lossless failover (E14).

mod support;

use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxError;
use actor::BoxFuture;
use actor::Clock;
use actor::Entropy;
use actor::Manifest;
use actor::Message;
use actor_cluster::DowningPolicy;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Invariant;
use actor_simulation::Rehost;
use actor_simulation::SimNode;
use actor_simulation::coverage_seeds;
use actor_simulation::default_invariants;
use actor_simulation::replay_cluster_sweep;
use actor_simulation::run_cluster_sweep;
use actor_simulation::run_cluster_sweep_coverage;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityError;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityRegistry;
use entity::EntitySystem;
use entity::HookCtx;
use entity::NoEvent;
use entity::facet::Workspace;
use entity::facet::WorkspaceError;
use entity::testing::DurableStores;

use serde::Deserialize;
use serde::Serialize;
use support::Exercised;

const NODES: usize = 3;
const RESIDENT: Duration = Duration::from_secs(60);
const IDLE_AFTER: Duration = Duration::from_millis(200);
const IDLE_FOR: Duration = Duration::from_millis(500);

struct Studio<S>(PhantomData<fn() -> S>);

impl<S> Default for Studio<S> {
    fn default() -> Self {
        Studio(PhantomData)
    }
}

impl<S: EntitySystem> Entity for Studio<S> {
    type System = S;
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

    fn on_activate(
        &mut self,
        ctx: &HookCtx<Self>,
    ) -> impl Future<Output = Result<(), BoxError>> + Send {
        // Root-driven blob repair off the activation path (entity-storage §9), as the
        // agent runtime does.
        let blobs = ctx.blobs();
        let system = ctx.system().clone();
        async move {
            system.launch(Box::pin(async move {
                blobs.collect(&std::collections::BTreeSet::new()).await;
                blobs.repair_facets().await;
            }));
            Ok(())
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Put {
    path: String,
    content: Vec<u8>,
}
impl Message for Put {
    type Reply = Result<u64, WorkspaceError>;
    const MANIFEST: Manifest = Manifest::new("test.WorkspacePut");
}
impl<S: EntitySystem> EntityHandler<Put> for Studio<S> {
    async fn handle(
        &self,
        _state: &(),
        msg: Put,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<u64, WorkspaceError>) {
        let dir = match ctx.workspace().dir_path() {
            Ok(dir) => dir,
            Err(e) => return (vec![], Err(e)),
        };
        let disk = dir.join(&msg.path);
        if let Some(parent) = disk.parent()
            && let Err(e) = std::fs::create_dir_all(parent)
        {
            return (vec![], Err(WorkspaceError::Io(e.to_string())));
        }
        if let Err(e) = std::fs::write(&disk, &msg.content) {
            return (vec![], Err(WorkspaceError::Io(e.to_string())));
        }
        match ctx.workspace().capture() {
            Ok(_) => (vec![], Ok(msg.content.len() as u64)),
            Err(e) => (vec![], Err(e)),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Get {
    path: String,
}
impl Message for Get {
    type Reply = Result<Vec<u8>, WorkspaceError>;
    const MANIFEST: Manifest = Manifest::new("test.WorkspaceGet");
}
impl<S: EntitySystem> EntityHandler<Get> for Studio<S> {
    async fn handle(
        &self,
        _state: &(),
        msg: Get,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<Vec<u8>, WorkspaceError>) {
        let dir = match ctx.workspace().dir_path() {
            Ok(dir) => dir,
            Err(e) => return (vec![], Err(e)),
        };
        let read =
            std::fs::read(dir.join(&msg.path)).map_err(|e| WorkspaceError::Io(e.to_string()));
        (vec![], read)
    }
}

fn content(n: u64) -> Vec<u8> {
    let len = 1 + (n % 200) as usize;
    (0..len)
        .map(|i| (n.wrapping_add(i as u64) % 251) as u8)
        .collect()
}

/// What one client may read back at one path: its last committed value, or any
/// ambiguous write since, which a later quorum recovery may adopt (entity-storage §5.1,
/// §10). Reads never narrow the set: they are read-your-leader (§7), so a
/// deposed leader may serve an older admissible value.
#[derive(Default)]
struct PathState {
    committed: Option<Vec<u8>>,
    ambiguous: Vec<Vec<u8>>,
}

impl PathState {
    /// A commit orders after every earlier attempt, so it supersedes them.
    fn committed(&mut self, bytes: Vec<u8>) {
        self.committed = Some(bytes);
        self.ambiguous.clear();
    }

    fn may_have_landed(&mut self, bytes: Vec<u8>) {
        self.ambiguous.push(bytes);
    }

    fn admits(&self, got: &[u8]) -> bool {
        self.committed.as_deref() == Some(got) || self.ambiguous.iter().any(|v| v == got)
    }
}

/// Write, read, and overwrite traffic on a few workspaces. Each client writes
/// only its own subtree (`c{client}/...`), so no cross-client race; `stale` is
/// set if a read ever returns bytes its [`PathState`] does not admit.
struct WorkspaceSweep {
    clients: usize,
    ops: u64,
    /// One scratch root for the sweep; every activation restores through a
    /// wipe, so runs cannot contaminate each other.
    scratch: tempfile::TempDir,
    /// Idle past `idle_after` so the directory is wiped and rebuilt mid-run.
    hibernating: bool,
    /// Let the nemesis kill and re-launch node processes.
    restarting: bool,
    stale: Arc<AtomicBool>,
    reads_verified: Arc<AtomicU64>,
    /// Each node's records, which a restart reloads (`DurableStores`).
    stores: DurableStores,
    exercised: Exercised,
}

impl WorkspaceSweep {
    fn new(clients: usize, ops: u64) -> WorkspaceSweep {
        WorkspaceSweep {
            clients,
            ops,
            scratch: tempfile::tempdir().expect("scratch tempdir"),
            hibernating: false,
            restarting: false,
            stale: Arc::new(AtomicBool::new(false)),
            reads_verified: Arc::new(AtomicU64::new(0)),
            stores: DurableStores::default(),
            exercised: Exercised::default(),
        }
    }

    fn hibernating(clients: usize, ops: u64) -> WorkspaceSweep {
        WorkspaceSweep {
            hibernating: true,
            restarting: true,
            ..WorkspaceSweep::new(clients, ops)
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
            snapshot_every: if self.hibernating { 3 } else { 8 },
            ..EntityConfig::default()
        }
    }

    /// F1 and E14: no read went stale, and at least one read was checked.
    fn assert_reads_never_stale(&self) {
        assert!(
            !self.stale.load(Ordering::SeqCst),
            "a read returned bytes other than the last committed write (F1/E14)",
        );
        assert!(
            self.reads_verified.load(Ordering::SeqCst) > 0,
            "no read ever returned bytes: the integrity check never ran",
        );
    }
}

impl ClusterWorkload for WorkspaceSweep {
    fn name(&self) -> &'static str {
        if self.hibernating {
            "entity-workspace-hibernating-sweep"
        } else {
            "entity-workspace-sweep"
        }
    }

    fn node_count(&self) -> usize {
        NODES
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), NODES, DowningPolicy::Conservative)
    }

    fn rehost(&self) -> Option<Rehost> {
        if !self.restarting {
            return None;
        }
        // The same scratch root: restore discards stale local files (a cache,
        // never truth, §1).
        let config = self.config();
        let dir = self.scratch.path().to_path_buf();
        let stores = self.stores.factory();
        Some(Arc::new(move |node: &SimNode| {
            node.entity_node()
                .store(stores.clone())
                .facets_dir(&dir)
                .entities::<Studio<SimNode>>(config.clone());
        }))
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let clients = self.clients;
        let ops = self.ops;
        let hibernating = self.hibernating;
        let restarting = self.restarting;
        let config = self.config();
        let stale = Arc::clone(&self.stale);
        let reads_verified = Arc::clone(&self.reads_verified);
        let facets = self.scratch.path().to_path_buf();
        self.stores.clear();
        let stores = self.stores.factory();
        Box::pin(async move {
            let hosts: Vec<_> = nodes
                .iter()
                .map(|s| {
                    s.entity_node()
                        .store(stores.clone())
                        .facets_dir(&facets)
                        .entities::<Studio<SimNode>>(config.clone())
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
                let stale = Arc::clone(&stale);
                let reads_verified = Arc::clone(&reads_verified);
                tasks.push(async move {
                    let mut paths: std::collections::BTreeMap<(String, String), PathState> =
                        std::collections::BTreeMap::new();
                    for op in 0..ops {
                        let key = format!("workspace/{}", entropy.next_u64() % 3);
                        let path = format!("c{c}/f{}.bin", entropy.next_u64() % 3);
                        let entity = entities.entity(&key);
                        if entropy.next_u64().is_multiple_of(2) {
                            let bytes = content(entropy.next_u64());
                            let outcome = entity
                                .ask_timeout(
                                    Put {
                                        path: path.clone(),
                                        content: bytes.clone(),
                                    },
                                    Duration::from_secs(2),
                                )
                                .await;
                            let state = paths.entry((key, path)).or_default();
                            match outcome {
                                Ok(Ok(_)) => state.committed(bytes),
                                // Refused before any store (§6, entity-storage §5).
                                Err(EntityError::NotLeader(_)) => {}
                                Err(EntityError::Unavailable(_) | EntityError::Call(_)) => {
                                    state.may_have_landed(bytes)
                                }
                                // Nothing committed, but the file was written
                                // before the capture and stays live until the
                                // next activation wipes it.
                                Ok(Err(_)) => state.may_have_landed(bytes),
                            }
                        } else if let Some(state) = paths.get(&(key.clone(), path.clone()))
                            && let Ok(Ok(got)) = entity
                                .ask_timeout(Get { path: path.clone() }, Duration::from_secs(2))
                                .await
                        {
                            if !state.admits(&got) {
                                stale.store(true, Ordering::SeqCst);
                            }
                            reads_verified.fetch_add(1, Ordering::SeqCst);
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
        invariants.push(Box::new(self.exercised.clone()));
        invariants
    }
}

/// Invariant sweep: F1 and E14 plus the actor checkers on every seed.
#[test]
fn workspace_reads_never_go_stale_under_the_cluster_sweep() {
    let workload = WorkspaceSweep::new(3, 8);
    run_cluster_sweep(&workload, sweep_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
    workload.assert_reads_never_stale();
}

/// The same claim when each read comes from a directory rebuilt from captured
/// bytes over a composite snapshot, possibly in a new process.
#[test]
fn workspace_reads_never_go_stale_across_hibernation_and_restarts() {
    let workload = WorkspaceSweep::hibernating(3, 8);
    run_cluster_sweep(&workload, sweep_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
    workload.assert_reads_never_stale();
    workload.exercised.assert_hibernated();
}

#[test]
fn workspace_hibernating_sweep_is_reproducible() {
    replay_cluster_sweep(&WorkspaceSweep::hibernating(2, 6), sweep_seeds(0..12))
        .unwrap_or_else(|f| panic!("{f}"));
}

/// Reproducibility sweep: byte-identical replay.
#[test]
fn workspace_sweep_is_reproducible() {
    replay_cluster_sweep(&WorkspaceSweep::new(2, 6), sweep_seeds(0..12))
        .unwrap_or_else(|f| panic!("{f}"));
}

/// Coverage sweep: each transport fault type fired.
#[test]
fn workspace_sweep_actually_fires_each_fault_type() {
    let stats = run_cluster_sweep_coverage(&WorkspaceSweep::new(3, 8), coverage_seeds(0..32))
        .unwrap_or_else(|f| panic!("{f}"));
    assert!(
        stats.dropped > 0 && stats.duplicated > 0 && stats.delayed > 0 && stats.blocked > 0,
        "the sweep did not fire every fault type: {stats:?}",
    );
}
