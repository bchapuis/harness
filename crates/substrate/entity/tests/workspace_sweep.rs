//! The workspace facet under the cluster fault sweep (entity-facets §5.1, entity
//! §1.2): delta records on the record quorum and checkpoint chunks on the blob
//! quorum (entity-storage §9), under the full fault matrix. A client's path turns
//! from a file into a symlink into a directory and back, each with its mode. A
//! read of it returns what the client may see there, or an error: capture
//! byte-determinism (F1) plus lossless failover (E14).

mod support;

use std::fs;
use std::io;
use std::marker::PhantomData;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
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
use entity::facet::MAX_INLINE_BYTES;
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

/// What stands at a client's path. Unlike the facet's own types, it is read and
/// written as a tool would, by path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Shape {
    File { mode: u32, bytes: Vec<u8> },
    Link { target: String },
    Dir { mode: u32, child: Vec<u8> },
}

impl Shape {
    fn draw(n: u64) -> Shape {
        let of = |modes: [u32; 4]| modes[(n / 4 % 4) as usize];
        match n % 4 {
            0 | 1 => Shape::File {
                mode: of([0o644, 0o755, 0o600, 0o444]),
                bytes: content(n),
            },
            // Some targets lead out of the workspace, and most to nothing.
            2 => Shape::Link {
                target: format!("{}f{}.bin", ["", "../../"][(n / 4 % 2) as usize], n / 8 % 3),
            },
            _ => Shape::Dir {
                mode: of([0o755, 0o700, 0o555, 0o750]),
                child: content(n),
            },
        }
    }

    fn kind(&self) -> usize {
        match self {
            Shape::File { .. } => 0,
            Shape::Link { .. } => 1,
            Shape::Dir { .. } => 2,
        }
    }

    /// Put the shape at `disk`, in place of whatever is there.
    fn place(&self, disk: &Path) -> io::Result<()> {
        let chmod = |path: &Path, mode| fs::set_permissions(path, fs::Permissions::from_mode(mode));
        fs::create_dir_all(disk.parent().expect("a client's directory"))?;
        match fs::symlink_metadata(disk) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
            Ok(meta) if meta.is_dir() => {
                chmod(disk, 0o700)?;
                fs::remove_dir_all(disk)?;
            }
            Ok(_) => fs::remove_file(disk)?,
        }
        match self {
            Shape::File { mode, bytes } => {
                fs::write(disk, bytes)?;
                chmod(disk, *mode)
            }
            Shape::Link { target } => std::os::unix::fs::symlink(target, disk),
            Shape::Dir { mode, child } => {
                fs::create_dir(disk)?;
                fs::write(disk.join("child"), child)?;
                chmod(disk, *mode)
            }
        }
    }

    /// What stands at `disk`, or `None` for nothing.
    fn observe(disk: &Path) -> io::Result<Option<Shape>> {
        let meta = match fs::symlink_metadata(disk) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            meta => meta?,
        };
        let mode = meta.permissions().mode() & 0o7777;
        Ok(Some(if meta.is_symlink() {
            let target = fs::read_link(disk)?.to_string_lossy().into_owned();
            Shape::Link { target }
        } else if meta.is_dir() {
            let child = fs::read(disk.join("child"))?;
            Shape::Dir { mode, child }
        } else {
            let bytes = fs::read(disk)?;
            Shape::File { mode, bytes }
        }))
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Put {
    path: String,
    shape: Shape,
}
impl Message for Put {
    type Reply = Result<(), WorkspaceError>;
    const MANIFEST: Manifest = Manifest::new("test.WorkspacePut");
}
impl<S: EntitySystem> EntityHandler<Put> for Studio<S> {
    async fn handle(
        &self,
        _state: &(),
        msg: Put,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<(), WorkspaceError>) {
        let put = ctx.workspace().dir_path().and_then(|dir| {
            msg.shape
                .place(&dir.join(&msg.path))
                .map_err(|e| WorkspaceError::Io(e.to_string()))?;
            ctx.workspace().capture().map(drop)
        });
        (vec![], put)
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Get {
    path: String,
}
impl Message for Get {
    type Reply = Result<Option<Shape>, WorkspaceError>;
    const MANIFEST: Manifest = Manifest::new("test.WorkspaceGet");
}
impl<S: EntitySystem> EntityHandler<Get> for Studio<S> {
    async fn handle(
        &self,
        _state: &(),
        msg: Get,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<Option<Shape>, WorkspaceError>) {
        let read = ctx.workspace().dir_path().and_then(|dir| {
            Shape::observe(&dir.join(&msg.path)).map_err(|e| WorkspaceError::Io(e.to_string()))
        });
        (vec![], read)
    }
}

/// Mostly small enough for the capture's record, and now and then a file that
/// goes to the blob area.
fn content(n: u64) -> Vec<u8> {
    let over = if (n / 16).is_multiple_of(4) {
        MAX_INLINE_BYTES
    } else {
        0
    };
    let len = over + 1 + (n % 200) as usize;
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
    /// `None` until a write commits: nothing stands at the path.
    committed: Option<Shape>,
    ambiguous: Vec<Option<Shape>>,
    /// The last commit replaced a shape of another kind.
    swapped: bool,
}

impl PathState {
    /// A commit orders after every earlier attempt, so it supersedes them.
    fn committed(&mut self, shape: Shape) {
        let old = self.committed.as_ref();
        self.swapped = old.is_some_and(|old| old.kind() != shape.kind());
        self.committed = Some(shape);
        self.ambiguous.clear();
    }

    fn may_have_landed(&mut self, shape: Shape) {
        self.ambiguous.push(Some(shape));
    }

    fn admits(&self, got: &Option<Shape>) -> bool {
        self.committed == *got || self.ambiguous.contains(got)
    }
}

/// How many reads were checked: by the kind of what stood there, and of a path
/// whose last commit changed its kind.
#[derive(Default)]
struct Verified {
    kinds: [AtomicU64; 3],
    swaps: AtomicU64,
}

/// Write, read, and overwrite traffic on a few workspaces. Each client writes
/// only its own subtree (`c{client}/...`), so no cross-client race; `stale` is
/// set if a read ever returns what its [`PathState`] does not admit.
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
    verified: Arc<Verified>,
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
            verified: Arc::default(),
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
            "a read returned something other than the last committed write (F1/E14)",
        );
        for (kind, reads) in ["file", "symlink", "directory"]
            .iter()
            .zip(&self.verified.kinds)
        {
            assert!(
                reads.load(Ordering::SeqCst) > 0,
                "no read ever returned a {kind}: its check never ran",
            );
        }
        assert!(
            self.verified.swaps.load(Ordering::SeqCst) > 0,
            "no read ever checked a path that had changed kind",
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
        let verified = Arc::clone(&self.verified);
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
                let verified = Arc::clone(&verified);
                tasks.push(async move {
                    let mut paths: std::collections::BTreeMap<(String, String), PathState> =
                        std::collections::BTreeMap::new();
                    for op in 0..ops {
                        let key = format!("workspace/{}", entropy.next_u64() % 3);
                        let path = format!("c{c}/f{}.bin", entropy.next_u64() % 3);
                        let entity = entities.entity(&key);
                        if entropy.next_u64().is_multiple_of(2) {
                            let shape = Shape::draw(entropy.next_u64());
                            let outcome = entity
                                .ask_timeout(
                                    Put {
                                        path: path.clone(),
                                        shape: shape.clone(),
                                    },
                                    Duration::from_secs(2),
                                )
                                .await;
                            let state = paths.entry((key, path)).or_default();
                            match outcome {
                                Ok(Ok(())) => state.committed(shape),
                                // Refused before any store (§6, entity-storage §5).
                                Err(EntityError::NotLeader(_)) => {}
                                Err(EntityError::Unavailable(_) | EntityError::Call(_)) => {
                                    state.may_have_landed(shape)
                                }
                                // Nothing committed, but the old shape was
                                // removed and the new one perhaps written before
                                // the capture, and that stays live until the
                                // next activation wipes it.
                                Ok(Err(_)) => {
                                    state.ambiguous.push(None);
                                    state.may_have_landed(shape);
                                }
                            }
                        } else if let Some(state) = paths.get(&(key.clone(), path.clone()))
                            && let Ok(Ok(got)) = entity
                                .ask_timeout(Get { path: path.clone() }, Duration::from_secs(2))
                                .await
                        {
                            if !state.admits(&got) {
                                stale.store(true, Ordering::SeqCst);
                            }
                            if let Some(got) = &got {
                                verified.kinds[got.kind()].fetch_add(1, Ordering::SeqCst);
                                if state.swapped {
                                    verified.swaps.fetch_add(1, Ordering::SeqCst);
                                }
                            }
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
    let workload = WorkspaceSweep::new(3, 20);
    run_cluster_sweep(&workload, coverage_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
    workload.assert_reads_never_stale();
}

/// The same claim when each read comes from a directory rebuilt from captured
/// bytes over a composite snapshot, possibly in a new process.
#[test]
fn workspace_reads_never_go_stale_across_hibernation_and_restarts() {
    let workload = WorkspaceSweep::hibernating(3, 20);
    run_cluster_sweep(&workload, coverage_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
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
