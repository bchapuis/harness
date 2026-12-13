//! The content-addressed blob store under the cluster fault sweep (entity-storage §9),
//! with faults on the unfenced blob RPCs.
//!
//! Address integrity (E17) and pure content ids (E18) are asserted in the
//! workload over shared flags: the blob path carries no `Seq` or term, so no
//! `EntityEvent` reaches an event-stream invariant.

mod support;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorSystem;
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
use entity::EntityExt;
use entity::EntityHandler;
use entity::facet::BlobId;
use entity::testing::DurableStores;

use serde::Deserialize;
use serde::Serialize;
use support::Exercised;

const NODES: usize = 3;
const RESIDENT: Duration = Duration::from_secs(60);
const IDLE_AFTER: Duration = Duration::from_millis(200);
const IDLE_FOR: Duration = Duration::from_millis(500);

/// Folds the ids it stored; the bytes live in `ctx.blobs()`.
#[derive(Default)]
struct BlobEntity;

#[derive(Default, Serialize, Deserialize)]
struct Stored {
    ids: Vec<BlobId>,
}

#[derive(Serialize, Deserialize)]
enum Recorded {
    Put(BlobId),
}

impl Entity for BlobEntity {
    type System = SimNode;
    type State = Stored;
    type Event = Recorded;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.BlobEntity";

    fn apply(state: &mut Stored, event: &Recorded) {
        match event {
            Recorded::Put(id) => state.ids.push(*id),
        }
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Put>();
        r.accept::<Fetch>();
        r.accept::<Exists>();
        r.accept::<KeepOnly>();
    }
}

/// The bytes reach a write quorum before the id is journaled (entity-storage §9).
#[derive(Clone, Serialize, Deserialize)]
struct Put(Vec<u8>);
impl Message for Put {
    type Reply = Result<BlobId, String>;
    const MANIFEST: Manifest = Manifest::new("test.Blob.Put");
}
impl EntityHandler<Put> for BlobEntity {
    async fn handle(
        &self,
        _state: &Stored,
        msg: Put,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Recorded>, Result<BlobId, String>) {
        match ctx.blobs().put(msg.0).await {
            Ok(id) => (vec![Recorded::Put(id)], Ok(id)),
            Err(e) => (vec![], Err(e.to_string())),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Fetch(BlobId);
impl Message for Fetch {
    type Reply = Result<Vec<u8>, String>;
    const MANIFEST: Manifest = Manifest::new("test.Blob.Fetch");
}
impl EntityHandler<Fetch> for BlobEntity {
    async fn handle(
        &self,
        _state: &Stored,
        msg: Fetch,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Recorded>, Result<Vec<u8>, String>) {
        (
            vec![],
            ctx.blobs()
                .get(msg.0, None)
                .await
                .map_err(|e| e.to_string()),
        )
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Exists(BlobId);
impl Message for Exists {
    type Reply = bool;
    const MANIFEST: Manifest = Manifest::new("test.Blob.Exists");
}
impl EntityHandler<Exists> for BlobEntity {
    async fn handle(
        &self,
        _state: &Stored,
        msg: Exists,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Recorded>, bool) {
        (vec![], ctx.blobs().has(msg.0).await.unwrap_or(false))
    }
}

/// Collect every blob not listed (mark from roots).
#[derive(Clone, Serialize, Deserialize)]
struct KeepOnly(Vec<BlobId>);
impl Message for KeepOnly {
    type Reply = bool;
    const MANIFEST: Manifest = Manifest::new("test.Blob.KeepOnly");
}
impl EntityHandler<KeepOnly> for BlobEntity {
    async fn handle(
        &self,
        _state: &Stored,
        msg: KeepOnly,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<Recorded>, bool) {
        let live = msg.0.into_iter().collect();
        ctx.blobs().collect(&live).await;
        (vec![], true)
    }
}

fn config(hibernating: bool) -> EntityConfig {
    EntityConfig {
        shards: 2,
        replication_factor: 3,
        idle_after: if hibernating { IDLE_AFTER } else { RESIDENT },
        snapshot_every: if hibernating { 3 } else { 8 },
        ..EntityConfig::default()
    }
}

/// Distinct draws address distinct blobs and equal draws dedup.
fn content(n: u64) -> Vec<u8> {
    let len = 1 + (n % 200) as usize;
    (0..len)
        .map(|i| (n.wrapping_add(i as u64) % 251) as u8)
        .collect()
}

/// Put, get, has, and collection traffic on a few blob entities. `corrupt` is set if a
/// get returns bytes that do not match its id (E17), `wrong_id` if a put mints
/// an id that is not the content hash (E18).
struct BlobSweep {
    clients: usize,
    ops: u64,
    /// Idle past `idle_after` so each blob area is torn down and rebuilt mid-run.
    hibernating: bool,
    /// Let the nemesis kill and re-launch node processes.
    restarting: bool,
    corrupt: Arc<AtomicBool>,
    wrong_id: Arc<AtomicBool>,
    gets_verified: Arc<AtomicU64>,
    /// Each node's records, which a restart reloads (`DurableStores`).
    stores: DurableStores,
    exercised: Exercised,
}

impl BlobSweep {
    fn new(clients: usize, ops: u64) -> BlobSweep {
        BlobSweep {
            clients,
            ops,
            hibernating: false,
            restarting: false,
            corrupt: Arc::new(AtomicBool::new(false)),
            wrong_id: Arc::new(AtomicBool::new(false)),
            gets_verified: Arc::new(AtomicU64::new(0)),
            stores: DurableStores::default(),
            exercised: Exercised::default(),
        }
    }

    fn hibernating(clients: usize, ops: u64) -> BlobSweep {
        BlobSweep {
            hibernating: true,
            restarting: true,
            ..BlobSweep::new(clients, ops)
        }
    }

    /// E17 and E18 held, and at least one get was checked.
    fn assert_integrity(&self) {
        assert!(
            !self.corrupt.load(Ordering::SeqCst),
            "a get returned bytes that did not verify against the requested id (E17)",
        );
        assert!(
            !self.wrong_id.load(Ordering::SeqCst),
            "a put minted an id that was not the content hash (E18)",
        );
        assert!(
            self.gets_verified.load(Ordering::SeqCst) > 0,
            "no get ever returned bytes: the integrity check never ran",
        );
    }
}

impl ClusterWorkload for BlobSweep {
    fn name(&self) -> &'static str {
        if self.hibernating {
            "entity-blob-hibernating-sweep"
        } else {
            "entity-blob-sweep"
        }
    }

    fn node_count(&self) -> usize {
        NODES
    }

    /// The entity layer hosts its shard map on the leader-based control plane
    /// (entity-storage §6).
    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), NODES, DowningPolicy::Conservative)
    }

    fn rehost(&self) -> Option<Rehost> {
        if !self.restarting {
            return None;
        }
        let (hibernating, stores) = (self.hibernating, self.stores.factory());
        Some(Arc::new(move |node: &SimNode| {
            node.entity_node()
                .store(stores.clone())
                .entities::<BlobEntity>(config(hibernating));
        }))
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let clients = self.clients;
        let ops = self.ops;
        let hibernating = self.hibernating;
        let restarting = self.restarting;
        let corrupt = Arc::clone(&self.corrupt);
        let wrong_id = Arc::clone(&self.wrong_id);
        let gets_verified = Arc::clone(&self.gets_verified);
        self.stores.clear();
        let stores = self.stores.factory();
        Box::pin(async move {
            let hosts: Vec<_> = nodes
                .iter()
                .map(|s| {
                    s.entity_node()
                        .store(stores.clone())
                        .entities::<BlobEntity>(config(hibernating))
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
                let corrupt = Arc::clone(&corrupt);
                let wrong_id = Arc::clone(&wrong_id);
                let gets_verified = Arc::clone(&gets_verified);
                tasks.push(async move {
                    // `(key, id, bytes)` this client put, so a get can check it
                    // got the exact bytes back.
                    let mut mine: Vec<(String, BlobId, Vec<u8>)> = Vec::new();
                    for op in 0..ops {
                        let key = format!("workspace/{}", entropy.next_u64() % 4);
                        let entity = entities.entity(&key);
                        if entropy.next_u64().is_multiple_of(2) || mine.is_empty() {
                            let bytes = content(entropy.next_u64());
                            let want = BlobId::of(&bytes);
                            if let Ok(Ok(id)) = entity
                                .ask_timeout(Put(bytes.clone()), Duration::from_secs(2))
                                .await
                            {
                                if id != want {
                                    wrong_id.store(true, Ordering::SeqCst);
                                }
                                mine.push((key, id, bytes));
                            }
                        } else {
                            let (k, id, bytes) = &mine[(entropy.next_u64() as usize) % mine.len()];
                            let entity = entities.entity(k);
                            if let Ok(Ok(got)) =
                                entity.ask_timeout(Fetch(*id), Duration::from_secs(2)).await
                            {
                                if BlobId::of(&got) != *id || &got != bytes {
                                    corrupt.store(true, Ordering::SeqCst);
                                }
                                gets_verified.fetch_add(1, Ordering::SeqCst);
                                let _ = entity
                                    .ask_timeout(Exists(*id), Duration::from_secs(2))
                                    .await;
                            }
                        }
                        if hibernating && op % 2 == 1 {
                            clock.sleep(IDLE_FOR).await;
                        }
                    }
                    // A collection keeping everything live: the collection fan-out runs
                    // under faults without dropping a live blob.
                    if !mine.is_empty() {
                        let live: Vec<BlobId> = mine.iter().map(|(_, id, _)| *id).collect();
                        let entity = entities.entity(&mine[0].0);
                        let _ = entity
                            .ask_timeout(KeepOnly(live), Duration::from_secs(2))
                            .await;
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

/// Invariant sweep: E17, E18, and the actor checkers on every seed.
#[test]
fn blob_integrity_holds_under_the_cluster_sweep() {
    let workload = BlobSweep::new(3, 8);
    run_cluster_sweep(&workload, sweep_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
    workload.assert_integrity();
}

/// The same claims against a blob area rebuilt from a composite snapshot,
/// possibly in a new process.
#[test]
fn blob_integrity_holds_across_hibernation_and_restarts() {
    let workload = BlobSweep::hibernating(3, 8);
    run_cluster_sweep(&workload, sweep_seeds(0..24)).unwrap_or_else(|f| panic!("{f}"));
    workload.assert_integrity();
    workload.exercised.assert_hibernated();
}

#[test]
fn blob_hibernating_sweep_is_reproducible() {
    replay_cluster_sweep(&BlobSweep::hibernating(2, 6), sweep_seeds(0..12))
        .unwrap_or_else(|f| panic!("{f}"));
}

/// Reproducibility sweep: byte-identical replay under faults on the blob RPCs.
#[test]
fn blob_sweep_is_reproducible() {
    replay_cluster_sweep(&BlobSweep::new(2, 6), sweep_seeds(0..12))
        .unwrap_or_else(|f| panic!("{f}"));
}

/// Coverage sweep: each transport fault type fired on the blob RPCs.
#[test]
fn blob_sweep_actually_fires_each_fault_type() {
    let stats = run_cluster_sweep_coverage(&BlobSweep::new(3, 8), coverage_seeds(0..32))
        .unwrap_or_else(|f| panic!("{f}"));
    assert!(
        stats.dropped > 0 && stats.duplicated > 0 && stats.delayed > 0 && stats.blocked > 0,
        "the sweep did not fire every fault type: {stats:?}",
    );
}
