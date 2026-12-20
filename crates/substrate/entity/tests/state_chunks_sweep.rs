//! Facet 0's state chunks under the cluster fault sweep (entity-storage §8, §9;
//! entity-facets §4.4, F3).
//!
//! Past 64 KiB a composite snapshot stores the encoded state as
//! content-defined chunks in the blob area and names them in its manifest, so
//! the chunks are roots the host adds to every collection. The workload grows
//! a few transcripts by entries of 8 to 40 KiB, so each state spans several
//! chunks; asks for compactions; hibernates them so each activation adopts the
//! roots of the snapshot it restores; and collects with no application roots,
//! all under frame faults, partitions, and process restarts.
//!
//! After every collection it reads every replica's store directly. Recovery
//! restores the best snapshot of whichever quorum it reads (entity-storage
//! §5.2), so each snapshot a quorum could pick must still find every chunk it
//! names on some replica, with bytes that hash to the chunk's id (E17). A
//! collection that dropped a chunk still rooted fails the seed.

mod support;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::ActorSystem;
use actor::BoxFuture;
use actor::Clock;
use actor::Codec;
use actor::Entropy;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Invariant;
use actor_simulation::Rehost;
use actor_simulation::SimNode;
use actor_simulation::default_invariants;
use actor_simulation::replay_cluster_sweep;
use actor_simulation::run_cluster_sweep;
use actor_simulation::sweep_seeds;
use actor_simulation::swim_config;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityId;
use entity::cluster::ShardId;
use entity::facet::BlobId;
use entity::store::EntityStore;
use entity::testing::DurableStores;
use entity::testing::snapshot_state_chunks;
use serde::Deserialize;
use serde::Serialize;
use support::Exercised;

const NODES: usize = 3;
/// A majority of the three replicas: the reads a recovery merges.
const QUORUM: usize = 2;
const SHARDS: usize = 2;
const KEYS: u64 = 2;
const IDLE_AFTER: Duration = Duration::from_millis(200);
const IDLE_FOR: Duration = Duration::from_millis(500);
const ASK: Duration = Duration::from_secs(5);

/// A transcript that only grows, the agent entity's shape (agent §4.4).
#[derive(Default)]
struct Transcript;

#[derive(Default, Serialize, Deserialize)]
struct Entries(Vec<String>);

impl Entity for Transcript {
    type System = SimNode;
    type State = Entries;
    type Event = String;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.ChunkedTranscript";

    fn apply(state: &mut Entries, entry: &String) {
        state.0.push(entry.clone());
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Append>();
        r.accept::<Collect>();
    }
}

/// Append the `nth` entry, `bytes` long, and with `compact` ask for a snapshot
/// at the head this decision leaves (entity §3.1).
#[derive(Clone, Serialize, Deserialize)]
struct Append {
    nth: u64,
    bytes: usize,
    compact: bool,
}
impl Message for Append {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.ChunkedAppend");
}
impl EntityHandler<Append> for Transcript {
    async fn handle(&self, _: &Entries, msg: Append, ctx: &EntityCtx<Self>) -> (Vec<String>, ()) {
        if msg.compact {
            drop(ctx.compact());
        }
        (vec![filler(msg.nth, msg.bytes)], ())
    }
}

/// Collect with no application roots: what survives is the facets' roots and
/// facet 0's chunks (entity-facets §4.4), and nothing else.
#[derive(Clone, Serialize, Deserialize)]
struct Collect;
impl Message for Collect {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("test.ChunkedCollect");
}
impl EntityHandler<Collect> for Transcript {
    async fn handle(&self, _: &Entries, _: Collect, ctx: &EntityCtx<Self>) -> (Vec<String>, ()) {
        ctx.blobs().collect(&BTreeSet::new()).await;
        (vec![], ())
    }
}

/// `bytes` of filler distinct for each `nth`. Varied, since a run of one byte
/// would cut only at the maximum chunk size.
fn filler(nth: u64, bytes: usize) -> String {
    let mut out = String::with_capacity(bytes);
    let mut z = nth.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    while out.len() < bytes {
        z = z
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        out.push_str(&format!("{z:016x}"));
    }
    out.truncate(bytes);
    out
}

fn config() -> EntityConfig {
    EntityConfig {
        shards: SHARDS,
        replication_factor: 3,
        idle_after: IDLE_AFTER,
        snapshot_every: 2,
        ..EntityConfig::default()
    }
}

fn key(n: u64) -> String {
    format!("transcript/{n}")
}

/// What the store checks found: the losses of the current seed, and counts
/// summed across seeds.
#[derive(Clone, Default)]
struct Findings {
    /// Every rooted chunk no replica could serve in this seed's run.
    lost: Arc<Mutex<Vec<String>>>,
    /// Replica copies already hashed this run. A blob is write-once, so a copy
    /// that verified stays verified while it is there.
    verified: Arc<Mutex<BTreeSet<(NodeId, BlobId)>>>,
    collections: Arc<AtomicU64>,
    /// Collections after which the replicas held fewer blobs: garbage went.
    dropping: Arc<AtomicU64>,
    chunks_verified: Arc<AtomicU64>,
}

impl Findings {
    /// Check every snapshot a recovery could restore for `key`: those at or
    /// above the `QUORUM`-th lowest across the replicas, a replica with none
    /// counting as lowest. Returns the blobs the replicas hold in all, to
    /// count drops.
    fn check(&self, stores: &DurableStores, key: &str, when: &str) -> usize {
        let id = EntityId::new(Transcript::ENTITY_TYPE, key);
        let replicas = stores.of_type(Transcript::ENTITY_TYPE);
        let mut held = 0;
        let mut snapshots = Vec::new();
        for index in 0..SHARDS as u32 {
            let shard = ShardId {
                entity_type: Transcript::ENTITY_TYPE,
                index,
            };
            for (node, store) in &replicas {
                held += store.blob_ids(shard, &id).len();
                if let Ok(Some((at, record))) = store.load_snapshot(shard, &id) {
                    snapshots.push((shard, *node, at.value(), record));
                }
            }
        }
        let mut seqs: Vec<u64> = snapshots.iter().map(|(_, _, at, _)| *at).collect();
        seqs.resize(seqs.len().max(NODES), 0);
        seqs.sort_unstable();
        let floor = seqs[QUORUM - 1].max(1);
        let held_at: Vec<String> = snapshots
            .iter()
            .map(|(_, node, at, _)| format!("{node}@{at}"))
            .collect();
        for (shard, node, at, record) in snapshots.iter().filter(|s| s.2 >= floor) {
            let chunks = match snapshot_state_chunks(record) {
                Ok(chunks) => chunks,
                Err(e) => {
                    self.lose(format!("{key} {when}: {node}'s snapshot at {at}: {e}"));
                    continue;
                }
            };
            for chunk in chunks {
                let served = replicas.iter().any(|(node, store)| {
                    if !store.has_blob(*shard, &id, chunk) {
                        return false;
                    }
                    let mut verified = self.verified.lock().expect("verified");
                    verified.contains(&(*node, chunk))
                        || (store
                            .get_blob(*shard, &id, chunk)
                            .is_some_and(|bytes| BlobId::of(&bytes) == chunk)
                            && verified.insert((*node, chunk)))
                });
                if served {
                    self.chunks_verified.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.lose(format!(
                        "{key} {when}: {node}'s snapshot at {at} names chunk {chunk}, \
                         which no replica serves (F3); snapshots held: {}",
                        held_at.join(", ")
                    ));
                }
            }
        }
        held
    }

    fn lose(&self, what: String) {
        self.lost.lock().expect("lost").push(what);
    }

    /// The sweep did what it claims: collections that dropped garbage,
    /// beside chunked snapshots that were checked. A loss fails its own seed
    /// (`RootsKept`).
    fn assert_exercised(&self) {
        assert!(
            self.chunks_verified.load(Ordering::Relaxed) > 0,
            "no chunked snapshot was ever checked: every state stayed inline",
        );
        assert!(
            self.dropping.load(Ordering::Relaxed) > 0,
            "no collection ever dropped a blob: the roots were never put to the test \
             ({} collections)",
            self.collections.load(Ordering::Relaxed),
        );
    }
}

/// Appends, compactions, and root-less collections on a few transcripts
/// through node 1, the one the nemesis never restarts; E13 still routes each
/// call to the shard leader.
struct StateChunksSweep {
    clients: usize,
    ops: u64,
    stores: DurableStores,
    findings: Findings,
    exercised: Exercised,
}

impl StateChunksSweep {
    fn new(clients: usize, ops: u64) -> StateChunksSweep {
        StateChunksSweep {
            clients,
            ops,
            stores: DurableStores::default(),
            findings: Findings::default(),
            exercised: Exercised::default(),
        }
    }
}

impl ClusterWorkload for StateChunksSweep {
    fn name(&self) -> &'static str {
        "entity-state-chunks-sweep"
    }

    fn node_count(&self) -> usize {
        NODES
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), NODES, DowningPolicy::Conservative)
    }

    /// Chunks and entries are bytes, which JSON spells as numbers.
    fn codec(&self) -> Codec {
        Codec::Postcard
    }

    fn rehost(&self) -> Option<Rehost> {
        let stores = self.stores.factory();
        Some(Arc::new(move |node: &SimNode| {
            node.entity_node()
                .store(stores.clone())
                .entities::<Transcript>(config());
        }))
    }

    fn setup(&self, _ctx: &ClusterCtx) {}

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let (clients, ops) = (self.clients, self.ops);
        // Every run starts on empty disks, with no loss found.
        self.stores.clear();
        self.findings.lost.lock().expect("lost").clear();
        self.findings.verified.lock().expect("verified").clear();
        let stores = self.stores.clone();
        let findings = self.findings.clone();
        Box::pin(async move {
            let hosts: Vec<_> = nodes
                .iter()
                .map(|n| {
                    n.entity_node()
                        .store(stores.factory())
                        .entities::<Transcript>(config())
                })
                .collect();
            let clock = nodes[0].clock().clone();
            let entropy = nodes[0].entropy().clone();
            clock.sleep(Duration::from_secs(3)).await;

            let mut tasks = Vec::new();
            for c in 0..clients {
                let entities = hosts[0].clone();
                let (clock, entropy) = (clock.clone(), entropy.clone());
                let (stores, findings) = (stores.clone(), findings.clone());
                tasks.push(async move {
                    let mut nth = (c as u64) << 32;
                    for op in 0..ops {
                        let key = key(entropy.next_u64() % KEYS);
                        let entity = entities.entity(&key);
                        match entropy.next_u64() % 4 {
                            3 => {
                                let before = findings.check(&stores, &key, "before a collection");
                                if entity.ask_timeout(Collect, ASK).await.is_ok() {
                                    findings.collections.fetch_add(1, Ordering::Relaxed);
                                    let after = findings.check(&stores, &key, "after a collection");
                                    if after < before {
                                        findings.dropping.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                            }
                            draw => {
                                let append = Append {
                                    nth,
                                    bytes: 8 * 1024 + (entropy.next_u64() % (32 * 1024)) as usize,
                                    compact: draw == 2,
                                };
                                nth += 1;
                                let _ = entity.ask_timeout(append, ASK).await;
                            }
                        }
                        if op % 2 == 1 {
                            clock.sleep(IDLE_FOR).await;
                        }
                    }
                });
            }
            futures::future::join_all(tasks).await;
            // Drops still in flight to a peer land within this.
            clock.sleep(Duration::from_secs(5)).await;
            for n in 0..KEYS {
                findings.check(&stores, &key(n), "at the end");
            }
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants = default_invariants();
        invariants.push(Box::new(self.exercised.clone()));
        invariants.push(Box::new(RootsKept(Arc::clone(&self.findings.lost))));
        invariants
    }
}

/// Fails the seed whose store checks found a rooted chunk gone (F3).
struct RootsKept(Arc<Mutex<Vec<String>>>);

impl Invariant for RootsKept {
    fn name(&self) -> &'static str {
        "state-chunk-roots-kept"
    }

    fn observe(&mut self, _event: &actor::Event) -> Result<(), String> {
        Ok(())
    }

    fn at_quiescence(&mut self) -> Result<(), String> {
        let lost = self.0.lock().expect("lost");
        match lost.is_empty() {
            true => Ok(()),
            false => Err(lost.join("\n")),
        }
    }
}

/// F3 for facet 0: no collection, under any fault the sweep draws, takes a
/// chunk that a snapshot some quorum would restore still names. The corpus
/// seeds caught an activation that rooted only the snapshot it restored, a
/// leader's copy of a save that missed its quorum, and collected the chunks of
/// the older one the other replicas held (entity-storage §9).
#[test]
fn state_chunk_roots_survive_collections_under_the_cluster_sweep() {
    let workload = StateChunksSweep::new(3, 12);
    run_cluster_sweep(&workload, sweep_seeds(0..8)).unwrap_or_else(|f| panic!("{f}"));
    workload.findings.assert_exercised();
    workload.exercised.assert_hibernated();
}

/// Reproducibility sweep: byte-identical replay while chunked snapshots are
/// stored, restored, and collected around.
#[test]
fn state_chunks_sweep_is_reproducible() {
    replay_cluster_sweep(&StateChunksSweep::new(2, 8), sweep_seeds(0..4))
        .unwrap_or_else(|f| panic!("{f}"));
}
