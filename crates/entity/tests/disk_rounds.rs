//! What a disk import costs on the `Quorum` tier, counted in round trips.
//!
//! The simulated transport applies a fixed minimum latency to every frame
//! (actor §10), so elapsed virtual time counts round trips, the same on any
//! machine. It does not price them: real nodes did, with
//! `scripts/bench-machine-cost.sh`, and found the cost there was payload.
//!
//! The measure is a slope between two block counts one wave apart, because a
//! command's fixed cost (routing, activation, head recovery, the manifest
//! commit) dominates its total at these sizes, and a difference cancels it.
//! Failing high means the block puts stopped overlapping, so a create is back
//! to a round trip per block; failing low means the concurrency bound stopped
//! being applied, which a large image pays for in memory.

use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor_cluster::DowningPolicy;
use actor_core::Clock;
use actor_core::Manifest;
use actor_core::Message;
use actor_core::NodeId;
use actor_core::Spawner;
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
use entity::NoEvent;
use entity::facet::Disk;
use entity::facet::DiskCaptureStats;
use entity::facet::DiskError;
use serde::Deserialize;
use serde::Serialize;

/// The facet's block size (facets §5.4): one block is one blob put.
const BLOCK: usize = 1 << 20;

/// `IN_FLIGHT_CHUNKS`, private to the crate: the block puts the facet keeps
/// outstanding. If it moves, the bounds below say so.
const IN_FLIGHT: usize = 16;

/// One wave apart: within a wave the marginal block is free, so two counts
/// inside one wave measure nothing.
const FEW: usize = IN_FLIGHT;
const MANY: usize = 2 * IN_FLIGHT;

#[derive(Default)]
struct DiskBox;

impl Entity for DiskBox {
    type System = SimNode;
    type State = ();
    type Event = NoEvent;
    type Facets = (Disk,);
    const ENTITY_TYPE: &'static str = "test.RoundsDiskBox";

    fn apply(_state: &mut (), event: &NoEvent) {
        event.unreachable()
    }

    fn register(r: &mut EntityRegistry<Self>) {
        r.accept::<Import>();
        r.accept::<TinyPuts>();
    }
}

/// Provision the image from a file: the create path under measure.
#[derive(Clone, Serialize, Deserialize)]
struct Import(String);
impl Message for Import {
    type Reply = Result<DiskCaptureStats, DiskError>;
    const MANIFEST: Manifest = Manifest::new("test.RoundsImport");
}
impl EntityHandler<Import> for DiskBox {
    async fn handle(
        &self,
        _state: &(),
        msg: Import,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, Result<DiskCaptureStats, DiskError>) {
        (vec![], ctx.disk().import(Path::new(&msg.0)).await)
    }
}

/// The control: as many blob puts of four distinct bytes each, in a serial
/// loop, the shape `import` had before it pipelined.
#[derive(Clone, Serialize, Deserialize)]
struct TinyPuts(u32);
impl Message for TinyPuts {
    type Reply = u32;
    const MANIFEST: Manifest = Manifest::new("test.RoundsTinyPuts");
}
impl EntityHandler<TinyPuts> for DiskBox {
    async fn handle(
        &self,
        _state: &(),
        msg: TinyPuts,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<NoEvent>, u32) {
        let blobs = ctx.blobs();
        for i in 0..msg.0 {
            blobs.put(i.to_le_bytes().to_vec()).await.expect("put");
        }
        (vec![], msg.0)
    }
}

/// A command's virtual cost on a fresh 3-node cluster with R = 3, so every put
/// is a quorum round. No snapshots, whose rounds are not the capture's, and
/// timeouts that cannot truncate the measure.
fn cost<T: Send + 'static, F>(
    seed: u64,
    scratch: &Path,
    run: impl FnOnce(Entities<DiskBox>) -> F,
) -> (Duration, T)
where
    F: Future<Output = T> + Send + 'static,
{
    let sim = Simulation::new(seed);
    let nodes = [1, 2, 3].map(NodeId::new);
    let net = SimNetwork::new(&sim).with_leader(
        swim_config(),
        raft_config(nodes.to_vec()),
        DowningPolicy::Conservative,
    );
    let systems = nodes.map(|n| net.join(n));
    sim.run_for(Duration::from_secs(2)); // elect the control-plane leader
    let cfg = EntityConfig {
        shards: 1,
        replication_factor: 3,
        idle_after: Duration::from_secs(600),
        snapshot_every: 0,
        quorum_timeout: Duration::from_secs(120),
        recover_timeout: Duration::from_secs(120),
        ..EntityConfig::default()
    };
    let hosts: Vec<Entities<DiskBox>> = systems
        .iter()
        .map(|s| s.entity_node().facets_dir(scratch).entities(cfg.clone()))
        .collect();
    sim.run_for(Duration::from_secs(3)); // elect the shard group's leader

    // Read the clock where the future finishes, not where a settle window ends,
    // stepping in small increments so a generous cap costs little wall time.
    let clock = sim.clock();
    let started = clock.now();
    let cell = Arc::new(Mutex::new(None));
    let out = Arc::clone(&cell);
    let future = run(hosts[0].clone());
    sim.spawner().launch(Box::pin(async move {
        let value = future.await;
        *out.lock().unwrap() = Some((clock.now(), value));
    }));
    let cap = Duration::from_secs(600);
    let step = Duration::from_millis(20);
    let mut waited = Duration::ZERO;
    while waited < cap && cell.lock().unwrap().is_none() {
        sim.run_for(step);
        waited += step;
    }
    let (finished, value) = cell
        .lock()
        .unwrap()
        .take()
        .expect("finished within the cap");
    (finished.duration_since(started), value)
}

/// The virtual cost of importing `blocks` distinct blocks, each a cold put.
fn import_cost(seed: u64, blocks: usize) -> Duration {
    let scratch = tempfile::tempdir().expect("tempdir");
    let src = scratch.path().join("base.img");
    let mut bytes = vec![0x5a; blocks * BLOCK];
    for idx in 0..blocks {
        bytes[idx * BLOCK..idx * BLOCK + 8].copy_from_slice(&(idx as u64).to_le_bytes());
    }
    std::fs::write(&src, &bytes).expect("write the source image");
    let src = src.to_string_lossy().into_owned();
    let (took, stats) = cost(seed, scratch.path(), |boxes| async move {
        boxes
            .entity("box/import")
            .ask(Import(src))
            .await
            .expect("ask")
            .expect("import")
    });
    assert_eq!(stats.blocks as usize, blocks);
    took
}

/// The virtual cost of `count` serial four-byte puts in one command.
fn tiny_puts_cost(seed: u64, count: usize) -> Duration {
    let scratch = tempfile::tempdir().expect("tempdir");
    let (took, made) = cost(seed, scratch.path(), move |boxes| async move {
        boxes
            .entity("box/puts")
            .ask(TinyPuts(count as u32))
            .await
            .expect("ask")
    });
    assert_eq!(made as usize, count);
    took
}

/// The marginal cost of one block between `FEW` and `MANY`.
fn per_block(few: Duration, many: Duration) -> Duration {
    assert!(
        many > few,
        "{MANY} blocks cost {many:?}, no more than {FEW} blocks' {few:?}"
    );
    (many - few) / (MANY - FEW) as u32
}

#[test]
fn a_wave_of_blocks_costs_one_quorum_round_between_them() {
    let per_wave = per_block(import_cost(5, FEW), import_cost(5, MANY)) * IN_FLIGHT as u32;
    println!("quorum import: {per_wave:?} per {IN_FLIGHT}-block wave");
    // A wave is one frame out and one acknowledgement back, each paying the
    // transport's base latency.
    assert!(
        per_wave >= Duration::from_millis(1),
        "a wave costs {per_wave:?}, under one delivery: the puts overlap wider than \
         the facet's bound, so re-derive this around the new width",
    );
    assert!(
        per_wave <= Duration::from_millis(10),
        "a wave costs {per_wave:?}, several round trips: the puts stopped overlapping",
    );
}

/// The same seam and trip count, pipelined with a mebibyte per put against a
/// serial loop with four bytes: the heavier path being the cheaper can only be
/// the pipelining.
#[test]
fn pipelining_the_puts_is_what_makes_a_block_cheap_and_not_its_size() {
    let pipelined = per_block(import_cost(11, FEW), import_cost(11, MANY));
    let serial = per_block(tiny_puts_cost(11, FEW), tiny_puts_cost(11, MANY));
    println!("quorum put: {pipelined:?} per pipelined block, {serial:?} per serial put");
    // A quarter of the ideal `IN_FLIGHT`-fold: far from what the image I/O and
    // the seeded latency account for, far inside a regression to a serial loop.
    let speedup = serial.as_secs_f64() / pipelined.as_secs_f64();
    assert!(
        speedup >= IN_FLIGHT as f64 / 4.0,
        "pipelined {pipelined:?} against serial {serial:?} per block is only \
         {speedup:.1}x: the block puts are not overlapping as `put_pulled` intends",
    );
}
