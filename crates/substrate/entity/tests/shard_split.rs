//! Shard split and merge on a three-node cluster (entity-storage §7, **E15**): an
//! entity is writable in exactly one shard at any time, and moving a key range
//! loses or duplicates no write, through the public API and under faults.

mod support;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use actor::ActorSystem;
use actor::Clock;
use actor::EventSink;
use actor::Manifest;
use actor::Message;
use actor::Spawner;
use actor_simulation::History;
use actor_simulation::Recorder;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::check_linearizable;
use actor_simulation::scenario_sweep;
use actor_simulation::sweep_seeds;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityCtx;
use entity::EntityError;
use entity::EntityEvent;
use entity::EntityHandler;
use entity::facet::BlobId;
use serde::Deserialize;
use serde::Serialize;
use support::NodeCounter;
use support::account::Account;
use support::account::Deposit;
use support::account::ReadBalance;
use support::cluster::A;
use support::cluster::B;
use support::cluster::C;
use support::cluster::ask;
use support::cluster::host;
use support::cluster::leader_net;
use support::cluster::secs;
use support::counter_client;
use support::drive;

/// Stores bulk bytes in its blob area (entity-storage §9), which must move with it.
#[derive(Default)]
struct BlobEntity;

#[derive(Default, Serialize, Deserialize)]
struct Stored {
    ids: Vec<BlobId>,
}

impl Entity for BlobEntity {
    type System = SimNode;
    type State = Stored;
    type Event = BlobId;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "test.BlobEntity";

    fn apply(state: &mut Stored, id: &BlobId) {
        state.ids.push(*id);
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Put>();
        r.accept::<Fetch>();
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Put(Vec<u8>);
impl Message for Put {
    type Reply = Result<BlobId, String>;
    const MANIFEST: Manifest = Manifest::new("test.Blob.Put");
}
impl EntityHandler<Put> for BlobEntity {
    async fn handle(
        &self,
        _: &Stored,
        msg: Put,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<BlobId>, Result<BlobId, String>) {
        match ctx.blobs().put(msg.0).await {
            Ok(id) => (vec![id], Ok(id)),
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
        _: &Stored,
        msg: Fetch,
        ctx: &EntityCtx<Self>,
    ) -> (Vec<BlobId>, Result<Vec<u8>, String>) {
        (
            vec![],
            ctx.blobs()
                .get(msg.0, None)
                .await
                .map_err(|e| e.to_string()),
        )
    }
}

/// `shards` founding shards, snapshotting every few commits so a move carries
/// compacted entities too.
fn config(shards: usize) -> EntityConfig {
    EntityConfig {
        shards,
        idle_after: secs(60),
        snapshot_every: 4,
        ..EntityConfig::default()
    }
}

/// A cluster hosting `G` whose events, shard stamps included, are recorded.
fn cluster<G>(sim: &Simulation, config: EntityConfig) -> (Recorder, Vec<SimNode>, Vec<Entities<G>>)
where
    G: Entity<System = SimNode> + Default,
{
    let recorder = Recorder::new();
    let sink: Arc<dyn EventSink> = Arc::new(recorder.clone());
    let net = leader_net(sim).events(sink);
    let (systems, hosts) = host(sim, &net, config);
    (recorder, systems, hosts)
}

/// Committed splits as `(parent, child, boundary)`, deduplicated across nodes.
fn splits(recorder: &Recorder) -> BTreeSet<(u32, u32, u64)> {
    recorder
        .events()
        .iter()
        .filter_map(|event| match event.as_app::<EntityEvent>()? {
            EntityEvent::ShardSplit {
                parent,
                child,
                boundary,
                ..
            } => Some((*parent, *child, *boundary)),
            _ => None,
        })
        .collect()
}

/// Committed merges as `(left, right)`, deduplicated across nodes.
fn merges(recorder: &Recorder) -> BTreeSet<(u32, u32)> {
    recorder
        .events()
        .iter()
        .filter_map(|event| match event.as_app::<EntityEvent>()? {
            EntityEvent::ShardMerged { left, right, .. } => Some((*left, *right)),
            _ => None,
        })
        .collect()
}

/// Run until `committed` observes something. The bound is generous: a re-drive
/// after a crash waits out a quorum timeout at every step.
fn await_first<T: Copy>(sim: &Simulation, committed: impl Fn() -> BTreeSet<T>) -> T {
    for _ in 0..120 {
        if let Some(&first) = committed().iter().next() {
            return first;
        }
        sim.run_for(Duration::from_millis(500));
    }
    panic!("nothing committed within the deadline");
}

/// The E15 checker: each entity's committed seq strictly increases across its
/// whole life, whichever shard committed it. A write duplicated across a move
/// repeats a seq; a lost one leaves the next owner recovering a lower head.
fn assert_split_safety(recorder: &Recorder) {
    let mut last = std::collections::BTreeMap::new();
    for event in recorder.events() {
        if let Some(EntityEvent::Committed {
            entity: id,
            shard,
            seq,
            ..
        }) = event.as_app::<EntityEvent>()
        {
            let entity = format!("{}/{}", id.entity_type(), id.key());
            let prev = last
                .insert(entity.clone(), *seq)
                .unwrap_or(entity::Seq::ZERO);
            assert!(
                *seq > prev,
                "E15: {entity} committed seq {seq} at shard {shard} after {prev}"
            );
        }
    }
}

fn keys(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}/{i}")).collect()
}

/// Deposit `cents` to every key through `g`.
fn deposit_all(sim: &Simulation, g: &Entities<Account>, keys: &[String], cents: u64) {
    for key in keys {
        let deposit = ask(g, key.clone(), Deposit { cents }, secs(5));
        assert_eq!(drive(sim, secs(8), deposit), Ok(cents as i64), "{key}");
    }
}

/// Every key reads `balance` through `g` and takes one more cent.
fn assert_serves(sim: &Simulation, g: &Entities<Account>, keys: &[String], balance: i64) {
    for key in keys {
        let acct = g.entity(key.clone());
        let after = drive(sim, secs(10), async move {
            let read = acct.ask_timeout(ReadBalance, secs(8)).await?;
            let write = acct.ask_timeout(Deposit { cents: 1 }, secs(8)).await?;
            Ok::<_, EntityError>((read, write))
        });
        assert_eq!(after, Ok((balance, balance + 1)), "{key}");
    }
}

/// Counter clients on two nodes per key while the third runs `change` 400 ms
/// in; every key's history must stay linearizable, which catches an append
/// that slipped through the seal and was dropped or was applied on both sides.
fn linearizable_under(
    seed: u64,
    shards: usize,
    keys: &[&str],
    change: fn(&Entities<NodeCounter>),
) -> Recorder {
    let sim = Simulation::new(seed);
    let (recorder, systems, hosts) = cluster::<NodeCounter>(&sim, config(shards));
    let histories: Vec<History<_>> = keys.iter().map(|_| History::new()).collect();
    for (key, history) in keys.iter().zip(&histories) {
        for g in &hosts[..2] {
            let entropy = systems[0].entropy().clone();
            let client = counter_client(g.entity(*key), history.clone(), entropy, secs(8));
            sim.spawner().launch(Box::pin(client));
        }
    }
    let (changer, clock) = (hosts[2].clone(), systems[0].clock().clone());
    sim.spawner().launch(Box::pin(async move {
        clock.sleep(Duration::from_millis(400)).await;
        change(&changer);
    }));
    sim.run_for(secs(40));
    for (key, history) in keys.iter().zip(&histories) {
        if let Err(verdict) = check_linearizable(history) {
            panic!("seed {seed}: {key} not linearizable: {verdict}");
        }
    }
    assert_split_safety(&recorder);
    recorder
}

#[test]
fn a_split_moves_entities_to_a_child_and_loses_no_write() {
    // Twenty entities past `snapshot_every`, so the split carries snapshots as well
    // as records. Pre-split refs, with stale caches, reach whichever side owns
    // each key, the moved half commits only under the child, and the map changed
    // once.
    let sim = Simulation::new(11);
    let (recorder, _systems, hosts) = cluster::<Account>(&sim, config(1));
    let keys = keys("account", 20);
    for key in &keys {
        let acct = hosts[0].entity(key.clone());
        let committed = drive(&sim, secs(8), async move {
            let mut last = 0;
            for _ in 0..10 {
                last = acct.ask(Deposit { cents: 10 }).await?;
            }
            Ok::<i64, EntityError>(last)
        });
        assert_eq!(committed, Ok(100), "{key}");
    }

    hosts[0].split_shard(0);
    let (parent, child, _) = await_first(&sim, || splits(&recorder));
    assert_eq!(parent, 0);
    assert_ne!(child, 0, "the child is a fresh index");
    assert_serves(&sim, &hosts[1], &keys, 100);

    assert_eq!(splits(&recorder).len(), 1, "exactly one committed split");
    let moved: BTreeSet<u32> = recorder
        .events()
        .iter()
        .filter_map(|event| match event.as_app::<EntityEvent>()? {
            EntityEvent::Committed { entity, shard, .. }
                if entity.entity_type() == Account::ENTITY_TYPE && *shard != 0 =>
            {
                Some(*shard)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        moved,
        BTreeSet::from([child]),
        "moved entities commit under the child"
    );
    assert_split_safety(&recorder);
}

#[test]
fn a_split_under_concurrent_writes_is_linearizable() {
    scenario_sweep("shard-split/split-writes", sweep_seeds(0..8), |seed| {
        let keys = ["counter/0", "counter/1", "counter/2"];
        let recorder = linearizable_under(seed, 1, &keys, |g| g.split_shard(0));
        assert_eq!(
            splits(&recorder).len(),
            1,
            "seed {seed}: the split committed"
        );
    });
}

#[test]
fn a_merge_under_concurrent_writes_is_linearizable() {
    scenario_sweep("shard-split/merge-writes", sweep_seeds(0..6), |seed| {
        let keys = ["counter/0", "counter/1", "counter/2", "counter/3"];
        let recorder = linearizable_under(seed, 2, &keys, |g| g.merge_shards(0));
        assert_eq!(
            merges(&recorder).len(),
            1,
            "seed {seed}: the merge committed"
        );
    });
}

#[test]
fn a_crashed_parent_leader_re_drives_the_split() {
    // The parent leader starts the split and crashes mid-flight; the new leader
    // finds the committed plan and re-drives it, every step being idempotent.
    // Few keys, since the re-drive waits out a quorum timeout per moved entity.
    let sim = Simulation::new(23);
    let (recorder, _systems, hosts) = cluster::<Account>(&sim, config(1));
    let net = leader_net(&sim);
    let keys = keys("account", 4);
    deposit_all(&sim, &hosts[0], &keys, 700);

    // Requested on every node, since a request queues node-locally until it
    // commits and must not die with the driver.
    let driver = hosts[0].leader(keys[0].clone()).expect("a leader");
    for g in &hosts {
        g.split_shard(0);
    }
    sim.run_for(Duration::from_millis(300));
    net.crash(driver);

    let (parent, _, _) = await_first(&sim, || splits(&recorder));
    assert_eq!(parent, 0);
    let survivor = [A, B, C].iter().position(|&n| n != driver).unwrap();
    for key in &keys {
        let balance = drive(
            &sim,
            secs(12),
            ask(&hosts[survivor], key.clone(), ReadBalance, secs(10)),
        );
        assert_eq!(balance, Ok(700), "{key} survived the re-driven split");
    }
    assert_split_safety(&recorder);
}

#[test]
fn the_size_trigger_splits_a_shard_and_its_blobs_move() {
    // entity-storage §7, §9: sixteen 512-byte blobs put the shard past a 5 KB target, so
    // its leader splits it unasked; each half then sits under the target, so the
    // split does not cascade. Every blob area moves with its entity and reads back
    // verified.
    let sim = Simulation::new(41);
    let cfg = EntityConfig {
        split_threshold_bytes: 5000,
        ..config(1)
    };
    let (recorder, _systems, hosts) = cluster::<BlobEntity>(&sim, cfg);
    let mut stored = Vec::new();
    for key in keys("workspace", 16) {
        let put = ask(&hosts[0], key.clone(), Put(vec![b'z'; 512]), secs(5));
        let id = drive(&sim, secs(8), put)
            .expect("put reached the entity")
            .expect("stored");
        stored.push((key, id));
    }

    let (parent, child, _) = await_first(&sim, || splits(&recorder));
    assert_eq!((parent == 0, child != 0), (true, true));
    for (key, id) in stored {
        let fetched = drive(
            &sim,
            secs(10),
            ask(&hosts[1], key.clone(), Fetch(id), secs(8)),
        );
        assert_eq!(fetched, Ok(Ok(vec![b'z'; 512])), "{key}");
    }
    assert_split_safety(&recorder);
}

#[test]
fn a_merge_folds_a_shard_into_its_neighbour_and_loses_no_write() {
    // Merge shard 0 with shard 1: every entity of both reads back and takes writes
    // under the extended left shard, and the map changed once.
    let sim = Simulation::new(53);
    let (recorder, _systems, hosts) = cluster::<Account>(&sim, config(2));
    let keys = keys("account", 24);
    deposit_all(&sim, &hosts[0], &keys, 300);
    let allocated = |hosts: &[Entities<Account>]| {
        keys.iter()
            .all(|k| !hosts[0].replicas(k.clone()).is_empty())
    };
    assert!(allocated(&hosts), "every entity has an allocation");

    hosts[0].merge_shards(0);
    let (left, _) = await_first(&sim, || merges(&recorder));
    assert_eq!(left, 0, "shard 0 absorbs its neighbor");
    assert_serves(&sim, &hosts[1], &keys, 300);
    assert_eq!(merges(&recorder).len(), 1, "exactly one committed merge");
    assert!(
        allocated(&hosts),
        "every entity still routes after the merge"
    );
    assert_split_safety(&recorder);
}

#[test]
fn split_then_merge_round_trips_the_partition() {
    let sim = Simulation::new(61);
    let (recorder, _systems, hosts) = cluster::<Account>(&sim, config(1));
    let keys = keys("account", 16);
    deposit_all(&sim, &hosts[0], &keys, 200);

    hosts[0].split_shard(0);
    assert_eq!(await_first(&sim, || splits(&recorder)).0, 0);
    for key in &keys {
        let deposit = ask(&hosts[1], key.clone(), Deposit { cents: 50 }, secs(8));
        assert_eq!(
            drive(&sim, secs(10), deposit),
            Ok(250),
            "{key} after the split"
        );
    }

    hosts[0].merge_shards(0);
    assert_eq!(await_first(&sim, || merges(&recorder)).0, 0);
    for key in &keys {
        let balance = drive(
            &sim,
            secs(10),
            ask(&hosts[2], key.clone(), ReadBalance, secs(8)),
        );
        assert_eq!(balance, Ok(250), "{key} after the merge");
    }
    assert_eq!((splits(&recorder).len(), merges(&recorder).len()), (1, 1));
    assert_split_safety(&recorder);
}
