//! Machines on a faulted cluster, in simulation (machine §9): a swarm of
//! sessions under partitions, crashes, loss, duplication, and delay, and one
//! scripted story of a session cut off from its quorum.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor_cluster::DowningPolicy;
use actor_core::Actor;
use actor_core::ActorSystem;
use actor_core::BoxFuture;
use actor_core::Clock;
use actor_core::Entropy;
use actor_core::Event;
use actor_core::NodeId;
use actor_simulation::ClusterCtx;
use actor_simulation::ClusterModeSpec;
use actor_simulation::ClusterWorkload;
use actor_simulation::Invariant;
use actor_simulation::SimNode;
use actor_simulation::coverage_seeds;
use actor_simulation::default_invariants;
use actor_simulation::replay_cluster_swarm;
use actor_simulation::run_cluster_seed;
use actor_simulation::run_cluster_swarm;
use actor_simulation::run_cluster_swarm_coverage;
use actor_simulation::slow_seeds;
use actor_simulation::swim_config;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityEvent;
use entity::EntityExt;
use entity::testing::ActivationSingletonPerNode;
use entity::testing::CommitMonotonic;
use machine_entity::Attach;
use machine_entity::Detach;
use machine_entity::Machine;
use machine_entity::MachineRuntimeProvider;
use machine_entity::Provision;
use machine_entity::Status;
use machine_entity::fake::FakeRuntimeProvider;

const ASK: Duration = Duration::from_secs(2);

/// Stands in for a front-door member: its node's crash stops it.
#[derive(Default)]
struct DoorStub;

impl Actor for DoorStub {
    type System = SimNode;
}

fn config(dir: &Path) -> EntityConfig {
    EntityConfig {
        shards: 2,
        replication_factor: 3,
        idle_after: Duration::from_secs(60),
        snapshot_every: 4,
        data_dir: Some(dir.to_path_buf()),
        ..EntityConfig::default()
    }
}

/// Two disk blocks, the second one partial.
fn write_base_image(dir: &Path) {
    let image: Vec<u8> = (0..3u64 << 19).map(|i| (i / 17 % 239) as u8).collect();
    std::fs::write(dir.join("base.img"), image).expect("base image");
}

/// A machine that checkpoints, and renews its lease, every `interval`.
fn provision(dir: &Path, owner: &str, interval: Duration) -> Provision {
    Provision {
        owner: owner.into(),
        base_image: dir.join("base.img").to_string_lossy().into_owned(),
        vcpus: 1,
        mem_mib: 128,
        checkpoint: interval,
        lease: interval,
        authorized_keys: BTreeMap::new(),
    }
}

/// Host machines on every node, their fake guests writing every 50 ms.
fn host(nodes: &[SimNode], dir: &Path) -> Vec<Entities<Machine<SimNode>>> {
    let host = |node: &SimNode| {
        let tick = Duration::from_millis(50);
        let provider: Arc<dyn MachineRuntimeProvider> =
            Arc::new(FakeRuntimeProvider::new(node.clone(), tick));
        node.entity_node().entities_named(
            machine_entity::MACHINE_TYPE,
            config(dir),
            Arc::new(move || Machine::new(Arc::clone(&provider))),
        )
    };
    nodes.iter().map(host).collect()
}

/// M1 and M5 as the event stream shows them: a machine's committed sequence
/// only grows, so no deposed activation committed, and no node runs a
/// machine twice.
fn invariants() -> Vec<Box<dyn Invariant>> {
    let mut invariants = default_invariants();
    invariants.push(Box::new(CommitMonotonic::new(
        "machine-commit-monotonic",
        "machine",
    )));
    let singleton = ActivationSingletonPerNode::new("machine-singleton-per-node", "machine");
    invariants.push(Box::new(singleton));
    invariants
}

/// Clients run sessions against three machines: provision, attach, dwell past
/// a checkpoint, detach. A call the faults defeat is skipped.
struct MachineSwarm {
    clients: usize,
    ops: u64,
    dir: PathBuf,
}

impl MachineSwarm {
    fn new(clients: usize, ops: u64) -> (tempfile::TempDir, MachineSwarm) {
        let scratch = tempfile::tempdir().expect("tempdir");
        let dir = scratch.path().to_path_buf();
        (scratch, MachineSwarm { clients, ops, dir })
    }
}

impl ClusterWorkload for MachineSwarm {
    fn name(&self) -> &'static str {
        "machine-swarm"
    }

    fn node_count(&self) -> usize {
        3
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), 3, DowningPolicy::Conservative)
    }

    fn setup(&self, _ctx: &ClusterCtx) {
        write_base_image(&self.dir);
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let net = ctx.net().clone();
        let (clients, ops, dir) = (self.clients, self.ops, self.dir.clone());
        Box::pin(async move {
            let hosts = host(&nodes, &dir);
            let doors: Vec<_> = nodes.iter().map(|node| node.spawn(DoorStub)).collect();
            let clock = nodes[0].clock().clone();
            let entropy = nodes[0].entropy().clone();
            // Let the groups elect before traffic.
            clock.sleep(Duration::from_secs(3)).await;

            let session = |c: usize| {
                let entities = hosts[c % hosts.len()].clone();
                let door = doors[c % doors.len()].id().clone();
                let (clock, entropy, dir) = (clock.clone(), entropy.clone(), dir.clone());
                async move {
                    let owner = format!("client-{c}");
                    for _ in 0..ops {
                        let entity = entities.entity(format!("box/{}", entropy.next_u64() % 3));
                        let provision = provision(&dir, &owner, Duration::from_millis(500));
                        let _ = entity.ask_timeout(provision, ASK).await;
                        let attach = Attach {
                            principal: owner.clone(),
                            front_door: door.clone(),
                        };
                        let attached = entity.ask_timeout(attach, ASK).await;
                        clock.sleep(Duration::from_millis(700)).await;
                        if let Ok(Ok(attachment)) = attached {
                            let _ = entity.ask_timeout(Detach { attachment }, ASK).await;
                        }
                        let _ = entity.ask_timeout(Status, ASK).await;
                    }
                }
            };
            futures::future::join_all((0..clients).map(session)).await;

            // An attached machine's alarm never stops, and a defeated detach
            // leaves an attachment. So outlast the faults, heal, and detach
            // whatever is left: only then can the cluster go quiet.
            clock.sleep(Duration::from_secs(6)).await;
            net.heal();
            clock.sleep(Duration::from_secs(2)).await;
            for _ in 0..5 {
                let mut clear = true;
                for k in 0..3 {
                    let entity = hosts[0].entity(format!("box/{k}"));
                    let Ok(status) = entity.ask_timeout(Status, ASK).await else {
                        clear = false;
                        continue;
                    };
                    for (attachment, _) in status.attachments {
                        clear = false;
                        let _ = entity.ask_timeout(Detach { attachment }, ASK).await;
                    }
                }
                if clear {
                    break;
                }
                clock.sleep(Duration::from_secs(1)).await;
            }
            // Let the final captures commit.
            clock.sleep(Duration::from_secs(2)).await;
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        invariants()
    }
}

#[test]
fn machine_invariants_hold_under_the_cluster_swarm() {
    let (_scratch, workload) = MachineSwarm::new(3, 3);
    if let Err(failure) = run_cluster_swarm(&workload, slow_seeds(0..12)) {
        panic!("{failure}");
    }
}

#[test]
fn machine_cluster_swarm_actually_fires_each_fault_type() {
    let (_scratch, workload) = MachineSwarm::new(2, 2);
    let stats = match run_cluster_swarm_coverage(&workload, coverage_seeds(0..4)) {
        Ok(stats) => stats,
        Err(failure) => panic!("{failure}"),
    };
    let fired = [
        stats.dropped,
        stats.duplicated,
        stats.delayed,
        stats.blocked,
    ];
    assert!(
        fired.iter().all(|count| *count > 0),
        "a fault never fired: {stats:?}"
    );
}

#[test]
fn machine_cluster_swarm_is_reproducible() {
    let (_scratch, workload) = MachineSwarm::new(2, 2);
    if let Err(divergence) = replay_cluster_swarm(&workload, slow_seeds(0..6)) {
        panic!("{divergence}");
    }
}

// --- The story ----------------------------------------------------------------

/// The nodes where the story's machine is active, read off the event stream.
struct Live(Arc<Mutex<BTreeSet<NodeId>>>);

impl Invariant for Live {
    fn name(&self) -> &'static str {
        "machine-story-live"
    }

    fn observe(&mut self, event: &Event) -> Result<(), String> {
        let mut live = self.0.lock().expect("live");
        match event.as_app::<EntityEvent>() {
            Some(EntityEvent::Activated { node, name }) if name.key() == "story" => {
                live.insert(*node);
            }
            Some(EntityEvent::Deactivated { node, name }) if name.key() == "story" => {
                live.remove(node);
            }
            _ => {}
        }
        Ok(())
    }
}

/// One session: attach, capture, lose the quorum, fail over, reconnect.
struct Story {
    dir: PathBuf,
    live: Arc<Mutex<BTreeSet<NodeId>>>,
}

impl ClusterWorkload for Story {
    fn name(&self) -> &'static str {
        "machine-story"
    }

    fn node_count(&self) -> usize {
        3
    }

    fn mode(&self) -> ClusterModeSpec {
        ClusterModeSpec::leader(swim_config(), 3, DowningPolicy::Conservative)
    }

    fn setup(&self, _ctx: &ClusterCtx) {
        write_base_image(&self.dir);
    }

    fn drive(&self, ctx: &ClusterCtx) -> BoxFuture<'static, ()> {
        let nodes: Vec<SimNode> = ctx.nodes().to_vec();
        let net = ctx.net().clone();
        let (dir, live) = (self.dir.clone(), Arc::clone(&self.live));
        Box::pin(async move {
            let hosts = host(&nodes, &dir);
            let door = nodes[0].spawn(DoorStub);
            let clock = nodes[0].clock().clone();
            clock.sleep(Duration::from_secs(3)).await;
            let entity = hosts[0].entity("story");
            // Every committed image seen before the partition.
            let mut committed = BTreeSet::new();

            // Provision and attach, each until it lands: the shard's leader
            // may not have settled yet.
            for _ in 0..20 {
                if let Ok(status) = entity.ask_timeout(Status, ASK).await
                    && status.provisioned
                {
                    committed.extend(status.image_digest);
                    break;
                }
                let provision = provision(&dir, "alice", Duration::from_millis(400));
                let _ = entity.ask_timeout(provision, ASK).await;
            }
            let mut attachment = None;
            for _ in 0..20 {
                let attach = Attach {
                    principal: "alice".into(),
                    front_door: door.id().clone(),
                };
                if let Ok(Ok(id)) = entity.ask_timeout(attach, ASK).await {
                    attachment = Some(id);
                    break;
                }
                clock.sleep(Duration::from_millis(500)).await;
            }
            let attachment = attachment.expect("the story needs a session");

            // Mid-session, the alarm captures the guest's writes (M3).
            let mut captured = false;
            for _ in 0..10 {
                clock.sleep(Duration::from_millis(300)).await;
                if let Ok(status) = entity.ask_timeout(Status, ASK).await {
                    committed.extend(status.image_digest);
                    if status.captures >= 1 {
                        assert!(status.running, "a session keeps its guest");
                        captured = true;
                        break;
                    }
                }
            }
            assert!(captured, "the alarm captures mid-session");

            // Cut the node running the guest off from the other two. Its
            // alarm's append cannot reach a quorum, so it steps down (M5).
            let holder = *live.lock().expect("live").iter().next().expect("active");
            let others: Vec<NodeId> = nodes.iter().map(SimNode::node).collect();
            let others: Vec<NodeId> = others.into_iter().filter(|n| *n != holder).collect();
            net.partition(&[holder], &others);
            let mut stepped_down = false;
            for _ in 0..40 {
                clock.sleep(Duration::from_millis(250)).await;
                stepped_down = !live.lock().expect("live").contains(&holder);
                if stepped_down {
                    break;
                }
            }
            assert!(
                stepped_down,
                "the cut-off holder {holder} steps down within 10 s"
            );

            // Heal. Whichever node leads now, the machine's disk is an image
            // committed before the partition (M3), never a fork (M1).
            clock.sleep(Duration::from_secs(3)).await;
            net.heal();
            clock.sleep(Duration::from_secs(3)).await;
            let mut reached = false;
            for node in &hosts {
                if let Ok(status) = node.entity("story").ask_timeout(Status, ASK).await {
                    assert!(status.provisioned);
                    let digest = status.image_digest.expect("an image");
                    assert!(
                        committed.contains(&digest),
                        "the disk is a committed capture"
                    );
                    reached = true;
                    break;
                }
            }
            assert!(reached, "the machine is reachable after the failover");

            // Detach, so the final capture runs and the cluster goes quiet.
            for _ in 0..6 {
                let _ = entity.ask_timeout(Detach { attachment }, ASK).await;
                match entity.ask_timeout(Status, ASK).await {
                    Ok(status) if status.attachments.is_empty() => break,
                    _ => clock.sleep(Duration::from_secs(1)).await,
                }
            }
            clock.sleep(Duration::from_secs(3)).await;
        })
    }

    fn invariants(&self) -> Vec<Box<dyn Invariant>> {
        let mut invariants = invariants();
        invariants.push(Box::new(Live(Arc::clone(&self.live))));
        invariants
    }
}

#[test]
fn the_machine_survives_the_attach_crash_partition_failover_reconnect_story() {
    // The runner faults the cluster underneath the story, and one of its
    // heals can clear the story's partition early: this seed lets the story
    // reach its end.
    let scratch = tempfile::tempdir().expect("tempdir");
    let workload = Story {
        dir: scratch.path().to_path_buf(),
        live: Arc::default(),
    };
    if let Err(failure) = run_cluster_seed(&workload, 11) {
        panic!("{failure}");
    }
}
