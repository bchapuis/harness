//! Shard leadership balance on the clustered `Quorum` level, under deterministic
//! simulation (entity-storage §6): a shard's leader hosts its entities, so on six
//! nodes every node leads its share of the shards, the balance holds still once
//! reached, and a node that handed its shards off gets its share back.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_simulation::Recorder;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::raft_config;
use actor_simulation::swim_config;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityEvent;
use entity::EntityExt;
use entity::EntityNode;
use support::NodeCounter;
use support::cluster::secs;
use support::drive;

const NODES: [NodeId; 6] = [
    NodeId::new(1),
    NodeId::new(2),
    NodeId::new(3),
    NodeId::new(4),
    NodeId::new(5),
    NodeId::new(6),
];

const SHARDS: u32 = 24;

const BALANCE_INTERVAL: Duration = Duration::from_secs(2);

fn config() -> EntityConfig {
    EntityConfig {
        shards: SHARDS as usize,
        idle_after: secs(600),
        balance_interval: BALANCE_INTERVAL,
        ..EntityConfig::default()
    }
}

struct Cluster {
    sim: Simulation,
    net: SimNetwork,
    recorder: Recorder,
    nodes: Vec<EntityNode<SimNode>>,
    hosts: Vec<Entities<NodeCounter>>,
}

impl Cluster {
    /// Six founding voters, each hosting the counter type under `config`.
    fn start(seed: u64, config: EntityConfig) -> Cluster {
        let sim = Simulation::new(seed);
        let recorder = Recorder::new();
        let net = SimNetwork::new(&sim)
            .leader(
                swim_config(),
                raft_config(NODES.to_vec()),
                DowningPolicy::Conservative,
            )
            .events(Arc::new(recorder.clone()));
        let systems: Vec<SimNode> = NODES.iter().map(|&n| net.join(n)).collect();
        sim.run_for(secs(2));
        let nodes: Vec<EntityNode<SimNode>> = systems.iter().map(|s| s.entity_node()).collect();
        let hosts = nodes.iter().map(|n| n.entities(config.clone())).collect();
        Cluster {
            sim,
            net,
            recorder,
            nodes,
            hosts,
        }
    }

    /// Each shard's leader: the node that won its highest term.
    fn leaders(&self) -> BTreeMap<u32, NodeId> {
        let mut latest: BTreeMap<u32, (u64, NodeId)> = BTreeMap::new();
        for event in self.recorder.events() {
            if let Some(EntityEvent::LeaderChanged {
                node, shard, term, ..
            }) = event.as_app::<EntityEvent>()
            {
                let seen = latest.entry(*shard).or_insert((0, *node));
                if term.value() >= seen.0 {
                    *seen = (term.value(), *node);
                }
            }
        }
        latest.into_iter().map(|(s, (_, n))| (s, n)).collect()
    }

    /// How many shards each node leads, every node listed.
    fn led(&self) -> BTreeMap<NodeId, usize> {
        let mut counts: BTreeMap<NodeId, usize> = NODES.iter().map(|&n| (n, 0)).collect();
        for node in self.leaders().values() {
            *counts.get_mut(node).expect("a leader is one of ours") += 1;
        }
        counts
    }

    fn leader_changes(&self) -> usize {
        self.recorder
            .events()
            .iter()
            .filter(|e| {
                matches!(
                    e.as_app::<EntityEvent>(),
                    Some(EntityEvent::LeaderChanged { .. })
                )
            })
            .count()
    }

    /// Run until every shard has a leader and no shard has changed hands for
    /// [`QUIET`], then return how many each node leads. Panics past `within`.
    fn settle(&self, within: Duration) -> BTreeMap<NodeId, usize> {
        let step = Duration::from_secs(1);
        let (mut waited, mut quiet) = (Duration::ZERO, Duration::ZERO);
        let mut last = self.leader_changes();
        loop {
            self.sim.run_for(step);
            waited += step;
            let changes = self.leader_changes();
            quiet = if changes == last {
                quiet + step
            } else {
                Duration::ZERO
            };
            last = changes;
            if quiet >= QUIET && self.leaders().len() == SHARDS as usize {
                return self.led();
            }
            assert!(
                waited < within,
                "leadership never settled: {:?}",
                self.led()
            );
        }
    }

    /// [`settle`](Self::settle), then check the balance and that it holds.
    fn converge(&self, within: Duration, what: &str) -> BTreeMap<NodeId, usize> {
        let led = self.settle(within);
        let fair = SHARDS as usize / NODES.len();
        assert!(
            led.values().all(|&n| n + 1 >= fair && n <= fair + 2),
            "{what}: leadership settled unbalanced: {led:?}"
        );
        // Stays put: with nothing changing, no shard changes hands again.
        let before = (self.leaders(), self.leader_changes());
        self.sim.run_for(secs(120));
        assert_eq!(
            (self.leaders(), self.leader_changes()),
            before,
            "{what}: the balancer kept moving leadership on a still cluster"
        );
        led
    }
}

/// Longer than the balancer's settling plus several of its ticks, so a quiet
/// stretch this long means it has nothing left to do.
const QUIET: Duration = Duration::from_secs(20);

#[test]
fn leadership_spreads_over_every_node_and_then_holds_still() {
    for seed in [1, 7, 23] {
        let cluster = Cluster::start(seed, config());
        let led = cluster.converge(secs(120), &format!("seed {seed}"));
        assert!(
            led.values().all(|&n| n > 0),
            "seed {seed}: a node leads nothing, so it hosts no entity: {led:?}"
        );
    }
}

#[test]
fn a_restarted_node_gets_its_share_back() {
    // A rolling restart: the node hands its shards to its peers (entity-storage
    // §5.2) and comes back as a fresh process. The balancer returns its share,
    // one shard per peer per interval, and then holds still.
    let mut cluster = Cluster::start(11, config());
    cluster.converge(secs(120), "before the restart");
    let departing = cluster.nodes[2].clone();
    let outstanding = drive(&cluster.sim, Duration::from_millis(300), async move {
        departing.transfer_all_leadership().await
    });
    assert_eq!(outstanding, 0, "every led shard found a successor");
    let system = cluster.net.restart(NODES[2]);
    cluster.nodes[2] = system.entity_node();
    cluster.hosts[2] = cluster.nodes[2].entities(config());

    let changes = cluster.leader_changes();
    let led = cluster.converge(secs(120), "after the restart");
    assert!(led[&NODES[2]] > 0, "the node got shards back: {led:?}");
    let moved = cluster.leader_changes() - changes;
    assert!(
        moved <= 2 * (SHARDS as usize / NODES.len() + 1),
        "the balancer moved {moved} shards to return one node's share: {led:?}"
    );
}

#[test]
fn leadership_returns_to_a_node_after_a_partition_heals() {
    // Failover piles a cut-off node's shards onto the survivors, by election.
    // Once it is back the balancer spreads them again.
    let cluster = Cluster::start(5, config());
    cluster.converge(secs(120), "before the partition");
    cluster.net.crash(NODES[4]);
    let during = cluster.settle(secs(60));
    assert_eq!(
        during[&NODES[4]], 0,
        "the survivors took every shard: {during:?}"
    );
    cluster.net.heal();
    let led = cluster.converge(secs(120), "after the heal");
    assert!(led[&NODES[4]] > 0, "the node got shards back: {led:?}");
}

#[test]
fn a_type_that_does_not_ask_for_balance_keeps_its_leaders() {
    // A handoff ends every activation on the shard, a machine's SSH sessions
    // with it, so the default leaves a node that handed off empty.
    let still = EntityConfig {
        balance_interval: EntityConfig::default().balance_interval,
        ..config()
    };
    let cluster = Cluster::start(11, still);
    cluster.settle(secs(60));
    let departing = cluster.nodes[2].clone();
    drive(&cluster.sim, secs(3), async move {
        departing.transfer_all_leadership().await
    });
    cluster.sim.run_for(secs(60));
    assert_eq!(cluster.led()[&NODES[2]], 0, "{:?}", cluster.led());
}
