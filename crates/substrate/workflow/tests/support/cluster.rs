//! Three leader-mode nodes hosting `Fanout`, for the scenarios that are shard
//! leader moves: a crash between launch and settle, a migration, the sweep.

use std::sync::Arc;
use std::time::Duration;

use actor::EventSink;
use actor::Message;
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
use entity::EntityExt;
use entity::EntityHandler;
use entity::EntityNode;

use super::FANOUT_TYPE;
use super::Fanout;
use super::Seam;

const A: NodeId = NodeId::new(1);

/// No snapshots, so the offline fold in `resume.rs` reads every
/// record, and no hibernation within a scenario.
pub fn config() -> EntityConfig {
    EntityConfig {
        shards: 2,
        idle_after: Duration::from_secs(600),
        snapshot_every: 0,
        // The tests stage each leadership move themselves; a balancer handoff
        // would add one they did not stage (entity-storage §6).
        balance_interval: Duration::ZERO,
        ..EntityConfig::default()
    }
}

pub fn host(
    node: &EntityNode<SimNode>,
    seam: &Seam,
    config: EntityConfig,
) -> Entities<Fanout<SimNode>> {
    let seam = seam.clone();
    let make = Arc::new(move || Fanout::new(seam.clone()));
    node.entities_named(FANOUT_TYPE, config, make)
}

/// Every call goes through the first node, which no scenario restarts.
pub struct Cluster {
    pub net: SimNetwork,
    pub nodes: Vec<SimNode>,
    pub entity_nodes: Vec<EntityNode<SimNode>>,
    pub hosts: Vec<Entities<Fanout<SimNode>>>,
}

pub fn cluster(sim: &Simulation, recorder: &Recorder, seam: &Seam) -> Cluster {
    let sink: Arc<dyn EventSink> = Arc::new(recorder.clone());
    let voters = raft_config(vec![A, NodeId::new(2), NodeId::new(3)]);
    let net = SimNetwork::new(sim)
        .leader(swim_config(), voters, DowningPolicy::Conservative)
        .events(sink);
    let nodes: Vec<_> = (1..=3).map(|n| net.join(NodeId::new(n))).collect();
    sim.run_for(Duration::from_secs(2)); // the control plane elects
    let entity_nodes: Vec<_> = nodes.iter().map(|n| n.entity_node()).collect();
    let hosts = entity_nodes
        .iter()
        .map(|n| host(n, seam, config()))
        .collect();
    sim.run_for(Duration::from_secs(3)); // each shard elects
    Cluster {
        net,
        nodes,
        entity_nodes,
        hosts,
    }
}

impl Cluster {
    pub fn anchor(&self) -> &Entities<Fanout<SimNode>> {
        &self.hosts[0]
    }

    pub fn leader_of(&self, key: &str) -> NodeId {
        self.anchor()
            .leader(key)
            .expect("the shard elected a leader")
    }

    /// A key led off the anchor, so its leader can die while calls still route.
    pub fn key_led_elsewhere(&self, prefix: &str) -> String {
        (0..32)
            .map(|i| format!("{prefix}/{i}"))
            .find(|key| self.leader_of(key) != A)
            .expect("two shards across three nodes: some key is led elsewhere")
    }

    /// Kill the process leading `key`'s shard, tasks in flight and all, and
    /// bring it back empty with `Fanout` hosted again.
    pub fn crash_leader_of(&mut self, key: &str, seam: &Seam) {
        let leader = self.leader_of(key);
        let i = self.nodes.iter().position(|n| n.node() == leader).unwrap();
        self.nodes[i] = self.net.restart(leader);
        self.entity_nodes[i] = self.nodes[i].entity_node();
        self.hosts[i] = host(&self.entity_nodes[i], seam, config());
    }

    /// Ask through the anchor, retrying while a restarted node's activator comes
    /// up and a stale redirect names a dead leader. Each attempt takes the same
    /// four seconds whatever the answer: the scenarios' crash points are tuned
    /// against that.
    pub fn ask<M>(&self, sim: &Simulation, key: &str, msg: M) -> M::Reply
    where
        M: Message + Clone + Send + 'static,
        M::Reply: Send + 'static,
        Fanout<SimNode>: EntityHandler<M>,
    {
        let mut last = None;
        for _ in 0..10 {
            let entity = self.anchor().entity(key);
            let msg = msg.clone();
            let call = async move { entity.ask_timeout(msg, Duration::from_secs(3)).await };
            match sim.run_for_output(Duration::from_secs(4), call) {
                Ok(reply) => return reply,
                Err(err) => last = Some(err),
            }
            sim.run_for(Duration::from_secs(1));
        }
        panic!("the entity {key} refused every attempt: {last:?}");
    }
}
