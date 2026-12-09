//! The three-voter leader cluster the clustered suites run on.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use actor_cluster::DowningPolicy;
use actor_core::ActorSystem;
use actor_core::Message;
use actor_core::NodeId;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::raft_config;
use actor_simulation::swim_config;
use entity::Entities;
use entity::Entity;
use entity::EntityConfig;
use entity::EntityError;
use entity::EntityExt;
use entity::EntityHandler;
use entity::store::EntityStoreFactory;

pub const A: NodeId = NodeId::new(1);
pub const B: NodeId = NodeId::new(2);
pub const C: NodeId = NodeId::new(3);
pub const D: NodeId = NodeId::new(4);
pub const E: NodeId = NodeId::new(5);

pub const fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// A network whose control quorum is A, B, and C.
pub fn leader_net(sim: &Simulation) -> SimNetwork {
    SimNetwork::new(sim).with_leader(
        swim_config(),
        raft_config(vec![A, B, C]),
        DowningPolicy::Conservative,
    )
}

/// Join A, B, and C to `net` and host `G` on each, after the control plane
/// elects and before the shard groups have.
pub fn host<G>(
    sim: &Simulation,
    net: &SimNetwork,
    config: EntityConfig,
) -> (Vec<SimNode>, Vec<Entities<G>>)
where
    G: Entity<System = SimNode> + Default,
{
    host_on(sim, net, config, None)
}

/// [`host`], each node on a store from `store` when one is given.
pub fn host_on<G>(
    sim: &Simulation,
    net: &SimNetwork,
    config: EntityConfig,
    store: Option<EntityStoreFactory>,
) -> (Vec<SimNode>, Vec<Entities<G>>)
where
    G: Entity<System = SimNode> + Default,
{
    let systems = vec![net.join(A), net.join(B), net.join(C)];
    sim.run_for(secs(2));
    let hosts = systems
        .iter()
        .map(|s| {
            let node = s.entity_node();
            let node = match &store {
                Some(store) => node.store(Arc::clone(store)),
                None => node,
            };
            node.entities::<G>(config.clone())
        })
        .collect();
    sim.run_for(secs(3));
    (systems, hosts)
}

/// [`host`] on a fresh [`leader_net`].
pub fn cluster<G>(
    sim: &Simulation,
    config: EntityConfig,
) -> (SimNetwork, Vec<SimNode>, Vec<Entities<G>>)
where
    G: Entity<System = SimNode> + Default,
{
    let net = leader_net(sim);
    let (systems, hosts) = host(sim, &net, config);
    (net, systems, hosts)
}

/// `msg` to `key` through `on` within `deadline`, as a future for `drive`.
pub fn ask<G, M>(
    on: &Entities<G>,
    key: impl Into<String>,
    msg: M,
    deadline: Duration,
) -> impl Future<Output = Result<M::Reply, EntityError>> + Send + 'static
where
    G: EntityHandler<M>,
    M: Message + Clone,
{
    let entity = on.entity(key);
    async move { entity.ask_timeout(msg, deadline).await }
}

/// The index of `key`'s shard leader in `systems`, and the indices of the rest.
pub fn leader_and_rest<G: Entity>(
    systems: &[SimNode],
    hosts: &[Entities<G>],
    key: &str,
) -> (usize, Vec<usize>) {
    let leader = hosts[0].leader(key).expect("the shard elected a leader");
    let at = systems
        .iter()
        .position(|s| s.node() == leader)
        .expect("the leader is one of ours");
    (at, (0..systems.len()).filter(|&i| i != at).collect())
}
