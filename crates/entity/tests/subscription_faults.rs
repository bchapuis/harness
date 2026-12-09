//! Record subscriptions under scripted faults on the clustered `Quorum` journal
//! (entity §7.2, invariant **E16**, §1.2). The `support::log` collector, the
//! reference reconciler, must reconstruct the committed sequence exactly
//! through a buffer overflow and a shard-leader crash mid-stream.

mod support;

use std::time::Duration;

use actor_cluster::DowningPolicy;
use actor_cluster::RaftConfig;
use actor_cluster::SwimConfig;
use actor_core::ActorSystem;
use actor_core::NodeId;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityExt;
use entity::EntityRef;
use entity::Seq;

use support::drive;
use support::log::Append;
use support::log::LogEntity;
use support::log::RESYNC;
use support::log::collect;

const A: NodeId = NodeId::new(1);
const B: NodeId = NodeId::new(2);
const C: NodeId = NodeId::new(3);

/// Append `val`, retrying through a failover until it commits.
async fn append_retry(system: &SimNode, entity: &EntityRef<LogEntity>, val: i64) {
    while entity.ask(Append(val)).await.is_err() {
        system.sleep(RESYNC).await;
    }
}

fn config() -> EntityConfig {
    EntityConfig {
        shards: 2,
        idle_after: Duration::from_secs(60),
        snapshot_every: 8,
        ..EntityConfig::default()
    }
}

fn cluster(
    sim: &Simulation,
    config: EntityConfig,
) -> (SimNetwork, Vec<SimNode>, Vec<Entities<LogEntity>>) {
    let mut raft = RaftConfig::new(vec![A, B, C]);
    raft.election_timeout = Duration::from_millis(500);
    let net =
        SimNetwork::new(sim).with_leader(SwimConfig::default(), raft, DowningPolicy::Conservative);
    let systems = vec![net.join(A), net.join(B), net.join(C)];
    sim.run_for(Duration::from_secs(2));
    let hosts: Vec<Entities<LogEntity>> = systems
        .iter()
        .map(|system| system.entities::<LogEntity>(config.clone()))
        .collect();
    sim.run_for(Duration::from_secs(3));
    (net, systems, hosts)
}

/// A node that does not lead `key`'s shard, once the shard's first election,
/// which lands at a schedule-dependent instant, is over.
fn surviving_caller(
    sim: &Simulation,
    systems: &[SimNode],
    hosts: &[Entities<LogEntity>],
    key: &str,
) -> usize {
    let mut leader = None;
    for _ in 0..20 {
        leader = hosts[0].leader(key);
        if leader.is_some() {
            break;
        }
        sim.run_for(Duration::from_millis(500));
    }
    let leader = leader.expect("the shard elected a leader");
    systems
        .iter()
        .position(|s| s.node() != leader)
        .expect("a non-leader node hosts the client")
}

/// Append `0..n` from a non-leader while the collector reconciles; with
/// `crash`, the shard leader crashes halfway through.
fn reconstruct(seed: u64, key: &'static str, n: usize, settle: Duration, crash: bool) -> Vec<i64> {
    let sim = Simulation::new(seed);
    let (net, systems, hosts) = cluster(&sim, config());
    let crash = crash.then(|| {
        let leader = hosts[0].leader(key).expect("the shard elected a leader");
        (net.clone(), leader)
    });
    let caller = surviving_caller(&sim, &systems, &hosts, key);
    let system = systems[caller].clone();
    let entities = hosts[caller].clone();
    drive(&sim, settle, async move {
        let entity = entities.entity(key);
        let writer = {
            let system = system.clone();
            let entity = entity.clone();
            async move {
                for i in 0..n as i64 {
                    if let Some((net, leader)) = &crash
                        && i as usize == n / 2
                    {
                        net.crash(*leader);
                    }
                    append_retry(&system, &entity, i).await;
                }
            }
        };
        let (_, out) = futures::future::join(writer, collect(system, entity, n)).await;
        out
    })
}

#[test]
fn subscription_reconstructs_the_log_with_no_faults() {
    let out = reconstruct(1, "log/clean", 16, Duration::from_secs(20), false);
    assert_eq!(out, (0..16).collect::<Vec<_>>(), "E16");
}

#[test]
fn subscription_survives_a_leader_crash_mid_stream() {
    let out = reconstruct(7, "log/crash", 16, Duration::from_secs(40), true);
    assert_eq!(out, (0..16).collect::<Vec<_>>(), "E16 across the crash");
}

/// A burst far past the delivery buffer (`SUB_BUFFER` = 128) forces drops, which
/// the collector backfills.
#[test]
fn subscription_reconstructs_a_burst_that_overflows_the_buffer() {
    let out = reconstruct(3, "log/burst", 400, Duration::from_secs(40), false);
    assert_eq!(out, (0..400).collect::<Vec<_>>(), "E16 despite drops");
}

/// §7.2: a host that drops its sink set by hibernating (§8) closes the stream
/// on the subscriber's node, across the wire, rather than leaving it silent.
#[test]
fn hibernation_closes_the_subscribers_stream() {
    let sim = Simulation::new(5);
    let idle_after = Duration::from_secs(2);
    let (_net, systems, hosts) = cluster(
        &sim,
        EntityConfig {
            idle_after,
            ..config()
        },
    );
    let key = "log/hibernate";
    let caller = surviving_caller(&sim, &systems, &hosts, key);
    let system = systems[caller].clone();
    let entities = hosts[caller].clone();

    #[derive(Debug, PartialEq)]
    enum Stream {
        Closed,
        Silent,
    }

    let outcome = drive(&sim, Duration::from_secs(30), async move {
        let entity = entities.entity(key);
        append_retry(&system, &entity, 1).await;
        let sub = entity
            .subscribe(Seq::new(1))
            .await
            .expect("subscribed to a resident entity");
        let timeout = system.sleep(idle_after * 5);
        futures::pin_mut!(timeout);
        loop {
            let recv = sub.records.recv();
            futures::pin_mut!(recv);
            match futures::future::select(recv, timeout.as_mut()).await {
                futures::future::Either::Left((Ok(_), _)) => continue,
                futures::future::Either::Left((Err(_), _)) => return Stream::Closed,
                futures::future::Either::Right(_) => return Stream::Silent,
            }
        }
    });

    assert_eq!(outcome, Stream::Closed);
}
