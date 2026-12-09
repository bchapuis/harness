//! Conformance: cluster join and leave (spec cluster §5.1, §5.2, §5.3). A joiner enters
//! `Joining` and is admitted to `Up` by the coordinator once the cluster learns of it
//! via gossip; a graceful `leave` announces `Leaving` and the coordinator finalizes it
//! to the terminal `Down`.

mod support;

use std::time::Duration;

use actor_cluster::MemberStatus;
use actor_cluster::SwimConfig;
use actor_core::NodeId;
use support::drive;

/// A brisk SWIM config so gossip and coordinator transitions converge quickly in
/// virtual time. A long suspect timeout and the default (conservative) downing
/// keep the failure detector from interfering with these lifecycle tests.
fn brisk_swim() -> SwimConfig {
    SwimConfig {
        probe_interval: Duration::from_millis(100),
        rtt: Duration::from_millis(50),
        suspect_timeout: Duration::from_secs(30),
        ..SwimConfig::default()
    }
}

#[test]
fn a_joiner_is_admitted_to_up_by_the_coordinator() {
    let (sim, net) = support::cluster(20, Some(brisk_swim()));
    // Two founding members; node 1 is the lowest id, hence the coordinator.
    let a = net.join(NodeId::new(1));
    let b = net.join(NodeId::new(2));
    // A joiner that knows only the seed (node 1), not node 2.
    let c = net.join_seeded(NodeId::new(3), &[NodeId::new(1)]);

    assert_eq!(
        c.membership().self_status(),
        MemberStatus::Joining,
        "a joiner starts Joining, not yet a full member"
    );

    // Gossip carries node 3 = Joining to the coordinator, which admits it; the
    // admission then propagates to every member.
    sim.run_for(Duration::from_secs(3));

    assert_eq!(
        a.leader(),
        Some(NodeId::new(1)),
        "lowest-id member coordinates"
    );
    assert_eq!(
        c.membership().self_status(),
        MemberStatus::Up,
        "the joiner adopts Up once the coordinator admits it"
    );
    assert_eq!(
        a.membership().status(NodeId::new(3)),
        Some(MemberStatus::Up),
        "the coordinator admitted the joiner"
    );
    assert_eq!(
        b.membership().status(NodeId::new(3)),
        Some(MemberStatus::Up),
        "admission propagated to the other peer"
    );
}

#[test]
fn a_graceful_leave_reaches_the_terminal_down() {
    let (sim, net) = support::cluster(21, Some(brisk_swim()));
    let a = net.join(NodeId::new(1)); // coordinator
    let b = net.join(NodeId::new(2));
    sim.run_for(Duration::from_millis(500)); // let the cluster settle

    // Node 2 announces a graceful leave; it is not the coordinator, so the coordinator
    // (node 1) finalizes it to Down (spec cluster §5.3).
    // The leave returns once the leaver has seen its own down.
    let leaver = b.clone();
    drive(
        &sim,
        Duration::from_secs(2),
        async move { leaver.leave().await },
    );

    assert!(
        a.membership().is_down(NodeId::new(2)),
        "the coordinator finalized the leaving node to the terminal Down"
    );
    assert_eq!(
        b.membership().self_status(),
        MemberStatus::Down,
        "the leaving node observes its own Down and can shut down"
    );
}

#[test]
fn down_from_a_leave_is_terminal_and_does_not_resurrect() {
    let (sim, net) = support::cluster(22, Some(brisk_swim()));
    let a = net.join(NodeId::new(1));
    let b = net.join(NodeId::new(2));
    sim.run_for(Duration::from_millis(500));

    let leaver = b.clone();
    drive(
        &sim,
        Duration::from_secs(2),
        async move { leaver.leave().await },
    );
    assert!(a.membership().is_down(NodeId::new(2)));

    // Even though node 2's transport keeps answering pings, the coordinator must not
    // resurrect a downed member (spec cluster §5.1, invariant #15).
    sim.run_for(Duration::from_secs(3));
    assert!(
        a.membership().is_down(NodeId::new(2)),
        "a downed node never returns to Up"
    );
}

#[test]
fn the_coordinator_defers_admission_until_the_cluster_converges() {
    // The coordinator admits a joiner only once its view is stable and fully
    // reachable (spec cluster §5.4.4 item 3):
    // while a partition leaves a member unreachable, admission is deferred; after
    // the heal, the joiner is admitted.
    let (sim, net) = support::cluster(40, Some(brisk_swim()));
    let a = net.join(NodeId::new(1)); // coordinator
    let _b = net.join(NodeId::new(2));
    sim.run_for(Duration::from_millis(500)); // a, b converge

    // Isolate B from everyone (so even indirect probing cannot reach it): A sees B
    // suspect/unreachable; the cluster is not converged.
    net.partition(&[NodeId::new(2)], &[NodeId::new(1), NodeId::new(3)]);
    sim.run_for(Duration::from_secs(1));

    // A joiner reaches the coordinator (its seed, A) but must not be admitted yet.
    let c = net.join_seeded(NodeId::new(3), &[NodeId::new(1)]);
    sim.run_for(Duration::from_secs(1));
    assert_ne!(
        a.membership().status(NodeId::new(3)),
        Some(MemberStatus::Up),
        "the coordinator must not admit a joiner while its view is in flux",
    );
    assert_eq!(
        c.membership().self_status(),
        MemberStatus::Joining,
        "the joiner is still awaiting admission",
    );

    // Heal: once every live member is reachable again, the joiner is admitted.
    net.heal();
    sim.run_for(Duration::from_secs(2));
    assert_eq!(
        c.membership().self_status(),
        MemberStatus::Up,
        "the joiner is admitted once the cluster converges",
    );
}

#[test]
fn a_long_dead_member_is_tombstoned_then_pruned() {
    // A member that stays down is eventually tombstoned `Removed` and then pruned
    // from the roster entirely, so the membership map does not grow without bound
    // under churn (spec cluster §5.1).
    let (sim, net) = support::cluster(23, Some(brisk_swim()));
    let a = net.join(NodeId::new(1)); // coordinator
    let b = net.join(NodeId::new(2));
    sim.run_for(Duration::from_millis(500));

    // Graceful leave, then the node actually departs (stops participating); its
    // id will not be reused (spec cluster §5.1).
    let leaver = b.clone();
    drive(
        &sim,
        Duration::from_secs(2),
        async move { leaver.leave().await },
    );
    b.shutdown();
    assert_eq!(
        a.membership().status(NodeId::new(2)),
        Some(MemberStatus::Down),
        "the leaving node is down, not yet tombstoned",
    );

    // After the tombstone window, Down → Removed.
    sim.run_for(Duration::from_secs(31));
    assert_eq!(
        a.membership().status(NodeId::new(2)),
        Some(MemberStatus::Removed),
        "a long-dead member is tombstoned",
    );

    // After the prune window, the entry is gone from the roster entirely.
    sim.run_for(Duration::from_secs(31));
    assert_eq!(
        a.membership().status(NodeId::new(2)),
        None,
        "the tombstone is pruned, bounding the roster",
    );
    // A live cluster member is unaffected.
    assert_eq!(a.membership().self_status(), MemberStatus::Up);
}

#[test]
fn the_lowest_id_joiner_takes_the_coordinator_role_and_admits_itself() {
    // The coordinator's candidate set includes `Joining` members (spec cluster §5.4.4
    // item 3): a joiner whose id is lower than every founder's derives the role
    // for itself and admits itself, which is what lets a fresh cluster bootstrap
    // when no member is `Up` yet.
    let (sim, net) = support::cluster(24, Some(brisk_swim()));
    let a = net.join(NodeId::new(5));
    let b = net.join(NodeId::new(6));
    sim.run_for(Duration::from_millis(500)); // let the founders settle
    let c = net.join_seeded(NodeId::new(1), &[NodeId::new(5)]);
    assert_eq!(c.membership().self_status(), MemberStatus::Joining);

    sim.run_for(Duration::from_secs(3));

    assert_eq!(
        c.leader(),
        Some(NodeId::new(1)),
        "the lowest-id joiner derives the coordinator role for itself"
    );
    assert_eq!(
        a.leader(),
        Some(NodeId::new(1)),
        "the founders defer to the lowest-id joiner"
    );
    assert_eq!(
        c.membership().self_status(),
        MemberStatus::Up,
        "the coordinator admits itself"
    );
    assert_eq!(
        a.membership().status(NodeId::new(1)),
        Some(MemberStatus::Up),
        "the self-admission propagated to a founder"
    );
    assert_eq!(
        b.membership().status(NodeId::new(1)),
        Some(MemberStatus::Up),
        "the self-admission propagated to the other founder"
    );
}
