//! Conformance: **leader-based** membership (actor-cluster §5.4.3); the self-hosted
//! consensus control plane.
//!
//! The cluster's source of truth is a replicated Raft log: an elected leader
//! serializes every membership transition as a quorum-committed entry, the
//! commit index is the authority stamp (actor-cluster §5.2), and the SWIM detector is a
//! sensor feeding the leader, which alone may commit `down` under the
//! configured downing policy. These tests pin the observable guarantees:
//! election safety, log-ordered transitions, leader failover, quorum-gated
//! downing; a minority can never evict the majority (invariant #22), and the
//! control plane pausing (data plane running) under quorum loss.

mod support;

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::ActorRef;
use actor::ActorSystem;
use actor::CallError;
use actor::Event;
use actor::NodeId;
use actor::TerminationReason;
use actor_cluster::Committed;
use actor_cluster::DowningPolicy;
use actor_cluster::GroupId;
use actor_cluster::MemberStatus;
use actor_cluster::MembershipError;
use actor_cluster::RaftConsensus;
use actor_simulation::Recorder;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use actor_simulation::raft_config;
use actor_simulation::swim_config;
use support::Echo;
use support::Ping;
use support::Reasons;
use support::Watcher;
use support::drive;

const A: NodeId = NodeId::new(1);
const B: NodeId = NodeId::new(2);
const C: NodeId = NodeId::new(3);
const D: NodeId = NodeId::new(4);

/// A three-voter leader-mode network.
fn leader_net(sim: &Simulation, downing: DowningPolicy) -> SimNetwork {
    SimNetwork::new(sim).leader(swim_config(), raft_config(vec![A, B, C]), downing)
}

/// The elected leader's system, per the (converged) cluster's own view.
fn elected_leader<'a>(nodes: &'a [&SimNode]) -> &'a SimNode {
    let leader = nodes[0].leader().expect("a leader must be elected");
    for node in nodes {
        assert_eq!(
            node.leader(),
            Some(leader),
            "every node agrees on the leader"
        );
    }
    nodes
        .iter()
        .find(|n| n.node() == leader)
        .expect("the leader is one of the nodes")
}

// --- Tests -------------------------------------------------------------------

#[test]
fn a_leader_is_elected_and_at_most_one_per_term() {
    // Election safety (actor-cluster §5.4.3, invariant #22): a leader emerges, every
    // node converges on it, and no term ever sees two `LeaderElected` claims.
    let sim = Simulation::new(1);
    let recorder = Recorder::new();
    let net = leader_net(&sim, DowningPolicy::Conservative).events(Arc::new(recorder.clone()));
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(3));

    let _leader = elected_leader(&[&a, &b, &c]);

    let mut terms: Vec<(u64, NodeId)> = recorder
        .events()
        .iter()
        .filter_map(|e| match e {
            // Only the control group runs here, so the group is constant.
            Event::LeaderElected { node, term, .. } => Some((*term, *node)),
            _ => None,
        })
        .collect();
    assert!(!terms.is_empty(), "an election was won and announced");
    terms.sort();
    for pair in terms.windows(2) {
        assert!(
            pair[0].0 != pair[1].0 || pair[0].1 == pair[1].1,
            "at most one leader per term (invariant #22): {terms:?}",
        );
    }
}

#[test]
fn a_joiner_is_admitted_by_a_committed_entry() {
    // Spec actor-cluster §5.3, §5.4.3 items 1 and 3: the leader commits `joining → up`; voters
    // apply it from the log, and the non-voter joiner itself learns the stamped
    // decision by gossip; both paths converge on the same commit index.
    let sim = Simulation::new(2);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2)); // elect

    let d = net.join_seeded(D, &[A]);
    sim.run_for(Duration::from_secs(3)); // gossip in, commit, disseminate

    assert_eq!(
        d.membership().self_status(),
        MemberStatus::Up,
        "the joiner was admitted through the log",
    );
    let stamp = a.membership().stamp(D).expect("A knows D");
    assert!(
        stamp > 0,
        "the admission carries its commit index as the stamp"
    );
    for (who, sys) in [("A", &a), ("B", &b), ("C", &c)] {
        assert_eq!(
            sys.membership().status(D),
            Some(MemberStatus::Up),
            "{who} sees D up"
        );
        assert_eq!(
            sys.membership().stamp(D),
            Some(stamp),
            "{who} holds the admission at the same commit index (one log order)",
        );
    }
}

#[test]
fn drain_and_resume_are_committed_entries_even_from_a_non_leader() {
    // Spec actor-cluster §5.4.3 item 1: every transition is a log entry committed through the
    // leader; a command offered to a non-leader is *forwarded*, never applied
    // locally. Drain C from a non-leader node, resume it from another.
    let sim = Simulation::new(3);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));

    let nodes = [&a, &b, &c];
    let leader = elected_leader(&nodes).node();
    let non_leader = nodes
        .iter()
        .find(|n| n.node() != leader && n.node() != C)
        .expect("two non-leaders exist")
        .to_owned()
        .clone();

    let proposer = non_leader.clone();
    let drained = drive(&sim, Duration::from_secs(5), async move {
        proposer.drain(C).await
    });
    assert_eq!(drained, Ok(()), "the forwarded drain committed");
    for (who, sys) in [("A", &a), ("B", &b)] {
        assert_eq!(
            sys.membership().status(C),
            Some(MemberStatus::Draining),
            "{who} applied the committed drain",
        );
    }
    assert_eq!(c.membership().self_status(), MemberStatus::Draining);

    let proposer = non_leader.clone();
    let resumed = drive(&sim, Duration::from_secs(5), async move {
        proposer.resume(C).await
    });
    assert_eq!(resumed, Ok(()), "the forwarded resume committed");
    assert_eq!(a.membership().status(C), Some(MemberStatus::Up));
    assert_eq!(c.membership().self_status(), MemberStatus::Up);
}

#[test]
fn the_cluster_elects_a_new_leader_when_the_leader_crashes() {
    // Leader failover (actor-cluster §5.4.3): committed state survives, a new leader is
    // elected by the surviving quorum, and new transitions commit through it.
    let sim = Simulation::new(4);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));

    let nodes = [&a, &b, &c];
    let old_leader = elected_leader(&nodes).node();

    // A drain must target a member, so drain one survivor and check the
    // committed state outlives the failover.
    let survivor: Vec<&&SimNode> = nodes.iter().filter(|n| n.node() != old_leader).collect();
    let (first, second) = (survivor[0], survivor[1]);
    let target = second.node();
    let proposer = (*first).clone();
    let drained = drive(&sim, Duration::from_secs(5), async move {
        proposer.drain(target).await
    });
    assert_eq!(drained, Ok(()), "a drain committed under the old leader");

    net.crash(old_leader);
    sim.run_for(Duration::from_secs(5)); // a new election among the survivors

    let new_leader = first.leader().expect("a new leader is elected");
    assert_ne!(
        new_leader, old_leader,
        "the crashed leader is not re-elected"
    );
    assert_eq!(second.leader(), Some(new_leader), "the survivors agree");
    assert_eq!(
        first.membership().status(target),
        Some(MemberStatus::Draining),
        "committed state survives the failover (leader completeness)",
    );

    // New transitions commit through the new leader.
    let proposer = (*first).clone();
    let resumed = drive(&sim, Duration::from_secs(5), async move {
        proposer.resume(target).await
    });
    assert_eq!(resumed, Ok(()), "a transition commits after failover");
    assert_eq!(first.membership().status(target), Some(MemberStatus::Up));
}

#[test]
fn downing_is_a_quorum_committed_entry_and_runs_the_cascade() {
    // Spec actor-cluster §5.4.3 item 4: the detector confirms `unreachable`, the leader
    // commits `down` under the policy, and the cascade (actor-cluster §5.5) follows;
    // watchers get `NodeDown`, calls fail `Unreachable`, the node never returns.
    let sim = Simulation::new(5);
    let net = leader_net(&sim, DowningPolicy::Timeout(Duration::from_millis(400)));
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));

    let echo = c.spawn(Echo);
    let echo_on_a: ActorRef<Echo> = a.resolve(echo.id().clone());
    let got: Reasons = Arc::new(Mutex::new(Vec::new()));
    let _watcher = a.spawn(Watcher {
        target: echo_on_a.clone(),
        got: Arc::clone(&got),
    });
    sim.run_for(Duration::from_millis(300)); // the remote watch registers

    net.crash(C);
    sim.run_for(Duration::from_secs(10)); // suspect → unreachable → committed down

    assert!(a.membership().is_down(C), "A applied the committed down");
    assert!(b.membership().is_down(C), "B applied the committed down");
    assert_eq!(
        *got.lock().unwrap(),
        vec![TerminationReason::NodeDown],
        "the watcher was notified through the cascade",
    );

    let caller = echo_on_a.clone();
    let result = drive(&sim, Duration::from_millis(300), async move {
        caller.ask(Ping).await
    });
    assert!(matches!(result, Err(CallError::Unreachable)));

    net.heal();
    sim.run_for(Duration::from_secs(3));
    assert!(
        a.membership().is_down(C),
        "down is terminal after healing (#15)"
    );
}

#[test]
fn a_voter_declared_down_leaves_the_voter_set() {
    // actor-cluster §5.4.3 item 2: a voter declared down is removed from the voter
    // set by a committed change, with no operator in the loop. The survivors
    // agree on the reduced set and keep committing over it.
    let sim = Simulation::new(7);
    let net = leader_net(&sim, DowningPolicy::Timeout(Duration::from_millis(400)));
    let a = net.join(A);
    let b = net.join(B);
    let _c = net.join(C);
    sim.run_for(Duration::from_secs(2));
    assert_eq!(a.cluster_voters(), vec![A, B, C]);

    net.crash(C);
    sim.run_for(Duration::from_secs(10)); // unreachable → committed down → removal

    assert!(a.membership().is_down(C), "the policy downed the voter");
    for node in [&a, &b] {
        assert_eq!(
            node.cluster_voters(),
            vec![A, B],
            "the down voter left the voter set on {:?}",
            node.node(),
        );
    }

    let _d = net.join(D);
    sim.run_for(Duration::from_secs(3));
    assert_eq!(
        a.membership().status(D),
        Some(MemberStatus::Up),
        "an admission commits over the reduced voter set",
    );
}

#[test]
fn a_leader_declared_down_removes_itself_and_another_leads() {
    // The leader is a voter like any other: downed by an operator, it commits
    // its own removal (actor-cluster §5.4.3 item 2) and steps down, and the
    // voters that remain elect one of themselves.
    let sim = Simulation::new(8);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));
    let nodes = [&a, &b, &c];
    let old = elected_leader(&nodes).clone();

    let asked = old.clone();
    let downed = drive(&sim, Duration::from_secs(12), async move {
        asked.decommission(asked.node()).await
    });
    assert_eq!(downed, Ok(()));
    sim.run_for(Duration::from_secs(5));

    let rest: Vec<&SimNode> = nodes
        .into_iter()
        .filter(|n| n.node() != old.node())
        .collect();
    let expected: Vec<NodeId> = rest.iter().map(|n| n.node()).collect();
    for node in &rest {
        assert_eq!(
            node.cluster_voters(),
            expected,
            "the down leader left the voter set on {:?}",
            node.node(),
        );
    }
    let leader = elected_leader(&rest).node();
    assert_ne!(leader, old.node(), "a remaining voter leads");
}

#[test]
fn a_minority_partition_can_never_evict_the_majority() {
    // Invariant #22: downing is quorum-gated. Partition the leader away alone:
    // even under an aggressive downing policy it sees the majority unreachable
    // but can commit nothing; the majority elects a new leader and may down
    // *it*. A minority never evicts the majority.
    let sim = Simulation::new(6);
    let net = leader_net(&sim, DowningPolicy::Timeout(Duration::from_millis(300)));
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));

    let nodes = [&a, &b, &c];
    let old_leader = elected_leader(&nodes).node();
    let minority = nodes
        .iter()
        .find(|n| n.node() == old_leader)
        .unwrap()
        .to_owned();
    let majority: Vec<&&SimNode> = nodes.iter().filter(|n| n.node() != old_leader).collect();

    net.partition(&[old_leader], &[majority[0].node(), majority[1].node()]);
    sim.run_for(Duration::from_secs(10)); // far past the downing timeout

    // The minority leader proposed `Down` for the others but could not commit.
    for peer in [majority[0].node(), majority[1].node()] {
        assert!(
            !minority.membership().is_down(peer),
            "the minority cannot commit a down: quorum-gated (invariant #22)",
        );
    }
    // The majority side, holding the quorum, elected a new leader and downed
    // the old one under the policy.
    let new_leader = majority[0].leader().expect("the majority elected a leader");
    assert_ne!(new_leader, old_leader);
    assert!(
        majority[0].membership().is_down(old_leader),
        "the majority's leader committed the down for the isolated node",
    );

    net.heal();
    sim.run_for(Duration::from_secs(5));
    for peer in [majority[0], majority[1]] {
        assert!(
            !peer.membership().is_down(peer.node()),
            "no majority member was ever evicted",
        );
    }
    assert!(
        majority[0].membership().is_down(old_leader),
        "the down stays terminal after healing (#15)",
    );
}

#[test]
fn quorum_loss_pauses_the_control_plane_but_not_the_data_plane() {
    // Spec actor-cluster §5.4.3 item 5: without a quorum nothing commits (no drain, no down)
    // while existing members keep exchanging actor traffic on the last
    // committed view.
    let sim = Simulation::new(7);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    let d = net.join(D); // a non-voter member
    sim.run_for(Duration::from_secs(2));
    let _ = (&b, &c);

    let echo = d.spawn(Echo);
    let echo_on_a: ActorRef<Echo> = a.resolve(echo.id().clone());

    // Crash two of the three voters: whatever happens, no quorum remains.
    net.crash(B);
    net.crash(C);
    sim.run_for(Duration::from_secs(3));

    // The control plane is paused: a drain cannot commit.
    let proposer = a.clone();
    let drained = drive(&sim, Duration::from_secs(8), async move {
        proposer.drain(D).await
    });
    assert_eq!(
        drained,
        Err(MembershipError::Unavailable),
        "no transition commits without a quorum (actor-cluster §5.4.3 #5)"
    );
    assert_eq!(
        a.membership().status(D),
        Some(MemberStatus::Up),
        "D's membership is unchanged",
    );

    // The data plane keeps running on the last committed view.
    let caller = echo_on_a.clone();
    let result = drive(&sim, Duration::from_secs(2), async move {
        caller.ask(Ping).await
    });
    assert_eq!(
        result,
        Ok(1),
        "actor traffic flows between the surviving members"
    );
}

#[test]
fn a_committed_voter_change_takes_effect() {
    // Spec actor-cluster §5.4.3 item 2: voter-set changes are committed configuration
    // entries. Add D as a fourth voter, crash one original voter, and the
    // cluster still commits: the new quorum (3 of 4) must include D, proving
    // the change took effect.
    let sim = Simulation::new(8);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    let d = net.join(D);
    sim.run_for(Duration::from_secs(2));
    let _ = &d;

    let nodes = [&a, &b, &c];
    let leader = elected_leader(&nodes).node();
    let leader_sys = nodes
        .iter()
        .find(|n| n.node() == leader)
        .unwrap()
        .to_owned()
        .clone();

    let proposer = leader_sys.clone();
    let added = drive(&sim, Duration::from_secs(5), async move {
        proposer.add_voter(D).await
    });
    assert_eq!(added, Ok(()), "the voter change committed on the leader");
    sim.run_for(Duration::from_secs(2)); // replicate the config to all, incl. D

    // Crash one original voter that is not the leader.
    let crashed = nodes
        .iter()
        .map(|n| n.node())
        .find(|&n| n != leader)
        .expect("a non-leader voter exists");
    net.crash(crashed);
    sim.run_for(Duration::from_secs(3));

    // Commits now need 3 of 4 voters: the leader, the surviving original, and D.
    let target = nodes
        .iter()
        .map(|n| n.node())
        .find(|&n| n != leader && n != crashed)
        .expect("a third original voter exists");
    let proposer = leader_sys.clone();
    let drained = drive(&sim, Duration::from_secs(8), async move {
        proposer.drain(target).await
    });
    assert_eq!(
        drained,
        Ok(()),
        "the cluster still commits over the enlarged voter set: D is a real voter",
    );
}

#[test]
fn a_graceful_leave_is_committed_at_the_departing_nodes_request() {
    // Spec actor-cluster §5.3, §5.4.3 item 1: the `leaving` announcement decides nothing; the
    // leader commits `leaving → down`, and the cascade notifies watchers.
    let sim = Simulation::new(9);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));
    let _ = &c;

    // The leave returns once B has seen its own down: announced and committed.
    let leaver = b.clone();
    drive(
        &sim,
        Duration::from_secs(5),
        async move { leaver.leave().await },
    );
    assert_eq!(b.membership().self_status(), MemberStatus::Down);

    assert!(a.membership().is_down(B), "the leave was finalized to down");
    assert!(
        a.membership().stamp(B).unwrap_or(0) > 0,
        "the finalization is a committed, stamped entry",
    );
}

#[test]
fn a_voter_removed_during_a_partition_commits_consistently() {
    // actor-cluster §5.4.3 item 2 + §12 #22: voter-set changes are committed configuration
    // entries. The dangerous case is a *reconfiguration that races a
    // partition*: a voter removed while it is isolated. The majority
    // commits the change over the old config's quorum; the isolated minority can
    // commit nothing, so it cannot fork the configuration. On heal everyone must
    // converge on one voter set, and the cluster must keep committing throughout.
    let sim = Simulation::new(21);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));

    let nodes = [&a, &b, &c];
    let leader = elected_leader(&nodes).node();
    // Remove a *non-leader* voter, so the leader stays on the majority side and can
    // commit the change immediately. `keep` is the other survivor.
    let others: Vec<NodeId> = [A, B, C].into_iter().filter(|&n| n != leader).collect();
    let (victim, keep) = (others[0], others[1]);
    let victim_sys = nodes
        .iter()
        .find(|n| n.node() == victim)
        .unwrap()
        .to_owned()
        .clone();
    let keep_sys = nodes
        .iter()
        .find(|n| n.node() == keep)
        .unwrap()
        .to_owned()
        .clone();
    let leader_sys = nodes
        .iter()
        .find(|n| n.node() == leader)
        .unwrap()
        .to_owned()
        .clone();

    // Isolate the victim; the leader and `keep` retain a quorum of the old config.
    net.partition(&[victim], &[leader, keep]);
    sim.run_for(Duration::from_secs(3));

    // Remove the isolated voter: committed over the old config's majority.
    let removed = {
        let l = leader_sys.clone();
        drive(&sim, Duration::from_secs(12), async move {
            l.remove_voter(victim).await
        })
    };
    assert_eq!(
        removed,
        Ok(()),
        "the voter removal committed on the majority during the partition"
    );

    // The cluster keeps committing over the reduced voter set: drain `keep`, a
    // membership entry that must commit *without* the removed voter's vote.
    let drained = {
        let l = leader_sys.clone();
        drive(
            &sim,
            Duration::from_secs(12),
            async move { l.drain(keep).await },
        )
    };
    assert_eq!(
        drained,
        Ok(()),
        "the cluster commits over the reduced voter set (the removal took effect)"
    );

    // Heal: the isolated node adopts the majority's log; there is no forked config.
    net.heal();
    sim.run_for(Duration::from_secs(6));

    // The post-removal commit (drain of `keep`) converged. The leader and the
    // formerly-isolated victim are both *peers* of `keep`, so they see its status
    // in the peer map; `keep` sees its own via `self_status()`. (A node's view of
    // itself is not in the peer map: `status(self)` is `None`.)
    let stamp = leader_sys.membership().stamp(keep);
    assert_eq!(
        leader_sys.membership().status(keep),
        Some(MemberStatus::Draining),
        "the post-removal drain is visible on the leader",
    );
    assert_eq!(
        keep_sys.membership().self_status(),
        MemberStatus::Draining,
        "and on `keep` itself: the reduced-config commit took effect",
    );
    // The formerly-isolated victim adopted the majority log on heal and holds the
    // drain at the *same* commit index: one log order, no forked configuration.
    assert_eq!(
        victim_sys.membership().status(keep),
        Some(MemberStatus::Draining),
        "the isolated node reconverged on the majority's committed config after heal (#14)",
    );
    assert_eq!(
        victim_sys.membership().stamp(keep),
        stamp,
        "the reconverged node holds the drain at the same commit index (no forked config, #22)",
    );
}

// --- Asymmetric (one-way) partitions: the cases symmetric partition cannot make -

#[test]
fn a_leader_that_cannot_send_is_deposed_when_it_hears_the_new_term() {
    // actor-cluster §5.4.3 / #22: leadership is a quorum fact, not a clock fact; "a paused leader
    // that wakes is already deposed and cannot commit." The sharp, one-way case
    // symmetric partition cannot express: block only the leader's OUTBOUND traffic.
    // Its followers, hearing no heartbeats, elect a new leader at a higher term;
    // that leader's heartbeats still reach the old one (inbound is open), so the old
    // leader learns it is deposed and steps down WITHOUT any heal: already deposed
    // the moment it hears the newer term, exactly the actor-cluster §5.4.3 property. A new control
    // change commits through the new leader; the old leader contributed nothing.
    let sim = Simulation::new(31);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));

    let nodes = [&a, &b, &c];
    let old_leader = elected_leader(&nodes).node();
    let majority: Vec<NodeId> = [A, B, C].into_iter().filter(|&n| n != old_leader).collect();
    let old_sys = nodes
        .iter()
        .find(|n| n.node() == old_leader)
        .unwrap()
        .to_owned()
        .clone();

    // One-way: the old leader can no longer SEND to the others, but still RECEIVES.
    net.partition_one_way(&[old_leader], &majority);
    sim.run_for(Duration::from_secs(4)); // the majority elects a new leader

    // The majority elected a new leader at a higher term.
    let survivor = nodes.iter().find(|n| n.node() == majority[0]).unwrap();
    let new_leader = survivor
        .leader()
        .expect("the majority elected a new leader");
    assert_ne!(
        new_leader, old_leader,
        "a new leader was elected on the reachable side"
    );

    // The crux (actor-cluster §5.4.3): the old leader, still partitioned for sending, has ALREADY
    // stepped down; it heard the newer term on its open inbound link, with no heal.
    assert_ne!(
        old_sys.leader(),
        Some(old_leader),
        "the deposed leader stepped down on hearing the new term, without a heal (actor-cluster §5.4.3)",
    );

    // The cluster commits through the new leader while the old one is still one-way
    // partitioned: its participation was never needed.
    let new_sys = nodes
        .iter()
        .find(|n| n.node() == new_leader)
        .unwrap()
        .to_owned()
        .clone();
    let committed = drive(&sim, Duration::from_secs(10), async move {
        new_sys.drain(old_leader).await
    });
    assert_eq!(
        committed,
        Ok(()),
        "the new leader commits a transition while the old leader is deposed"
    );

    net.heal();
    sim.run_for(Duration::from_secs(4));
    assert_eq!(
        b.leader(),
        c.leader(),
        "the cluster holds a single leader after heal"
    );
}

#[test]
fn a_send_only_leader_is_a_zombie_that_stalls_the_control_plane() {
    // Raft here has no check-quorum, so a leader that has lost contact with a
    // quorum does not step down on its own. A one-way partition blocking the
    // leader's INBOUND (it can still heartbeat OUTWARD) makes the zombie concrete:
    // the followers keep hearing it, so they never elect; the leader never
    // receives acks, so it can never commit; and it never resigns. The control
    // plane stalls until heal.
    let sim = Simulation::new(32);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));

    let nodes = [&a, &b, &c];
    let leader = elected_leader(&nodes).node();
    let others: Vec<NodeId> = [A, B, C].into_iter().filter(|&n| n != leader).collect();
    let victim = others[0];
    let leader_sys = nodes
        .iter()
        .find(|n| n.node() == leader)
        .unwrap()
        .to_owned()
        .clone();

    // One-way: the others can no longer reach the leader, but the leader still
    // heartbeats outward, so the followers keep their election timers reset.
    net.partition_one_way(&others, &[leader]);
    sim.run_for(Duration::from_secs(5)); // well past several election timeouts

    // The zombie still believes it leads (no check-quorum deposes it), and because
    // its heartbeats still reach the followers, no rival leader was elected either.
    assert_eq!(
        leader_sys.leader(),
        Some(leader),
        "without check-quorum the send-only leader does not step down",
    );

    // It cannot commit, though: a transition proposed on it never gets the acks back
    // (inbound is blocked), so the control plane is stalled, nothing commits.
    let stalled = {
        let l = leader_sys.clone();
        drive(&sim, Duration::from_secs(8), async move {
            l.drain(victim).await
        })
    };
    assert_eq!(
        stalled,
        Err(MembershipError::Unavailable),
        "the zombie leader cannot commit: the control plane is stalled, not progressing"
    );
    assert_ne!(
        a.membership().status(victim),
        Some(MemberStatus::Draining),
        "no transition took effect while the leader was a send-only zombie",
    );

    // Heal restores the inbound path; the leader gets its acks and the control plane
    // resumes.
    net.heal();
    sim.run_for(Duration::from_secs(3));
    let recovered = {
        let l = nodes
            .iter()
            .find(|n| n.node() == a.leader().unwrap())
            .unwrap()
            .to_owned()
            .clone();
        drive(&sim, Duration::from_secs(10), async move {
            l.drain(victim).await
        })
    };
    assert_eq!(
        recovered,
        Ok(()),
        "after heal the control plane commits again"
    );
}

// --- A frozen (paused) leader: GC-stall / VM-freeze (actor-cluster §5.4.3, actor §12) ---------

#[test]
fn a_paused_leader_wakes_already_deposed_and_does_not_disrupt() {
    // actor-cluster §5.4.3: "a paused leader that wakes is already deposed and cannot commit,
    // regardless of clock skew, and no separate token is needed"; leadership is a
    // quorum fact, not a clock fact. This exercises a *true execution freeze* via
    // `SimNetwork::pause` (a GC stall / VM freeze): the leader's tasks and timers
    // stop entirely, it sends nothing and its inbound queues. The survivors elect a
    // new leader and keep committing; the frozen leader commits nothing. On resume
    // it drains the backlog, hears the newer term, and steps down, already deposed.
    //
    // NOTE: for a *leader* this is observably the same as a partition, and
    // deliberately so; a Raft leader does NOT climb its term while merely isolated
    // (it stays leader-in-its-own-view until it hears a higher term), so freeze and
    // partition both give a clean, non-disruptive deposition. The "regardless of
    // clock skew" robustness is *structural*: this Raft never grants or holds
    // leadership on a clock (no lease), so a leader whose clock froze cannot wrongly
    // believe it still leads; there is no clock-based fence to fool. The freeze
    // primitive earns its keep as a distinct *fault* (state preserved, inbound
    // replayed, no self-progress) for future liveness work.
    let sim = Simulation::new(33);
    let recorder = Recorder::new();
    let net = leader_net(&sim, DowningPolicy::Conservative).events(Arc::new(recorder.clone()));
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));

    let nodes = [&a, &b, &c];
    let old_leader = elected_leader(&nodes).node();
    let survivors: Vec<NodeId> = [A, B, C].into_iter().filter(|&n| n != old_leader).collect();

    let max_term = |rec: &Recorder| {
        rec.events()
            .iter()
            .filter_map(|e| match e {
                Event::LeaderElected { term, .. } => Some(*term),
                _ => None,
            })
            .max()
            .unwrap_or(0)
    };

    // Freeze the leader: no heartbeats, no election timer; it cannot climb its term
    // or do anything at all while paused.
    net.pause(old_leader);
    sim.run_for(Duration::from_secs(4)); // the survivors elect a new leader
    let term_after_election = max_term(&recorder);

    // A new leader emerged among the survivors, and the cluster commits a transition
    // (draining the frozen node) WITHOUT the frozen one's participation.
    let surv = nodes.iter().find(|n| n.node() == survivors[0]).unwrap();
    let new_leader = surv.leader().expect("the survivors elected a new leader");
    assert_ne!(
        new_leader, old_leader,
        "a survivor leads while the old leader is frozen"
    );
    let committed = {
        let new_sys = nodes
            .iter()
            .find(|n| n.node() == new_leader)
            .unwrap()
            .to_owned()
            .clone();
        drive(&sim, Duration::from_secs(10), async move {
            new_sys.drain(old_leader).await
        })
    };
    assert_eq!(
        committed,
        Ok(()),
        "the cluster commits through the new leader while the old one is frozen"
    );

    // Resume the old leader: it drains its backlog, hears the newer term, and steps
    // down cleanly; already deposed the moment it wakes (actor-cluster §5.4.3).
    net.resume(old_leader);
    sim.run_for(Duration::from_secs(4));

    let old_sys = nodes.iter().find(|n| n.node() == old_leader).unwrap();
    assert_eq!(
        old_sys.leader(),
        Some(new_leader),
        "the woken leader accepted the newer term and is a follower: already deposed (actor-cluster §5.4.3)",
    );
    // The clean part the freeze guarantees: the wakeup forced NO re-election, because
    // the frozen leader never climbed its term. The new leader kept leading.
    assert_eq!(
        surv.leader(),
        Some(new_leader),
        "the stale wakeup did not disrupt the new leader (no clock-based fencing needed, actor-cluster §5.4.3)",
    );
    assert_eq!(
        b.leader(),
        c.leader(),
        "the cluster holds a single agreed leader after the wakeup"
    );

    // The woken leader caused NO new election: the highest term is unchanged since
    // the single post-pause election, so its rejoin was a clean step-down, not a
    // disruptive re-election. (This also guards the pause mechanism: were a frozen
    // node still campaigning into ever-higher terms, the term would have climbed.)
    assert_eq!(
        max_term(&recorder),
        term_after_election,
        "the woken leader forced no re-election: a clean step-down on rejoin (actor-cluster §5.4.3)",
    );
}

// --- Operator commands answer what a caller can act on (actor-cluster §5.4.3) -------------

#[test]
fn a_command_that_already_holds_succeeds_and_one_that_cannot_says_why() {
    let sim = Simulation::new(31);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));
    let nodes = [&a, &b, &c];
    let leader = elected_leader(&nodes).clone();
    let followers: Vec<SimNode> = nodes
        .iter()
        .filter(|n| n.node() != leader.node())
        .map(|n| (*n).clone())
        .collect();
    let (follower, victim) = (followers[0].clone(), followers[1].node());

    // A node cordons itself through the log, and a repeat is already done.
    let me = follower.node();
    let node = follower.clone();
    let cordon = drive(&sim, Duration::from_secs(5), async move {
        (
            node.drain(me).await,
            node.drain(me).await,
            node.resume(me).await,
            node.resume(me).await,
            node.drain(D).await,
        )
    });
    assert_eq!(
        cordon,
        (
            Ok(()),
            Ok(()),
            Ok(()),
            Ok(()),
            Err(MembershipError::UnknownNode)
        ),
        "D was never a member, so there is nothing to cordon",
    );

    // Only the leader changes voters; a follower names it. A voter set that
    // already holds is not an error.
    let (asked, leading) = (follower.clone(), leader.clone());
    let voters = drive(&sim, Duration::from_secs(5), async move {
        (
            asked.add_voter(D).await,
            leading.add_voter(B).await,
            leading.remove_voter(D).await,
        )
    });
    assert_eq!(
        voters,
        (
            Err(MembershipError::NotLeader {
                leader: Some(leader.node())
            }),
            Ok(()),
            Ok(()),
        ),
    );

    // Down is terminal: decommissioning twice is done, and nothing else lands.
    let operator = leader.clone();
    let downed = drive(&sim, Duration::from_secs(5), async move {
        (
            operator.decommission(victim).await,
            operator.decommission(victim).await,
            operator.drain(victim).await,
            operator.admit(victim).await,
        )
    });
    assert_eq!(
        downed,
        (
            Ok(()),
            Ok(()),
            Err(MembershipError::NodeDown),
            Err(MembershipError::NodeDown),
        ),
    );
}

// --- Leaving (actor-cluster §5.3) --------------------------------------------------------

#[test]
fn a_leaving_leader_commits_its_own_departure() {
    // The leader is the authority that finalizes a leave, its own included: it
    // does not wait for a successor to be elected after it is gone.
    let sim = Simulation::new(32);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    sim.run_for(Duration::from_secs(2));
    let nodes = [&a, &b, &c];
    let leader = elected_leader(&nodes).clone();

    let leaver = leader.clone();
    drive(
        &sim,
        Duration::from_secs(1),
        async move { leaver.leave().await },
    );

    assert_eq!(leader.membership().self_status(), MemberStatus::Down);
    for peer in nodes.iter().filter(|n| n.node() != leader.node()) {
        assert!(
            peer.membership().stamp(leader.node()).unwrap_or(0) > 0,
            "the departure is a committed, stamped entry",
        );
    }
}

#[test]
fn a_leave_nobody_can_finalize_still_returns() {
    // Without a quorum the leave cannot commit. The wait is the cluster's to
    // bound, and the leaver stays leaving: it never declares its own down.
    let sim = Simulation::new(33);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let _b = net.join(B);
    let _c = net.join(C);
    sim.run_for(Duration::from_secs(2));
    net.crash(B);
    net.crash(C);

    let leaver = a.clone();
    drive(
        &sim,
        Duration::from_secs(2),
        async move { leaver.leave().await },
    );
    assert_eq!(a.membership().self_status(), MemberStatus::Leaving);
}

// --- Consensus groups (actor-cluster §3.5) -----------------------------------------------

/// What `stream` holds now, as text.
fn commands(stream: &async_channel::Receiver<Committed>) -> Vec<String> {
    std::iter::from_fn(|| stream.try_recv().ok())
        .map(|observation| match observation {
            Committed::Apply { command, .. } => String::from_utf8_lossy(&command).into_owned(),
            Committed::Snapshot { index, .. } => format!("snapshot through {index}"),
        })
        .collect()
}

#[test]
fn an_opened_group_streams_its_whole_log_in_order() {
    let sim = Simulation::new(34);
    let net = leader_net(&sim, DowningPolicy::Conservative);
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    let group = GroupId::application(7);
    let open = |node: &SimNode| node.open_group(group, vec![A, B, C]);
    let (on_a, on_b, on_c) = (open(&a), open(&b), open(&c));
    sim.run_for(Duration::from_secs(2));

    let proposer = a.clone();
    drive(&sim, Duration::from_secs(2), async move {
        proposer.propose_to(group, b"one".to_vec()).await;
        proposer.propose_to(group, b"two".to_vec()).await;
    });
    for stream in [&on_a, &on_b, &on_c] {
        assert_eq!(commands(stream), ["one", "two"]);
    }

    // Opening it again restarts it from its store: the earlier stream ends,
    // and the new one starts over at the first entry.
    let reopened = open(&b);
    sim.run_for(Duration::from_secs(3));
    assert!(on_b.is_closed(), "one stream per opening");
    assert_eq!(commands(&reopened), ["one", "two"]);

    c.remove_group(group);
    assert!(on_c.is_closed(), "a removed group's stream ends");
}
