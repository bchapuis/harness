//! Conformance: cluster singleton (cluster-utilities §5, invariant U2).
//!
//! The per-node half of U2 (activations on one node never overlap) is checked
//! continuously by the `singleton-at-most-one-per-node` checker on every sweep
//! run; these scenario tests pin the rest of cluster-utilities §5 and §3.2:
//! exactly-one on a converged cluster, handoff on drain and at a node's stop,
//! re-activation after an anchor crash or an instance death and its backoff,
//! dual activation across a partition being *resolved* on heal, and the
//! proxy's fail-fast behavior during gaps.

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor::ActorId;
use actor::ActorSystem;
use actor::Backoff;
use actor::CallError;
use actor::Clock;
use actor::Event;
use actor::EventSink;
use actor::Jitter;
use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_simulation::Checker;
use actor_simulation::Recorder;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::SimRegistry;
use actor_simulation::Simulation;
use actor_simulation::default_invariants;
use actor_simulation::swim_config;
use support::Greet;
use support::Greeter;
use support::Stop;
use support::drive;

const NAME: &str = "greeter-singleton";

const A: NodeId = NodeId::new(1);
const B: NodeId = NodeId::new(2);
const C: NodeId = NodeId::new(3);

/// Re-activation after repeated ends: 1, 2, 4, then 8 s each, reset by an
/// instance that lives 8 s.
const BACKOFF: Backoff = Backoff::Exponential {
    base: Duration::from_secs(1),
    max: Duration::from_secs(8),
};

/// Host the singleton on `node`: same name, factory, stop message, and backoff
/// on every hosting node, per cluster-utilities §5 item 1.
fn host(node: &SimNode) -> actor_cluster::SingletonProxy<Greeter<SimNode>> {
    node.singleton_with_backoff(NAME, || Greeter::new("Hello"), Stop, BACKOFF)
}

/// The `(name, actor)` pairs of `SingletonStarted` events, in emission order.
fn started(recorder: &Recorder) -> Vec<ActorId> {
    recorder
        .events()
        .iter()
        .filter_map(|e| match e {
            Event::SingletonStarted { name, actor } if *name == NAME => Some(actor.clone()),
            _ => None,
        })
        .collect()
}

/// The activations started but not yet observed stopped: the live instances.
fn open_activations(recorder: &Recorder) -> Vec<ActorId> {
    let mut open = Vec::new();
    for event in recorder.events().iter() {
        match event {
            Event::SingletonStarted { name, actor } if *name == NAME => {
                open.push(actor.clone());
            }
            Event::SingletonStopped { name, actor } if *name == NAME => {
                open.retain(|a| a != actor);
            }
            _ => {}
        }
    }
    open
}

#[test]
fn a_converged_cluster_activates_exactly_one_instance() {
    // cluster-utilities §5 items 1 and 3: one anchor, one activation; every proxy resolves it and
    // can call it, wherever it lives.
    let sim = Simulation::new(51);
    let recorder = Recorder::new();
    let net = SimNetwork::new(&sim)
        .gossip(swim_config(), DowningPolicy::Conservative)
        .events(Arc::new(recorder.clone()));
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    let proxies = [host(&a), host(&b), host(&c)];
    sim.run_for(Duration::from_secs(2));

    let activations = started(&recorder);
    assert_eq!(activations.len(), 1, "exactly one activation cluster-wide");
    let instance = &activations[0];
    assert_eq!(
        Some(instance.node()),
        a.place(NAME.as_bytes()),
        "the activation lives on the placement anchor"
    );
    for proxy in &proxies {
        assert_eq!(
            proxy.resolve().map(|r| r.id().clone()),
            Some(instance.clone())
        );
    }
    let replies = drive(&sim, Duration::from_secs(2), async move {
        let mut replies = Vec::new();
        for proxy in proxies {
            replies.push(
                proxy
                    .ask(Greet {
                        name: "world".into(),
                    })
                    .await,
            );
        }
        replies
    });
    for reply in replies {
        assert_eq!(reply, Ok("Hello, world!".to_string()));
    }
}

#[test]
fn an_anchor_crash_re_activates_on_a_new_anchor() {
    // cluster-utilities §5 item 1 (anchor follows the serving set) and the re-activation half of
    // U2: when the anchor is confirmed unreachable, a survivor's view stops
    // naming it and the new anchor activates.
    let sim = Simulation::new(53);
    let recorder = Recorder::new();
    let net = SimNetwork::new(&sim)
        .gossip(
            swim_config(),
            DowningPolicy::Timeout(Duration::from_millis(300)),
        )
        .events(Arc::new(recorder.clone()));
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    let _proxies = [host(&a), host(&b), host(&c)];
    sim.run_for(Duration::from_secs(2));

    let first = started(&recorder);
    assert_eq!(first.len(), 1);
    let anchor = first[0].node();

    net.crash(anchor);
    sim.run_for(Duration::from_secs(3)); // suspect → unreachable → new anchor

    let activations = started(&recorder);
    assert_eq!(activations.len(), 2, "a successor activation appeared");
    assert_ne!(
        activations[1].node(),
        anchor,
        "the successor lives on a different node"
    );
    // A survivor's proxy follows the move (the crashed node's registration is
    // routed around once it is downed).
    let survivor = if a.node() == anchor { &b } else { &a };
    let resolved = survivor
        .singleton_proxy::<Greeter<SimNode>>(NAME)
        .resolve()
        .expect("survivor resolves the successor");
    assert_eq!(resolved.id(), &activations[1]);
}

#[test]
fn a_stopping_anchor_stops_its_instance_before_the_successor_activates() {
    // cluster-utilities §5 item 5 and §6: a node that stops hands off what it
    // hosts. Its instance terminates and its manager emits the paired
    // SingletonStopped, which its `wait_stopped` waits for, all before a
    // survivor, which sees the stopped node only once it is downed, activates
    // the successor.
    let sim = Simulation::new(57);
    let recorder = Recorder::new();
    let net = SimNetwork::new(&sim)
        .gossip(
            swim_config(),
            DowningPolicy::Timeout(Duration::from_millis(300)),
        )
        .events(Arc::new(recorder.clone()));
    let nodes = [net.join(A), net.join(B), net.join(C)];
    let _proxies = nodes.each_ref().map(host);
    sim.run_for(Duration::from_secs(2));

    let first = started(&recorder);
    assert_eq!(first.len(), 1);
    let instance = first[0].clone();
    let anchor = nodes
        .iter()
        .find(|n| n.node() == instance.node())
        .expect("the anchor is one of the nodes");

    anchor.stop();
    // The stopped node's wait resolves only once its manager closed the pair.
    let closed = drive(&sim, Duration::from_secs(1), {
        let (anchor, recorder, instance) = (anchor.clone(), recorder.clone(), instance.clone());
        async move {
            anchor.wait_stopped().await;
            recorder
                .events()
                .iter()
                .any(|e| matches!(e, Event::SingletonStopped { actor, .. } if *actor == instance))
        }
    });
    assert!(closed, "wait_stopped resolved before SingletonStopped");
    sim.run_for(Duration::from_secs(2)); // down → new anchor

    let events = recorder.events();
    let position = |wanted: &dyn Fn(&Event) -> bool| events.iter().position(wanted);
    let resigned = position(&|e| matches!(e, Event::ResignId { id } if *id == instance))
        .expect("the stopped node's instance terminated");
    let stopped = position(&|e| {
        matches!(e, Event::SingletonStopped { name, actor } if *name == NAME && *actor == instance)
    })
    .expect("the stopped node emitted SingletonStopped for its instance");
    let successor = position(&|e| {
        matches!(e, Event::SingletonStarted { name, actor } if *name == NAME && *actor != instance)
    })
    .expect("a survivor activated a successor");
    assert!(resigned < stopped, "the stop follows the termination");
    assert!(stopped < successor, "the stop precedes the successor");
    assert_eq!(started(&recorder).len(), 2, "exactly one successor");
    assert_ne!(open_activations(&recorder)[0].node(), instance.node());

    // The per-node checker sees the pair, and nothing breaks it.
    let checker = Checker::new(default_invariants());
    for event in events {
        checker.emit(event);
    }
    assert_eq!(checker.finish(), Vec::<String>::new());
}

#[test]
fn an_idle_manager_ends_at_the_stop_not_a_tick_later() {
    // cluster-utilities §5 item 5: a stopped node's managers end once nothing
    // is hosted, and the stop wakes them, so a node whose manager is idle (not
    // the anchor) has finished stopping at the instant it stops.
    let sim = Simulation::new(58);
    let net = SimNetwork::new(&sim).gossip(swim_config(), DowningPolicy::Conservative);
    let nodes = [net.join(A), net.join(B), net.join(C)];
    let _proxies = nodes.each_ref().map(host);
    sim.run_for(Duration::from_secs(2));
    let anchor = nodes[0].place(NAME.as_bytes());
    let idle = nodes
        .iter()
        .find(|n| Some(n.node()) != anchor)
        .expect("a node that is not the anchor")
        .clone();

    let waited = drive(&sim, Duration::from_secs(1), async move {
        idle.stop();
        let at = idle.now();
        idle.wait_stopped().await;
        idle.now().duration_since(at)
    });
    assert_eq!(
        waited,
        Duration::ZERO,
        "the idle manager waited for its tick"
    );
}

#[test]
fn a_stopping_anchor_sees_its_instance_end_when_it_ends() {
    // cluster-utilities §5 item 5 and §6: the anchor's manager watches its
    // instance, so the stop, the instance's end through the stop message, the
    // paired SingletonStopped, and the end of the wait share one instant.
    let sim = Simulation::new(60);
    let recorder = Recorder::new();
    let net = SimNetwork::new(&sim)
        .gossip(swim_config(), DowningPolicy::Conservative)
        .events(Arc::new(recorder.clone()));
    let nodes = [net.join(A), net.join(B), net.join(C)];
    let _proxies = nodes.each_ref().map(host);
    sim.run_for(Duration::from_secs(2));
    let instance = started(&recorder)[0].clone();
    let anchor = nodes
        .iter()
        .find(|n| n.node() == instance.node())
        .expect("the anchor is one of the nodes")
        .clone();

    let waited = drive(&sim, Duration::from_secs(1), async move {
        anchor.stop();
        let at = anchor.now();
        anchor.wait_stopped().await;
        anchor.now().duration_since(at)
    });
    assert_eq!(waited, Duration::ZERO, "the manager waited for its tick");
    assert!(
        !open_activations(&recorder).contains(&instance),
        "the instance's pair closed"
    );
}

#[test]
fn draining_the_anchor_hands_off_gracefully() {
    // cluster-utilities §5 item 2: the cordoned anchor leaves the serving set, its manager
    // delivers the stop message, the instance terminates (a paired
    // SingletonStopped), and the new anchor activates.
    let sim = Simulation::new(59);
    let recorder = Recorder::new();
    let registry = SimRegistry::new(&sim);
    for node in [A, B, C] {
        registry.register(node);
    }
    let net = SimNetwork::new(&sim)
        .registry(swim_config(), registry.client(), Duration::from_millis(200))
        .events(Arc::new(recorder.clone()));
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    let _proxies = [host(&a), host(&b), host(&c)];
    sim.run_for(Duration::from_secs(2));

    let first = started(&recorder);
    assert_eq!(first.len(), 1);
    let anchor = first[0].node();

    registry.drain(anchor);
    sim.run_for(Duration::from_secs(3)); // sync → handoff → successor

    let open = open_activations(&recorder);
    assert_eq!(open.len(), 1, "the drained instance stopped, one successor");
    assert_ne!(open[0].node(), anchor, "the successor avoids the cordon");
    assert!(
        !started(&recorder).is_empty() && started(&recorder).len() == 2,
        "exactly one successor activation"
    );
}

#[test]
fn a_partition_may_dual_activate_but_heals_to_exactly_one() {
    // cluster-utilities §5 item 3, honesty: divergence can run two instances; convergence MUST
    // stop the surplus. Conservative downing, so the partition alone downs
    // nobody and both sides survive to be reconciled.
    let sim = Simulation::new(61);
    let recorder = Recorder::new();
    let net = SimNetwork::new(&sim)
        .gossip(swim_config(), DowningPolicy::Conservative)
        .events(Arc::new(recorder.clone()));
    let a = net.join(A);
    let b = net.join(B);
    let c = net.join(C);
    let _proxies = [host(&a), host(&b), host(&c)];
    sim.run_for(Duration::from_secs(2));

    let first = started(&recorder);
    assert_eq!(first.len(), 1);
    let anchor = first[0].node();
    let others: Vec<NodeId> = [A, B, C].into_iter().filter(|n| *n != anchor).collect();

    net.partition(&[anchor], &others);
    sim.run_for(Duration::from_secs(3)); // the cut-off side elects its own anchor

    assert_eq!(
        started(&recorder).len(),
        2,
        "the majority side activated its own instance during divergence"
    );
    assert_eq!(
        open_activations(&recorder).len(),
        2,
        "legal dual activation"
    );

    net.heal();
    sim.run_for(Duration::from_secs(3)); // views converge; the surplus stops

    let open = open_activations(&recorder);
    assert_eq!(open.len(), 1, "convergence stopped the surplus instance");
    // Every stop paired with a prior start of the same activation.
    let all_started = started(&recorder);
    for event in recorder.events().iter() {
        if let Event::SingletonStopped { name, actor } = event
            && *name == NAME
        {
            assert!(all_started.contains(actor), "stop without a start");
        }
    }
}

/// Stop the live instance, and return how long until the next one resolves.
async fn kill_and_time(
    node: &SimNode,
    proxy: &actor_cluster::SingletonProxy<Greeter<SimNode>>,
) -> Duration {
    let instance = proxy.resolve().expect("an active instance");
    instance
        .tell(Stop)
        .await
        .expect("the stop reaches the instance");
    let at = node.now();
    loop {
        node.clock().sleep(Duration::from_millis(1)).await;
        if proxy
            .resolve()
            .is_some_and(|next| next.id() != instance.id())
        {
            return node.now().duration_since(at);
        }
    }
}

#[test]
fn re_activation_after_repeated_ends_backs_off() {
    // cluster-utilities §5 item 4: each end in a row waits the host's backoff
    // before the next activation, doubling from 1 s to its 8 s cap with
    // jitter, and an instance that lives as long as the longest delay resets it.
    let sim = Simulation::new(68);
    let net = SimNetwork::new(&sim);
    let node = net.join(A);
    let proxy = host(&node);
    sim.run_for(Duration::from_secs(3));

    let gaps = drive(&sim, Duration::from_secs(60), async move {
        let mut gaps = Vec::new();
        for _ in 0..5 {
            gaps.push(kill_and_time(&node, &proxy).await);
        }
        node.clock().sleep(Duration::from_secs(9)).await;
        gaps.push(kill_and_time(&node, &proxy).await);
        gaps
    });
    // Each wait keeps half the delay and draws the rest; the 1 ms poll can
    // add up to a millisecond.
    let delays = [1, 2, 4, 8, 8, 1].map(Duration::from_secs);
    for (gap, delay) in gaps.iter().zip(delays) {
        assert!(
            delay / 2 <= *gap && *gap <= delay + Duration::from_millis(1),
            "a gap of {gap:?} outside a jittered {delay:?}: {gaps:?}"
        );
    }
    assert!(
        gaps.iter()
            .zip(delays)
            .any(|(gap, delay)| *gap + Duration::from_millis(1) < delay),
        "no wait was jittered: {gaps:?}"
    );
}

#[test]
fn without_jitter_each_wait_is_its_delay_exactly() {
    // cluster-utilities §5 item 4 recommends jitter; a host may turn it off,
    // and then the waits after five ends in a row are 1, 2, 4, 8 and 8 s, and
    // 1 s again after an instance that lived past the 8 s cap.
    let sim = Simulation::new(70);
    let net = SimNetwork::new(&sim);
    let node = net.join(A);
    let proxy =
        node.singleton_with_jitter(NAME, || Greeter::new("Hello"), Stop, BACKOFF, Jitter::None);
    sim.run_for(Duration::from_secs(3));

    let gaps = drive(&sim, Duration::from_secs(60), async move {
        let mut gaps = Vec::new();
        for _ in 0..5 {
            gaps.push(kill_and_time(&node, &proxy).await);
        }
        node.clock().sleep(Duration::from_secs(9)).await;
        gaps.push(kill_and_time(&node, &proxy).await);
        gaps
    });
    // The 1 ms poll can add up to a millisecond.
    let delays = [1, 2, 4, 8, 8, 1].map(Duration::from_secs);
    for (gap, delay) in gaps.iter().zip(delays) {
        assert!(
            delay <= *gap && *gap <= delay + Duration::from_millis(1),
            "a gap of {gap:?} for a delay of {delay:?}: {gaps:?}"
        );
    }
}

#[test]
fn the_default_backoff_doubles_from_one_probe_interval() {
    // cluster-utilities §3.2 and §5 item 4: a host that names no policy gets
    // one, starting at the probe interval (static mode's 1 s) and doubling.
    let sim = Simulation::new(69);
    let net = SimNetwork::new(&sim);
    let node = net.join(A);
    let proxy = node.singleton(NAME, || Greeter::new("Hello"), Stop);
    assert_eq!(
        node.default_singleton_backoff(),
        Backoff::Exponential {
            base: Duration::from_secs(1),
            max: Duration::from_secs(32),
        }
    );
    sim.run_for(Duration::from_secs(3));

    let gaps = drive(&sim, Duration::from_secs(20), async move {
        let mut gaps = Vec::new();
        for _ in 0..3 {
            gaps.push(kill_and_time(&node, &proxy).await);
        }
        gaps
    });
    let delays = [1, 2, 4].map(Duration::from_secs);
    for (gap, delay) in gaps.iter().zip(delays) {
        assert!(
            delay / 2 <= *gap && *gap <= delay + Duration::from_millis(1),
            "a gap of {gap:?} outside a jittered {delay:?}: {gaps:?}"
        );
    }
}

#[test]
fn an_instance_death_re_activates_while_the_anchor_is_unchanged() {
    // cluster-utilities §5 item 4, liveness: the instance stops by its own hand; the manager
    // observes the termination and re-activates on the next tick.
    let sim = Simulation::new(67);
    let recorder = Recorder::new();
    let net = SimNetwork::new(&sim).events(Arc::new(recorder.clone()));
    let node = net.join(A);
    let proxy = host(&node);
    sim.run_for(Duration::from_secs(3)); // static mode ticks at the default cadence

    let first = started(&recorder);
    assert_eq!(first.len(), 1);

    // The instance stops itself (the same path supervision-Stop takes).
    let outcome = drive(&sim, Duration::from_secs(1), {
        let instance = proxy.resolve().expect("active instance");
        async move { instance.tell(Stop).await }
    });
    assert_eq!(outcome, Ok(()));
    sim.run_for(Duration::from_secs(3)); // manager notices, re-activates

    let activations = started(&recorder);
    assert_eq!(activations.len(), 2, "re-activated after the death");
    assert_eq!(activations[0].node(), activations[1].node());
    assert_ne!(
        activations[0], activations[1],
        "a fresh incarnation, not the dead one"
    );
    assert_eq!(open_activations(&recorder).len(), 1);
}

#[test]
fn a_proxy_with_no_instance_fails_fast() {
    // cluster-utilities §3.2 item 2: a gap is an immediate DeadLetter, never a buffer.
    let (sim, net) = support::cluster(71, None);
    let node = net.join(A);
    // A client-only proxy; nobody hosts, so the listing stays empty.
    let proxy = node.singleton_proxy::<Greeter<SimNode>>(NAME);
    assert!(proxy.resolve().is_none());
    let (ask, tell) = drive(&sim, Duration::from_secs(1), async move {
        (
            proxy
                .ask(Greet {
                    name: "world".into(),
                })
                .await,
            proxy.tell(Stop).await,
        )
    });
    assert_eq!(ask.map(|_| ()), Err(CallError::DeadLetter));
    assert_eq!(tell, Err(CallError::DeadLetter));
}
